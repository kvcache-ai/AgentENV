use agentenv_domain::{
    BuildErrorReason, BuildJobRecord, BuildJobTransition, BuildStatus, BuildTarget, Scope,
    SnapshotSourceKind, TeamId,
};
use agentenv_http_server::{apis::templates::*, models, types::Nullable};
use agentenv_metadata::TemplateEntry;
use async_trait::async_trait;
use axum_extra::extract::CookieJar;
use chrono::TimeZone;
use futures::{stream, StreamExt, TryStreamExt};
use headers::Host;
use http::Method;
use tokio::sync::oneshot;
use tracing::{info, warn, Instrument};

use super::{
    buildkit::BuildKind,
    error::ApiError,
    pagination::Paginated,
    snapshots::{parse_descending_snapshot_cursor, snapshot_page},
    template_helpers::{
        template_build_spec_from_start_request, template_build_start_base_source,
        template_registry_auth, TemplateBuildBaseSource,
    },
    ApiImpl,
};
use crate::{
    cfg::ConfigManager,
    image::{oci_image::RegistryAuth, ResolvedBlockImage},
    logging::LogLevel,
    repository::RepositoryError,
    snapshot::{
        store, SnapshotAlias, SnapshotId, SnapshotListCursor, SnapshotRecord, SnapshotSource,
    },
    template::{
        logs::{delete_build_logs, read_build_logs, BuildLogEntry},
        TemplateBuildError, TemplateBuildSpec,
    },
    types::{ImageName, ImageTag, SandboxId, SandboxResources, DEFAULT_IMAGE_TAG},
};

pub(super) enum BuildLookup {
    Job(BuildJobRecord),
    ReadyTemplate(SnapshotId),
}

impl BuildLookup {
    pub(super) fn id(&self) -> &SnapshotId {
        match self {
            Self::Job(job) => &job.build_id,
            Self::ReadyTemplate(id) => id,
        }
    }
}

pub(super) fn parse_matching_build_id(
    template_id: &str,
    build_id: &str,
    mismatch_error: impl FnOnce() -> ApiError,
    invalid_error: impl FnOnce() -> ApiError,
) -> Result<SnapshotId, ApiError> {
    if template_id != build_id {
        return Err(mismatch_error());
    }
    SnapshotId::parse(build_id).map_err(|_| invalid_error())
}

fn build_status_response(status: BuildStatus) -> models::TemplateBuildStatus {
    match status {
        BuildStatus::Waiting => models::TemplateBuildStatus::Waiting,
        BuildStatus::Building => models::TemplateBuildStatus::Building,
        BuildStatus::Ready => models::TemplateBuildStatus::Ready,
        BuildStatus::Error => models::TemplateBuildStatus::Error,
    }
}

fn datetime_from_unix_ms(unix_ms: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::Utc
        .timestamp_millis_opt(unix_ms)
        .single()
        .unwrap_or_else(chrono::Utc::now)
}

/// Catalog state of a template that its repository record does not carry.
struct TemplateOwner {
    slug: agentenv_domain::TeamSlug,
    public: bool,
}

impl TemplateOwner {
    fn of(entry: &crate::snapshot::SnapshotEntry) -> Self {
        Self {
            slug: entry.team.slug.clone(),
            public: entry.public,
        }
    }
}

/// E2B-style `namespace/alias` names, or the ID of an unnamed template.
fn template_names(
    slug: &agentenv_domain::TeamSlug,
    alias: Option<&SnapshotAlias>,
    id: &SnapshotId,
) -> Vec<String> {
    let name = alias.map_or_else(|| id.to_string(), |alias| format!("{slug}/{alias}"));
    vec![name]
}

fn build_record_names(record: &SnapshotRecord, owner: &TemplateOwner) -> Vec<String> {
    template_names(&owner.slug, record.alias.as_ref(), &record.id)
}

/// Describes a published template, or a retained build of the team `slug`
/// that has no published snapshot.
async fn template_from_entry(
    repository: &dyn crate::repository::Repository,
    slug: &agentenv_domain::TeamSlug,
    entry: TemplateEntry,
) -> Result<models::Template, ApiError> {
    let (id, names, public, resources, created, updated, envd_version, status) = match entry {
        TemplateEntry::Snapshot(entry) => {
            let owner = TemplateOwner::of(&entry);
            let record = store::assemble_record(repository, entry)
                .await
                .map_err(|err| ApiError::from(&err))?;
            let names = build_record_names(&record, &owner);
            let envd_version = record
                .manifest
                .map(|_| record.config.runtime_versions.envd_version);
            (
                record.id,
                names,
                owner.public,
                record.config.resources,
                record.created_at_unix_ms,
                record.updated_at_unix_ms,
                envd_version,
                BuildStatus::Ready,
            )
        }
        TemplateEntry::Build {
            id,
            alias,
            resources,
            status,
            created_at_unix_ms,
            updated_at_unix_ms,
        } => {
            let names = template_names(slug, alias.as_ref(), &id);
            (
                id,
                names,
                false,
                resources,
                created_at_unix_ms,
                updated_at_unix_ms,
                None,
                status,
            )
        }
    };
    Ok(models::Template::new(
        id.to_string(),
        id.to_string(),
        resources.cpu_count,
        resources.memory_mib,
        resources.disk_size_mib,
        public,
        names,
        datetime_from_unix_ms(created),
        datetime_from_unix_ms(updated),
        Nullable::Null,
        0,
        1,
        envd_version.unwrap_or_else(|| "unknown".to_string()),
        build_status_response(status),
    ))
}

fn template_build_from_record(record: &SnapshotRecord) -> models::TemplateBuild {
    let updated_at = datetime_from_unix_ms(record.updated_at_unix_ms);
    models::TemplateBuild {
        build_id: *record.id.as_uuid(),
        status: models::TemplateBuildStatus::Ready,
        created_at: datetime_from_unix_ms(record.created_at_unix_ms),
        updated_at,
        finished_at: matches!(record.config.source, SnapshotSource::Template).then_some(updated_at),
        cpu_count: record.config.resources.cpu_count,
        memory_mb: record.config.resources.memory_mib,
        disk_size_mb: Some(record.config.resources.disk_size_mib),
        envd_version: record
            .manifest
            .as_ref()
            .map(|_| record.config.runtime_versions.envd_version.clone()),
    }
}

fn template_build_from_job(job: &BuildJobRecord) -> models::TemplateBuild {
    let resources = match &job.target {
        BuildTarget::Template { resources, .. } => *resources,
        BuildTarget::Image { .. } => SandboxResources::default(),
    };
    models::TemplateBuild {
        build_id: *job.build_id.as_uuid(),
        status: build_status_response(job.status),
        created_at: datetime_from_unix_ms(job.created_at_unix_ms),
        updated_at: datetime_from_unix_ms(job.updated_at_unix_ms),
        finished_at: job.finished_at_unix_ms.map(datetime_from_unix_ms),
        cpu_count: resources.cpu_count,
        memory_mb: resources.memory_mib,
        disk_size_mb: Some(resources.disk_size_mib),
        envd_version: None,
    }
}

impl From<BuildLogEntry> for models::BuildLogEntry {
    fn from(entry: BuildLogEntry) -> Self {
        Self {
            timestamp: entry.timestamp,
            message: entry.message,
            step: entry.step,
            level: entry.level.into(),
        }
    }
}

fn v2_start_build_error(err: ApiError) -> V2TemplatesTemplateIdBuildsBuildIdPostResponse {
    match err {
        ApiError::BadRequest(_) => {
            V2TemplatesTemplateIdBuildsBuildIdPostResponse::Status400_BadRequest(err.into_model())
        }
        ApiError::NotFound(_) => {
            V2TemplatesTemplateIdBuildsBuildIdPostResponse::Status404_NotFound(err.into_model())
        }
        other => V2TemplatesTemplateIdBuildsBuildIdPostResponse::Status500_ServerError(
            other.into_server_error_model(),
        ),
    }
}

impl ApiImpl {
    /// Lists the templates of the team `claims` acts as.
    async fn list_templates(
        &self,
        claims: &super::Claims,
        cursor: Option<SnapshotListCursor>,
        limit: Option<u32>,
    ) -> Result<Paginated<models::Template>, ApiError> {
        let fetch = limit.and_then(|n| n.checked_add(1));
        let entries = self
            .meta()
            .list_templates(claims.scope(), cursor, fetch)
            .await?;
        let page = snapshot_page(entries, limit, |entry| match entry {
            TemplateEntry::Snapshot(record) => (record.created_at_unix_ms, &record.id),
            TemplateEntry::Build {
                id,
                created_at_unix_ms,
                ..
            } => (*created_at_unix_ms, id),
        });
        let repository = self.snapshot_manager.repository();
        let items = stream::iter(page.items)
            .map(|entry| template_from_entry(repository.as_ref(), &claims.team.slug, entry))
            .buffered(store::LIST_RECORD_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(Paginated {
            items,
            next_token: page.next_token,
        })
    }

    /// Finds a build of `scope`'s team; other teams' builds are not found.
    pub(super) async fn build_lookup_id(
        &self,
        scope: Scope,
        id: &SnapshotId,
    ) -> Result<BuildLookup, ApiError> {
        let id_str = id.to_string();
        let owned = |entry: &crate::snapshot::SnapshotEntry| {
            entry.source_kind == SnapshotSourceKind::Template && scope.team() == entry.team.id
        };
        if let Some(job) = self.meta().get_build_job(scope, id.clone()).await? {
            if job.status == BuildStatus::Building {
                if let Some(entry) = self
                    .snapshot_manager
                    .get_metadata(scope, &id_str)
                    .await
                    .map_err(|err| ApiError::from_snapshot_manager(&err))?
                {
                    if owned(&entry) {
                        return Ok(BuildLookup::ReadyTemplate(entry.id));
                    }
                }
            }
            return Ok(BuildLookup::Job(job));
        }
        if let Some(entry) = self
            .snapshot_manager
            .get_metadata(scope, &id_str)
            .await
            .map_err(|err| ApiError::from_snapshot_manager(&err))?
        {
            if owned(&entry) {
                return Ok(BuildLookup::ReadyTemplate(entry.id));
            }
        }
        Err(ApiError::not_found("template build not found"))
    }

    async fn build_lookup(
        &self,
        scope: Scope,
        template: &str,
        build: &str,
    ) -> Result<BuildLookup, ApiError> {
        let id = parse_matching_build_id(
            template,
            build,
            || ApiError::not_found("build not found for template"),
            || ApiError::bad_request("invalid buildID"),
        )?;
        self.build_lookup_id(scope, &id).await
    }

    /// Deletes a template or build of `scope`'s team; `false` if there is none.
    /// Other teams' templates, including public ones, are left untouched.
    pub(super) async fn delete_template_ref(
        &self,
        scope: Scope,
        template_ref: &str,
    ) -> Result<bool, ApiError> {
        let parsed_id = SnapshotId::parse(template_ref).ok();
        if let Some(id) = parsed_id.as_ref() {
            if self.builds.blocks_delete(scope.team(), id) {
                return Err(ApiError::conflict(
                    "template build is active; cancel the builder or wait for it to finish",
                ));
            }
        }

        let entry = match self
            .snapshot_manager
            .get_metadata(scope, template_ref)
            .await
            .map(|entry| entry.filter(|entry| scope.team() == entry.team.id))
        {
            Ok(Some(entry)) if self.builds.blocks_delete(scope.team(), &entry.id) => {
                return Err(ApiError::conflict(
                    "template build is active; cancel the builder or wait for it to finish",
                ));
            }
            Err(err) => return Err(ApiError::from_reusable_snapshot_manager(&err)),
            Ok(entry) => entry,
        };

        if let Some(entry) = entry {
            let deleted_id = entry.id;
            // Delete/validate the build job before retiring the snapshot so an
            // active remote building job returns 409 Conflict without side effects.
            self.meta().delete_build_job(deleted_id.clone()).await?;
            self.snapshot_manager
                .delete_id(scope, deleted_id.clone())
                .await
                .map_err(|err| ApiError::from_reusable_snapshot_manager(&err))?;
            self.cleanup_build_logs(&deleted_id).await;
            return Ok(true);
        }

        if let Some(id) = parsed_id {
            if self
                .meta()
                .get_build_job(scope, id.clone())
                .await?
                .is_some()
            {
                self.meta().delete_build_job(id.clone()).await?;
                self.cleanup_build_logs(&id).await;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Looks up a template for a request. Admin requests also reach internal
    /// templates, such as the BuildKit builder, by ID or alias.
    async fn template_metadata(
        &self,
        claims: &super::Claims,
        reference: &str,
    ) -> anyhow::Result<Option<crate::snapshot::SnapshotEntry>> {
        let entry = self
            .snapshot_manager
            .get_metadata(claims.scope(), reference)
            .await?;
        if entry.is_some() || !claims.admin {
            return Ok(entry);
        }
        self.snapshot_manager.get_internal_metadata(reference).await
    }

    /// Deletes an internal template by ID or alias; `false` if there is none.
    /// Deleting the BuildKit builder lets the next build prepare a new one.
    pub(super) async fn delete_internal_template(&self, reference: &str) -> Result<bool, ApiError> {
        let Some(entry) = self
            .snapshot_manager
            .get_internal_metadata(reference)
            .await
            .map_err(|err| ApiError::from_reusable_snapshot_manager(&err))?
        else {
            return Ok(false);
        };
        self.snapshot_manager
            .delete_id(entry.team.scope(), entry.id)
            .await
            .map_err(|err| ApiError::from_reusable_snapshot_manager(&err))?;
        Ok(true)
    }

    async fn cleanup_build_logs(&self, id: &SnapshotId) {
        self.builds.logs.remove(id);
        let _ = delete_build_logs(self.snapshot_manager.repository().as_ref(), id).await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_build_logs(
        &self,
        id: &SnapshotId,
        offset: usize,
        cursor: Option<i64>,
        limit: usize,
        backward: bool,
        level: Option<LogLevel>,
        source: Option<models::LogsSource>,
        reason_step: Option<&str>,
    ) -> Result<(Vec<BuildLogEntry>, Option<Vec<BuildLogEntry>>), ApiError> {
        if limit > 100 {
            return Err(ApiError::bad_request("limit must be between 0 and 100"));
        }
        if limit == 0 && reason_step.is_none() {
            return Ok((Vec::new(), None));
        }
        let temporary = (source != Some(models::LogsSource::LogsSourcePersistent))
            .then(|| self.builds.logs.temporary(id))
            .flatten();
        let entries = match temporary {
            Some(entries) => entries,
            None if source == Some(models::LogsSource::LogsSourceTemporary) => Vec::new(),
            None => read_build_logs(self.snapshot_manager.repository().as_ref(), id)
                .await
                .map_err(|err| ApiError::from(&err))?,
        };
        let reason_logs = reason_step.map(|step| {
            entries
                .iter()
                .filter(|entry| {
                    entry.step.as_deref() == Some(step) && entry.level >= LogLevel::Warn
                })
                .take(100)
                .cloned()
                .collect()
        });
        if limit == 0 {
            return Ok((Vec::new(), reason_logs));
        }
        let mut page = entries;
        if backward {
            page.reverse();
        }
        let logs = page
            .into_iter()
            .filter(|entry| {
                level.is_none_or(|lvl| entry.level >= lvl)
                    && cursor.is_none_or(|cur| {
                        let boundary = chrono::DateTime::from_timestamp_millis(cur)
                            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);
                        if backward {
                            entry.timestamp <= boundary
                        } else {
                            entry.timestamp >= boundary
                        }
                    })
            })
            .skip(offset)
            .take(limit)
            .collect();
        Ok((logs, reason_logs))
    }

    async fn create_build_job(
        &self,
        owner: TeamId,
        body: &models::TemplateBuildRequestV3,
    ) -> Result<BuildJobRecord, ApiError> {
        let tags = body.tags.as_deref().unwrap_or_default();
        let target = if body.image_only == Some(true) {
            let name = body
                .name
                .as_deref()
                .ok_or_else(|| ApiError::bad_request("image name must be provided"))?;
            if body.cpu_count.is_some() || body.memory_mb.is_some() {
                return Err(ApiError::bad_request(
                    "cpuCount and memoryMB do not apply to imageOnly builds",
                ));
            }
            let (name, inline_tag) = match name.split_once(':') {
                Some((name, tag)) => (name, Some(tag)),
                None => (name, None),
            };
            let name =
                ImageName::parse(name).map_err(|err| ApiError::bad_request(err.to_string()))?;
            let mut resolved_tags = Vec::new();
            for tag in inline_tag
                .into_iter()
                .chain(tags.iter().map(String::as_str))
            {
                let tag = ImageTag::new(&name, tag)
                    .map_err(|err| ApiError::bad_request(err.to_string()))?;
                if !resolved_tags.iter().any(|existing| existing == tag.tag()) {
                    resolved_tags.push(tag.tag().to_owned());
                }
            }
            if resolved_tags.is_empty() {
                resolved_tags.push(DEFAULT_IMAGE_TAG.to_owned());
            }
            BuildTarget::Image {
                name: name.to_string(),
                tags: resolved_tags,
            }
        } else {
            let name = body
                .name
                .as_deref()
                .ok_or_else(|| ApiError::bad_request("template name must be provided"))?;
            if name.contains(':') {
                return Err(ApiError::bad_request(
                    "template name tags are not supported yet",
                ));
            }
            if !tags.is_empty() {
                return Err(ApiError::bad_request("template tags are not supported yet"));
            }
            let alias =
                SnapshotAlias::parse(name).map_err(|err| ApiError::bad_request(err.to_string()))?;
            let config = ConfigManager::global_config();
            let cpu_count = body.cpu_count.unwrap_or(config.machine.vcpu_count);
            let memory_mib = body.memory_mb.unwrap_or(config.machine.mem_size_mib);
            if cpu_count == 0 || memory_mib == 0 {
                return Err(ApiError::bad_request(
                    "cpuCount and memoryMB must be greater than 0",
                ));
            }
            // Aliases are unique within a team; another team's public
            // template with this alias does not conflict.
            if let Some(existing) = self
                .snapshot_manager
                .get_metadata(Scope::of_owner(owner), alias.as_ref())
                .await
                .map_err(|err| ApiError::from_snapshot_manager(&err))?
                .filter(|existing| existing.team.id == owner)
            {
                return Err(ApiError::bad_request(format!(
                    "alias '{alias}' already points to '{}'",
                    existing.id
                )));
            }
            BuildTarget::Template {
                alias: Some(alias),
                resources: SandboxResources {
                    cpu_count,
                    memory_mib,
                    disk_size_mib: 0,
                },
            }
        };

        let build_id = SnapshotId::generate();
        let job = self
            .meta()
            .create_build_job(owner, build_id.clone(), target)
            .await
            .map_err(ApiError::from_meta_create)?;
        if let BuildTarget::Image { name, tags } = &job.target {
            info!(%build_id, image = %name, ?tags, "image build created");
        }
        Ok(job)
    }

    async fn start_steps_build(
        &self,
        scope: Scope,
        template_id: &str,
        build_id: &str,
        base_source: TemplateBuildBaseSource,
        registry_auth: Option<RegistryAuth>,
        mut spec: TemplateBuildSpec,
    ) -> Result<(), ApiError> {
        let id = parse_matching_build_id(
            template_id,
            build_id,
            || {
                ApiError::bad_request(
                    "templateID and buildID must match in AgentENV compatibility mode",
                )
            },
            || ApiError::bad_request(format!("invalid buildID: {build_id}")),
        )?;
        if self
            .meta()
            .get_build_job(scope, id.clone())
            .await?
            .is_none()
        {
            return Err(ApiError::not_found(format!(
                "template {template_id} not found"
            )));
        }
        let session = self
            .builds
            .reserve(id.clone(), BuildKind::Steps, scope.team())?;
        let api = self.clone();
        let template_id = template_id.to_owned();
        let (sender, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let result: Result<(), ApiError> = async {
                let (alias, resources, owner) =
                    match api.meta().get_build_job(scope, id.clone()).await? {
                        Some(BuildJobRecord {
                            target: BuildTarget::Template { alias, resources },
                            team_id,
                            ..
                        }) => (alias, resources, team_id),
                        _ => {
                            return Err(ApiError::not_found(format!(
                                "template {template_id} not found"
                            )))
                        }
                    };
                spec = spec.resources(resources.cpu_count, resources.memory_mib);
                if let Some(alias) = alias {
                    spec = spec.alias(alias.to_string());
                }
                let started = api
                    .meta()
                    .update_build_job(
                        id.clone(),
                        BuildJobTransition::Start {
                            owner_node_id: api.start_owner_node_id(),
                        },
                    )
                    .await?;
                if started.is_none() {
                    return Err(ApiError::bad_request("template build has already started"));
                }
                let logs = api
                    .builds
                    .logs
                    .start(id.clone(), api.snapshot_manager.repository());
                let spec = spec.with_logger(logs.logger.clone());
                let sandbox_id = SandboxId::parse_str(&id.to_string()).expect("build ID is a UUID");
                api.orchestrator.register_template_build(sandbox_id).await;
                let worker_api = api.clone();
                let worker_id = id.clone();
                let worker_session = session.clone();
                tokio::spawn(async move {
                    let span = tracing::info_span!("template_build", build_id = %worker_id);
                    async move {
                        let work = worker_api.run_steps_build(
                            owner,
                            &worker_id,
                            base_source,
                            registry_auth,
                            spec,
                        );
                        worker_api
                            .supervise_build(&worker_id, &worker_session, logs, work)
                            .await;
                    }
                    .instrument(span)
                    .await;
                });
                Ok(())
            }
            .await;
            if result.is_err() {
                api.builds.remove(&id);
            }
            let _ = sender.send(result);
        });
        receiver
            .await
            .map_err(|error| ApiError::internal(error.to_string()))?
    }

    async fn run_steps_build(
        &self,
        owner: TeamId,
        build_id: &SnapshotId,
        base_source: TemplateBuildBaseSource,
        registry_auth: Option<RegistryAuth>,
        spec: TemplateBuildSpec,
    ) -> Result<(), BuildErrorReason> {
        info!(%build_id, "template build started");
        match base_source {
            source
            @ (TemplateBuildBaseSource::DefaultImage | TemplateBuildBaseSource::Image(_)) => {
                let requested_image = match source {
                    TemplateBuildBaseSource::Image(image) => Some(image),
                    _ => None,
                };
                let resolved_rootfs = self
                    .resolve_template_rootfs_image(
                        owner,
                        requested_image.as_deref(),
                        registry_auth.as_ref(),
                    )
                    .await
                    .map_err(|err| {
                        warn!(%build_id, reason = %err.message(), "template build failed while resolving the base image");
                        BuildErrorReason::new(err.into_message())
                    })?;
                info!(%build_id, requested_image, "template build base image resolved");
                let spec = spec
                    .with_resolved_root_image(
                        resolved_rootfs.overlaybd_config_path,
                        resolved_rootfs.raw_config,
                    )
                    .with_base_context(resolved_rootfs.base_context);
                self.template_builder
                    .build_and_publish_with_id(
                        self.snapshot_manager.as_ref(),
                        owner,
                        build_id.clone(),
                        spec,
                    )
                    .await
                    .map_err(|error| handle_steps_build_error(build_id, None, &error))?;
            }
            TemplateBuildBaseSource::Template(alias) => {
                let base_runnable = match self
                    .snapshot_manager
                    .load_runnable_distributed(Scope::of_owner(owner), &alias)
                    .await
                {
                    Ok(Some(runnable)) => runnable,
                    Ok(None) => {
                        warn!(%build_id, base_template = %alias, "template build failed while resolving the base template");
                        return Err(BuildErrorReason::new(format!(
                            "template alias not found: {alias}"
                        )));
                    }
                    Err(err) => {
                        warn!(%build_id, base_template = %alias, error = %format_args!("{err:#}"), "template build failed while loading the base template");
                        return Err(BuildErrorReason::new(
                            ApiError::from_snapshot_manager(&err).into_message(),
                        ));
                    }
                };
                info!(%build_id, base_template = %alias, base_snapshot_id = %base_runnable.id, "template build base template resolved");
                self.template_builder
                    .build_from_snapshot_and_publish(
                        self.snapshot_manager.as_ref(),
                        owner,
                        spec,
                        build_id.clone(),
                        &base_runnable,
                    )
                    .await
                    .map_err(|error| handle_steps_build_error(build_id, Some(&alias), &error))?;
            }
        }
        if let Err(error) = self
            .meta()
            .update_build_job(
                build_id.clone(),
                BuildJobTransition::Finish { image_digest: None },
            )
            .await
        {
            warn!(%build_id, %error, "failed to mark template build job ready");
        }
        info!(%build_id, "template build completed");
        Ok(())
    }

    #[tracing::instrument(skip(self, registry_auth))]
    async fn resolve_template_rootfs_image(
        &self,
        owner: TeamId,
        requested_image: Option<&str>,
        registry_auth: Option<&RegistryAuth>,
    ) -> Result<ResolvedBlockImage, ApiError> {
        let image_ref = requested_image
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| self.image_resolver.default_image());
        self.image_resolver
            .resolve_with_registry_auth(owner, image_ref, registry_auth)
            .await
            .map_err(|err| {
                if err.is_user_error() {
                    ApiError::bad_request(format!("{err:#}"))
                } else {
                    ApiError::internal(format!("{err:#}"))
                }
            })
    }
}

fn handle_steps_build_error(
    build_id: &SnapshotId,
    base_template: Option<&str>,
    err: &TemplateBuildError,
) -> BuildErrorReason {
    match err {
        TemplateBuildError::InvalidInput(reason) => BuildErrorReason::new(reason.clone()),
        TemplateBuildError::Failed(reason) => reason.clone(),
        TemplateBuildError::Repository(repo) => {
            if !matches!(
                repo,
                RepositoryError::InvalidRequest { .. }
                    | RepositoryError::AliasConflict { .. }
                    | RepositoryError::IntegrityMismatch { .. }
            ) {
                warn!(
                    %build_id,
                    base_template = base_template,
                    error = %repo,
                    "template build publication failed"
                );
            }
            BuildErrorReason::new(repo.to_string())
        }
        TemplateBuildError::Internal(source) => {
            warn!(
                %build_id,
                base_template = base_template,
                error = %format_args!("{source:#}"),
                "template build failed"
            );
            BuildErrorReason::new("template build failed while running the build sandbox")
        }
    }
}

#[async_trait]
impl Templates<()> for ApiImpl {
    type Claims = super::Claims;

    async fn templates_windows_import_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::WindowsTemplateImportRequest,
    ) -> Result<TemplatesWindowsImportPostResponse, ()> {
        use TemplatesWindowsImportPostResponse::*;
        Ok(match super::windows::import(self, claims, body).await {
            Ok(template) => Status201_WindowsTemplatePublishedSuccessfully(template),
            Err(e @ ApiError::BadRequest(_)) => Status400_BadRequest(e.into_model()),
            Err(e @ ApiError::NotFound(_)) => Status404_NotFound(e.into_model()),
            Err(e) => Status500_ServerError(e.into_server_error_model()),
        })
    }

    async fn templates_template_id_requirements_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdRequirementsGetPathParams,
    ) -> Result<TemplatesTemplateIdRequirementsGetResponse, ()> {
        use TemplatesTemplateIdRequirementsGetResponse::*;
        Ok(
            match super::windows::requirements(self, claims, &path_params.template_id).await {
                Ok(requirements) => {
                    Status200_SuccessfullyReturnedTemplateRuntimeRequirements(requirements)
                }
                Err(e @ ApiError::BadRequest(_)) => Status400_BadRequest(e.into_model()),
                Err(e @ ApiError::NotFound(_)) => Status404_NotFound(e.into_model()),
                Err(e @ ApiError::Conflict(_)) => Status409_Conflict(e.into_model()),
                Err(e @ ApiError::ServiceUnavailable(_)) => {
                    Status503_ServiceUnavailable(e.into_model())
                }
                Err(e) => Status500_ServerError(e.into_server_error_model()),
            },
        )
    }

    async fn templates_template_id_builds_build_id_builder_put(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path: &models::TemplatesTemplateIdBuildsBuildIdBuilderPutPathParams,
        body: &models::TemplateBuilderRequest,
    ) -> Result<TemplatesTemplateIdBuildsBuildIdBuilderPutResponse, ()> {
        use TemplatesTemplateIdBuildsBuildIdBuilderPutResponse::*;
        Ok(
            match self
                .start_buildkit_build(claims.scope(), &path.template_id, &path.build_id, body)
                .await
            {
                Ok(image) => Status202_BuilderPreparationAccepted {
                    x_agentenv_build_id: Some(path.build_id.clone()),
                    body: models::TemplateBuilder::new(image),
                },
                Err(err) => match err {
                    ApiError::BadRequest(_) => Status400_BadRequest(err.into_model()),
                    ApiError::NotFound(_) => Status404_NotFound(err.into_model()),
                    ApiError::Conflict(_) => Status409_Conflict(err.into_model()),
                    ApiError::TooManyRequests(_) => {
                        Status429_ConcurrentBuildLimitReached(err.into_model())
                    }
                    other => Status500_ServerError(other.into_server_error_model()),
                },
            },
        )
    }

    async fn templates_template_id_builds_build_id_builder_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path: &models::TemplatesTemplateIdBuildsBuildIdBuilderDeletePathParams,
    ) -> Result<TemplatesTemplateIdBuildsBuildIdBuilderDeleteResponse, ()> {
        use TemplatesTemplateIdBuildsBuildIdBuilderDeleteResponse::*;
        Ok(
            match self
                .cancel_buildkit_build(claims.scope(), &path.template_id, &path.build_id)
                .await
            {
                Ok(()) => Status204_BuilderReleased,
                Err(err) => match err {
                    ApiError::NotFound(_) => Status404_NotFound(err.into_model()),
                    ApiError::Conflict(_) => Status409_Conflict(err.into_model()),
                    other => Status500_ServerError(other.into_server_error_model()),
                },
            },
        )
    }

    async fn templates_aliases_alias_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesAliasesAliasGetPathParams,
    ) -> Result<TemplatesAliasesAliasGetResponse, ()> {
        let not_found = || {
            TemplatesAliasesAliasGetResponse::Status404_NotFound(
                ApiError::not_found(format!("template alias not found: {}", path_params.alias))
                    .into_model(),
            )
        };
        // Names are returned as `team-slug/alias`; only the caller's own
        // namespace resolves here.
        let alias = match path_params.alias.split_once('/') {
            Some((namespace, alias)) if claims.team.slug.as_ref() == namespace => alias,
            Some(_) => return Ok(not_found()),
            None => path_params.alias.as_str(),
        };
        if let Err(err) = SnapshotAlias::parse(alias) {
            return Ok(TemplatesAliasesAliasGetResponse::Status400_BadRequest(
                ApiError::bad_request(err.to_string()).into_model(),
            ));
        }

        match self
            .snapshot_manager
            .resolve_committed_alias(claims.scope(), alias)
            .await
        {
            Ok(Some(entry)) => Ok(
                TemplatesAliasesAliasGetResponse::Status200_SuccessfullyQueriedTemplateByAlias(
                    models::TemplateAliasResponse::new(entry.id.to_string(), entry.public),
                ),
            ),
            Ok(None) => Ok(not_found()),
            Err(err) => Ok(TemplatesAliasesAliasGetResponse::Status500_ServerError(
                ApiError::from_snapshot_manager(&err).into_server_error_model(),
            )),
        }
    }

    async fn templates_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        _query_params: &models::TemplatesGetQueryParams,
    ) -> Result<TemplatesGetResponse, ()> {
        match self.list_templates(claims, None, None).await {
            Ok(page) => {
                Ok(TemplatesGetResponse::Status200_SuccessfullyReturnedAllTemplates(page.items))
            }
            Err(err) => Ok(TemplatesGetResponse::Status500_ServerError(
                err.into_server_error_model(),
            )),
        }
    }

    async fn v2_templates_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        query_params: &models::V2TemplatesGetQueryParams,
    ) -> Result<V2TemplatesGetResponse, ()> {
        let cursor = match parse_descending_snapshot_cursor(query_params.next_token.as_deref()) {
            Ok(cursor) => cursor,
            Err(error) => {
                return Ok(V2TemplatesGetResponse::Status400_BadRequest(
                    error.into_model(),
                ));
            }
        };

        let limit = query_params.limit;
        match self.list_templates(claims, cursor, limit).await {
            Ok(page) => Ok(
                V2TemplatesGetResponse::Status200_SuccessfullyReturnedAllTemplates {
                    body: page.items,
                    x_next_token: page.next_token,
                },
            ),
            Err(err) => Ok(V2TemplatesGetResponse::Status500_ServerError(
                err.into_server_error_model(),
            )),
        }
    }

    async fn templates_template_id_builds_build_id_status_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdBuildsBuildIdStatusGetPathParams,
        query_params: &models::TemplatesTemplateIdBuildsBuildIdStatusGetQueryParams,
    ) -> Result<TemplatesTemplateIdBuildsBuildIdStatusGetResponse, ()> {
        use TemplatesTemplateIdBuildsBuildIdStatusGetResponse as Response;
        let lookup = match self
            .build_lookup(
                claims.scope(),
                &path_params.template_id,
                &path_params.build_id,
            )
            .await
        {
            Ok(lookup) => lookup,
            Err(error) => {
                return Ok(match error {
                    ApiError::BadRequest(_) => Response::Status400_BadRequest(error.into_model()),
                    ApiError::NotFound(_) => Response::Status404_NotFound(error.into_model()),
                    other => Response::Status500_ServerError(other.into_server_error_model()),
                });
            }
        };

        let (id, mut status, mut image_digest, error_reason) = match lookup {
            BuildLookup::Job(job) => (
                job.build_id,
                job.status,
                (job.status == BuildStatus::Ready)
                    .then_some(job.result_image_digest)
                    .flatten(),
                job.error_reason,
            ),
            BuildLookup::ReadyTemplate(id) => (id, BuildStatus::Ready, None, None),
        };
        self.builds
            .project_status(&id, &mut status, &mut image_digest);

        let id_str = id.to_string();
        let mut info = models::TemplateBuildInfo::new(
            Vec::new(),
            Vec::new(),
            id_str.clone(),
            id_str,
            build_status_response(status),
        );
        if let Some(reason) = error_reason {
            info.reason = Some(models::BuildStatusReason {
                message: reason.message,
                step: reason.step,
                log_entries: None,
            });
        }
        info.image_digest = image_digest;

        let reason_step = info.reason.as_ref().and_then(|r| r.step.clone());
        let (log_entries, reason_logs) = match self
            .query_build_logs(
                &id,
                query_params.logs_offset.unwrap_or(0) as usize,
                None,
                query_params.limit.unwrap_or(100) as usize,
                false,
                query_params.level.map(Into::into),
                None,
                reason_step.as_deref(),
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                return Ok(error.client_or_server_response(
                    Response::Status400_BadRequest,
                    Response::Status500_ServerError,
                ));
            }
        };
        info.log_entries = log_entries.into_iter().map(Into::into).collect();
        if let (Some(reason), Some(reason_logs)) = (&mut info.reason, reason_logs) {
            reason.log_entries = Some(reason_logs.into_iter().map(Into::into).collect());
        }
        Ok(Response::Status200_SuccessfullyReturnedTheTemplate(info))
    }

    async fn templates_template_id_builds_build_id_logs_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdBuildsBuildIdLogsGetPathParams,
        query_params: &models::TemplatesTemplateIdBuildsBuildIdLogsGetQueryParams,
    ) -> Result<TemplatesTemplateIdBuildsBuildIdLogsGetResponse, ()> {
        use TemplatesTemplateIdBuildsBuildIdLogsGetResponse as Response;
        let result: Result<Vec<models::BuildLogEntry>, ApiError> = async {
            let record = self
                .build_lookup(
                    claims.scope(),
                    &path_params.template_id,
                    &path_params.build_id,
                )
                .await?;
            let cursor = query_params
                .cursor
                .map(i64::try_from)
                .transpose()
                .map_err(|_| ApiError::bad_request("cursor exceeds int64 range"))?;
            let (entries, _) = self
                .query_build_logs(
                    record.id(),
                    0,
                    cursor,
                    query_params.limit.unwrap_or(100) as usize,
                    query_params.direction == Some(models::LogsDirection::LogsDirectionBackward),
                    query_params.level.map(Into::into),
                    query_params.source,
                    None,
                )
                .await?;
            Ok(entries.into_iter().map(Into::into).collect())
        }
        .await;
        Ok(match result {
            Ok(logs) => Response::Status200_SuccessfullyReturnedTheTemplateBuildLogs(
                models::TemplateBuildLogsResponse::new(logs),
            ),
            Err(error) => match error {
                ApiError::BadRequest(_) => Response::Status400_BadRequest(error.into_model()),
                ApiError::NotFound(_) => Response::Status404_NotFound(error.into_model()),
                other => Response::Status500_ServerError(other.into_server_error_model()),
            },
        })
    }

    async fn templates_template_id_delete(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdDeletePathParams,
        _query_params: &models::TemplatesTemplateIdDeleteQueryParams,
    ) -> Result<TemplatesTemplateIdDeleteResponse, ()> {
        use TemplatesTemplateIdDeleteResponse as Response;
        let reference = &path_params.template_id;
        // An admin request may delete an internal template such as the
        // BuildKit builder; the next build prepares a new one. The caller's
        // own template goes first, in the order a lookup resolves them.
        let mut deleted = self.delete_template_ref(claims.scope(), reference).await;
        if claims.admin && matches!(deleted, Ok(false)) {
            deleted = self.delete_internal_template(reference).await;
        }
        Ok(match deleted {
            Ok(_) => Response::Status204_TheTemplateWasDeletedSuccessfully,
            Err(error) => match error {
                ApiError::Conflict(_) => Response::Status409_Conflict(error.into_model()),
                ApiError::ServiceUnavailable(_) => {
                    Response::Status503_ServiceUnavailable(error.into_model())
                }
                other => Response::Status500_ServerError(other.into_server_error_model()),
            },
        })
    }

    async fn templates_template_id_patch(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdPatchPathParams,
        body: &models::TemplateUpdateRequest,
    ) -> Result<TemplatesTemplateIdPatchResponse, ()> {
        use TemplatesTemplateIdPatchResponse as Response;
        let not_found = || {
            Response::Status404_NotFound(
                ApiError::not_found(format!("template '{}' not found", path_params.template_id))
                    .into_model(),
            )
        };
        // Only the owning team may change a template, public or not.
        let entry = match self
            .snapshot_manager
            .get_metadata(claims.scope(), &path_params.template_id)
            .await
        {
            Ok(Some(entry))
                if entry.source_kind == SnapshotSourceKind::Template
                    && entry.team.id == claims.team.id =>
            {
                entry
            }
            Ok(_) => return Ok(not_found()),
            Err(err) => {
                return Ok(Response::Status500_ServerError(
                    ApiError::from_snapshot_manager(&err).into_server_error_model(),
                ))
            }
        };
        let entry = match body.public {
            None => entry,
            Some(public) => match self
                .meta()
                .set_snapshot_public(claims.team.id, entry.id.clone(), public)
                .await
            {
                Ok(Some(entry)) => entry,
                Ok(None) => return Ok(not_found()),
                Err(error @ agentenv_metadata::MetaError::AliasConflict { .. }) => {
                    return Ok(Response::Status409_Conflict(
                        ApiError::conflict(format!("public template name is taken: {error}"))
                            .into_model(),
                    ))
                }
                Err(error) => {
                    return Ok(Response::Status500_ServerError(
                        ApiError::from(error).into_server_error_model(),
                    ))
                }
            },
        };
        let names = template_names(&entry.team.slug, entry.alias.as_ref(), &entry.id);
        Ok(Response::Status200_TheTemplateWasUpdatedSuccessfully(
            models::TemplateUpdateResponse::new(names),
        ))
    }

    async fn templates_template_id_get(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::TemplatesTemplateIdGetPathParams,
        query_params: &models::TemplatesTemplateIdGetQueryParams,
    ) -> Result<TemplatesTemplateIdGetResponse, ()> {
        let record = match self
            .template_metadata(claims, &path_params.template_id)
            .await
        {
            Ok(Some(entry))
                if entry.source_kind == SnapshotSourceKind::Template
                    && entry.placement == Some(crate::snapshot::SnapshotPlacement::Distributed) =>
            {
                let owner = TemplateOwner::of(&entry);
                self.snapshot_manager
                    .assemble_entries(vec![entry])
                    .await
                    .map(|mut records| records.pop().map(|record| (record, owner)))
            }
            Ok(Some(_)) | Ok(None) => Ok(None),
            Err(err) => Err(err),
        };
        let record = match record {
            Ok(record) => record,
            Err(err) => {
                return Ok(TemplatesTemplateIdGetResponse::Status500_ServerError(
                    ApiError::from_snapshot_manager(&err).into_server_error_model(),
                ));
            }
        };

        let body = if let Some((record, owner)) = record {
            let mut builds = if query_params.next_token.is_some() {
                Vec::new()
            } else {
                vec![template_build_from_record(&record)]
            };
            if let Some(limit) = query_params.limit {
                builds.truncate(limit as usize);
            }
            models::TemplateWithBuilds::new(
                record.id.to_string(),
                owner.public,
                build_record_names(&record, &owner),
                datetime_from_unix_ms(record.created_at_unix_ms),
                datetime_from_unix_ms(record.updated_at_unix_ms),
                Nullable::Null,
                0,
                builds,
            )
        } else {
            let mut found_job = None;
            if let Ok(id) = SnapshotId::parse(&path_params.template_id) {
                match self
                    .meta()
                    .get_build_job(claims.scope(), id)
                    .await
                    .map_err(ApiError::from)
                {
                    Ok(Some(job)) if matches!(job.target, BuildTarget::Template { .. }) => {
                        found_job = Some(job);
                    }
                    Ok(_) => {}
                    Err(err) => {
                        return Ok(TemplatesTemplateIdGetResponse::Status500_ServerError(
                            err.into_server_error_model(),
                        ));
                    }
                }
            }
            let Some(job) = found_job else {
                return Ok(TemplatesTemplateIdGetResponse::Status404_NotFound(
                    ApiError::not_found(format!("template {} not found", path_params.template_id))
                        .into_model(),
                ));
            };
            let mut builds = if query_params.next_token.is_some() {
                Vec::new()
            } else {
                vec![template_build_from_job(&job)]
            };
            if let Some(limit) = query_params.limit {
                builds.truncate(limit as usize);
            }
            let alias = match &job.target {
                BuildTarget::Template { alias, .. } => alias.as_ref(),
                BuildTarget::Image { .. } => None,
            };
            models::TemplateWithBuilds::new(
                job.build_id.to_string(),
                false,
                template_names(&claims.team.slug, alias, &job.build_id),
                datetime_from_unix_ms(job.created_at_unix_ms),
                datetime_from_unix_ms(job.updated_at_unix_ms),
                Nullable::Null,
                0,
                builds,
            )
        };

        Ok(
            TemplatesTemplateIdGetResponse::Status200_SuccessfullyReturnedTheTemplateWithItsBuilds {
                body,
                x_next_token: None,
            },
        )
    }

    async fn v3_templates_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        body: &models::TemplateBuildRequestV3,
    ) -> Result<V3TemplatesPostResponse, ()> {
        let job = match self.create_build_job(claims.team.id, body).await {
            Ok(job) => job,
            Err(err) => {
                return Ok(err.client_or_server_response(
                    V3TemplatesPostResponse::Status400_BadRequest,
                    V3TemplatesPostResponse::Status500_ServerError,
                ));
            }
        };

        let id = job.build_id.to_string();
        let response = match job.target {
            BuildTarget::Image { name, tags } => models::TemplateRequestResponseV3::new(
                id.clone(),
                id,
                true,
                vec![name],
                tags,
                Vec::new(),
            ),
            BuildTarget::Template { alias, .. } => {
                let names = template_names(&claims.team.slug, alias.as_ref(), &job.build_id);
                let name = alias.map(|a| a.to_string()).unwrap_or_else(|| id.clone());
                models::TemplateRequestResponseV3::new(
                    id.clone(),
                    id,
                    false,
                    names,
                    Vec::new(),
                    vec![name],
                )
            }
        };

        Ok(V3TemplatesPostResponse::Status202_TheBuildWasRequestedSuccessfully(response))
    }

    async fn v2_templates_template_id_builds_build_id_post(
        &self,
        _method: &Method,
        _host: &Host,
        _cookies: &CookieJar,
        claims: &Self::Claims,
        path_params: &models::V2TemplatesTemplateIdBuildsBuildIdPostPathParams,
        body: &models::TemplateBuildStartV2,
    ) -> Result<V2TemplatesTemplateIdBuildsBuildIdPostResponse, ()> {
        let base_source = match template_build_start_base_source(body) {
            Ok(source) => source,
            Err(err) => return Ok(v2_start_build_error(err)),
        };
        let registry_auth = match template_registry_auth(body) {
            Ok(auth) => auth,
            Err(err) => return Ok(v2_start_build_error(err)),
        };
        let spec = match template_build_spec_from_start_request(body) {
            Ok(spec) => spec,
            Err(err) => return Ok(v2_start_build_error(err)),
        };

        if let Err(err) = self
            .start_steps_build(
                claims.scope(),
                &path_params.template_id,
                &path_params.build_id,
                base_source,
                registry_auth,
                spec,
            )
            .await
        {
            return Ok(v2_start_build_error(err));
        }

        Ok(V2TemplatesTemplateIdBuildsBuildIdPostResponse::Status202_TheBuildHasStarted)
    }
}

#[cfg(test)]
#[path = "template_tests.rs"]
pub(crate) mod tests;
