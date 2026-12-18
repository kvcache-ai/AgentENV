use agentenv_domain::TeamSlug;
use agentenv_http_server::models;

use super::error::ApiError;
use crate::snapshot::SnapshotAlias;
use crate::template::TemplateBuildSpec;

/// Base source for a declarative steps template build (`POST /v2/templates/{id}/builds/{id}`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TemplateBuildBaseSource {
    DefaultImage,
    Image(String),
    Template(String),
}

pub(super) fn template_build_spec_from_start_request(
    body: &models::TemplateBuildStartV2,
) -> Result<TemplateBuildSpec, ApiError> {
    let mut spec = TemplateBuildSpec::new();
    if let Some(start_cmd) = body.start_cmd.as_ref() {
        spec = spec.start_cmd(start_cmd.clone());
    }
    if let Some(ready_cmd) = body.ready_cmd.as_ref() {
        spec = spec.ready_cmd(ready_cmd.clone());
    }

    for (index, step) in body.steps.as_deref().unwrap_or_default().iter().enumerate() {
        spec = spec.with_source_step(index + 1, |s| apply_e2b_template_step(s, step))?;
    }

    Ok(spec)
}

pub(super) fn template_registry_auth(
    body: &models::TemplateBuildStartV2,
) -> Result<Option<crate::image::oci_image::RegistryAuth>, ApiError> {
    use crate::image::oci_image::RegistryAuth;
    let Some(registry) = body.from_image_registry.as_ref() else {
        return Ok(None);
    };
    if body
        .from_image
        .as_deref()
        .is_none_or(|image| image.trim().is_empty())
        || body
            .from_template
            .as_deref()
            .is_some_and(|template| !template.trim().is_empty())
    {
        return Err(ApiError::bad_request(
            "fromImageRegistry requires fromImage and cannot be used with fromTemplate",
        ));
    }
    let auth = match registry {
        models::FromImageRegistry::GeneralRegistry(value) => RegistryAuth::General {
            username: value.username.clone(),
            password: value.password.clone(),
        },
        models::FromImageRegistry::GcpRegistry(value) => RegistryAuth::Gcp {
            service_account_json: value.service_account_json.clone(),
        },
        models::FromImageRegistry::AwsRegistry(value) => RegistryAuth::Aws {
            access_key_id: value.aws_access_key_id.clone(),
            secret_access_key: value.aws_secret_access_key.clone(),
            region: value.aws_region.clone(),
        },
    };
    auth.validate()
        .map_err(|error| ApiError::bad_request(error.to_string()))?;
    Ok(Some(auth))
}

pub(super) fn template_build_start_base_source(
    body: &models::TemplateBuildStartV2,
) -> Result<TemplateBuildBaseSource, ApiError> {
    let from_image = body
        .from_image
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let from_template = body
        .from_template
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());

    match (from_image, from_template) {
        (Some(_), Some(_)) => Err(ApiError::bad_request(
            "cannot specify both fromImage and fromTemplate",
        )),
        (Some(image), None) => Ok(TemplateBuildBaseSource::Image(image.to_string())),
        (None, Some(template)) => {
            let (namespace, alias) = match template.split_once('/') {
                Some((namespace, alias)) => (Some(namespace), alias),
                None => (None, template),
            };
            if let Some(namespace) = namespace {
                TeamSlug::parse(namespace).map_err(|err| ApiError::bad_request(err.to_string()))?;
            }
            SnapshotAlias::parse(alias).map_err(|err| ApiError::bad_request(err.to_string()))?;
            Ok(TemplateBuildBaseSource::Template(template.to_string()))
        }
        (None, None) => Ok(TemplateBuildBaseSource::DefaultImage),
    }
}

fn apply_e2b_template_step(
    mut spec: TemplateBuildSpec,
    step: &models::TemplateStep,
) -> Result<TemplateBuildSpec, ApiError> {
    if step
        .files_hash
        .as_ref()
        .is_some_and(|hash| !hash.trim().is_empty())
    {
        return Err(ApiError::bad_request(
            "template build filesHash/COPY support is not implemented yet",
        ));
    }

    let args = step.args.as_deref().unwrap_or_default();
    match step.r_type.to_ascii_uppercase().as_str() {
        "RUN" => {
            let Some(cmd) = args.first().filter(|cmd| !cmd.trim().is_empty()) else {
                return Err(ApiError::bad_request(
                    "RUN template step requires a command argument",
                ));
            };
            spec = spec.run(cmd.clone());
        }
        "ENV" | "ARG" => {
            if args.is_empty() || !args.len().is_multiple_of(2) {
                return Err(ApiError::bad_request(format!(
                    "{} template step requires key/value arguments",
                    step.r_type
                )));
            }
            for pair in args.chunks(2) {
                let key = pair[0].trim();
                if key.is_empty() {
                    return Err(ApiError::bad_request(format!(
                        "{} template step requires a non-empty key",
                        step.r_type
                    )));
                }
                spec = spec.env(key.to_string(), pair[1].clone());
            }
        }
        "WORKDIR" => {
            let Some(path) = args.first().filter(|path| !path.trim().is_empty()) else {
                return Err(ApiError::bad_request(
                    "WORKDIR template step requires a path argument",
                ));
            };
            spec = spec.workdir(path.clone());
        }
        "USER" => {
            let Some(value) = args.first().filter(|v| !v.trim().is_empty()) else {
                return Err(ApiError::bad_request("USER step requires a value"));
            };
            spec = spec.user(value.clone());
        }
        "EXPOSE" => {
            let Some(port) = args.first().filter(|p| !p.trim().is_empty()) else {
                return Err(ApiError::bad_request(
                    "EXPOSE step requires a port argument",
                ));
            };
            spec = spec.exposed_port(port.clone());
        }
        "VOLUME" => {
            let Some(path) = args.first().filter(|p| !p.trim().is_empty()) else {
                return Err(ApiError::bad_request(
                    "VOLUME step requires a path argument",
                ));
            };
            spec = spec.volume(path.clone());
        }
        "LABEL" => {
            if args.len() < 2 || !args.len().is_multiple_of(2) {
                return Err(ApiError::bad_request(
                    "LABEL step requires key/value arguments",
                ));
            }
            for pair in args.chunks(2) {
                let key = pair[0].trim();
                if key.is_empty() {
                    return Err(ApiError::bad_request("LABEL step requires a non-empty key"));
                }
                spec = spec.label(key.to_string(), pair[1].clone());
            }
        }
        "COPY" | "ADD" => {
            return Err(ApiError::bad_request(format!(
                "{} template steps are not supported yet",
                step.r_type
            )));
        }
        other => {
            return Err(ApiError::bad_request(format!(
                "template step type {other} is not supported"
            )));
        }
    }

    Ok(spec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_steps_base_sources_and_registry_auth() {
        let mut body = models::TemplateBuildStartV2::new();
        assert_eq!(
            template_build_start_base_source(&body).unwrap(),
            TemplateBuildBaseSource::DefaultImage
        );
        body.from_template = Some("base-tpl".into());
        assert_eq!(
            template_build_start_base_source(&body).unwrap(),
            TemplateBuildBaseSource::Template("base-tpl".into())
        );
        body.from_template = Some("acme/base-tpl".into());
        assert_eq!(
            template_build_start_base_source(&body).unwrap(),
            TemplateBuildBaseSource::Template("acme/base-tpl".into())
        );
        for invalid in [
            "Acme/base-tpl",
            "acme/base tpl",
            "acme/team/base-tpl",
            "/base-tpl",
        ] {
            body.from_template = Some(invalid.into());
            assert_eq!(
                template_build_start_base_source(&body)
                    .unwrap_err()
                    .status_code(),
                400,
                "{invalid}"
            );
        }
        body.from_template = Some("base-tpl".into());
        body.from_image = Some("ubuntu:24.04".into());
        assert_eq!(
            template_build_start_base_source(&body)
                .unwrap_err()
                .status_code(),
            400
        );

        let mut step_body = models::TemplateBuildStartV2::new();
        step_body.steps = Some(vec![
            models::TemplateStep {
                r_type: "ENV".into(),
                args: Some(vec!["A".into(), "1".into(), "B".into(), "2".into()]),
                files_hash: None,
                force: None,
            },
            models::TemplateStep {
                r_type: "RUN".into(),
                args: Some(vec!["false".into()]),
                files_hash: None,
                force: None,
            },
        ]);
        template_build_spec_from_start_request(&step_body).unwrap();
        let mut bad_step = models::TemplateBuildStartV2::new();
        bad_step.steps = Some(vec![models::TemplateStep {
            r_type: "ENV".into(),
            args: Some(vec!["ONLY_KEY".into()]),
            files_hash: None,
            force: None,
        }]);
        assert_eq!(
            template_build_spec_from_start_request(&bad_step)
                .err()
                .unwrap()
                .status_code(),
            400
        );

        for registry in [
            serde_json::json!({"type":"registry", "username":"reader", "password":"secret"}),
            serde_json::json!({"type":"aws", "awsAccessKeyId":"key", "awsSecretAccessKey":"secret", "awsRegion":"us-east-1"}),
            serde_json::json!({"type":"gcp", "serviceAccountJson":"{\"type\":\"service_account\"}"}),
        ] {
            let req = serde_json::json!({"fromImage":"registry.example/team/base:v1", "fromImageRegistry":registry});
            let parsed: models::TemplateBuildStartV2 = serde_json::from_value(req.clone()).unwrap();
            assert!(template_registry_auth(&parsed).unwrap().is_some());
            assert_eq!(serde_json::to_value(parsed).unwrap(), req);
        }

        for bad in [
            serde_json::json!({"fromImageRegistry":{"type":"registry","username":"r","password":"s"}}),
            serde_json::json!({"fromTemplate":"base","fromImageRegistry":{"type":"registry","username":"r","password":"s"}}),
            serde_json::json!({"fromImage":"registry.example/base","fromImageRegistry":{"type":"registry","username":"r","password":""}}),
            serde_json::json!({"fromImage":"registry.example/base","fromImageRegistry":{"type":"aws","awsAccessKeyId":"k","awsSecretAccessKey":"secret","awsRegion":"bad/region"}}),
            serde_json::json!({"fromImage":"registry.example/base","fromImageRegistry":{"type":"gcp","serviceAccountJson":"not-json-secret"}}),
        ] {
            let parsed: models::TemplateBuildStartV2 = serde_json::from_value(bad).unwrap();
            let err = template_registry_auth(&parsed).err().unwrap();
            assert_eq!(err.status_code(), 400);
            assert!(!err.message().contains("secret"));
        }
    }
}
