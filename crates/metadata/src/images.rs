//! Published OverlayBD image descriptions and mutable `name:tag` pointers.

use agentenv_domain::{
    is_sha256_digest, ImageTag, ImageTagRecord, PublishedImage, ResourceKind, TeamId,
};

use crate::db::{is_foreign_key_violation, MetaSqlExt, Sql};
use crate::layers::{attach_layers, collect_disk_relations};
use crate::{MetaError, MetaResult, MetaServer};

fn require_digest(digest: &str) -> MetaResult<()> {
    if !is_sha256_digest(digest) {
        return Err(MetaError::invalid(format!(
            "invalid image digest '{digest}'"
        )));
    }
    Ok(())
}

impl MetaServer {
    pub async fn put_image(
        &self,
        owner: TeamId,
        image: &PublishedImage,
        restored_layers: &[String],
    ) -> MetaResult<String> {
        let (digest, bytes) = image
            .encode()
            .map_err(|e| MetaError::invalid(e.to_string()))?;
        let payload = String::from_utf8(bytes)
            .map_err(|e| MetaError::backend("encode published image utf8", e))?;
        let relations = collect_disk_relations(&image.layers)?;
        loop {
            let mut tx = self.database.begin("begin image publication").await?;
            tx.execute(
                Sql::new(
                    "INSERT INTO images (digest, payload_json) VALUES ($1, $2)
                     ON CONFLICT (digest) DO NOTHING",
                )
                .bind(&digest)
                .bind(&payload),
            )
            .await
            .meta_err("register published image")?;
            tx.execute(
                Sql::new(
                    "INSERT INTO team_images (team_id, image_digest) VALUES ($1, $2)
                     ON CONFLICT (team_id, image_digest) DO NOTHING",
                )
                .bind(owner)
                .bind(&digest),
            )
            .await
            .meta_err("record published image owner")?;
            if !attach_layers(
                &mut tx,
                ResourceKind::Image,
                &digest,
                &relations,
                restored_layers,
            )
            .await?
            {
                tx.rollback("restart image layer checks").await?;
                continue;
            }
            tx.commit("commit image publication").await?;
            return Ok(digest);
        }
    }

    pub async fn get_image(&self, digest: &str) -> MetaResult<Option<PublishedImage>> {
        require_digest(digest)?;
        let Some(row) = self
            .database
            .fetch_optional(
                Sql::new("SELECT payload_json FROM images WHERE digest = $1").bind(digest),
            )
            .await
            .meta_err("get published image")?
        else {
            return Ok(None);
        };
        PublishedImage::decode(digest, row.get::<String>(0)?.as_bytes())
            .map(Some)
            .map_err(|e| MetaError::backend("verify published image", e))
    }

    /// Whether `team` published `digest`. Image content is shared across
    /// teams, but a team reaches it only by publishing it. The record stays
    /// when the team's tags move to other images.
    pub async fn image_visible(&self, team: TeamId, digest: &str) -> MetaResult<bool> {
        require_digest(digest)?;
        Ok(self
            .database
            .fetch_optional(
                Sql::new("SELECT 1 FROM team_images WHERE team_id = $1 AND image_digest = $2")
                    .bind(team)
                    .bind(digest),
            )
            .await
            .meta_err("check image visibility")?
            .is_some())
    }

    /// Resolves `tag` among the tags `team` owns.
    pub async fn get_image_tag(
        &self,
        team: TeamId,
        tag: &ImageTag,
    ) -> MetaResult<Option<(ImageTagRecord, PublishedImage)>> {
        let Some(row) = self
            .database
            .fetch_optional(
                Sql::new(
                    "SELECT t.image_digest, t.source_manifest_digest, i.payload_json
                     FROM image_tags t
                     INNER JOIN images i ON i.digest = t.image_digest
                     WHERE t.team_id = $1 AND t.name = $2 AND t.tag = $3",
                )
                .bind(team)
                .bind(tag.name().as_ref())
                .bind(tag.tag()),
            )
            .await
            .meta_err("get image tag")?
        else {
            return Ok(None);
        };
        let digest: String = row.get(0)?;
        let image = PublishedImage::decode(&digest, row.get::<String>(2)?.as_bytes())
            .map_err(|e| MetaError::backend("verify published image", e))?;
        Ok(Some((
            ImageTagRecord {
                image_digest: digest,
                source_manifest_digest: row.get(1)?,
            },
            image,
        )))
    }

    /// Points `owner`'s `tag` at `digest`. Tags of different teams never collide.
    pub async fn put_image_tag(
        &self,
        owner: TeamId,
        tag: &ImageTag,
        digest: &str,
        source_manifest_digest: Option<&str>,
    ) -> MetaResult<()> {
        require_digest(digest)?;
        if source_manifest_digest.is_some_and(str::is_empty) {
            return Err(MetaError::invalid("source manifest digest cannot be empty"));
        }
        self.database
            .execute(
                Sql::new(
                    "INSERT INTO image_tags (team_id, name, tag, image_digest, source_manifest_digest)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (team_id, name, tag) DO UPDATE
                     SET image_digest = EXCLUDED.image_digest,
                         source_manifest_digest = EXCLUDED.source_manifest_digest",
                )
                .bind(owner)
                .bind(tag.name().as_ref())
                .bind(tag.tag())
                .bind(digest)
                .bind(source_manifest_digest),
            )
            .await
            .map_err(|e| {
                if is_foreign_key_violation(&e) {
                    MetaError::unavailable(format!("published image '{digest}' does not exist"))
                } else {
                    MetaError::backend("upsert image tag", e)
                }
            })?;
        Ok(())
    }
}
