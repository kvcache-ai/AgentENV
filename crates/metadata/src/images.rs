//! Published OverlayBD images and the `name:tag` each of their rows may carry.

use agentenv_domain::{
    is_sha256_digest, ImageTag, ImageTagRecord, PublishedImage, ResourceKind, TeamId,
};
use uuid::Uuid;

use crate::db::{is_unique_violation, DbTx, MetaSqlExt, Sql};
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

/// A row of `images` locked for a tag write.
struct ImageRow {
    id: Uuid,
    digest: String,
    name: Option<String>,
    tag: Option<String>,
}

/// How one attempt to write a tag ended.
enum TagWrite {
    Done,
    MissingImage,
    /// A concurrent writer changed the tag or its images first.
    Raced,
}

/// Runs a write that a concurrent tag write or publication can beat to a
/// unique index. `false` means it lost and the transaction must restart.
async fn execute_unless_raced(tx: &mut DbTx<'_>, sql: Sql, context: &str) -> MetaResult<bool> {
    match tx.execute(sql).await {
        Ok(_) => Ok(true),
        Err(error) if is_unique_violation(&error) => Ok(false),
        Err(error) => Err(MetaError::backend(context, error)),
    }
}

/// Puts `tag` on a row of `owner`'s image `digest` and takes it off the row
/// that has it now.
async fn write_image_tag(
    tx: &mut DbTx<'_>,
    owner: TeamId,
    tag: &ImageTag,
    digest: &str,
    source_manifest_digest: Option<&str>,
) -> MetaResult<TagWrite> {
    let name: &str = tag.name().as_ref();
    let tag = tag.tag();
    // Lock the rows of the target image and of the image that has the tag
    // now, in the same order for every writer.
    let locked = tx
        .fetch_all(
            Sql::new(
                "SELECT image_id, digest, name, tag FROM images
                 WHERE team_id = $1 AND (digest = $2 OR digest = (
                     SELECT digest FROM images
                     WHERE team_id = $1 AND name = $3 AND tag = $4))
                 ORDER BY image_id",
            )
            .for_update()
            .bind(owner)
            .bind(digest)
            .bind(name)
            .bind(tag),
        )
        .await
        .meta_err("lock images for tag")?;
    let mut images = Vec::with_capacity(locked.len());
    for row in locked {
        images.push(ImageRow {
            id: row.uuid(0)?,
            digest: row.get(1)?,
            name: row.get(2)?,
            tag: row.get(3)?,
        });
    }
    let Some(target) = images.iter().find(|image| image.digest == digest) else {
        return Ok(TagWrite::MissingImage);
    };
    let holder = images
        .iter()
        .find(|image| image.name.as_deref() == Some(name) && image.tag.as_deref() == Some(tag));
    if let Some(holder) = holder {
        if holder.digest == digest {
            tx.execute(
                Sql::new("UPDATE images SET source_manifest_digest = $1 WHERE image_id = $2")
                    .bind(source_manifest_digest)
                    .bind(holder.id),
            )
            .await
            .meta_err("update image tag source")?;
            return Ok(TagWrite::Done);
        }
        // The image the tag leaves stays resolvable by digest: its last row
        // stays without the tag, and any other row goes.
        let rows = images
            .iter()
            .filter(|image| image.digest == holder.digest)
            .count();
        let release = if rows > 1 {
            "DELETE FROM images WHERE image_id = $1"
        } else {
            "UPDATE images SET name = NULL, tag = NULL, source_manifest_digest = NULL
             WHERE image_id = $1"
        };
        let release = Sql::new(release).bind(holder.id);
        if !execute_unless_raced(tx, release, "release image tag").await? {
            return Ok(TagWrite::Raced);
        }
    }
    let untagged = images
        .iter()
        .find(|image| image.digest == digest && image.name.is_none());
    let place = if let Some(untagged) = untagged {
        Sql::new(
            "UPDATE images SET name = $1, tag = $2, source_manifest_digest = $3
             WHERE image_id = $4",
        )
        .bind(name)
        .bind(tag)
        .bind(source_manifest_digest)
        .bind(untagged.id)
    } else {
        // Every row of the image has another tag, so this tag gets a new row.
        let read = Sql::new("SELECT payload_json FROM images WHERE image_id = $1");
        let payload: String = tx
            .fetch_one(read.bind(target.id))
            .await
            .meta_err("read published image")?
            .get(0)?;
        Sql::new(
            "INSERT INTO images
                 (image_id, team_id, digest, payload_json, name, tag, source_manifest_digest)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(Uuid::now_v7())
        .bind(owner)
        .bind(digest)
        .bind(payload)
        .bind(name)
        .bind(tag)
        .bind(source_manifest_digest)
    };
    if !execute_unless_raced(tx, place, "place image tag").await? {
        return Ok(TagWrite::Raced);
    }
    Ok(TagWrite::Done)
}

impl MetaServer {
    /// Publishes `image` for `owner`. Teams that publish the same content each
    /// own their rows and share its layers.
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
            // An image the team already has, tagged or not, gets no second row.
            let published = tx
                .fetch_optional(
                    Sql::new("SELECT 1 FROM images WHERE team_id = $1 AND digest = $2 LIMIT 1")
                        .bind(owner)
                        .bind(&digest),
                )
                .await
                .meta_err("find published image")?
                .is_some();
            if !published {
                tx.execute(
                    Sql::new(
                        "INSERT INTO images (image_id, team_id, digest, payload_json)
                         VALUES ($1, $2, $3, $4)
                         ON CONFLICT (team_id, digest) WHERE name IS NULL DO NOTHING",
                    )
                    .bind(Uuid::now_v7())
                    .bind(owner)
                    .bind(&digest)
                    .bind(&payload),
                )
                .await
                .meta_err("register published image")?;
            }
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

    /// Resolves `digest` among the images `team` published. The image stays
    /// when the team's tags move to other images.
    pub async fn get_image(
        &self,
        team: TeamId,
        digest: &str,
    ) -> MetaResult<Option<PublishedImage>> {
        require_digest(digest)?;
        let Some(row) = self
            .database
            .fetch_optional(
                Sql::new(
                    "SELECT payload_json FROM images
                     WHERE team_id = $1 AND digest = $2 LIMIT 1",
                )
                .bind(team)
                .bind(digest),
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
                    "SELECT digest, source_manifest_digest, payload_json FROM images
                     WHERE team_id = $1 AND name = $2 AND tag = $3",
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

    /// Points `owner`'s `tag` at `digest`, an image `owner` published. Tags of
    /// different teams never collide. The image the tag pointed to stays
    /// resolvable by digest.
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
        loop {
            let mut tx = self.database.begin("begin image tag write").await?;
            match write_image_tag(&mut tx, owner, tag, digest, source_manifest_digest).await? {
                TagWrite::Done => {
                    tx.commit("commit image tag write").await?;
                    return Ok(());
                }
                TagWrite::MissingImage => {
                    return Err(MetaError::unavailable(format!(
                        "published image '{digest}' does not exist"
                    )));
                }
                TagWrite::Raced => tx.rollback("restart image tag write").await?,
            }
        }
    }
}
