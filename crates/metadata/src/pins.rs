//! Unified GC pin coordination (`gc_pins`) protecting live and retired resources.

use agentenv_domain::{is_sha256_digest, is_valid_volume_component, ResourceKind, SnapshotId};
use uuid::Uuid;

use crate::db::{MetaSqlExt, Sql};
use crate::{MetaError, MetaResult, MetaServer};

fn require_pin(pin_id: Uuid) -> MetaResult<()> {
    if pin_id.is_nil() {
        return Err(MetaError::invalid("pin ID requires a non-nil UUID"));
    }
    Ok(())
}

fn validate_resource(kind: ResourceKind, resource_id: &str) -> MetaResult<()> {
    if resource_id.is_empty() {
        return Err(MetaError::invalid("resource ID cannot be empty"));
    }
    match kind {
        ResourceKind::Snapshot => {
            SnapshotId::parse(resource_id).map_err(|e| MetaError::invalid(e.to_string()))?;
        }
        ResourceKind::Volume => {
            if !is_valid_volume_component(resource_id) {
                return Err(MetaError::invalid(format!(
                    "invalid volume ID '{resource_id}'"
                )));
            }
        }
        ResourceKind::Image => {
            if !is_sha256_digest(resource_id) {
                return Err(MetaError::invalid(format!(
                    "invalid image digest '{resource_id}'"
                )));
            }
        }
    }
    Ok(())
}

impl MetaServer {
    /// Pin a live resource against GC. Returns `Unavailable` if the resource does not exist or is retired.
    pub async fn register_pin(
        &self,
        resource_kind: ResourceKind,
        resource_id: &str,
        pin_id: Uuid,
        owner_node_id: Option<String>,
    ) -> MetaResult<()> {
        require_pin(pin_id)?;
        validate_resource(resource_kind, resource_id)?;
        let kind = resource_kind.as_str();
        let mut tx = self.database.begin("begin resource pin").await?;
        let can_insert = match resource_kind {
            ResourceKind::Snapshot => {
                let id = SnapshotId::parse(resource_id)
                    .map_err(|e| MetaError::invalid(e.to_string()))?;
                let Some(row) = tx
                    .fetch_optional(
                        Sql::new("SELECT state FROM snapshots WHERE snapshot_id = $1")
                            .for_share()
                            .bind(&id),
                    )
                    .await
                    .meta_err("lock snapshot for pin")?
                else {
                    return Err(MetaError::unavailable(format!(
                        "snapshot '{resource_id}' does not exist"
                    )));
                };
                let state: String = row.get(0)?;
                if state == "reaped" {
                    return Err(MetaError::unavailable(format!(
                        "snapshot '{resource_id}' is {state}"
                    )));
                }
                state == "active"
            }
            ResourceKind::Volume => {
                if tx
                    .fetch_optional(
                        Sql::new("SELECT 1 FROM volumes WHERE volume_id = $1")
                            .for_share()
                            .bind(resource_id),
                    )
                    .await
                    .meta_err("lock volume for pin")?
                    .is_none()
                {
                    return Err(MetaError::unavailable(format!(
                        "volume '{resource_id}' does not exist"
                    )));
                }
                true
            }
            ResourceKind::Image => {
                if tx
                    .fetch_optional(
                        Sql::new("SELECT 1 FROM images WHERE digest = $1")
                            .for_share()
                            .bind(resource_id),
                    )
                    .await
                    .meta_err("lock image for pin")?
                    .is_none()
                {
                    return Err(MetaError::unavailable(format!(
                        "image '{resource_id}' does not exist"
                    )));
                }
                true
            }
        };
        if can_insert {
            tx.execute(
                Sql::new(
                    "INSERT INTO gc_pins (pin_id, resource_kind, resource_id, owner_node_id, released)
                     VALUES ($1, $2, $3, $4, FALSE) ON CONFLICT (pin_id) DO NOTHING",
                )
                .bind(pin_id)
                .bind(kind)
                .bind(resource_id)
                .bind(owner_node_id),
            )
            .await
            .meta_err("insert gc pin")?;
        }
        let Some(pin_row) = tx
            .fetch_optional(
                Sql::new(
                    "SELECT resource_kind, resource_id, released FROM gc_pins WHERE pin_id = $1",
                )
                .for_update()
                .bind(pin_id),
            )
            .await
            .meta_err("read gc pin")?
        else {
            return Err(MetaError::unavailable(format!(
                "{kind} '{resource_id}' is retired"
            )));
        };
        let bound_kind: String = pin_row.get(0)?;
        let bound_id: String = pin_row.get(1)?;
        if bound_kind != kind || bound_id != resource_id {
            return Err(MetaError::invalid(format!(
                "pin '{pin_id}' is already bound to {bound_kind} '{bound_id}'"
            )));
        }
        if pin_row.get::<bool>(2)? {
            return Err(MetaError::unavailable(format!(
                "pin '{pin_id}' has already been released"
            )));
        }
        tx.commit("commit resource pin").await?;
        Ok(())
    }

    /// Release a pin or record a tombstone so a late pin cannot reopen it.
    pub async fn release_pin(
        &self,
        resource_kind: ResourceKind,
        resource_id: &str,
        pin_id: Uuid,
    ) -> MetaResult<()> {
        require_pin(pin_id)?;
        validate_resource(resource_kind, resource_id)?;
        let kind = resource_kind.as_str();
        let updated = self
            .database
            .execute(
                Sql::new(
                    "INSERT INTO gc_pins (pin_id, resource_kind, resource_id, released)
                     VALUES ($1, $2, $3, TRUE)
                     ON CONFLICT (pin_id) DO UPDATE SET released = TRUE
                     WHERE gc_pins.resource_kind = EXCLUDED.resource_kind
                       AND gc_pins.resource_id = EXCLUDED.resource_id",
                )
                .bind(pin_id)
                .bind(kind)
                .bind(resource_id),
            )
            .await
            .meta_err("release gc pin")?;
        if updated == 0 {
            let row = self
                .database
                .fetch_one(
                    Sql::new("SELECT resource_kind, resource_id FROM gc_pins WHERE pin_id = $1")
                        .bind(pin_id),
                )
                .await
                .meta_err("read conflicting gc pin")?;
            let bound_kind: String = row.get(0)?;
            let bound_id: String = row.get(1)?;
            return Err(MetaError::invalid(format!(
                "pin '{pin_id}' is already bound to {bound_kind} '{bound_id}'"
            )));
        }
        Ok(())
    }
}
