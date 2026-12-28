//! The owner map: one row per (agent type, partition).

use std::sync::Arc;

use sqlx::Row;
use truso_storage::{BoxFuture, Owner, OwnerMap, Owners, StorageError};

use crate::Db;
use crate::error::{reach_error, sql};

/// The `owners` table as an [`OwnerMap`].
pub(crate) struct PgOwners {
    pub(crate) db: Arc<Db>,
}

impl OwnerMap for PgOwners {
    /// One upsert of the partition's row. Fails with
    /// [`StorageError::Config`] if [`truso_storage::Storage::ensure`] never
    /// created the tables.
    fn publish<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        owner: &'a Owner,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            sqlx::query(self.db.stmts.upsert_owner.sql())
                .bind(agent_type)
                .bind(partition)
                .bind(&owner.node_id)
                .bind(&owner.address)
                .bind(owner.since_ms)
                .execute(&self.db.pool)
                .await
                .map_err(sql)?;
            Ok(())
        })
    }

    fn load(&self) -> BoxFuture<'_, Result<Owners, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_owners.sql())
                .fetch_all(&self.db.pool)
                .await
                .map_err(reach_error)?;
            rows.iter()
                .map(|row| {
                    let key = (row.try_get(0).map_err(sql)?, row.try_get(1).map_err(sql)?);
                    let owner = Owner {
                        node_id: row.try_get(2).map_err(sql)?,
                        address: row.try_get(3).map_err(sql)?,
                        since_ms: row.try_get(4).map_err(sql)?,
                    };
                    Ok((key, owner))
                })
                .collect()
        })
    }
}
