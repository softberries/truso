//! The key store: one row of `keys` per (agent type, partition, agent).
//!
//! Rows are written only by a partition writer's commit statement
//! ([`crate::writer`]), so a key is stored or deleted together with the
//! unit of work that wrote it. A deleted row is gone from what any reader
//! sees at commit; its bytes stay in the table's storage until PostgreSQL
//! reclaims it (vacuum).

use std::sync::Arc;

use sqlx::Row;
use truso_crypt::AgentKey;
use truso_storage::{AgentKeys, BoxFuture, KeyRead, StorageError};

use crate::Db;
use crate::error::{corrupt, sql};

/// The `keys` table as a [`KeyRead`].
pub(crate) struct PgKeys {
    pub(crate) db: Arc<Db>,
}

impl KeyRead for PgKeys {
    /// One `SELECT` of the partition's rows: committed keys only. A stored
    /// key that is not a valid key is a [`StorageError::Fatal`] naming the
    /// agent, never the bytes.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<AgentKeys, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_keys.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            rows.iter()
                .map(|row| {
                    let agent_id: String = row.try_get(0).map_err(sql)?;
                    let key_id: String = row.try_get(1).map_err(sql)?;
                    let bytes: Vec<u8> = row.try_get(2).map_err(sql)?;
                    let key = AgentKey::from_parts(&key_id, &bytes)
                        .map_err(|e| corrupt(format!("key of agent {agent_id}: {e}")))?;
                    Ok((agent_id, key))
                })
                .collect()
        })
    }
}
