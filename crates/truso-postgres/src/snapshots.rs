//! The snapshot store: one row of `snapshots` per (agent type, partition,
//! agent), and the partition's watermark in `partitions`.
//!
//! Both are written only by a partition writer's commit statement
//! ([`crate::writer`]), so a snapshot and the watermark commit, or are
//! fenced or fail, with the unit of work that wrote them.

use std::sync::Arc;

use sqlx::Row;
use truso_storage::{BoxFuture, PartitionSnapshots, SnapshotRead, SnapshotRecord, StorageError};

use crate::Db;
use crate::error::sql;

/// The `snapshots` table and the watermark column as a [`SnapshotRead`].
pub(crate) struct PgSnapshots {
    pub(crate) db: Arc<Db>,
}

impl SnapshotRead for PgSnapshots {
    /// One `SELECT` (one snapshot of the database), so the watermark is
    /// never newer than the snapshots returned. A stored record that does
    /// not decode is a [`StorageError::Fatal`] that names no bytes.
    fn load<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<PartitionSnapshots, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_snapshots.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            let mut out = PartitionSnapshots {
                watermark: None,
                snapshots: Vec::new(),
            };
            for row in &rows {
                out.watermark = row.try_get(2).map_err(sql)?;
                let agent_id: Option<String> = row.try_get(0).map_err(sql)?;
                let record: Option<Vec<u8>> = row.try_get(1).map_err(sql)?;
                if let (Some(agent_id), Some(record)) = (agent_id, record) {
                    out.snapshots
                        .push((agent_id, SnapshotRecord::decode(&record)?));
                }
            }
            Ok(out)
        })
    }
}
