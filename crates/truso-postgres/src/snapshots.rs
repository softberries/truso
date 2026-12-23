//! The snapshot store: one row of `snapshots` per (agent type, partition,
//! agent), and the partition's watermark in `partitions`.
//!
//! Both are written only by a partition writer's commit statement
//! ([`crate::writer`]), so a snapshot and the watermark commit, or are
//! fenced or fail, with the unit of work that wrote them.

use std::sync::Arc;

use sqlx::Row;
use truso_storage::{
    BoxFuture, PartitionSnapshots, SnapshotRead, SnapshotRecord, SnapshotScan, StorageError,
};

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

    /// Reads the watermark here and one page per statement later, so that
    /// the watermark is never newer than the snapshots returned. A partition
    /// that is not set up scans as empty, as it loads. The page order is the
    /// database collation's, and it relies on the primary key index being
    /// valid for that collation.
    fn scan<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Box<dyn SnapshotScan>, StorageError>> {
        Box::pin(async move {
            let row = sqlx::query(self.db.stmts.select_watermark.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_optional(&self.db.pool)
                .await
                .map_err(sql)?;
            let watermark = match row {
                Some(row) => row.try_get(0).map_err(sql)?,
                None => None,
            };
            Ok(Box::new(PgSnapshotScan {
                db: Arc::clone(&self.db),
                agent_type: agent_type.to_owned(),
                partition,
                watermark,
                after: None,
                ended: false,
            }) as Box<dyn SnapshotScan>)
        })
    }
}

/// A [`SnapshotRead::scan`], paged by agent id (keyset pagination).
struct PgSnapshotScan {
    db: Arc<Db>,
    agent_type: String,
    partition: i32,
    watermark: Option<i64>,
    /// The last agent id returned; `None` before the first.
    after: Option<String>,
    /// Whether the last page has been returned.
    ended: bool,
}

impl SnapshotScan for PgSnapshotScan {
    fn watermark(&self) -> Option<i64> {
        self.watermark
    }

    /// One statement per page. A stored record that does not decode is a
    /// [`StorageError::Fatal`] that names no bytes.
    fn next_page(
        &mut self,
        max: usize,
    ) -> BoxFuture<'_, Result<Vec<(String, SnapshotRecord)>, StorageError>> {
        Box::pin(async move {
            if max == 0 {
                return Err(StorageError::Config(
                    "a snapshot page of at most 0 entries".into(),
                ));
            }
            if self.ended {
                return Ok(Vec::new());
            }
            let stmts = &self.db.stmts;
            let limit = i64::try_from(max).unwrap_or(i64::MAX);
            let query = match &self.after {
                None => sqlx::query(stmts.select_snapshots_page.sql())
                    .bind(&self.agent_type)
                    .bind(self.partition),
                Some(after) => sqlx::query(stmts.select_snapshots_page_after.sql())
                    .bind(&self.agent_type)
                    .bind(self.partition)
                    .bind(after),
            };
            let rows = query
                .bind(limit)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            let page = rows
                .iter()
                .map(|row| {
                    let agent_id: String = row.try_get(0).map_err(sql)?;
                    let record: &[u8] = row.try_get(1).map_err(sql)?;
                    Ok((agent_id, SnapshotRecord::decode(record)?))
                })
                .collect::<Result<Vec<_>, StorageError>>()?;
            if let Some((agent_id, _)) = page.last() {
                self.after = Some(agent_id.clone());
            }
            self.ended = page.len() < max;
            Ok(page)
        })
    }
}
