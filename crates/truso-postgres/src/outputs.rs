//! Following an agent type's committed outputs.

use std::collections::VecDeque;
use std::sync::Arc;

use truso_storage::{BoxFuture, OutputMessage, OutputSource, StorageError};

use crate::error::sql;
use crate::listen::{Filter, Listener};
use crate::reader::output_from_row;
use crate::{Db, OUTPUTS_CHANNEL, POLL_BATCH};

/// Follows every partition of one agent type's outputs, from offset 0.
///
/// Each partition has a cursor, the offset after the last output returned.
/// When nothing is buffered, one statement reads up to [`POLL_BATCH`]
/// outputs at or past each cursor; if there are none, the source waits for
/// the poll interval ([`crate::PostgresConfig::poll_interval`]) or a
/// notification on [`OUTPUTS_CHANNEL`], whichever comes first, and reads
/// again ([`Listener`]).
pub(crate) struct PgOutputSource {
    db: Arc<Db>,
    agent_type: String,
    /// `0..partitions`, bound with the cursors.
    partitions: Vec<i32>,
    /// Next offset to read of each partition.
    cursors: Vec<i64>,
    buffer: VecDeque<OutputMessage>,
    /// Wakes the source on each notification; stopped when the source is
    /// dropped.
    listener: Listener,
}

impl PgOutputSource {
    /// A source of `agent_type`'s outputs, with `partitions` partitions,
    /// from the first. Opens a listener connection of its own, outside the
    /// shared pool.
    pub(crate) async fn new(
        db: Arc<Db>,
        agent_type: &str,
        partitions: i32,
    ) -> Result<Self, StorageError> {
        let listener = Listener::start(&db, OUTPUTS_CHANNEL, Filter::All).await?;
        Ok(PgOutputSource {
            db,
            agent_type: agent_type.to_owned(),
            partitions: (0..partitions).collect(),
            cursors: vec![0; usize::try_from(partitions).unwrap_or(0)],
            buffer: VecDeque::new(),
            listener,
        })
    }

    /// Reads the outputs past every cursor into the buffer, advancing the
    /// cursors. Cancel safe: nothing changes until the read has returned.
    async fn fill(&mut self) -> Result<(), StorageError> {
        let rows = sqlx::query(self.db.stmts.select_outputs_after.sql())
            .bind(&self.agent_type)
            .bind(&self.partitions)
            .bind(&self.cursors)
            .bind(i64::try_from(POLL_BATCH).unwrap_or(i64::MAX))
            .fetch_all(&self.db.pool)
            .await
            .map_err(sql)?;
        let messages = rows
            .iter()
            .map(output_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        for m in messages {
            if let Some(cursor) = usize::try_from(m.partition)
                .ok()
                .and_then(|p| self.cursors.get_mut(p))
            {
                *cursor = m.offset + 1;
            }
            self.buffer.push_back(m);
        }
        Ok(())
    }
}

impl OutputSource for PgOutputSource {
    fn next(&mut self) -> BoxFuture<'_, Result<OutputMessage, StorageError>> {
        Box::pin(async move {
            loop {
                if let Some(m) = self.buffer.pop_front() {
                    return Ok(m);
                }
                self.fill().await?;
                if self.buffer.is_empty() {
                    let _ =
                        tokio::time::timeout(self.db.poll_interval, self.listener.wake.notified())
                            .await;
                }
            }
        })
    }
}
