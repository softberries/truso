//! Following an agent type's committed outputs.

use std::collections::VecDeque;
use std::sync::Arc;

use sqlx::postgres::{PgListener, PgPoolOptions};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use truso_storage::{BoxFuture, OutputMessage, OutputSource, StorageError};

use crate::error::sql;
use crate::reader::output_from_row;
use crate::{Db, OUTPUTS_CHANNEL, POLL_BATCH, POLL_INTERVAL};

/// Follows every partition of one agent type's outputs, from offset 0.
///
/// Each partition has a cursor, the offset after the last output returned.
/// When nothing is buffered, one statement reads up to [`POLL_BATCH`]
/// outputs at or past each cursor; if there are none, the source waits for
/// [`POLL_INTERVAL`] or a notification on [`OUTPUTS_CHANNEL`], whichever
/// comes first, and reads again. Notifications only wake the source early:
/// one lost, for example while the listener reconnects, delays an output
/// by at most [`POLL_INTERVAL`].
pub(crate) struct PgOutputSource {
    db: Arc<Db>,
    agent_type: String,
    /// `0..partitions`, bound with the cursors.
    partitions: Vec<i32>,
    /// Next offset to read of each partition.
    cursors: Vec<i64>,
    buffer: VecDeque<OutputMessage>,
    /// Signalled by the listener task on each notification.
    wake: Arc<Notify>,
    /// The listener task, stopped when the source is dropped.
    listener: JoinHandle<()>,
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
        // A pool of one connection, so the listener holds none of the shared
        // pool's; the listener reconnects through it.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .acquire_timeout(db.pool.options().get_acquire_timeout())
            .connect_lazy_with((*db.pool.connect_options()).clone());
        let mut listener = PgListener::connect_with(&pool).await.map_err(sql)?;
        listener.listen(OUTPUTS_CHANNEL).await.map_err(sql)?;
        let wake = Arc::new(Notify::new());
        let listener = tokio::spawn(listen(listener, Arc::clone(&wake)));
        Ok(PgOutputSource {
            db,
            agent_type: agent_type.to_owned(),
            partitions: (0..partitions).collect(),
            cursors: vec![0; usize::try_from(partitions).unwrap_or(0)],
            buffer: VecDeque::new(),
            wake,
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
                    let _ = tokio::time::timeout(POLL_INTERVAL, self.wake.notified()).await;
                }
            }
        })
    }
}

impl Drop for PgOutputSource {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

/// Signals `wake` on every notification `listener` receives. After an
/// error (the listener reconnects on the next receive), waits
/// [`POLL_INTERVAL`] before receiving again.
async fn listen(mut listener: PgListener, wake: Arc<Notify>) {
    loop {
        match listener.recv().await {
            Ok(_) => wake.notify_one(),
            Err(_) => tokio::time::sleep(POLL_INTERVAL).await,
        }
    }
}
