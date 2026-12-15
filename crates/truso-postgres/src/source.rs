//! The command source: membership, delivery of the assigned partitions'
//! commands, and opening writers.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use sqlx::Row;
use truso_storage::{
    BoxFuture, CommandRecord, CommandSource, ConsumerEvent, DeadRecord, PartitionWriter,
    StorageError,
};

use crate::error::sql;
use crate::listen::{Filter, Listener};
use crate::members::Membership;
use crate::reader::command_from_row;
use crate::writer::PgPartitionWriter;
use crate::{COMMANDS_CHANNEL, Db, POLL_BATCH};

/// One member of an agent type's command processing.
///
/// Delivery: each assigned partition has a cursor, the next offset to
/// fetch. `next` yields a queued assignment change first; otherwise the
/// oldest buffered command; otherwise it reads up to [`POLL_BATCH`]
/// commands at or past each cursor in one statement and, if there are none,
/// waits for a notification on [`COMMANDS_CHANNEL`] for this agent type, an
/// assignment change or the poll interval, and reads again.
///
/// The cursor of a newly assigned partition is unset: a read starts at the
/// partition's stored committed position. [`CommandSource::open_partition`]
/// sets it to the committed position its epoch bump returned, dropping what
/// was buffered, unless a command at or past that position was already
/// yielded since the assignment (which only a caller that calls `next`
/// between `Assigned` and the open can cause).
pub(crate) struct PgCommandSource {
    db: Arc<Db>,
    agent_type: String,
    /// Kept alive by every writer opened here too.
    member: Arc<Membership>,
    /// Held for the whole of a `next` call: one runs at a time, and
    /// `try_rebalance` returns `None` while one runs.
    running: tokio::sync::Mutex<()>,
    delivery: Mutex<Delivery>,
    /// Wakes `next` on a send to this agent type.
    listener: Listener,
}

/// What is being delivered.
#[derive(Default)]
struct Delivery {
    /// The assigned partitions, as of the assignment changes yielded.
    parts: BTreeMap<i32, Part>,
    /// Fetched, not yet yielded, in fetch order; only of `parts`.
    buffer: VecDeque<Fetched>,
    /// Source of [`Part::generation`] values.
    generations: u64,
}

/// One assigned partition.
struct Part {
    /// The next offset to fetch; `None`: from the stored committed position.
    cursor: Option<i64>,
    /// The offset after the last command yielded since the assignment.
    yielded: Option<i64>,
    /// Changes whenever the cursor is moved other than by a fetch, so that
    /// a read that was running meanwhile is discarded.
    generation: u64,
}

/// One fetched record.
struct Fetched {
    partition: i32,
    offset: i64,
    record: Result<CommandRecord, DeadRecord>,
}

impl Delivery {
    fn next_generation(&mut self) -> u64 {
        self.generations += 1;
        self.generations
    }

    /// Applies an assignment change being yielded: a revoked partition's
    /// cursor and buffered records are dropped; an assigned one starts
    /// afresh. Nothing fetched before the change is yielded after it.
    fn apply(&mut self, event: &ConsumerEvent) {
        match event {
            ConsumerEvent::Revoked(ps) => {
                for p in ps {
                    self.parts.remove(p);
                }
                self.buffer.retain(|f| !ps.contains(&f.partition));
            }
            ConsumerEvent::Assigned(ps) => {
                for p in ps {
                    let generation = self.next_generation();
                    self.parts.insert(
                        *p,
                        Part {
                            cursor: None,
                            yielded: None,
                            generation,
                        },
                    );
                }
                self.buffer.retain(|f| !ps.contains(&f.partition));
            }
            ConsumerEvent::Command(_) | ConsumerEvent::Dead(_) => {}
        }
    }

    /// Restarts delivery of `partition` at `committed` after an open,
    /// unless a command at or past it was yielded since the assignment.
    fn restart_at(&mut self, partition: i32, committed: i64) {
        let generation = self.next_generation();
        let Some(part) = self.parts.get_mut(&partition) else {
            return;
        };
        if part.yielded.is_some_and(|y| y >= committed) {
            return;
        }
        part.cursor = Some(committed);
        part.generation = generation;
        self.buffer.retain(|f| f.partition != partition);
    }
}

impl PgCommandSource {
    /// Joins `agent_type`'s command processing; [`StorageError::Config`] if
    /// it is not set up.
    pub(crate) async fn new(
        db: Arc<Db>,
        agent_type: &str,
        partitions: i32,
    ) -> Result<PgCommandSource, StorageError> {
        let listener = Listener::start(
            &db,
            COMMANDS_CHANNEL,
            Filter::AgentType(agent_type.to_owned()),
        )
        .await?;
        let member = Membership::join(Arc::clone(&db), agent_type, partitions).await?;
        Ok(PgCommandSource {
            db,
            agent_type: agent_type.to_owned(),
            member,
            running: tokio::sync::Mutex::new(()),
            delivery: Mutex::new(Delivery::default()),
            listener,
        })
    }

    fn delivery(&self) -> MutexGuard<'_, Delivery> {
        // No critical section awaits or can leave the state half-changed.
        self.delivery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A queued assignment change, applied to delivery.
    fn take_event(&self) -> Option<ConsumerEvent> {
        let event = self.member.pop_event()?;
        self.delivery().apply(&event);
        Some(event)
    }

    /// The oldest buffered record, as an event.
    fn take_buffered(&self) -> Option<ConsumerEvent> {
        let mut d = self.delivery();
        let f = d.buffer.pop_front()?;
        if let Some(part) = d.parts.get_mut(&f.partition) {
            part.yielded = Some(f.offset + 1);
        }
        Some(match f.record {
            Ok(c) => ConsumerEvent::Command(c),
            Err(dead) => ConsumerEvent::Dead(dead),
        })
    }

    /// Reads the commands at or past every cursor into the buffer. Returns
    /// how many were buffered. Cancel safe: nothing changes until the read
    /// has returned, and a partition whose cursor moved meanwhile keeps
    /// none of what was read for it.
    async fn fill(&self) -> Result<usize, StorageError> {
        let (partitions, cursors, generations): (Vec<i32>, Vec<Option<i64>>, Vec<u64>) = {
            let d = self.delivery();
            let mut snapshot = (Vec::new(), Vec::new(), Vec::new());
            for (p, part) in &d.parts {
                snapshot.0.push(*p);
                snapshot.1.push(part.cursor);
                snapshot.2.push(part.generation);
            }
            snapshot
        };
        if partitions.is_empty() {
            return Ok(0);
        }
        let rows = sqlx::query(self.db.stmts.poll_commands.sql())
            .bind(&self.agent_type)
            .bind(&partitions)
            .bind(&cursors)
            .bind(i64::try_from(POLL_BATCH).unwrap_or(i64::MAX))
            .fetch_all(&self.db.pool)
            .await
            .map_err(sql)?;
        let mut fetched = Vec::with_capacity(rows.len());
        for row in &rows {
            let partition: i32 = row.try_get(6).map_err(sql)?;
            let offset: i64 = row.try_get(0).map_err(sql)?;
            fetched.push(Fetched {
                partition,
                offset,
                record: command_from_row(partition, row)?,
            });
        }
        let mut d = self.delivery();
        let mut buffered = 0;
        for f in fetched {
            let current = partitions
                .iter()
                .position(|p| *p == f.partition)
                .map(|i| generations[i]);
            let Some(part) = d.parts.get_mut(&f.partition) else {
                continue;
            };
            if current != Some(part.generation) {
                continue;
            }
            part.cursor = Some(f.offset + 1);
            d.buffer.push_back(f);
            buffered += 1;
        }
        Ok(buffered)
    }
}

impl CommandSource for PgCommandSource {
    fn next(&self) -> BoxFuture<'_, Result<ConsumerEvent, StorageError>> {
        Box::pin(async move {
            let _running = self.running.lock().await;
            let _polling = self.member.polling();
            loop {
                if let Some(event) = self.take_event() {
                    return Ok(event);
                }
                if let Some(e) = self.member.take_error() {
                    return Err(e);
                }
                if let Some(event) = self.take_buffered() {
                    return Ok(event);
                }
                // Created before the read: a notification or assignment
                // change arriving during it is not missed.
                let changed = self.member.changed().notified();
                let sent = self.listener.wake.notified();
                if self.fill().await? == 0 {
                    tokio::select! {
                        () = changed => {}
                        () = sent => {}
                        () = tokio::time::sleep(self.db.poll_interval) => {}
                    }
                }
            }
        })
    }

    fn try_rebalance(&self) -> Option<ConsumerEvent> {
        let _running = self.running.try_lock().ok()?;
        self.take_event()
    }

    /// Runs the `LEAVE` statement and returns once it is done: the member
    /// row is deleted and its claims are free, so the other members take
    /// the partitions at their next heartbeat ([`Membership::close`]).
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.member.close())
    }

    /// One statement bumps the partition's epoch and returns its committed
    /// position; delivery of the partition then restarts there
    /// ([`PgCommandSource`]). [`StorageError::Config`] if the partition is
    /// not set up.
    fn open_partition(
        &self,
        partition: i32,
    ) -> BoxFuture<'_, Result<Box<dyn PartitionWriter>, StorageError>> {
        Box::pin(async move {
            let row = sqlx::query(self.db.stmts.open.sql())
                .bind(&self.agent_type)
                .bind(partition)
                .fetch_optional(&self.db.pool)
                .await
                .map_err(sql)?
                .ok_or_else(|| {
                    StorageError::Config(format!(
                        "agent type {} has no partition {partition}: not set up",
                        self.agent_type
                    ))
                })?;
            let epoch: i64 = row.try_get(0).map_err(sql)?;
            let committed: Option<i64> = row.try_get(1).map_err(sql)?;
            self.delivery()
                .restart_at(partition, committed.unwrap_or(0));
            Ok(Box::new(PgPartitionWriter::new(
                Arc::clone(&self.db),
                Arc::clone(&self.member),
                &self.agent_type,
                partition,
                epoch,
            )) as Box<dyn PartitionWriter>)
        })
    }
}
