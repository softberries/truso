//! Following single partitions of the journal and the outputs.
//!
//! All followers of one storage instance are served by one task, which polls
//! every [`FOLLOW_POLL`]: at most one statement for every followed journal
//! partition and one for every followed outputs partition, one after the
//! other, so that however many partitions are followed they take one
//! connection of the pool at a time, and none between polls. The task starts
//! with the first follower and ends once the last is dropped.
//!
//! Offsets of a partition are taken from its writer row, which a commit
//! holds locked until it ends, so they become visible in order: a poll that
//! sees an offset sees every lower one, and a position never moves past a
//! record still to be committed.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sqlx::Row;
use sqlx::postgres::PgRow;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use truso_core::Envelope;
use truso_storage::{
    BoxFuture, FollowFrom, JournalFollow, OutputFollow, OutputMessage, StorageError,
};

use crate::error::sql;
use crate::reader::{journal_from_row, next_of, output_from_row};
use crate::schema::Stmt;
use crate::{Db, POLL_BATCH};

/// How often the followed partitions are polled.
const FOLLOW_POLL: Duration = Duration::from_millis(20);

/// A batch of records of one poll with their offsets, or the error that kept
/// the poll from reading them.
type Batch<T> = Result<Vec<(i64, T)>, StorageError>;

/// The followers of one storage instance.
pub(crate) struct Followers {
    db: Arc<Db>,
    /// Hands a new follower to the poll task; `None` while no task runs.
    /// The task ends only under this lock, so none is handed to a task that
    /// has decided to end.
    poller: Mutex<Option<mpsc::UnboundedSender<Followed>>>,
}

/// What the poll task keeps of one follower.
struct Slot<T> {
    agent_type: String,
    partition: i32,
    /// The lowest offset not yet handed over.
    next: i64,
    /// Holds one batch. While it is full the partition is not polled, so a
    /// follower that is not read holds at most two batches of records.
    batches: mpsc::Sender<Batch<T>>,
    /// Whether the follower was handed the error that ends it.
    ended: bool,
}

/// A new follower's slot.
enum Followed {
    Journal(Slot<Envelope>),
    Outputs(Slot<OutputMessage>),
}

impl Followers {
    pub(crate) fn new(db: Arc<Db>) -> Followers {
        Followers {
            db,
            poller: Mutex::new(None),
        }
    }

    /// Follows one journal partition ([`truso_storage::Storage::follow_journal`]).
    pub(crate) async fn journal(
        self: &Arc<Self>,
        agent_type: &str,
        partition: i32,
        from: FollowFrom,
    ) -> Result<Follower<Envelope>, StorageError> {
        let end = &self.db.stmts.select_journal_next;
        let (slot, follower) = self.slot(end, agent_type, partition, from).await?;
        self.start(Followed::Journal(slot));
        Ok(follower)
    }

    /// Follows one outputs partition ([`truso_storage::Storage::follow_outputs`]).
    pub(crate) async fn outputs(
        self: &Arc<Self>,
        agent_type: &str,
        partition: i32,
        from: FollowFrom,
    ) -> Result<Follower<OutputMessage>, StorageError> {
        let end = &self.db.stmts.select_outputs_next;
        let (slot, follower) = self.slot(end, agent_type, partition, from).await?;
        self.start(Followed::Outputs(slot));
        Ok(follower)
    }

    /// A follower and its slot. `end` reads the offset the partition's next
    /// record will get.
    async fn slot<T>(
        &self,
        end: &Stmt,
        agent_type: &str,
        partition: i32,
        from: FollowFrom,
    ) -> Result<(Slot<T>, Follower<T>), StorageError> {
        let end = next_of(&self.db, end, agent_type, partition)
            .await?
            .ok_or_else(|| {
                StorageError::Config(format!(
                    "agent type {agent_type} has no partition {partition}: not set up"
                ))
            })?;
        let (tx, rx) = mpsc::channel(1);
        let position = match from {
            FollowFrom::End => end,
            // No record has a negative offset.
            FollowFrom::After(offset) => offset.saturating_add(1).max(0),
        };
        let slot = Slot {
            agent_type: agent_type.to_owned(),
            partition,
            next: position,
            batches: tx,
            ended: false,
        };
        let follower = Follower {
            batches: rx,
            ready: VecDeque::new(),
            position,
        };
        Ok((slot, follower))
    }

    /// Hands `followed` to the poll task, starting one if none runs. One that
    /// is gone without having ended (its runtime was shut down) has dropped
    /// its receiver and is replaced.
    fn start(self: &Arc<Self>, followed: Followed) {
        let mut poller = self.lock();
        let followed = match &*poller {
            Some(running) => match running.send(followed) {
                Ok(()) => return,
                Err(mpsc::error::SendError(followed)) => followed,
            },
            None => followed,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        *poller = Some(tx);
        tokio::spawn(Arc::clone(self).poll(followed, rx));
    }

    /// The poll task, serving `first` and every follower received from `new`.
    async fn poll(self: Arc<Self>, first: Followed, mut new: mpsc::UnboundedReceiver<Followed>) {
        let stmts = &self.db.stmts;
        let (mut journals, mut outputs) = (Vec::new(), Vec::new());
        let mut add = Some(first);
        let mut ticks = tokio::time::interval(FOLLOW_POLL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            while let Some(followed) = add.take().or_else(|| new.try_recv().ok()) {
                match followed {
                    Followed::Journal(slot) => journals.push(slot),
                    Followed::Outputs(slot) => outputs.push(slot),
                }
            }
            poll_slots(
                &self.db,
                &stmts.follow_journals,
                &mut journals,
                |slot, row| journal_from_row(&slot.agent_type, slot.partition, row),
            )
            .await;
            poll_slots(&self.db, &stmts.follow_outputs, &mut outputs, |_, row| {
                let output = output_from_row(row)?;
                Ok((output.offset, output))
            })
            .await;
            if journals.is_empty() && outputs.is_empty() {
                let mut poller = self.lock();
                match new.try_recv() {
                    Ok(followed) => add = Some(followed),
                    Err(_) => {
                        *poller = None;
                        return;
                    }
                }
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<mpsc::UnboundedSender<Followed>>> {
        self.poller.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Reads, in one statement `stmt`, the records past the position of every
/// slot whose follower has taken its last batch, and hands them over.
/// Hands the error of a failed statement to every follower it read for; each
/// is read for again, from the same position, once it has taken it. Removes
/// the slots of dropped followers and of those that have met a record that
/// cannot be decoded, once the records before it are handed over.
async fn poll_slots<T>(
    db: &Db,
    stmt: &Stmt,
    slots: &mut Vec<Slot<T>>,
    decode: impl Fn(&Slot<T>, &PgRow) -> Result<(i64, T), StorageError>,
) {
    slots.retain(|slot| !slot.batches.is_closed());
    // This task is the only sender: a slot with room now still has it after
    // the read.
    let mut reading: Vec<&mut Slot<T>> = slots
        .iter_mut()
        .filter(|slot| slot.batches.capacity() > 0)
        .collect();
    if reading.is_empty() {
        return;
    }
    let agent_types: Vec<&str> = reading.iter().map(|s| s.agent_type.as_str()).collect();
    let partitions: Vec<i32> = reading.iter().map(|s| s.partition).collect();
    let positions: Vec<i64> = reading.iter().map(|s| s.next).collect();
    let rows = sqlx::query(stmt.sql())
        .bind(agent_types)
        .bind(partitions)
        .bind(positions)
        .bind(i64::try_from(POLL_BATCH).unwrap_or(i64::MAX))
        .fetch_all(&db.pool)
        .await
        .map_err(sql);
    match rows {
        Ok(rows) => {
            let mut rows = rows.iter().peekable();
            for (i, slot) in reading.iter_mut().enumerate() {
                let mut batch = Vec::new();
                let mut failed = None;
                while let Some(row) = rows.next_if(|row| slot_of(row) == Some(i)) {
                    if failed.is_some() {
                        continue;
                    }
                    match decode(slot, row) {
                        Ok((offset, record)) => {
                            slot.next = offset + 1;
                            batch.push((offset, record));
                        }
                        Err(e) => failed = Some(e),
                    }
                }
                if !batch.is_empty() {
                    // A record that failed after these is met again, as the
                    // first, by the poll after they are taken.
                    slot.hand_over(Ok(batch));
                } else if let Some(e) = failed {
                    slot.ended = true;
                    slot.hand_over(Err(e));
                }
            }
        }
        Err(e) => {
            for slot in &reading {
                slot.hand_over(Err(same(&e)));
            }
        }
    }
    slots.retain(|slot| !slot.ended);
}

impl<T> Slot<T> {
    /// Hands `batch` to the follower, which has room for it.
    fn hand_over(&self, batch: Batch<T>) {
        // Fails only if the follower was dropped meanwhile; the next poll
        // removes the slot.
        let _ = self.batches.try_send(batch);
    }
}

/// Which slot of the statement's arrays, from 0, a row of `FOLLOW_JOURNALS`
/// or `FOLLOW_OUTPUTS` is for.
fn slot_of(row: &PgRow) -> Option<usize> {
    let ordinality: i64 = row.try_get("slot").ok()?;
    usize::try_from(ordinality).ok()?.checked_sub(1)
}

/// `e` once more, for another follower: [`sql`] returns no other kinds than
/// the first two.
fn same(e: &StorageError) -> StorageError {
    match e {
        StorageError::Config(what) => StorageError::Config(what.clone()),
        StorageError::Fatal(what) => StorageError::Fatal(what.clone()),
        other => StorageError::Fatal(other.to_string()),
    }
}

/// A follower of one partition, of records of type `T`.
pub(crate) struct Follower<T> {
    /// What the poll task read; closed once a record that cannot be decoded
    /// has ended the follower.
    batches: mpsc::Receiver<Batch<T>>,
    /// Received and not yet returned.
    ready: VecDeque<(i64, T)>,
    /// The offset after the last record returned, or where the follower was
    /// opened.
    position: i64,
}

impl<T> Follower<T> {
    /// [`JournalFollow::next`]. The only await is the channel's, which loses
    /// nothing when dropped.
    async fn next(&mut self, max: usize) -> Result<Vec<(i64, T)>, StorageError> {
        if max == 0 {
            return Err(StorageError::Config("following at most 0 records".into()));
        }
        while self.ready.is_empty() {
            let batch = self.batches.recv().await.ok_or_else(|| {
                StorageError::Fatal("the follower has failed; open another".into())
            })?;
            self.ready.extend(batch?);
        }
        let n = max.min(self.ready.len());
        let records: Vec<(i64, T)> = self.ready.drain(..n).collect();
        if let Some((last, _)) = records.last() {
            self.position = last + 1;
        }
        Ok(records)
    }
}

impl JournalFollow for Follower<Envelope> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(Follower::next(self, max))
    }

    fn next_offset(&self) -> i64 {
        self.position
    }
}

impl OutputFollow for Follower<OutputMessage> {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(async move {
            let records = Follower::next(self, max).await?;
            Ok(records.into_iter().map(|(_, output)| output).collect())
        })
    }

    fn next_offset(&self) -> i64 {
        self.position
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use truso_core::OutputRecord;
    use truso_storage::{ConsumerEvent, PartitionWriter, Storage};
    use truso_testkit::PostgresFixture;

    use super::*;
    use crate::{PostgresConfig, PostgresStorage};

    const WAIT: Duration = Duration::from_secs(30);

    /// Commits a journal record and an output for each of `seqs`.
    async fn commit(w: &dyn PartitionWriter, seqs: std::ops::RangeInclusive<u64>) {
        w.begin().unwrap();
        for seq in seqs {
            w.append_journal(&Envelope {
                agent_id: "a".into(),
                seq,
                ..Default::default()
            })
            .unwrap();
            w.append_output(
                "a",
                &OutputRecord {
                    seq,
                    payload: b"{}".to_vec(),
                    codec: "json".into(),
                },
            )
            .unwrap();
        }
        w.commit(0).await.unwrap();
    }

    /// The seqs of the next `count` journal records.
    async fn journal_seqs(f: &mut dyn JournalFollow, count: usize) -> Vec<u64> {
        let mut seqs = Vec::new();
        while seqs.len() < count {
            let records = tokio::time::timeout(WAIT, f.next(count - seqs.len()))
                .await
                .expect("nothing followed within timeout")
                .unwrap();
            seqs.extend(records.iter().map(|(_, env)| env.seq));
        }
        seqs
    }

    /// The seqs of the next outputs.
    async fn output_seqs(f: &mut dyn OutputFollow) -> Vec<u64> {
        let outputs = tokio::time::timeout(WAIT, f.next(100))
            .await
            .expect("nothing followed within timeout")
            .unwrap();
        outputs.iter().map(|m| m.seq).collect()
    }

    /// Waits until no poll task runs.
    async fn poller_ends(storage: &PostgresStorage) {
        let deadline = Instant::now() + WAIT;
        while storage.followers.lock().is_some() {
            assert!(Instant::now() < deadline, "the poll task did not end");
            tokio::time::sleep(FOLLOW_POLL).await;
        }
    }

    /// Many followers of a storage with a pool of one connection share one
    /// task, which leaves the connection to others between polls, ends with
    /// the last follower and starts again with the next. A follower that is
    /// not read holds up no other and later gets every record, over several
    /// batches.
    #[tokio::test]
    async fn followers_share_one_task_that_ends_with_the_last() {
        const PARTITIONS: i32 = 4;
        let pg = PostgresFixture::start().await;
        let name = pg.unique_name("follow");
        let node = PostgresStorage::connect(PostgresConfig::new(pg.url()))
            .await
            .unwrap();
        node.ensure(&name, PARTITIONS).await.unwrap();
        let source = node.commands(&name).await.unwrap();
        let mut assigned = 0;
        while assigned < PARTITIONS as usize {
            if let ConsumerEvent::Assigned(p) = source.next().await.unwrap() {
                assigned += p.len();
            }
        }
        let storage = PostgresStorage::connect(PostgresConfig {
            max_connections: 1,
            ..PostgresConfig::new(pg.url())
        })
        .await
        .unwrap();
        assert!(storage.followers.lock().is_none());

        let mut followers = Vec::new();
        for p in 0..PARTITIONS {
            let journal = storage.follow_journal(&name, p, FollowFrom::End).await;
            let outputs = storage.follow_outputs(&name, p, FollowFrom::End).await;
            followers.push((journal.unwrap(), outputs.unwrap()));
        }
        let first = storage.followers.lock().clone().expect("a task runs");
        // Never read until the end, unlike the other follower of partition 0.
        let mut unread = storage
            .follow_journal(&name, 0, FollowFrom::End)
            .await
            .unwrap();
        let running = storage.followers.lock().clone().expect("a task runs");
        assert!(running.same_channel(&first), "a second task was started");

        let mut writers = Vec::new();
        for (p, (journal, outputs)) in (0..PARTITIONS).zip(&mut followers) {
            let w = source.open_partition(p).await.unwrap();
            let seq = p as u64 + 1;
            commit(w.as_ref(), seq..=seq).await;
            assert_eq!(journal_seqs(journal.as_mut(), 1).await, [seq]);
            assert_eq!(output_seqs(outputs.as_mut()).await, [seq]);
            writers.push(w);
        }
        let last = 3 * POLL_BATCH as u64 + 7;
        let more = 2..=last;
        for from in more.clone().step_by(400) {
            commit(writers[0].as_ref(), from..=last.min(from + 399)).await;
        }
        let count = 3 * POLL_BATCH + 6;
        let seqs = journal_seqs(followers[0].0.as_mut(), count).await;
        assert!(seqs.into_iter().eq(more));
        let seqs = journal_seqs(unread.as_mut(), count + 1).await;
        assert!(seqs.into_iter().eq(1..=last));

        drop(followers);
        drop(unread);
        poller_ends(&storage).await;
        let mut again = storage
            .follow_journal(&name, 1, FollowFrom::End)
            .await
            .unwrap();
        commit(writers[1].as_ref(), 50..=50).await;
        assert_eq!(journal_seqs(again.as_mut(), 1).await, [50]);

        // Every poll fails once the pool is closed; the task still ends with
        // the last follower.
        storage.db.pool.close().await;
        for _ in 0..2 {
            let res = tokio::time::timeout(WAIT, again.next(1)).await.unwrap();
            assert!(matches!(res, Err(StorageError::Fatal(_))), "{res:?}");
        }
        drop(again);
        poller_ends(&storage).await;
    }

    /// The seqs of the next journal records, after at most one error: the
    /// one that was waiting, unread, when the storage came back.
    async fn seqs_after_an_error(f: &mut dyn JournalFollow) -> Vec<u64> {
        for _ in 0..2 {
            if let Ok(records) = tokio::time::timeout(WAIT, f.next(100)).await.unwrap() {
                return records.iter().map(|(_, env)| env.seq).collect();
            }
        }
        panic!("the follower failed twice with the storage back");
    }

    /// A failed poll statement is returned and keeps every follower it read
    /// for, at its position: they yield the record committed afterwards, as
    /// does one opened at the position of a follower that had returned
    /// nothing. A record that cannot be decoded ends its follower.
    #[tokio::test]
    async fn failed_statement_keeps_followers_and_an_undecodable_record_ends_one() {
        let pg = PostgresFixture::start().await;
        let name = pg.unique_name("follow_fail");
        let storage = PostgresStorage::connect(PostgresConfig::new(pg.url()))
            .await
            .unwrap();
        storage.ensure(&name, 1).await.unwrap();
        let source = storage.commands(&name).await.unwrap();
        while !matches!(source.next().await.unwrap(), ConsumerEvent::Assigned(_)) {}
        let w = source.open_partition(0).await.unwrap();
        commit(w.as_ref(), 1..=1).await;
        let pool = &storage.db.pool;
        let open = |from| storage.follow_journal(&name, 0, from);

        let mut reading = open(FollowFrom::End).await.unwrap();
        let mut idle = open(FollowFrom::End).await.unwrap();
        let mut outputs = storage
            .follow_outputs(&name, 0, FollowFrom::End)
            .await
            .unwrap();
        let at = reading.next_offset();
        sqlx::query("ALTER TABLE truso.journal RENAME TO journal_away")
            .execute(pool)
            .await
            .unwrap();
        for _ in 0..3 {
            let res = tokio::time::timeout(WAIT, reading.next(1)).await.unwrap();
            assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
            assert_eq!(reading.next_offset(), at);
        }
        sqlx::query("ALTER TABLE truso.journal_away RENAME TO journal")
            .execute(pool)
            .await
            .unwrap();
        commit(w.as_ref(), 2..=2).await;
        assert_eq!(seqs_after_an_error(reading.as_mut()).await, [2]);
        assert_eq!(seqs_after_an_error(idle.as_mut()).await, [2]);
        assert_eq!(output_seqs(outputs.as_mut()).await, [2]);
        let mut reopened = open(FollowFrom::After(at - 1)).await.unwrap();
        assert_eq!(journal_seqs(reopened.as_mut(), 1).await, [2]);

        commit(w.as_ref(), 3..=4).await;
        let bad = at + 2;
        let set =
            r#"UPDATE truso.journal SET envelope = $1 WHERE agent_type = $2 AND "offset" = $3"#;
        let good: Vec<u8> = sqlx::query_scalar(
            r#"SELECT envelope FROM truso.journal WHERE agent_type = $1 AND "offset" = $2"#,
        )
        .bind(&name)
        .bind(bad)
        .fetch_one(pool)
        .await
        .unwrap();
        let store = |envelope: Vec<u8>| {
            sqlx::query(set)
                .bind(envelope)
                .bind(&name)
                .bind(bad)
                .execute(pool)
        };
        store(vec![0xff]).await.unwrap();
        let mut ended = open(FollowFrom::After(at - 1)).await.unwrap();
        assert_eq!(journal_seqs(ended.as_mut(), 2).await, [2, 3]);
        for _ in 0..2 {
            let res = tokio::time::timeout(WAIT, ended.next(1)).await.unwrap();
            assert!(matches!(res, Err(StorageError::Fatal(_))), "{res:?}");
            assert_eq!(ended.next_offset(), bad);
        }
        store(good).await.unwrap();
        let res = tokio::time::timeout(WAIT, ended.next(1)).await.unwrap();
        assert!(res.is_err(), "an ended follower went on: {res:?}");
        let mut reopened = open(FollowFrom::After(ended.next_offset() - 1))
            .await
            .unwrap();
        assert_eq!(journal_seqs(reopened.as_mut(), 1).await, [4]);
    }
}
