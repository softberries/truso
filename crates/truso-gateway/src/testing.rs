//! A scripted in-memory [`Storage`] whose followers are fed by the test and
//! which keeps the commands sent to it.

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tracing::Dispatch;
use tracing::subscriber::DefaultGuard;
use truso_core::{Cause, Envelope, Kind};
use truso_storage::{
    BoxFuture, CommandRecord, CommandSink, CommandSource, DeadRecord, FollowFrom, JournalChunk,
    JournalFollow, JournalRead, KeyRead, OutputFollow, OutputMessage, OutputSource, Owner,
    OwnerMap, Owners, Page, SnapshotRead, Storage, StorageError, dead_cursor, parse_dead_cursor,
    partition_for,
};

/// The text of every error [`Scripted`] returns; it must never be shown.
pub(crate) const BACKEND_TEXT: &str = "backend-said-this";

/// The payload of every record made here; it must never be shown.
pub(crate) const MARKER: &[u8] = b"marker-payload";

/// What a follower follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum What {
    Journal,
    Outputs,
}

#[derive(Default)]
struct Log {
    journal: Vec<(i64, Envelope)>,
    outputs: Vec<OutputMessage>,
    /// The first offset still stored.
    start: i64,
    /// The end offset; offsets are not dense.
    end: i64,
    /// How many of the next `next` calls fail.
    failures: usize,
    refuse_open: bool,
    /// Every open asked for, refused ones included.
    opens: Vec<(Instant, FollowFrom)>,
}

/// A command given to a [`CommandSink`], as its own strings.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Sent {
    pub(crate) agent_id: String,
    pub(crate) payload: Vec<u8>,
    pub(crate) headers: Vec<(String, String)>,
}

/// What becomes of the commands sent.
#[derive(Default)]
struct Sends {
    /// In every type and partition; the index is the offset.
    stored: Vec<Sent>,
    /// Sends asked for, those not stored included.
    asked: usize,
    /// Sends wait while it is set.
    held: bool,
    /// Makes the error every send fails with.
    error: Option<fn() -> StorageError>,
}

/// What becomes of the reads.
#[derive(Default)]
struct Reads {
    readers_made: usize,
    readers_open: usize,
    /// Journal records returned in chunks.
    records: usize,
    /// Journal reads wait for ever while it is set.
    held: bool,
    /// Makes the error every read fails with.
    error: Option<fn() -> StorageError>,
}

type Logs = HashMap<(String, What, i32), Log>;

/// Every agent type is set up with the same number of partitions.
pub(crate) struct Scripted {
    partitions: i32,
    logs: Arc<Mutex<Logs>>,
    sends: Arc<Mutex<Sends>>,
    reads: Arc<Mutex<Reads>>,
    changed: Arc<watch::Sender<()>>,
    /// If set, `find_partitions` notifies it and never answers.
    silent: Option<Arc<Notify>>,
}

impl Scripted {
    pub(crate) fn new(partitions: i32) -> Arc<Scripted> {
        Arc::new(Scripted {
            partitions,
            logs: Arc::default(),
            sends: Arc::default(),
            reads: Arc::default(),
            changed: Arc::default(),
            silent: None,
        })
    }

    pub(crate) fn silent(asked: Arc<Notify>) -> Arc<Scripted> {
        Arc::new(Scripted {
            partitions: 1,
            logs: Arc::default(),
            sends: Arc::default(),
            reads: Arc::default(),
            changed: Arc::default(),
            silent: Some(asked),
        })
    }

    fn change<T>(&self, t: &str, what: What, partition: i32, f: impl FnOnce(&mut Log) -> T) -> T {
        let key = (t.to_owned(), what, partition);
        let result = f(self.logs.lock().unwrap().entry(key).or_default());
        self.changed.send_replace(());
        result
    }

    /// Commits a journal record.
    pub(crate) fn journal(&self, t: &str, partition: i32, env: Envelope) {
        self.change(t, What::Journal, partition, |log| {
            log.journal.push((log.end, env));
            log.end += 2;
        });
    }

    /// Deletes the journal records below `start`.
    pub(crate) fn truncate(&self, t: &str, partition: i32, start: i64) {
        self.change(t, What::Journal, partition, |log| {
            log.journal.retain(|(offset, _)| *offset >= start);
            log.start = start;
        });
    }

    /// Commits an output.
    pub(crate) fn output(&self, t: &str, partition: i32, agent_id: &str, seq: u64) {
        self.change(t, What::Outputs, partition, |log| {
            log.outputs.push(OutputMessage {
                agent_id: agent_id.to_owned(),
                seq,
                payload: MARKER.to_vec(),
                codec: "json".to_owned(),
                partition,
                offset: log.end,
            });
            log.end += 2;
        });
    }

    /// Makes the next `n` calls of `next` fail.
    pub(crate) fn fail_next(&self, t: &str, what: What, partition: i32, n: usize) {
        self.change(t, what, partition, |log| log.failures = n);
    }

    /// Failures of [`Scripted::fail_next`] not yet returned.
    pub(crate) fn failures_left(&self, t: &str, what: What, partition: i32) -> usize {
        self.change(t, what, partition, |log| log.failures)
    }

    pub(crate) fn refuse_open(&self, t: &str, what: What, partition: i32, refuse: bool) {
        self.change(t, what, partition, |log| log.refuse_open = refuse);
    }

    pub(crate) fn opens(&self, t: &str, what: What, partition: i32) -> Vec<(Instant, FollowFrom)> {
        self.change(t, what, partition, |log| log.opens.clone())
    }

    fn change_sends<T>(&self, f: impl FnOnce(&mut Sends) -> T) -> T {
        let result = f(&mut self.sends.lock().unwrap());
        self.changed.send_replace(());
        result
    }

    /// The commands stored so far.
    pub(crate) fn sent(&self) -> Vec<Sent> {
        self.change_sends(|sends| sends.stored.clone())
    }

    /// How many sends were asked for.
    pub(crate) fn sends_asked(&self) -> usize {
        self.change_sends(|sends| sends.asked)
    }

    /// Holds sends back, or lets them go on.
    pub(crate) fn hold_sends(&self, held: bool) {
        self.change_sends(|sends| sends.held = held);
    }

    /// Makes every send fail with what `error` makes.
    pub(crate) fn fail_sends(&self, error: fn() -> StorageError) {
        self.change_sends(|sends| sends.error = Some(error));
    }

    /// Makes every read fail with what `error` makes.
    pub(crate) fn fail_reads(&self, error: fn() -> StorageError) {
        self.reads.lock().unwrap().error = Some(error);
    }

    /// Makes reads of a journal, its offsets included, wait for ever.
    pub(crate) fn hold_reads(&self, held: bool) {
        self.reads.lock().unwrap().held = held;
    }

    pub(crate) fn readers_made(&self) -> usize {
        self.reads.lock().unwrap().readers_made
    }

    /// Readers not dropped yet.
    pub(crate) fn readers_open(&self) -> usize {
        self.reads.lock().unwrap().readers_open
    }

    /// Journal records read in chunks.
    pub(crate) fn records_read(&self) -> usize {
        self.reads.lock().unwrap().records
    }

    fn follow(
        &self,
        t: &str,
        what: What,
        partition: i32,
        from: FollowFrom,
    ) -> Result<Follower, StorageError> {
        let position = self.change(t, what, partition, |log| {
            log.opens.push((Instant::now(), from));
            if log.refuse_open {
                return Err(StorageError::Fatal(BACKEND_TEXT.to_owned()));
            }
            Ok(match from {
                FollowFrom::End => log.end,
                FollowFrom::After(offset) => offset + 1,
            })
        })?;
        Ok(Follower {
            key: (t.to_owned(), what, partition),
            logs: Arc::clone(&self.logs),
            changed: self.changed.subscribe(),
            position,
        })
    }
}

struct Follower {
    key: (String, What, i32),
    logs: Arc<Mutex<Logs>>,
    changed: watch::Receiver<()>,
    position: i64,
}

impl Follower {
    /// Waits until `read` finds records at the position; the last one's
    /// offset is given by `offset`.
    async fn read<T>(
        &mut self,
        max: usize,
        read: impl Fn(&Log) -> &[T],
        offset: impl Fn(&T) -> i64,
    ) -> Result<Vec<T>, StorageError>
    where
        T: Clone,
    {
        loop {
            self.changed.borrow_and_update();
            {
                let mut logs = self.logs.lock().unwrap();
                let log = logs.get_mut(&self.key).expect("opened before");
                if log.failures > 0 {
                    log.failures -= 1;
                    return Err(StorageError::Fatal(BACKEND_TEXT.to_owned()));
                }
                let found = read(log).iter().filter(|r| offset(r) >= self.position);
                let found: Vec<T> = found.take(max).cloned().collect();
                if let Some(last) = found.last() {
                    self.position = offset(last) + 1;
                    return Ok(found);
                }
            }
            if self.changed.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

impl JournalFollow for Follower {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(self.read(max, |log| &log.journal, |r| r.0))
    }
    fn next_offset(&self) -> i64 {
        self.position
    }
}

impl OutputFollow for Follower {
    fn next(&mut self, max: usize) -> BoxFuture<'_, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(self.read(max, |log| &log.outputs, |r| r.offset))
    }
    fn next_offset(&self) -> i64 {
        self.position
    }
}

struct Sink {
    partitions: i32,
    sends: Arc<Mutex<Sends>>,
    changed: Arc<watch::Sender<()>>,
}

impl CommandSink for Sink {
    fn send<'a>(
        &'a self,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        let owned = |(name, value): &(&str, &str)| ((*name).to_owned(), (*value).to_owned());
        Box::pin(async move {
            self.sends.lock().unwrap().asked += 1;
            let mut changed = self.changed.subscribe();
            let free = changed.wait_for(|()| !self.sends.lock().unwrap().held);
            free.await.expect("the sender is in self");
            let mut sends = self.sends.lock().unwrap();
            if let Some(error) = sends.error {
                return Err(error());
            }
            sends.stored.push(Sent {
                agent_id: agent_id.to_owned(),
                payload: payload.to_vec(),
                headers: headers.iter().map(owned).collect(),
            });
            let offset = sends.stored.len() as i64 - 1;
            Ok((partition_for(agent_id, self.partitions), offset))
        })
    }
    fn send_to_partition<'a>(
        &'a self,
        _: i32,
        _: &'a str,
        _: &'a [u8],
        _: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        unimplemented!()
    }
    fn send_raw<'a>(
        &'a self,
        _: i32,
        _: Option<&'a [u8]>,
        _: &'a [u8],
        _: &'a [(&'a str, &'a [u8])],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        unimplemented!()
    }
}

struct Reader {
    partitions: i32,
    logs: Arc<Mutex<Logs>>,
    reads: Arc<Mutex<Reads>>,
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.reads.lock().unwrap().readers_open -= 1;
    }
}

/// The error reads fail with, if they do.
fn check_read(reads: &Mutex<Reads>) -> Result<(), StorageError> {
    let error = reads.lock().unwrap().error;
    error.map_or(Ok(()), |error| Err(error()))
}

/// Journals; no outputs and no dead letters. As Kafka's, it fails to read
/// from an offset below the first or above the end.
impl JournalRead for Reader {
    fn read_chunk<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
        max: usize,
    ) -> BoxFuture<'a, Result<JournalChunk, StorageError>> {
        Box::pin(async move {
            check_read(&self.reads)?;
            if self.reads.lock().unwrap().held {
                std::future::pending::<()>().await;
            }
            let logs = self.logs.lock().unwrap();
            let log = logs.get(&(agent_type.to_owned(), What::Journal, partition));
            let (start, end) = log.map_or((0, 0), |log| (log.start, log.end));
            if !(start..=end).contains(&from_offset) {
                return Err(StorageError::Fatal(BACKEND_TEXT.to_owned()));
            }
            let stored = log.map_or(&[][..], |log| &log.journal);
            let from = stored.iter().filter(|(offset, _)| *offset >= from_offset);
            let records: Vec<_> = from.take(max).cloned().collect();
            self.reads.lock().unwrap().records += records.len();
            let last = records.last().filter(|_| records.len() == max);
            let next = last.map(|(offset, _)| offset + 1);
            Ok(JournalChunk { next, records })
        })
    }
    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>> {
        Box::pin(async move {
            check_read(&self.reads)?;
            if self.reads.lock().unwrap().held {
                std::future::pending::<()>().await;
            }
            let logs = self.logs.lock().unwrap();
            let log = logs.get(&(agent_type.to_owned(), What::Journal, partition));
            Ok(log.map_or((0, 0), |log| (log.start, log.end)))
        })
    }
    fn read_agent_outputs<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: Option<&'a str>,
        _: usize,
        _: usize,
    ) -> BoxFuture<'a, Result<Page<OutputMessage>, StorageError>> {
        Box::pin(async {
            check_read(&self.reads)?;
            Ok(Page {
                items: Vec::new(),
                next: "o0".to_owned(),
                more: false,
            })
        })
    }
    fn read_dead_page<'a>(
        &'a self,
        _: &'a str,
        cursor: Option<&'a str>,
        _: usize,
    ) -> BoxFuture<'a, Result<Page<DeadRecord>, StorageError>> {
        Box::pin(async move {
            check_read(&self.reads)?;
            let positions = parse_dead_cursor(cursor, self.partitions)?;
            Ok(Page {
                items: Vec::new(),
                next: dead_cursor(&positions),
                more: false,
            })
        })
    }
    fn read_partition<'a>(
        &'a self,
        _: &'a str,
        _: i32,
        _: i64,
    ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
        unimplemented!()
    }
    fn read_commands<'a>(
        &'a self,
        _: &'a str,
        _: i32,
    ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>> {
        unimplemented!()
    }
    fn read_dead<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
        unimplemented!()
    }
    fn read_outputs<'a>(
        &'a self,
        _: &'a str,
        _: i32,
    ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>> {
        unimplemented!()
    }
    fn committed_offsets<'a>(
        &'a self,
        _: &'a str,
        _: i32,
    ) -> BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
        unimplemented!()
    }
}

struct NoOwners(Arc<Mutex<Reads>>);

impl OwnerMap for NoOwners {
    fn publish<'a>(
        &'a self,
        _: &'a str,
        _: i32,
        _: &'a Owner,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        unimplemented!()
    }
    fn load(&self) -> BoxFuture<'_, Result<Owners, StorageError>> {
        Box::pin(async { check_read(&self.0).map(|()| Owners::new()) })
    }
}

impl Storage for Scripted {
    fn find_partitions<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<i32>, StorageError>> {
        Box::pin(async move {
            if let Some(asked) = &self.silent {
                asked.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(Some(self.partitions))
        })
    }
    fn partition_count<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<i32, StorageError>> {
        Box::pin(async { Ok(self.partitions) })
    }
    fn follow_journal<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>> {
        Box::pin(async move {
            let follower = self.follow(agent_type, What::Journal, partition, from)?;
            Ok(Box::new(follower) as Box<dyn JournalFollow>)
        })
    }
    fn follow_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>> {
        Box::pin(async move {
            let follower = self.follow(agent_type, What::Outputs, partition, from)?;
            Ok(Box::new(follower) as Box<dyn OutputFollow>)
        })
    }
    fn ensure<'a>(&'a self, _: &'a str, _: i32) -> BoxFuture<'a, Result<(), StorageError>> {
        unimplemented!()
    }
    fn commands<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        unimplemented!()
    }
    fn command_sink(&self, _: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
        Ok(Arc::new(Sink {
            partitions: self.partitions,
            sends: Arc::clone(&self.sends),
            changed: Arc::clone(&self.changed),
        }))
    }
    fn reader(&self) -> Arc<dyn JournalRead> {
        let mut reads = self.reads.lock().unwrap();
        reads.readers_made += 1;
        reads.readers_open += 1;
        Arc::new(Reader {
            partitions: self.partitions,
            logs: Arc::clone(&self.logs),
            reads: Arc::clone(&self.reads),
        })
    }
    fn owners(&self) -> Arc<dyn OwnerMap> {
        Arc::new(NoOwners(Arc::clone(&self.reads)))
    }
    fn outputs<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
        unimplemented!()
    }
    fn max_record_bytes(&self) -> usize {
        10_000
    }
    fn keys(&self) -> Arc<dyn KeyRead> {
        unimplemented!()
    }
    fn snapshots(&self) -> Arc<dyn SnapshotRead> {
        unimplemented!()
    }
}

/// A journal record of `agent_id` caused by the command at `cause`
/// (partition, offset).
pub(crate) fn record(agent_id: &str, seq: u64, kind: Kind, cause: (i32, i64)) -> Envelope {
    Envelope {
        agent_id: agent_id.to_owned(),
        seq,
        kind: kind as i32,
        cause: Some(Cause {
            topic: "truso.counter.commands".to_owned(),
            partition: cause.0,
            offset: cause.1,
        }),
        payload: MARKER.to_vec(),
        payload_codec: "json".to_owned(),
        ..Envelope::default()
    }
}

/// An `InputRejected` record with `reason`.
pub(crate) fn rejection(agent_id: &str, seq: u64, cause: (i32, i64), reason: &str) -> Envelope {
    Envelope {
        reason: Some(reason.to_owned()),
        ..record(agent_id, seq, Kind::InputRejected, cause)
    }
}

/// Collects what is logged.
#[derive(Clone, Default)]
pub(crate) struct Logged(Arc<Mutex<Vec<u8>>>);

impl io::Write for Logged {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Logged {
    /// Collects what this thread logs from `INFO` up, until the result is
    /// dropped.
    pub(crate) fn collect(&self) -> (DefaultGuard, Dispatch) {
        let writer = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        // With a single dispatcher `tracing` asks the current thread's whether
        // an event is of interest, once: a test running beside this one would
        // answer "never" for all. With two it asks both.
        let second = Dispatch::new(tracing_subscriber::registry());
        (tracing::subscriber::set_default(subscriber), second)
    }

    /// What was logged so far.
    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}
