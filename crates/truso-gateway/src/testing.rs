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
    BoxFuture, CommandSink, CommandSource, FollowFrom, JournalFollow, JournalRead, KeyRead,
    OutputFollow, OutputMessage, OutputSource, OwnerMap, SnapshotRead, Storage, StorageError,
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

type Logs = HashMap<(String, What, i32), Log>;

/// Every agent type is set up with the same number of partitions.
pub(crate) struct Scripted {
    partitions: i32,
    logs: Arc<Mutex<Logs>>,
    sends: Arc<Mutex<Sends>>,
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
            changed: Arc::default(),
            silent: None,
        })
    }

    pub(crate) fn silent(asked: Arc<Notify>) -> Arc<Scripted> {
        Arc::new(Scripted {
            partitions: 1,
            logs: Arc::default(),
            sends: Arc::default(),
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
        unimplemented!()
    }
    fn owners(&self) -> Arc<dyn OwnerMap> {
        unimplemented!()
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
