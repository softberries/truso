//! Follows every journal and outputs partition of the served agent types,
//! and tells requests what became of their commands and what agents put out.
//!
//! One task per partition and kind (journal, outputs) owns a storage follower
//! and feeds the partition's state: a window of what it delivered, the waits
//! and the streams. Looking something up in a window and registering for it
//! is one critical section of the partition's lock, as is feeding a record,
//! so a record is either found or waited for. No lock is held across an
//! `.await`, and feeding never waits for a stream's reader.
//!
//! A partition's lock may be held while a stream's queue is locked, never the
//! other way round.

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until};
use truso_core::{Envelope, Kind, RejectReason};
use truso_crypt::is_sealed_text;
use truso_storage::{
    FollowFrom, JournalFollow, OutputFollow, OutputMessage, Storage, StorageError, partition_for,
};

use crate::config::GatewayConfig;
use crate::error::GatewayError;

/// Gauge: requests waiting for a result.
const OPEN_WAITS: &str = "truso_gateway_open_waits";
/// Gauge: open output streams.
const OPEN_STREAMS: &str = "truso_gateway_open_streams";
/// Counter, by `agent_type`: followers opened in place of a failed one.
const RESTARTS: &str = "truso_gateway_follower_restarts_total";

/// Most outputs a stream may be behind; one more ends it.
const MAX_BEHIND: usize = 1_000;
/// Most records taken from a follower at once.
const BATCH: usize = 500;
/// Least time between two warnings about one follower.
const WARN_EVERY: Duration = Duration::from_secs(30);

/// What became of a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The agent took it, or was erased by it: `seq` is the sequence number
    /// of the command's first journal record. The outputs of that step have
    /// higher ones.
    Accepted { seq: u64 },
    /// The agent had already seen its command id.
    Duplicate,
    /// It was refused. `reason` is a fixed runtime code, or `sealed` in a
    /// journal that still holds the code as sealed text.
    Rejected { reason: String },
}

/// Why a wait or a stream has no result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitError {
    /// The deadline passed.
    Timeout,
    /// A follower of the agent type is down, or the type is not served.
    NotReady,
    /// Too many waits or streams are open.
    Overloaded,
    /// The gateway is stopping.
    ShuttingDown,
}

/// What an [`OutputStream`] yields.
pub(crate) enum StreamItem {
    /// An output.
    Output(OutputMessage),
    /// The window no longer holds `after_seq`: outputs between it and the
    /// next item may be missing.
    Gap,
}

/// Neither the payload nor the agent id.
impl fmt::Debug for StreamItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamItem::Output(out) => write!(f, "Output(seq {})", out.seq),
            StreamItem::Gap => f.write_str("Gap"),
        }
    }
}

/// Locks `mutex`, also after a panic of another holder: no critical section
/// here leaves a state that is wrong to read.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs its closure when dropped.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// The last records a follower delivered, by count and by age.
struct Window<T> {
    records: VecDeque<(Instant, T)>,
    max_records: usize,
    max_age: Duration,
}

/// How many records it holds, never the records.
impl<T> fmt::Debug for Window<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Window")
            .field("records", &self.records.len())
            .finish()
    }
}

impl<T> Window<T> {
    fn new(config: &GatewayConfig) -> Window<T> {
        Window {
            records: VecDeque::new(),
            max_records: config.window_records,
            max_age: config.window_age,
        }
    }

    fn push(&mut self, record: T) {
        self.records.push_back((Instant::now(), record));
        self.trim();
    }

    /// Drops what is over a limit.
    fn trim(&mut self) {
        let over = self.records.len().saturating_sub(self.max_records);
        self.records.drain(..over);
        let now = Instant::now();
        while let Some((at, _)) = self.records.front()
            && now.duration_since(*at) >= self.max_age
        {
            self.records.pop_front();
        }
    }

    /// The records within the limits, oldest first.
    fn iter(&mut self) -> impl Iterator<Item = &T> {
        self.trim();
        self.records.iter().map(|(_, record)| record)
    }
}

/// Values registered under a key, each removable by the id it was given.
struct Registry<K, V> {
    next_id: u64,
    entries: HashMap<K, Vec<(u64, V)>>,
}

impl<K: Hash + Eq, V> Registry<K, V> {
    fn new() -> Registry<K, V> {
        Registry {
            next_id: 0,
            entries: HashMap::new(),
        }
    }

    fn add(&mut self, key: K, value: V) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.entries.entry(key).or_default().push((id, value));
        id
    }

    /// Keeps the values under `key` for which `keep` is true.
    fn retain<Q>(&mut self, key: &Q, mut keep: impl FnMut(u64, &V) -> bool)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if let Some(values) = self.entries.get_mut(key) {
            values.retain(|(id, value)| keep(*id, value));
            if values.is_empty() {
                self.entries.remove(key);
            }
        }
    }

    /// Removes and returns the values under `key` for which `take` is true.
    fn take<Q>(&mut self, key: &Q, take: impl Fn(&V) -> bool) -> Vec<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let Some(values) = self.entries.get_mut(key) else {
            return Vec::new();
        };
        let taken = values.extract_if(.., |(_, value)| take(value));
        let taken = taken.map(|(_, value)| value).collect();
        if values.is_empty() {
            self.entries.remove(key);
        }
        taken
    }

    fn remove<Q>(&mut self, key: &Q, id: u64)
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.retain(key, |other, _| other != id);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.values().map(Vec::len).sum()
    }
}

/// The first journal record a command caused: what became of the command.
struct Decision {
    agent_id: String,
    seq: u64,
    /// Partition and offset of the command.
    cause: (i32, i64),
    /// Of an `InputRejected` record: its reason, a fixed code or `sealed`.
    rejection: Option<String>,
}

impl Decision {
    fn of(env: Envelope, cause: (i32, i64)) -> Decision {
        // Only this kind's reason is read: on others it can be a provider's
        // or an agent's text (`truso_core::reason_is_code`).
        let rejection = (env.kind() == Kind::InputRejected).then(|| match env.reason {
            Some(reason) if is_sealed_text(&reason) => "sealed".to_owned(),
            Some(reason) => reason,
            None => "unknown".to_owned(),
        });
        Decision {
            agent_id: env.agent_id,
            seq: env.seq,
            cause,
            rejection,
        }
    }

    fn outcome(&self) -> Outcome {
        match &self.rejection {
            None => Outcome::Accepted { seq: self.seq },
            Some(reason) if reason == RejectReason::DuplicateCommand.as_str() => Outcome::Duplicate,
            Some(reason) => Outcome::Rejected {
                reason: reason.clone(),
            },
        }
    }
}

struct OutcomeWaiter {
    agent_id: String,
    partition: i32,
    tell: oneshot::Sender<Outcome>,
}

/// What is kept of one journal partition.
struct Journal {
    /// The decisions only: the other records of a step tell a wait nothing.
    window: Window<Decision>,
    /// The cause of the last record delivered. A step's records are
    /// contiguous, so a record with the same cause is not the step's first,
    /// also when the window has dropped that one.
    last_cause: Option<(i32, i64)>,
    /// By the offset of the command.
    waiters: Registry<i64, OutcomeWaiter>,
    stopped: bool,
}

impl Journal {
    fn feed(&mut self, records: Vec<(i64, Envelope)>) {
        for (_, env) in records {
            let Some(cause) = env.cause.as_ref().map(|c| (c.partition, c.offset)) else {
                continue;
            };
            if self.last_cause.replace(cause) == Some(cause) {
                continue;
            }
            let decision = Decision::of(env, cause);
            let told = self.waiters.take(&cause.1, |waiter| {
                waiter.partition == cause.0 && waiter.agent_id == decision.agent_id
            });
            for waiter in told {
                // Fails if the wait has just ended.
                let _ = waiter.tell.send(decision.outcome());
            }
            self.window.push(decision);
        }
    }
}

struct OutputWaiter {
    after_seq: u64,
    tell: oneshot::Sender<Arc<OutputMessage>>,
}

/// A stream, as its partitions see it.
struct Subscriber {
    after_seq: u64,
    queue: Arc<Queue>,
}

impl Subscriber {
    /// Sends `out` unless the client has it; false once the stream has ended.
    fn offer(&self, out: &Arc<OutputMessage>) -> bool {
        out.seq <= self.after_seq || self.queue.push(Arc::clone(out))
    }
}

/// What is kept of one outputs partition.
struct Outputs {
    window: Window<Arc<OutputMessage>>,
    /// By agent id.
    waiters: Registry<String, OutputWaiter>,
    /// Streams of one agent, by its id.
    agent_streams: Registry<String, Subscriber>,
    /// Streams of the whole type.
    type_streams: Registry<(), Subscriber>,
    stopped: bool,
}

impl Outputs {
    fn feed(&mut self, outputs: Vec<OutputMessage>) {
        for out in outputs {
            let out = Arc::new(out);
            let agent_id = out.agent_id.as_str();
            for waiter in self.waiters.take(agent_id, |w| out.seq > w.after_seq) {
                // Fails if the wait has just ended.
                let _ = waiter.tell.send(Arc::clone(&out));
            }
            self.agent_streams.retain(agent_id, |_, s| s.offer(&out));
            self.type_streams.retain(&(), |_, s| s.offer(&out));
            self.window.push(out);
        }
    }
}

/// The live outputs of one stream its reader has not taken yet.
struct Queue {
    state: Mutex<QueueState>,
    /// Told of every change; the stream is the only one waiting.
    changed: Notify,
}

struct QueueState {
    outputs: VecDeque<Arc<OutputMessage>>,
    ended: bool,
}

impl Queue {
    fn new() -> Queue {
        Queue {
            state: Mutex::new(QueueState {
                outputs: VecDeque::new(),
                ended: false,
            }),
            changed: Notify::new(),
        }
    }

    /// False if the stream has ended, which being too far behind does.
    fn push(&self, out: Arc<OutputMessage>) -> bool {
        let mut state = lock(&self.state);
        if state.outputs.len() >= MAX_BEHIND {
            state.ended = true;
        }
        if !state.ended {
            state.outputs.push_back(out);
        }
        self.changed.notify_one();
        !state.ended
    }

    fn end(&self) {
        lock(&self.state).ended = true;
        self.changed.notify_one();
    }

    /// The next output; `None` once the stream has ended and all it was sent
    /// before is taken. Cancel safe.
    async fn next(&self) -> Option<Arc<OutputMessage>> {
        loop {
            {
                let mut state = lock(&self.state);
                if let Some(out) = state.outputs.pop_front() {
                    return Some(out);
                }
                if state.ended {
                    return None;
                }
            }
            self.changed.notified().await;
        }
    }
}

struct Partition {
    journal: Mutex<Journal>,
    outputs: Mutex<Outputs>,
}

impl Partition {
    fn new(config: &GatewayConfig) -> Partition {
        Partition {
            journal: Mutex::new(Journal {
                window: Window::new(config),
                last_cause: None,
                waiters: Registry::new(),
                stopped: false,
            }),
            outputs: Mutex::new(Outputs {
                window: Window::new(config),
                waiters: Registry::new(),
                agent_streams: Registry::new(),
                type_streams: Registry::new(),
                stopped: false,
            }),
        }
    }

    /// Ends every wait and stream; none is registered afterwards.
    fn stop(&self) {
        let mut journal = lock(&self.journal);
        journal.stopped = true;
        // Dropping a waiter's sender ends its wait.
        journal.waiters.entries.clear();
        drop(journal);
        let mut outputs = lock(&self.outputs);
        outputs.stopped = true;
        outputs.waiters.entries.clear();
        let agents = outputs.agent_streams.entries.drain().flat_map(|e| e.1);
        agents.for_each(|(_, s)| s.queue.end());
        let types = outputs.type_streams.entries.drain().flat_map(|e| e.1);
        types.for_each(|(_, s)| s.queue.end());
    }
}

/// One served agent type.
struct TypeHub {
    agent_type: String,
    partitions: Vec<Partition>,
    /// Followers not open.
    down: AtomicUsize,
    /// Whether every follower was open once.
    was_ready: AtomicBool,
}

impl TypeHub {
    fn ready(&self) -> bool {
        self.down.load(Ordering::SeqCst) == 0
    }

    /// Counts one follower as open until the guard is dropped.
    fn follower_open(&self) -> impl Drop + '_ {
        if self.down.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.was_ready.store(true, Ordering::SeqCst);
        }
        OnDrop(|| {
            self.down.fetch_add(1, Ordering::SeqCst);
        })
    }
}

/// A limited number of open waits or streams, and their gauge.
struct Slots {
    free: Arc<Semaphore>,
    gauge: &'static str,
}

/// One open wait or stream, until dropped.
struct Slot {
    _permit: OwnedSemaphorePermit,
    gauge: &'static str,
}

impl Slots {
    fn new(max: usize, gauge: &'static str) -> Slots {
        Slots {
            free: Arc::new(Semaphore::new(max.min(Semaphore::MAX_PERMITS))),
            gauge,
        }
    }

    fn take(&self) -> Result<Slot, WaitError> {
        let permit = Arc::clone(&self.free).try_acquire_owned();
        let permit = permit.map_err(|_| WaitError::Overloaded)?;
        metrics::gauge!(self.gauge).increment(1.0);
        Ok(Slot {
            _permit: permit,
            gauge: self.gauge,
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        metrics::gauge!(self.gauge).decrement(1.0);
    }
}

/// The followers of every served agent type, and who waits for what they
/// deliver. Dropping it ends the followers.
pub(crate) struct Hub {
    types: HashMap<String, Arc<TypeHub>>,
    waits: Slots,
    streams: Slots,
    stopped: AtomicBool,
    followers: Mutex<JoinSet<()>>,
}

impl Hub {
    /// Starts following every partition of `config.types`. Returns before the
    /// followers are open: one that cannot be opened is retried, and its type
    /// is not [`Hub::ready`] until then. Fails with [`GatewayError::Storage`]
    /// if storage does not say how many partitions a type has.
    pub(crate) async fn start(
        storage: Arc<dyn Storage>,
        config: &GatewayConfig,
    ) -> Result<Arc<Hub>, GatewayError> {
        let mut types = HashMap::new();
        for agent_type in &config.types {
            let count = storage.partition_count(agent_type).await;
            let count = count.map_err(GatewayError::Storage)?;
            let partitions: Vec<_> = (0..count).map(|_| Partition::new(config)).collect();
            let hub = TypeHub {
                agent_type: agent_type.clone(),
                down: AtomicUsize::new(2 * partitions.len()),
                was_ready: AtomicBool::new(false),
                partitions,
            };
            types.insert(agent_type.clone(), Arc::new(hub));
        }
        let mut followers = JoinSet::new();
        for hub in types.values() {
            for partition in 0..hub.partitions.len() {
                for kind in [Followed::Journal, Followed::Outputs] {
                    let task = FollowTask {
                        storage: Arc::clone(&storage),
                        hub: Arc::clone(hub),
                        kind,
                        partition,
                        backoff: Backoff::new(config),
                        failures: Failures::default(),
                        // Not 0: the task would never rest.
                        trim_every: config.window_age.max(Duration::from_secs(1)),
                    };
                    followers.spawn(task.run());
                }
            }
        }
        Ok(Arc::new(Hub {
            types,
            waits: Slots::new(config.max_waits, OPEN_WAITS),
            streams: Slots::new(config.max_streams, OPEN_STREAMS),
            stopped: AtomicBool::new(false),
            followers: Mutex::new(followers),
        }))
    }

    /// Whether every follower of every type is open.
    pub(crate) fn all_ready(&self) -> bool {
        !self.is_stopped() && self.types.values().all(|hub| hub.ready())
    }

    /// Whether every type has been ready once, also if it no longer is.
    pub(crate) fn was_ready(&self) -> bool {
        let mut types = self.types.values();
        types.all(|hub| hub.was_ready.load(Ordering::SeqCst))
    }

    /// Whether [`Hub::shutdown`] was called. A stream may still hold outputs
    /// from before it.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }

    /// Ends the open waits with [`WaitError::ShuttingDown`], the streams and
    /// the followers. Later waits end the same way. Does not wait for the
    /// followers' tasks: a storage call may take its time to give up.
    pub(crate) async fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        lock(&self.followers).abort_all();
        for hub in self.types.values() {
            hub.partitions.iter().for_each(Partition::stop);
        }
    }
}

impl Hub {
    /// Whether every follower of the type is open; false for a type that is
    /// not served.
    #[cfg(test)]
    pub(crate) fn ready(&self, agent_type: &str) -> bool {
        self.open_type(agent_type).is_ok()
    }

    fn open_type(&self, agent_type: &str) -> Result<&Arc<TypeHub>, WaitError> {
        if self.is_stopped() {
            return Err(WaitError::ShuttingDown);
        }
        let hub = self.types.get(agent_type).filter(|hub| hub.ready());
        hub.ok_or(WaitError::NotReady)
    }

    /// A place among the open waits, to be taken before the command is sent:
    /// whatever refuses a wait refuses it here, when nothing is stored yet.
    /// Dropping it frees the place, used or not.
    pub(crate) fn reserve(&self, agent_type: &str) -> Result<Waiting, WaitError> {
        let hub = Arc::clone(self.open_type(agent_type)?);
        let slot = self.waits.take()?;
        Ok(Waiting { hub, _slot: slot })
    }

    /// Live outputs: of one agent (`Some`), in sequence order, or of the
    /// whole type (`None`), each agent's in sequence order.
    ///
    /// `after_seq` resumes the stream of one agent, and is ignored for a
    /// type: if the window holds an output of the agent at or below it, the
    /// stream starts with the later ones in the window; otherwise with
    /// [`StreamItem::Gap`]. No output at or below it is yielded.
    pub(crate) fn subscribe(
        &self,
        agent_type: &str,
        agent_id: Option<&str>,
        after_seq: Option<u64>,
    ) -> Result<OutputStream, WaitError> {
        let hub = self.open_type(agent_type)?;
        let slot = self.streams.take()?;
        // Dropped on an early return, it takes its registrations back.
        let mut stream = OutputStream {
            hub: Arc::clone(hub),
            agent_id: agent_id.map(str::to_owned),
            registered: Vec::new(),
            gap: false,
            replay: VecDeque::new(),
            queue: Arc::new(Queue::new()),
            _slot: slot,
        };
        let subscriber = |after_seq| Subscriber {
            after_seq,
            queue: Arc::clone(&stream.queue),
        };
        let Some(agent_id) = agent_id else {
            for (index, partition) in hub.partitions.iter().enumerate() {
                let mut outputs = lock(&partition.outputs);
                if outputs.stopped {
                    return Err(WaitError::ShuttingDown);
                }
                let id = outputs.type_streams.add((), subscriber(0));
                stream.registered.push((index, id));
            }
            return Ok(stream);
        };
        // A type set up in storage has at least one partition.
        let index = partition_for(agent_id, hub.partitions.len() as i32) as usize;
        let mut outputs = lock(&hub.partitions[index].outputs);
        if outputs.stopped {
            return Err(WaitError::ShuttingDown);
        }
        if let Some(after_seq) = after_seq {
            let mut held = outputs.window.iter().filter(|out| out.agent_id == agent_id);
            // In sequence order: the first tells how far back it reaches.
            match held.next() {
                Some(first) if first.seq <= after_seq => {
                    stream.replay = held.filter(|o| o.seq > after_seq).cloned().collect();
                }
                _ => stream.gap = true,
            }
        }
        let subscriber = subscriber(after_seq.unwrap_or(0));
        let id = outputs.agent_streams.add(agent_id.to_owned(), subscriber);
        stream.registered.push((index, id));
        drop(outputs);
        Ok(stream)
    }
}

/// A request's place among the open waits ([`Hub::reserve`]). It waits for
/// one thing at a time.
///
/// Its waits do not ask whether the followers are open: a follower that has
/// failed since goes on where it stopped, and a wait outlives that.
pub(crate) struct Waiting {
    hub: Arc<TypeHub>,
    _slot: Slot,
}

impl Waiting {
    /// `partition` is one storage has just stored a command in. One added
    /// since the gateway started is not followed.
    fn partition(&self, partition: i32) -> Result<&Partition, WaitError> {
        let index = usize::try_from(partition).ok();
        let found = index.and_then(|index| self.hub.partitions.get(index));
        found.ok_or(WaitError::NotReady)
    }

    /// The outcome of the command stored at (`partition`, `offset`) for
    /// `agent_id`: from the window, or as soon as its record is delivered.
    ///
    /// A command decided longer ago than the window reaches, or
    /// dead-lettered, ends in [`WaitError::Timeout`].
    pub(crate) async fn outcome(
        &mut self,
        agent_id: &str,
        partition: i32,
        offset: i64,
        deadline: Instant,
    ) -> Result<Outcome, WaitError> {
        let state = &self.partition(partition)?.journal;
        let (id, told) = {
            let mut journal = lock(state);
            if journal.stopped {
                return Err(WaitError::ShuttingDown);
            }
            let decided = journal
                .window
                .iter()
                .find(|d| d.cause == (partition, offset) && d.agent_id == agent_id);
            if let Some(decision) = decided {
                return Ok(decision.outcome());
            }
            let (tell, told) = oneshot::channel();
            let waiter = OutcomeWaiter {
                agent_id: agent_id.to_owned(),
                partition,
                tell,
            };
            (journal.waiters.add(offset, waiter), told)
        };
        let _registered = OnDrop(|| lock(state).waiters.remove(&offset, id));
        wait(told, deadline).await
    }

    /// The agent's first output with a sequence number above `after_seq`:
    /// from the window, or as soon as it is delivered. If the window has
    /// dropped the first one, the first it still holds.
    pub(crate) async fn output_after(
        &mut self,
        agent_id: &str,
        partition: i32,
        after_seq: u64,
        deadline: Instant,
    ) -> Result<OutputMessage, WaitError> {
        let state = &self.partition(partition)?.outputs;
        let (id, told) = {
            let mut outputs = lock(state);
            if outputs.stopped {
                return Err(WaitError::ShuttingDown);
            }
            let found = outputs
                .window
                .iter()
                .find(|out| out.seq > after_seq && out.agent_id == agent_id);
            if let Some(out) = found {
                let out = Arc::clone(out);
                // Copied without the lock: the follower need not wait for it.
                drop(outputs);
                return Ok(Arc::unwrap_or_clone(out));
            }
            let (tell, told) = oneshot::channel();
            let waiter = OutputWaiter { after_seq, tell };
            (outputs.waiters.add(agent_id.to_owned(), waiter), told)
        };
        let _registered = OnDrop(|| lock(state).waiters.remove(agent_id, id));
        wait(told, deadline).await.map(Arc::unwrap_or_clone)
    }
}

/// Waits for `told` until `deadline`. Its sender is dropped only by
/// [`Partition::stop`].
async fn wait<T>(told: oneshot::Receiver<T>, deadline: Instant) -> Result<T, WaitError> {
    tokio::select! {
        biased;
        result = told => result.map_err(|_| WaitError::ShuttingDown),
        () = sleep_until(deadline) => Err(WaitError::Timeout),
    }
}

/// Outputs as they are committed ([`Hub::subscribe`]). It ends when its
/// reader falls more than [`MAX_BEHIND`] outputs behind or the gateway stops.
pub(crate) struct OutputStream {
    hub: Arc<TypeHub>,
    agent_id: Option<String>,
    /// The partitions it is registered in, and its id in each.
    registered: Vec<(usize, u64)>,
    gap: bool,
    /// From the window, before what is in `queue`.
    replay: VecDeque<Arc<OutputMessage>>,
    queue: Arc<Queue>,
    _slot: Slot,
}

impl OutputStream {
    /// The next item; `None` once the stream has ended. Cancel safe.
    pub(crate) async fn next(&mut self) -> Option<StreamItem> {
        if std::mem::take(&mut self.gap) {
            return Some(StreamItem::Gap);
        }
        let out = match self.replay.pop_front() {
            Some(out) => out,
            None => self.queue.next().await?,
        };
        Some(StreamItem::Output(Arc::unwrap_or_clone(out)))
    }
}

impl Drop for OutputStream {
    fn drop(&mut self) {
        for (index, id) in &self.registered {
            let mut outputs = lock(&self.hub.partitions[*index].outputs);
            match &self.agent_id {
                Some(agent_id) => outputs.agent_streams.remove(agent_id, *id),
                None => outputs.type_streams.remove(&(), *id),
            }
        }
    }
}

/// What a follower follows.
#[derive(Debug, Clone, Copy)]
enum Followed {
    Journal,
    Outputs,
}

impl Followed {
    fn as_str(self) -> &'static str {
        match self {
            Followed::Journal => "journal",
            Followed::Outputs => "outputs",
        }
    }
}

enum Follower {
    Journal(Box<dyn JournalFollow>),
    Outputs(Box<dyn OutputFollow>),
}

impl Follower {
    /// Waits for records and feeds them to `partition`. Cancel safe: nothing
    /// is awaited once they are taken.
    async fn deliver(&mut self, partition: &Partition) -> Result<(), StorageError> {
        match self {
            Follower::Journal(follower) => {
                let records = follower.next(BATCH).await?;
                lock(&partition.journal).feed(records);
            }
            Follower::Outputs(follower) => {
                let records = follower.next(BATCH).await?;
                lock(&partition.outputs).feed(records);
            }
        }
        Ok(())
    }

    /// Where a follower that replaces this one starts.
    fn resume(&self) -> FollowFrom {
        FollowFrom::After(match self {
            Follower::Journal(follower) => follower.next_offset() - 1,
            Follower::Outputs(follower) => follower.next_offset() - 1,
        })
    }
}

/// The pause after a failure: doubles up to a cap until reset.
struct Backoff {
    next: Duration,
    first: Duration,
    max: Duration,
}

impl Backoff {
    fn new(config: &GatewayConfig) -> Backoff {
        Backoff {
            next: config.follower_backoff,
            first: config.follower_backoff,
            max: config.max_follower_backoff,
        }
    }

    fn reset(&mut self) {
        self.next = self.first;
    }

    async fn pause(&mut self) {
        let pause = self.next.min(self.max);
        self.next = pause.saturating_mul(2);
        sleep(pause).await;
    }
}

/// When a follower's failures were last logged.
#[derive(Default)]
struct Failures {
    warned: Option<Instant>,
    /// Failures since then.
    unlogged: u64,
    /// Whether the last line logged was a warning.
    failing: bool,
}

/// One follower, kept open: owns it and feeds its partition.
struct FollowTask {
    storage: Arc<dyn Storage>,
    hub: Arc<TypeHub>,
    kind: Followed,
    partition: usize,
    backoff: Backoff,
    failures: Failures,
    trim_every: Duration,
}

impl FollowTask {
    async fn run(mut self) {
        let hub = Arc::clone(&self.hub);
        let mut from = FollowFrom::End;
        loop {
            let mut follower = match self.open(from).await {
                Ok(follower) => follower,
                Err(e) => {
                    self.failed("cannot open a follower", &e);
                    self.backoff.pause().await;
                    continue;
                }
            };
            if from != FollowFrom::End {
                metrics::counter!(RESTARTS, "agent_type" => hub.agent_type.clone()).increment(1);
            }
            self.recovered();
            let open = hub.follower_open();
            self.follow(&mut follower, &hub.partitions[self.partition])
                .await;
            // Exact also if it returned nothing; `End` would skip what was
            // committed since it was opened.
            from = follower.resume();
            drop(open);
            drop(follower);
            self.backoff.pause().await;
        }
    }

    async fn open(&self, from: FollowFrom) -> Result<Follower, StorageError> {
        let (agent_type, partition) = (&self.hub.agent_type, self.partition as i32);
        Ok(match self.kind {
            Followed::Journal => {
                let follower = self.storage.follow_journal(agent_type, partition, from);
                Follower::Journal(follower.await?)
            }
            Followed::Outputs => {
                let follower = self.storage.follow_outputs(agent_type, partition, from);
                Follower::Outputs(follower.await?)
            }
        })
    }

    /// Feeds `partition` until `follower` fails twice in a row: with neither
    /// records nor a quiet `trim_every` between. One failure can be a lost
    /// connection, after which the same follower goes on.
    async fn follow(&mut self, follower: &mut Follower, partition: &Partition) {
        let mut failed = false;
        loop {
            let delivered = tokio::select! {
                delivered = follower.deliver(partition) => delivered,
                // Nothing comes, no error either: the follower is well, and
                // errors far apart must not add up. What is too old is let go
                // of all the same.
                () = sleep(self.trim_every) => {
                    match self.kind {
                        Followed::Journal => lock(&partition.journal).window.trim(),
                        Followed::Outputs => lock(&partition.outputs).window.trim(),
                    }
                    failed = false;
                    self.backoff.reset();
                    self.recovered();
                    continue;
                }
            };
            match delivered {
                Ok(()) => {
                    failed = false;
                    self.backoff.reset();
                    self.recovered();
                }
                Err(e) => {
                    self.failed("a follower failed", &e);
                    if failed {
                        return;
                    }
                    failed = true;
                    self.backoff.pause().await;
                }
            }
        }
    }

    /// Logs a failure, at most one per [`WARN_EVERY`]. Never the error's
    /// text: it is the backend's.
    fn failed(&mut self, what: &'static str, error: &StorageError) {
        self.failures.unlogged += 1;
        let now = Instant::now();
        let warned = self.failures.warned;
        if warned.is_some_and(|at| now.duration_since(at) < WARN_EVERY) {
            return;
        }
        let category = match error {
            StorageError::Config(_) => "configuration",
            StorageError::LayoutMismatch { .. } => "layout",
            _ => "storage",
        };
        tracing::warn!(
            agent_type = %self.hub.agent_type,
            kind = self.kind.as_str(),
            partition = self.partition,
            category,
            failures = self.failures.unlogged,
            "{what}; trying again"
        );
        self.failures = Failures {
            warned: Some(now),
            unlogged: 0,
            failing: true,
        };
    }

    /// Logs that the follower goes on, once after a logged failure.
    fn recovered(&mut self) {
        if std::mem::take(&mut self.failures.failing) {
            tracing::info!(
                agent_type = %self.hub.agent_type,
                kind = self.kind.as_str(),
                partition = self.partition,
                "following again"
            );
        }
    }
}

#[cfg(test)]
mod tests {

    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::testing::{BACKEND_TEXT, Logged, MARKER, Scripted, What, record, rejection};

    const TYPE: &str = "counter";

    fn config() -> GatewayConfig {
        GatewayConfig {
            types: vec![TYPE.to_owned()],
            ..GatewayConfig::default()
        }
    }

    /// Waits (on the test's clock) until `done`.
    async fn until(done: impl Fn() -> bool) {
        let waited = timeout(Duration::from_secs(20), async {
            while !done() {
                sleep(Duration::from_millis(1)).await;
            }
        });
        waited.await.expect("it did not happen");
    }

    async fn start(storage: &Arc<Scripted>, config: &GatewayConfig) -> Arc<Hub> {
        let storage: Arc<dyn Storage> = Arc::clone(storage) as _;
        let hub = Hub::start(storage, config).await.unwrap();
        until(|| hub.all_ready()).await;
        hub
    }

    /// Reserves and waits for the outcome of agent `a`'s command.
    async fn outcome(
        hub: &Hub,
        partition: i32,
        offset: i64,
        deadline: Instant,
    ) -> Result<Outcome, WaitError> {
        let mut waiting = hub.reserve(TYPE)?;
        waiting.outcome("a", partition, offset, deadline).await
    }

    /// Reserves and waits for agent `a`'s next output in partition 0.
    async fn output_after(
        hub: &Hub,
        after_seq: u64,
        deadline: Instant,
    ) -> Result<OutputMessage, WaitError> {
        let mut waiting = hub.reserve(TYPE)?;
        waiting.output_after("a", 0, after_seq, deadline).await
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    fn journal(hub: &Hub, partition: usize) -> MutexGuard<'_, Journal> {
        lock(&hub.types[TYPE].partitions[partition].journal)
    }

    fn outputs(hub: &Hub, partition: usize) -> MutexGuard<'_, Outputs> {
        lock(&hub.types[TYPE].partitions[partition].outputs)
    }

    /// Waits for the outcome of agent `a`'s command at partition 0, `offset`.
    fn wait(hub: &Arc<Hub>, offset: i64) -> tokio::task::JoinHandle<Result<Outcome, WaitError>> {
        let hub = Arc::clone(hub);
        tokio::spawn(async move { outcome(&hub, 0, offset, soon()).await })
    }

    /// The unlabelled values of the metrics. A snapshot takes them back to 0,
    /// so what they were is kept here.
    struct Metrics(Snapshotter, HashMap<String, f64>);

    impl Metrics {
        fn value(&mut self, name: &str) -> f64 {
            for (key, _, _, value) in self.0.snapshot().into_vec() {
                let change = match value {
                    DebugValue::Gauge(v) => v.into_inner(),
                    DebugValue::Counter(n) => n as f64,
                    DebugValue::Histogram(_) => continue,
                };
                *self.1.entry(key.key().name().to_owned()).or_default() += change;
            }
            self.1.get(name).copied().unwrap_or_default()
        }
    }

    /// The sequence number of the next item, which must be an output.
    async fn seq(stream: &mut OutputStream) -> u64 {
        match timeout(Duration::from_secs(10), stream.next()).await {
            Ok(Some(StreamItem::Output(out))) => out.seq,
            other => panic!("no output: {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn outcome_already_in_the_window_resolves_at_once() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        storage.journal(TYPE, 0, record("a", 7, Kind::InputReceived, (0, 40)));
        until(|| journal(&hub, 0).window.records.len() == 1).await;
        // A deadline that has passed: nothing is waited for.
        let now = Instant::now();
        let outcome = outcome(&hub, 0, 40, now).await;
        assert_eq!(outcome, Ok(Outcome::Accepted { seq: 7 }));
        assert_eq!(Instant::now(), now);
    }

    #[tokio::test(start_paused = true)]
    async fn outcome_arriving_later_resolves_the_wait() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let (one, two) = (wait(&hub, 40), wait(&hub, 40));
        until(|| journal(&hub, 0).waiters.len() == 2).await;
        storage.journal(TYPE, 0, record("a", 6, Kind::InputReceived, (0, 38)));
        storage.journal(TYPE, 0, record("a", 7, Kind::InputReceived, (0, 40)));
        assert_eq!(one.await.unwrap(), Ok(Outcome::Accepted { seq: 7 }));
        assert_eq!(two.await.unwrap(), Ok(Outcome::Accepted { seq: 7 }));
        assert_eq!(journal(&hub, 0).waiters.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn registration_racing_the_record_resolves_exactly_once() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let (max_waits, window) = (config().max_waits, config().window_records);
        for i in 0..1_000_i64 {
            let feed = {
                let storage = Arc::clone(&storage);
                tokio::spawn(async move {
                    // Spreads the record over the time the wait registers in.
                    for _ in 0..(i % 8) * 50 {
                        std::hint::spin_loop();
                    }
                    storage.journal(TYPE, 0, record("a", i as u64, Kind::InputReceived, (0, i)));
                })
            };
            let outcome = wait(&hub, i).await.unwrap();
            assert_eq!(outcome, Ok(Outcome::Accepted { seq: i as u64 }), "{i}");
            feed.await.unwrap();
        }
        assert!(window >= 1_000);
        assert_eq!(journal(&hub, 0).window.records.len(), 1_000);
        assert_eq!(journal(&hub, 0).waiters.len(), 0);
        assert_eq!(hub.waits.free.available_permits(), max_waits);
    }

    #[tokio::test(start_paused = true)]
    async fn first_record_with_the_cause_decides() {
        let storage = Scripted::new(2);
        let hub = start(&storage, &config()).await;
        let refused = |reason: &str| Outcome::Rejected {
            reason: reason.to_owned(),
        };
        // (first record, then an event of the same step, outcome)
        let cases = [
            (
                rejection("a", 1, (0, 10), "duplicate_command"),
                Outcome::Duplicate,
            ),
            (rejection("a", 2, (0, 11), "agent"), refused("agent")),
            (
                rejection("a", 3, (0, 12), "enc:c2VhbGVk"),
                refused("sealed"),
            ),
            (
                record("a", 4, Kind::InputReceived, (0, 13)),
                Outcome::Accepted { seq: 4 },
            ),
            (
                record("a", 6, Kind::Erased, (0, 14)),
                Outcome::Accepted { seq: 6 },
            ),
        ];
        // Once waited for, once found in the window.
        let mut waits = Vec::new();
        for offset in 10..15 {
            waits.push(wait(&hub, offset));
        }
        until(|| journal(&hub, 0).waiters.len() == 5).await;
        // Another agent, with the same offset in another partition.
        storage.journal(TYPE, 1, rejection("b", 1, (1, 13), "agent"));
        for (env, _) in &cases {
            let cause = env.cause.clone().unwrap();
            storage.journal(TYPE, 0, env.clone());
            let at = (cause.partition, cause.offset);
            storage.journal(TYPE, 0, record("a", env.seq + 1, Kind::Event, at));
        }
        for (wait, (_, expected)) in waits.into_iter().zip(&cases) {
            assert_eq!(wait.await.unwrap().as_ref(), Ok(expected));
        }
        for (offset, (_, expected)) in (10..).zip(&cases) {
            let outcome = outcome(&hub, 0, offset, soon()).await;
            assert_eq!(outcome.as_ref(), Ok(expected));
        }
        until(|| journal(&hub, 1).window.records.len() == 1).await;
        let other = outcome(&hub, 1, 13, soon()).await;
        assert_eq!(other, Err(WaitError::Timeout), "another agent's record");
    }

    /// A window that has dropped a step's first record does not take the
    /// step's next record for the first.
    #[tokio::test(start_paused = true)]
    async fn later_record_of_a_step_never_decides() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        storage.journal(TYPE, 0, rejection("a", 1, (0, 10), "agent"));
        until(|| journal(&hub, 0).window.records.len() == 1).await;
        sleep(Duration::from_secs(61)).await;
        storage.journal(TYPE, 0, record("a", 2, Kind::MessageSent, (0, 10)));
        storage.journal(TYPE, 0, record("a", 3, Kind::InputReceived, (0, 11)));
        let next = outcome(&hub, 0, 11, soon()).await;
        assert_eq!(next, Ok(Outcome::Accepted { seq: 3 }));
        let old = outcome(&hub, 0, 10, soon()).await;
        assert_eq!(old, Err(WaitError::Timeout));
    }

    #[tokio::test(start_paused = true)]
    async fn wait_times_out_at_its_deadline() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let deadline = Instant::now() + Duration::from_secs(3);
        let outcome = outcome(&hub, 0, 40, deadline).await;
        assert_eq!(outcome, Err(WaitError::Timeout));
        assert_eq!(Instant::now(), deadline);
        let output = output_after(&hub, 1, deadline).await;
        assert_eq!(output.unwrap_err(), WaitError::Timeout);
        assert_eq!(journal(&hub, 0).waiters.len(), 0);
        assert_eq!(outputs(&hub, 0).waiters.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn window_drops_by_count_and_by_age() {
        let storage = Scripted::new(1);
        let config = GatewayConfig {
            window_records: 2,
            ..config()
        };
        let hub = start(&storage, &config).await;
        for i in 1..=3 {
            storage.journal(TYPE, 0, record("a", i, Kind::InputReceived, (0, i as i64)));
            storage.output(TYPE, 0, "a", i);
        }
        until(|| outputs(&hub, 0).window.records.len() == 2).await;
        let now = Instant::now;
        let outcome = async |offset| outcome(&hub, 0, offset, now()).await;
        assert_eq!(outcome(1).await, Err(WaitError::Timeout));
        assert_eq!(outcome(2).await, Ok(Outcome::Accepted { seq: 2 }));
        assert_eq!(outcome(3).await, Ok(Outcome::Accepted { seq: 3 }));
        let first = output_after(&hub, 0, now()).await;
        assert_eq!(first.unwrap().seq, 2);

        sleep(config.window_age - Duration::from_secs(1)).await;
        assert_eq!(outcome(3).await, Ok(Outcome::Accepted { seq: 3 }));
        sleep(Duration::from_secs(1)).await;
        assert_eq!(outcome(3).await, Err(WaitError::Timeout));
        // Outputs are let go without anyone asking for them.
        sleep(config.window_age).await;
        assert_eq!(outputs(&hub, 0).window.records.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn window_holds_no_payloads() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        // The reason of such a record is a provider's text, not a code.
        let failed = Envelope {
            reason: Some("provider-text".to_owned()),
            ..record("agent-key", 1, Kind::LlmFailed, (0, 1))
        };
        storage.journal(TYPE, 0, failed);
        storage.journal(TYPE, 0, rejection("agent-key", 2, (0, 2), "agent"));
        storage.output(TYPE, 0, "agent-key", 3);
        until(|| journal(&hub, 0).window.records.len() == 2).await;
        until(|| outputs(&hub, 0).window.records.len() == 1).await;
        // Every field there is: a payload would need a new one.
        for (_, decision) in &journal(&hub, 0).window.records {
            let Decision {
                agent_id,
                seq: _,
                cause: _,
                rejection,
            } = decision;
            assert_eq!(agent_id, "agent-key");
            assert!(matches!(rejection.as_deref(), None | Some("agent")));
        }
        let mut stream = hub.subscribe(TYPE, Some("agent-key"), Some(2)).unwrap();
        storage.output(TYPE, 0, "agent-key", 4);
        let gap = stream.next().await;
        let output = stream.next().await;
        let shown = format!(
            "{:?} {:?} {gap:?} {output:?}",
            journal(&hub, 0).window,
            outputs(&hub, 0).window
        );
        let marker = std::str::from_utf8(MARKER).unwrap();
        for secret in [marker, &format!("{MARKER:?}"), "agent-key", "provider-text"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failed_follower_resumes_and_open_waits_still_resolve() {
        let recorder = DebuggingRecorder::new();
        let mut metrics = Metrics(recorder.snapshotter(), HashMap::new());
        let _guard = metrics::set_default_local_recorder(&recorder);
        let storage = Scripted::new(1);
        // Offsets 0 and 2 are before the end the followers open at: 4.
        for i in 0..2 {
            storage.journal(TYPE, 0, record("a", i, Kind::InputReceived, (0, i as i64)));
        }
        let hub = start(&storage, &config()).await;
        let open = wait(&hub, 40);
        until(|| journal(&hub, 0).waiters.len() == 1).await;
        // It fails for good having returned nothing; the record is committed
        // while no follower is open.
        storage.refuse_open(TYPE, What::Journal, 0, true);
        storage.fail_next(TYPE, What::Journal, 0, 2);
        until(|| !hub.ready(TYPE)).await;
        storage.journal(TYPE, 0, record("a", 7, Kind::InputReceived, (0, 40)));
        sleep(Duration::from_secs(1)).await;
        assert!(!open.is_finished());
        storage.refuse_open(TYPE, What::Journal, 0, false);
        assert_eq!(open.await.unwrap(), Ok(Outcome::Accepted { seq: 7 }));

        let opens = storage.opens(TYPE, What::Journal, 0);
        assert!(opens.len() > 2, "{opens:?}");
        assert_eq!(opens[0].1, FollowFrom::End);
        for (_, from) in &opens[1..] {
            assert_eq!(*from, FollowFrom::After(3));
        }
        // Only the open that succeeded is a restart.
        assert_eq!(metrics.value(RESTARTS), 1.0);
    }

    #[tokio::test(start_paused = true)]
    async fn follower_that_never_opened_is_retried_at_the_end() {
        let storage = Scripted::new(1);
        storage.refuse_open(TYPE, What::Outputs, 0, true);
        let hub = Hub::start(Arc::clone(&storage) as _, &config())
            .await
            .unwrap();
        sleep(Duration::from_secs(20)).await;
        assert!(!hub.all_ready() && !hub.was_ready());
        let opens = storage.opens(TYPE, What::Outputs, 0);
        assert!(opens.iter().all(|(_, from)| *from == FollowFrom::End));
        // 100 ms, doubled to 5 s.
        let pauses: Vec<u128> = opens
            .windows(2)
            .map(|pair| (pair[1].0 - pair[0].0).as_millis())
            .collect();
        assert_eq!(pauses, [100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000]);
        storage.refuse_open(TYPE, What::Outputs, 0, false);
        until(|| hub.all_ready() && hub.was_ready()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn not_ready_while_a_follower_is_down() {
        let storage = Scripted::new(2);
        let config = GatewayConfig {
            types: vec![TYPE.to_owned(), "ledger".to_owned()],
            ..config()
        };
        let hub = start(&storage, &config).await;
        // One error: the follower is asked again and nothing is reopened.
        storage.fail_next(TYPE, What::Outputs, 1, 1);
        until(|| storage.failures_left(TYPE, What::Outputs, 1) == 0).await;
        for _ in 0..500 {
            assert!(hub.ready(TYPE));
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(storage.opens(TYPE, What::Outputs, 1).len(), 1);
        storage.output(TYPE, 1, "b", 1);
        until(|| outputs(&hub, 1).window.records.len() == 1).await;

        storage.refuse_open(TYPE, What::Outputs, 1, true);
        storage.fail_next(TYPE, What::Outputs, 1, 2);
        until(|| !hub.ready(TYPE)).await;
        assert!(hub.ready("ledger") && !hub.all_ready() && hub.was_ready());
        assert!(!hub.ready("no-such-type"));
        let outcome = outcome(&hub, 0, 1, soon()).await;
        assert_eq!(outcome, Err(WaitError::NotReady));
        let output = output_after(&hub, 1, soon()).await;
        assert_eq!(output.unwrap_err(), WaitError::NotReady);
        let stream = hub.subscribe(TYPE, None, None);
        assert_eq!(stream.err(), Some(WaitError::NotReady));

        storage.refuse_open(TYPE, What::Outputs, 1, false);
        until(|| hub.all_ready()).await;
        assert!(hub.subscribe(TYPE, None, None).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn errors_apart_on_a_quiet_partition_do_not_add_up() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        for _ in 0..8 {
            storage.fail_next(TYPE, What::Outputs, 0, 1);
            // More than a window age, in steps no pause fits between.
            for _ in 0..1_220 {
                sleep(Duration::from_millis(50)).await;
                assert!(hub.ready(TYPE));
            }
            assert_eq!(storage.failures_left(TYPE, What::Outputs, 0), 0);
        }
        assert_eq!(storage.opens(TYPE, What::Outputs, 0).len(), 1);
        // The pause after an error is the first one again.
        storage.fail_next(TYPE, What::Outputs, 0, 1);
        storage.output(TYPE, 0, "a", 1);
        let deadline = Instant::now() + Duration::from_millis(150);
        let out = output_after(&hub, 0, deadline).await;
        assert_eq!(out.map(|out| out.seq), Ok(1));
    }

    #[tokio::test(start_paused = true)]
    async fn journal_resumes_after_what_was_delivered() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        // At offsets 0 and 2.
        for i in 1..=2 {
            storage.journal(TYPE, 0, record("a", i, Kind::InputReceived, (0, i as i64)));
        }
        until(|| journal(&hub, 0).window.records.len() == 2).await;
        let open = wait(&hub, 3);
        until(|| journal(&hub, 0).waiters.len() == 1).await;
        storage.refuse_open(TYPE, What::Journal, 0, true);
        storage.fail_next(TYPE, What::Journal, 0, 2);
        until(|| !hub.ready(TYPE)).await;
        for i in 3..=4 {
            storage.journal(TYPE, 0, record("a", i, Kind::InputReceived, (0, i as i64)));
        }
        storage.refuse_open(TYPE, What::Journal, 0, false);
        assert_eq!(open.await.unwrap(), Ok(Outcome::Accepted { seq: 3 }));
        until(|| journal(&hub, 0).window.records.len() >= 4).await;
        // Time for anything delivered again to arrive.
        sleep(Duration::from_secs(1)).await;
        let seqs: Vec<u64> = journal(&hub, 0).window.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, [1, 2, 3, 4]);
        assert_eq!(journal(&hub, 0).waiters.len(), 0);
        let opens = storage.opens(TYPE, What::Journal, 0);
        assert_eq!(opens[0].1, FollowFrom::End);
        assert!(opens.len() > 1, "{opens:?}");
        for (_, from) in &opens[1..] {
            assert_eq!(*from, FollowFrom::After(2));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stream_goes_on_after_a_follower_is_replaced() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let mut stream = hub.subscribe(TYPE, Some("a"), None).unwrap();
        // At offsets 0 and 2.
        for i in 1..=2 {
            storage.output(TYPE, 0, "a", i);
            assert_eq!(seq(&mut stream).await, i);
        }
        storage.refuse_open(TYPE, What::Outputs, 0, true);
        storage.fail_next(TYPE, What::Outputs, 0, 2);
        until(|| !hub.ready(TYPE)).await;
        for i in 3..=4 {
            storage.output(TYPE, 0, "a", i);
        }
        storage.refuse_open(TYPE, What::Outputs, 0, false);
        for i in 3..=4 {
            assert_eq!(seq(&mut stream).await, i);
        }
        storage.output(TYPE, 0, "a", 5);
        assert_eq!(seq(&mut stream).await, 5);
        let more = timeout(Duration::from_secs(1), stream.next()).await;
        assert!(more.is_err(), "{more:?}");
        let opens = storage.opens(TYPE, What::Outputs, 0);
        assert_eq!(opens[0].1, FollowFrom::End);
        assert!(opens.len() > 1, "{opens:?}");
        for (_, from) in &opens[1..] {
            assert_eq!(*from, FollowFrom::After(2));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn wait_cap_answers_overloaded_and_frees_on_drop() {
        let recorder = DebuggingRecorder::new();
        let mut metrics = Metrics(recorder.snapshotter(), HashMap::new());
        let _guard = metrics::set_default_local_recorder(&recorder);
        let storage = Scripted::new(1);
        let config = GatewayConfig {
            max_waits: 2,
            max_streams: 1,
            ..config()
        };
        let hub = start(&storage, &config).await;
        let first = wait(&hub, 1);
        let second = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move { output_after(&hub, 1, soon()).await })
        };
        until(|| journal(&hub, 0).waiters.len() + outputs(&hub, 0).waiters.len() == 2).await;
        assert_eq!(metrics.value(OPEN_WAITS), 2.0);
        let third = outcome(&hub, 0, 2, soon()).await;
        assert_eq!(third, Err(WaitError::Overloaded));
        // A request dropped by its client.
        first.abort();
        second.abort();
        let _ = (first.await, second.await);
        assert_eq!(journal(&hub, 0).waiters.len(), 0);
        assert_eq!(outputs(&hub, 0).waiters.len(), 0);
        assert_eq!(metrics.value(OPEN_WAITS), 0.0);
        let third = outcome(&hub, 0, 2, soon()).await;
        assert_eq!(third, Err(WaitError::Timeout));

        let stream = hub.subscribe(TYPE, None, None).unwrap();
        assert_eq!(metrics.value(OPEN_STREAMS), 1.0);
        let second = hub.subscribe(TYPE, Some("a"), None);
        assert_eq!(second.err(), Some(WaitError::Overloaded));
        drop(stream);
        assert_eq!(metrics.value(OPEN_STREAMS), 0.0);
        assert_eq!(outputs(&hub, 0).type_streams.len(), 0);
        let stream = hub.subscribe(TYPE, Some("a"), None).unwrap();
        assert_eq!(outputs(&hub, 0).agent_streams.len(), 1);
        drop(stream);
        assert_eq!(outputs(&hub, 0).agent_streams.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn reserved_place_counts_until_dropped_used_or_not() {
        let recorder = DebuggingRecorder::new();
        let mut metrics = Metrics(recorder.snapshotter(), HashMap::new());
        let _guard = metrics::set_default_local_recorder(&recorder);
        let storage = Scripted::new(1);
        let config = GatewayConfig {
            max_waits: 1,
            ..config()
        };
        let hub = start(&storage, &config).await;
        let unused = hub.reserve(TYPE).unwrap();
        assert_eq!(metrics.value(OPEN_WAITS), 1.0);
        assert_eq!(hub.reserve(TYPE).err(), Some(WaitError::Overloaded));
        drop(unused);
        assert_eq!(metrics.value(OPEN_WAITS), 0.0);

        // One place does for an outcome and then an output.
        let mut waiting = hub.reserve(TYPE).unwrap();
        storage.journal(TYPE, 0, record("a", 1, Kind::InputReceived, (0, 1)));
        storage.output(TYPE, 0, "a", 2);
        let outcome = waiting.outcome("a", 0, 1, soon()).await;
        assert_eq!(outcome, Ok(Outcome::Accepted { seq: 1 }));
        let output = waiting.output_after("a", 0, 1, soon()).await;
        assert_eq!(output.unwrap().seq, 2);
        assert_eq!(hub.reserve(TYPE).err(), Some(WaitError::Overloaded));
        assert_eq!(metrics.value(OPEN_WAITS), 1.0);
        drop(waiting);
        assert_eq!(metrics.value(OPEN_WAITS), 0.0);
        assert!(hub.reserve(TYPE).is_ok());
        assert_eq!(hub.reserve("no-such-type").err(), Some(WaitError::NotReady));
    }

    /// The command is stored by then: that a follower failed in between must
    /// not look like a refusal.
    #[tokio::test(start_paused = true)]
    async fn reserved_wait_outlives_a_failed_follower() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let mut waiting = hub.reserve(TYPE).unwrap();
        storage.refuse_open(TYPE, What::Journal, 0, true);
        storage.fail_next(TYPE, What::Journal, 0, 2);
        until(|| !hub.ready(TYPE)).await;
        assert_eq!(hub.reserve(TYPE).err(), Some(WaitError::NotReady));
        let early = Instant::now() + Duration::from_secs(1);
        let outcome = waiting.outcome("a", 0, 40, early).await;
        assert_eq!(outcome, Err(WaitError::Timeout));
        storage.journal(TYPE, 0, record("a", 7, Kind::InputReceived, (0, 40)));
        storage.refuse_open(TYPE, What::Journal, 0, false);
        let outcome = waiting.outcome("a", 0, 40, soon()).await;
        assert_eq!(outcome, Ok(Outcome::Accepted { seq: 7 }));
        assert_eq!(journal(&hub, 0).waiters.len(), 0);

        hub.shutdown().await;
        assert_eq!(hub.reserve(TYPE).err(), Some(WaitError::ShuttingDown));
        let outcome = waiting.outcome("a", 0, 41, soon()).await;
        assert_eq!(outcome, Err(WaitError::ShuttingDown));
        let output = waiting.output_after("a", 0, 7, soon()).await;
        assert_eq!(output.unwrap_err(), WaitError::ShuttingDown);
    }

    #[tokio::test(start_paused = true)]
    async fn output_after_returns_the_first_later_output_of_that_agent() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        for (agent, seq) in [("a", 3), ("b", 5), ("a", 6), ("a", 8)] {
            storage.output(TYPE, 0, agent, seq);
        }
        until(|| outputs(&hub, 0).window.records.len() == 4).await;
        // In the window.
        let out = output_after(&hub, 3, Instant::now()).await;
        let out = out.unwrap();
        assert_eq!((out.agent_id.as_str(), out.seq), ("a", 6));
        assert_eq!(out.payload, MARKER);
        // Later.
        let waiting = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move { output_after(&hub, 9, soon()).await })
        };
        until(|| outputs(&hub, 0).waiters.len() == 1).await;
        for (agent, seq) in [("b", 20), ("a", 9), ("a", 12), ("a", 13)] {
            storage.output(TYPE, 0, agent, seq);
        }
        let out = waiting.await.unwrap().unwrap();
        assert_eq!((out.agent_id.as_str(), out.seq), ("a", 12));
    }

    #[tokio::test(start_paused = true)]
    async fn stream_resumes_from_the_window_or_reports_a_gap() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        for (agent, seq) in [("b", 1), ("a", 3), ("a", 6), ("a", 8)] {
            storage.output(TYPE, 0, agent, seq);
        }
        until(|| outputs(&hub, 0).window.records.len() == 4).await;
        let subscribe = |after| hub.subscribe(TYPE, Some("a"), after).unwrap();
        let mut live = subscribe(None);
        let mut reached = subscribe(Some(3));
        let mut earlier = subscribe(Some(5));
        let mut ahead = subscribe(Some(9));
        // Whether an output between 2 and 3 was dropped is not known.
        let mut gap = subscribe(Some(2));
        for (agent, seq) in [("b", 7), ("a", 9), ("a", 11)] {
            storage.output(TYPE, 0, agent, seq);
        }
        assert_eq!(seq(&mut live).await, 9);
        for expected in [6, 8, 9, 11] {
            assert_eq!(seq(&mut reached).await, expected);
            assert_eq!(seq(&mut earlier).await, expected);
        }
        // Nothing the client has already seen is sent again.
        assert_eq!(seq(&mut ahead).await, 11);
        assert!(matches!(gap.next().await, Some(StreamItem::Gap)));
        assert_eq!(seq(&mut gap).await, 9);
    }

    #[tokio::test(start_paused = true)]
    async fn type_stream_gets_every_agents_outputs() {
        let storage = Scripted::new(3);
        let hub = start(&storage, &config()).await;
        let mut stream = hub.subscribe(TYPE, None, None).unwrap();
        for (partition, agent) in [(0, "a"), (1, "b"), (2, "c")] {
            storage.output(TYPE, partition, agent, 1);
        }
        let mut agents = Vec::new();
        for _ in 0..3 {
            match stream.next().await {
                Some(StreamItem::Output(out)) => agents.push(out.agent_id),
                other => panic!("no output: {other:?}"),
            }
        }
        agents.sort();
        assert_eq!(agents, ["a", "b", "c"]);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_subscriber_is_ended() {
        let storage = Scripted::new(2);
        let hub = start(&storage, &config()).await;
        let mut slow = hub.subscribe(TYPE, None, None).unwrap();
        let mut quick = hub.subscribe(TYPE, None, None).unwrap();
        for i in 1..=1_000 {
            storage.output(TYPE, 0, "a", i);
            assert_eq!(seq(&mut quick).await, i);
        }
        assert_eq!(outputs(&hub, 0).type_streams.len(), 2);
        storage.output(TYPE, 0, "a", 1_001);
        assert_eq!(seq(&mut quick).await, 1_001);
        until(|| outputs(&hub, 0).type_streams.len() == 1).await;
        // What it was sent before is contiguous; nothing follows it, from
        // another partition neither.
        assert_eq!(seq(&mut slow).await, 1);
        storage.output(TYPE, 1, "b", 1);
        assert_eq!(seq(&mut quick).await, 1);
        for i in 2..=1_000 {
            assert_eq!(seq(&mut slow).await, i);
        }
        assert!(slow.next().await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_ends_open_waits() {
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        let open = wait(&hub, 40);
        let output = {
            let hub = Arc::clone(&hub);
            tokio::spawn(async move { output_after(&hub, 1, soon()).await })
        };
        let mut stream = hub.subscribe(TYPE, None, None).unwrap();
        until(|| journal(&hub, 0).waiters.len() + outputs(&hub, 0).waiters.len() == 2).await;
        let now = Instant::now();
        hub.shutdown().await;
        assert_eq!(open.await.unwrap(), Err(WaitError::ShuttingDown));
        let output = output.await.unwrap();
        assert_eq!(output.unwrap_err(), WaitError::ShuttingDown);
        assert!(stream.next().await.is_none());
        assert_eq!(Instant::now(), now);
        assert!(!hub.ready(TYPE) && !hub.all_ready());
        let later = outcome(&hub, 0, 41, soon()).await;
        assert_eq!(later, Err(WaitError::ShuttingDown));
        let later = hub.subscribe(TYPE, None, None);
        assert_eq!(later.err(), Some(WaitError::ShuttingDown));
    }

    /// Also of a follower that never was open, and of one that had nothing to
    /// deliver since.
    #[tokio::test(start_paused = true)]
    async fn recovery_is_logged_after_a_failed_first_open_and_in_a_quiet_partition() {
        let logged = Logged::default();
        let _guard = logged.collect();
        let recoveries = || logged.text().matches("following again").count();
        let storage = Scripted::new(1);
        storage.refuse_open(TYPE, What::Journal, 0, true);
        let hub = Hub::start(Arc::clone(&storage) as _, &config()).await;
        let hub = hub.unwrap();
        sleep(Duration::from_secs(1)).await;
        storage.refuse_open(TYPE, What::Journal, 0, false);
        until(|| hub.all_ready()).await;
        assert_eq!(recoveries(), 1, "{}", logged.text());

        // Long enough after the first warning for another.
        sleep(WARN_EVERY).await;
        storage.fail_next(TYPE, What::Journal, 0, 1);
        until(|| storage.failures_left(TYPE, What::Journal, 0) == 0).await;
        sleep(config().window_age * 3).await;
        assert_eq!(logged.text().matches("WARN").count(), 2);
        assert_eq!(recoveries(), 2, "{}", logged.text());
        assert_eq!(
            storage.opens(TYPE, What::Journal, 0).last().unwrap().1,
            FollowFrom::End
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failures_are_logged_at_a_bounded_rate_without_backend_text() {
        let logged = Logged::default();
        let _guard = logged.collect();
        let storage = Scripted::new(1);
        let hub = start(&storage, &config()).await;
        storage.refuse_open(TYPE, What::Journal, 0, true);
        storage.fail_next(TYPE, What::Journal, 0, 2);
        sleep(Duration::from_secs(95)).await;
        let text = logged.text();
        assert_eq!(text.matches("WARN").count(), 4, "{text}");
        storage.refuse_open(TYPE, What::Journal, 0, false);
        until(|| hub.ready(TYPE)).await;
        let text = logged.text();
        assert_eq!(text.matches("INFO").count(), 1, "{text}");
        assert!(!text.contains(BACKEND_TEXT), "{text}");
        for line in text.lines() {
            for part in ["truso_gateway", "counter", "journal", "partition=0"] {
                assert!(line.contains(part), "{line}");
            }
        }
    }
}
