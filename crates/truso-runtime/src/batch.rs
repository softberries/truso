//! Collecting commands into batches, one open batch per partition.
//!
//! The runner keeps at most one open batch per partition. A command joins
//! its partition's open batch, or opens one. A batch is closed and handed to
//! the runner, to be processed in one transaction, when it holds
//! [`BatchOptions::max_commands`] commands or when
//! [`BatchOptions::max_wait`] has passed since its first command, whichever
//! comes first; time is read from the node's [`Clock`]. A partition's
//! commands stay in offset order, and since the runner processes one batch
//! at a time, a partition's batch is never processed before its earlier
//! batch has committed or failed.
//!
//! Open batches are not in any transaction. Dropping one leaves its commands
//! uncommitted, and nothing after them in its partition is committed either:
//! a partition's offset moves only when one of its batches commits, and the
//! open batch holds its latest commands. The partition's next owner (or
//! this node, after a restart) processes them from the committed offset.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use tokio::sync::watch;
use truso_journal::{CommandConsumer, CommandRecord, ConsumerEvent, DeadRecord, JournalError};

use crate::clock::Clock;

/// How many commands of one partition the runner commits in one transaction.
///
/// The default is at most 64 commands, waiting at most 5 ms for more
/// (decision 027). `max_commands: 1` (`1:0` when parsed) turns batching
/// off: each command is committed in a transaction of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchOptions {
    /// Most commands in one transaction; at least 1.
    pub max_commands: usize,
    /// Longest wait for more commands of a partition after the first command
    /// of its batch was taken. With zero, a batch closes at the next check,
    /// so it holds one command unless `max_commands` is reached first.
    pub max_wait: Duration,
}

impl Default for BatchOptions {
    fn default() -> Self {
        BatchOptions {
            max_commands: 64,
            max_wait: Duration::from_millis(5),
        }
    }
}

impl FromStr for BatchOptions {
    type Err = String;

    /// Parses `<max_commands>:<max_wait in ms>`, for example `16:20`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let expected = || format!("batch {s:?}: expected <max_commands>:<max_wait_ms>, e.g. 16:20");
        let (commands, wait) = s.split_once(':').ok_or_else(expected)?;
        let max_commands: usize = commands.trim().parse().map_err(|_| expected())?;
        let wait_ms: u64 = wait.trim().parse().map_err(|_| expected())?;
        if max_commands == 0 {
            return Err(format!("batch {s:?}: max_commands must be at least 1"));
        }
        Ok(BatchOptions {
            max_commands,
            max_wait: Duration::from_millis(wait_ms),
        })
    }
}

/// Where [`next`] takes events from: the command consumer, or a script in tests.
pub(crate) trait EventSource {
    /// The next event; must be cancel safe, as [`next`] drops it when a
    /// batch's wait runs out or the node stops.
    fn next(&mut self) -> impl Future<Output = Result<ConsumerEvent, JournalError>> + Send;

    /// A rebalance event already queued, without waiting; `None` if there
    /// is none. Taking it does not reorder commands: rebalance events are
    /// queued apart from them, and [`EventSource::next`] yields a queued
    /// rebalance event before any command as well.
    fn try_rebalance(&mut self) -> Option<ConsumerEvent>;
}

impl EventSource for &CommandConsumer {
    fn next(&mut self) -> impl Future<Output = Result<ConsumerEvent, JournalError>> + Send {
        CommandConsumer::next(self)
    }

    fn try_rebalance(&mut self) -> Option<ConsumerEvent> {
        CommandConsumer::try_rebalance(self)
    }
}

/// What the runner handles next.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// A closed batch: commands of one partition in offset order, never
    /// empty, to be processed in one transaction.
    Batch(Vec<CommandRecord>),
    /// Partitions newly assigned. `stale` commands of theirs were in open
    /// batches, taken before an earlier revocation, and were dropped: the
    /// consumer delivers the partitions again from their committed offsets.
    Assigned {
        /// The partitions.
        partitions: Vec<i32>,
        /// Commands dropped from their open batches.
        stale: usize,
    },
    /// Partitions revoked. Their open batches, `dropped` commands in all,
    /// were dropped uncommitted; their next owner processes them.
    Revoked {
        /// The partitions.
        partitions: Vec<i32>,
        /// Commands dropped from their open batches.
        dropped: usize,
    },
    /// A record to dead-letter. Its partition's open batch, if any, was
    /// handed out before it.
    Dead(DeadRecord),
    /// The `wake` time given to [`next`] has come; nothing else to handle.
    Wake,
}

/// An open batch.
struct Open {
    /// Its commands, in offset order; never empty.
    commands: Vec<CommandRecord>,
    /// When it closes, in [`Clock::monotonic`] time: `max_wait` after its
    /// first command was taken.
    deadline: Duration,
}

/// The open batches of the runner, at most one per partition.
pub(crate) struct Batches {
    opts: BatchOptions,
    open: HashMap<i32, Open>,
    /// An event to hand out after the batch handed out before it.
    held: VecDeque<Next>,
}

impl Batches {
    /// No open batches.
    pub(crate) fn new(opts: BatchOptions) -> Self {
        Batches {
            opts,
            open: HashMap::new(),
            held: VecDeque::new(),
        }
    }

    /// Adds `rec` to its partition's open batch, or opens one at `now`.
    /// Returns the batch if it is now full.
    fn push(&mut self, rec: CommandRecord, now: Duration) -> Option<Vec<CommandRecord>> {
        let p = rec.partition;
        let open = self.open.entry(p).or_insert_with(|| Open {
            commands: Vec::new(),
            deadline: now + self.opts.max_wait,
        });
        open.commands.push(rec);
        if open.commands.len() >= self.opts.max_commands {
            return self.take(p);
        }
        None
    }

    /// Removes the open batch whose deadline is earliest, if it is at or
    /// before `now`.
    fn take_due(&mut self, now: Duration) -> Option<Vec<CommandRecord>> {
        let (&p, _) = self
            .open
            .iter()
            .filter(|(_, b)| b.deadline <= now)
            .min_by_key(|(_, b)| b.deadline)?;
        self.take(p)
    }

    /// The earliest deadline of the open batches.
    fn next_deadline(&self) -> Option<Duration> {
        self.open.values().map(|b| b.deadline).min()
    }

    /// Removes partition `p`'s open batch.
    fn take(&mut self, p: i32) -> Option<Vec<CommandRecord>> {
        self.open.remove(&p).map(|b| b.commands)
    }

    /// Drops the open batches of `partitions`; returns how many commands they held.
    fn drop_all(&mut self, partitions: &[i32]) -> usize {
        partitions
            .iter()
            .filter_map(|p| self.take(*p))
            .map(|b| b.len())
            .sum()
    }

    /// Turns `event` into what the runner handles next, closing or dropping
    /// open batches as it requires. A dead record of a partition with an
    /// open batch hands out that batch first and holds the record.
    fn on_event(&mut self, event: ConsumerEvent, now: Duration) -> Option<Next> {
        match event {
            ConsumerEvent::Command(rec) => self.push(rec, now).map(Next::Batch),
            ConsumerEvent::Assigned(partitions) => Some(Next::Assigned {
                stale: self.drop_all(&partitions),
                partitions,
            }),
            ConsumerEvent::Revoked(partitions) => Some(Next::Revoked {
                dropped: self.drop_all(&partitions),
                partitions,
            }),
            ConsumerEvent::Dead(rec) => match self.take(rec.partition) {
                Some(batch) => {
                    self.held.push_back(Next::Dead(rec));
                    Some(Next::Batch(batch))
                }
                None => Some(Next::Dead(rec)),
            },
        }
    }
}

/// What the runner handles next: a rebalance event `src` already queued, a
/// held event, a batch whose wait ran out (the earliest first),
/// [`Next::Wake`] once the [`Clock::monotonic`] time `wake` has come, or the
/// result of the next event of `src`, which may fill a batch. Waits for
/// events no longer than until the earliest deadline of the open batches
/// or `wake`, whichever is earlier.
///
/// `None` once `stop` is true (or its sender is gone), checked before every
/// event and while waiting; the open batches and held events are then left
/// unprocessed, so their commands stay uncommitted. Fails if `src` fails.
pub(crate) async fn next(
    src: &mut impl EventSource,
    batches: &mut Batches,
    clock: &dyn Clock,
    wake: Option<Duration>,
    stop: &mut watch::Receiver<bool>,
) -> Option<Result<Next, JournalError>> {
    loop {
        if *stop.borrow() || stop.has_changed().is_err() {
            return None;
        }
        // A rebalance the consumer's last poll queued while a batch's wait
        // ran out is read first: a revocation drops the partition's open
        // batch before that batch could be handed out and committed by a
        // node that no longer owns the partition.
        if let Some(event) = src.try_rebalance()
            && let Some(next) = batches.on_event(event, clock.monotonic())
        {
            return Some(Ok(next));
        }
        if let Some(held) = batches.held.pop_front() {
            return Some(Ok(held));
        }
        let now = clock.monotonic();
        if let Some(batch) = batches.take_due(now) {
            return Some(Ok(Next::Batch(batch)));
        }
        if wake.is_some_and(|w| w <= now) {
            return Some(Ok(Next::Wake));
        }
        let wait = batches
            .next_deadline()
            .into_iter()
            .chain(wake)
            .min()
            .map(|d| d.saturating_sub(now));
        let deadline = async {
            match wait {
                Some(wait) => tokio::time::sleep(wait).await,
                None => std::future::pending().await,
            }
        };
        let stopped = async {
            // An error means the node is gone: stop as well.
            let _ = stop.wait_for(|s| *s).await;
        };
        let event = tokio::select! {
            biased;
            () = stopped => return None,
            event = src.next() => event,
            // The clock is read again at the top of the loop.
            () = deadline => continue,
        };
        match event {
            Ok(event) => {
                if let Some(next) = batches.on_event(event, clock.monotonic()) {
                    return Some(Ok(next));
                }
            }
            Err(e) => return Some(Err(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use truso_core::Timestamp;
    use truso_journal::DeadReason;

    use super::*;

    /// A clock that moves only when advanced; clones share one time.
    #[derive(Clone, Default)]
    struct TestClock(Arc<Mutex<Duration>>);

    impl TestClock {
        fn advance(&self, by: Duration) {
            *self.0.lock().unwrap() += by;
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> Timestamp {
            Timestamp::from_millis(0)
        }

        fn monotonic(&self) -> Duration {
            *self.0.lock().unwrap()
        }
    }

    /// One step of a [`Script`].
    enum Step {
        /// Yield this event.
        Event(ConsumerEvent),
        /// Move the clock forward, then go on.
        Advance(Duration),
        /// Queue this rebalance event, as the consumer's poll does when it
        /// runs a rebalance callback, then go on: it is not yielded by
        /// `next`, only by `try_rebalance`.
        Queue(ConsumerEvent),
    }

    /// Yields scripted events, moving its clock where scripted, then waits forever.
    struct Script {
        steps: VecDeque<Step>,
        clock: TestClock,
        queued: VecDeque<ConsumerEvent>,
    }

    impl EventSource for Script {
        async fn next(&mut self) -> Result<ConsumerEvent, JournalError> {
            loop {
                match self.steps.pop_front() {
                    Some(Step::Event(event)) => return Ok(event),
                    Some(Step::Advance(by)) => self.clock.advance(by),
                    Some(Step::Queue(event)) => self.queued.push_back(event),
                    None => std::future::pending().await,
                }
            }
        }

        fn try_rebalance(&mut self) -> Option<ConsumerEvent> {
            self.queued.pop_front()
        }
    }

    impl Script {
        fn new(steps: impl IntoIterator<Item = Step>) -> Self {
            Script {
                steps: steps.into_iter().collect(),
                clock: TestClock::default(),
                queued: VecDeque::new(),
            }
        }

        /// Events not yet taken.
        fn left(&self) -> usize {
            self.steps.len()
        }
    }

    fn cmd(partition: i32, offset: i64) -> CommandRecord {
        CommandRecord {
            agent_id: "a".into(),
            payload: b"{}".to_vec(),
            kind: "command".into(),
            codec: "json".into(),
            call_id: None,
            command_id: None,
            reason: None,
            partition,
            offset,
            timestamp_ms: 1,
            headers: Vec::new(),
        }
    }

    fn command(partition: i32, offset: i64) -> Step {
        Step::Event(ConsumerEvent::Command(cmd(partition, offset)))
    }

    fn dead(partition: i32, offset: i64) -> DeadRecord {
        DeadRecord {
            key: None,
            ..cmd(partition, offset).into_dead(DeadReason::NoKey)
        }
    }

    fn opts(max_commands: usize, wait_ms: u64) -> BatchOptions {
        BatchOptions {
            max_commands,
            max_wait: Duration::from_millis(wait_ms),
        }
    }

    /// `(partition, offset)` of each command of `batch`.
    fn ids(batch: &[CommandRecord]) -> Vec<(i32, i64)> {
        batch.iter().map(|r| (r.partition, r.offset)).collect()
    }

    /// Commands of partitions 0, 1, 2 in turn, `n` in all.
    fn interleaved(n: i64) -> Script {
        Script::new((0..n).map(|o| command((o % 3) as i32, o / 3)))
    }

    /// What [`next`] gives, with a stop signal that is never sent.
    async fn next_of(src: &mut Script, batches: &mut Batches) -> Next {
        let (_tx, mut stop) = watch::channel(false);
        let clock = src.clock.clone();
        next(src, batches, &clock, None, &mut stop)
            .await
            .unwrap()
            .unwrap()
    }

    fn batch(next: Next) -> Vec<(i32, i64)> {
        match next {
            Next::Batch(b) => ids(&b),
            other => panic!("expected a batch, got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn interleaved_partitions_fill_their_own_batches() {
        let mut src = interleaved(48);
        let mut batches = Batches::new(opts(16, 60_000));
        let started = tokio::time::Instant::now();
        for p in 0..3 {
            let expected: Vec<(i32, i64)> = (0..16).map(|o| (p, o)).collect();
            assert_eq!(batch(next_of(&mut src, &mut batches).await), expected);
        }
        assert_eq!(src.left(), 0);
        assert!(batches.open.is_empty());
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "full batches do not wait"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn deadline_closes_a_partial_batch() {
        let mut src = Script::new([
            command(0, 0),
            command(0, 1),
            command(0, 2),
            Step::Advance(Duration::from_millis(30)),
            command(1, 0),
        ]);
        let mut batches = Batches::new(opts(16, 20));
        let started = tokio::time::Instant::now();
        // Partition 1's later command opens its own batch and does not delay
        // partition 0's, whose wait ran out.
        assert_eq!(
            batch(next_of(&mut src, &mut batches).await),
            [(0, 0), (0, 1), (0, 2)]
        );
        assert_eq!(src.left(), 0);
        assert_eq!(started.elapsed(), Duration::ZERO);

        // Silence: partition 1's batch closes once the clock passes its
        // deadline, and not before.
        let clock = src.clock.clone();
        let advance = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            clock.advance(Duration::from_millis(20));
            std::future::pending::<()>().await;
        };
        let closed = tokio::select! {
            next = next_of(&mut src, &mut batches) => next,
            () = advance => unreachable!(),
        };
        assert_eq!(batch(closed), [(1, 0)]);
        assert!(started.elapsed() >= Duration::from_secs(5), "closed early");
    }

    #[tokio::test(start_paused = true)]
    async fn revoke_drops_only_that_partitions_batch() {
        let mut src = Script::new([
            command(0, 0),
            command(1, 0),
            command(0, 1),
            command(1, 1),
            Step::Event(ConsumerEvent::Revoked(vec![0])),
            Step::Advance(Duration::from_millis(20)),
        ]);
        let mut batches = Batches::new(opts(16, 20));
        assert_eq!(
            next_of(&mut src, &mut batches).await,
            Next::Revoked {
                partitions: vec![0],
                dropped: 2
            }
        );
        assert_eq!(
            batch(next_of(&mut src, &mut batches).await),
            [(1, 0), (1, 1)]
        );
        assert!(batches.open.is_empty(), "partition 0's commands were kept");
    }

    /// The consumer's poll queues a revocation and returns nothing in the
    /// round in which partition 0's wait runs out. The revocation is read
    /// before any batch is handed out, so partition 0's batch is dropped,
    /// not committed by a node that no longer owns the partition.
    #[tokio::test(start_paused = true)]
    async fn queued_revoke_drops_a_due_batch_before_it_is_handed_out() {
        let mut src = Script::new([
            command(0, 0),
            command(0, 1),
            Step::Queue(ConsumerEvent::Revoked(vec![0])),
            Step::Advance(Duration::from_millis(20)),
        ]);
        let mut batches = Batches::new(opts(16, 20));
        assert_eq!(
            next_of(&mut src, &mut batches).await,
            Next::Revoked {
                partitions: vec![0],
                dropped: 2
            }
        );
        assert!(batches.open.is_empty(), "partition 0's commands were kept");
        assert!(src.queued.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn dead_record_closes_its_partitions_batch_first() {
        let mut src = Script::new([
            command(0, 0),
            command(1, 0),
            command(0, 1),
            Step::Event(ConsumerEvent::Dead(dead(0, 2))),
            command(0, 3),
            Step::Advance(Duration::from_millis(20)),
        ]);
        let mut batches = Batches::new(opts(16, 20));
        assert_eq!(
            batch(next_of(&mut src, &mut batches).await),
            [(0, 0), (0, 1)]
        );
        assert_eq!(src.left(), 2, "the dead record is handled before polling");
        assert_eq!(
            next_of(&mut src, &mut batches).await,
            Next::Dead(dead(0, 2))
        );
        // Partition 1's batch stayed open; partition 0 starts a new one.
        src.clock.advance(Duration::from_millis(20));
        assert_eq!(batch(next_of(&mut src, &mut batches).await), [(1, 0)]);
        assert_eq!(batch(next_of(&mut src, &mut batches).await), [(0, 3)]);
    }

    #[tokio::test(start_paused = true)]
    async fn dead_record_without_an_open_batch_is_handed_out() {
        let mut src = Script::new([command(1, 0), Step::Event(ConsumerEvent::Dead(dead(0, 0)))]);
        let mut batches = Batches::new(opts(16, 20));
        assert_eq!(
            next_of(&mut src, &mut batches).await,
            Next::Dead(dead(0, 0))
        );
        assert_eq!(ids(&batches.open[&1].commands), [(1, 0)]);
    }

    #[tokio::test(start_paused = true)]
    async fn assignment_drops_only_stale_batches_of_its_partitions() {
        let mut src = Script::new([
            command(0, 5),
            command(1, 0),
            Step::Event(ConsumerEvent::Assigned(vec![0, 2])),
        ]);
        let mut batches = Batches::new(opts(16, 20));
        assert_eq!(
            next_of(&mut src, &mut batches).await,
            Next::Assigned {
                partitions: vec![0, 2],
                stale: 1
            }
        );
        assert_eq!(batches.open.keys().copied().collect::<Vec<_>>(), [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn batching_off_hands_out_each_command_at_once() {
        let mut src = interleaved(3);
        let mut batches = Batches::new(opts(1, 0));
        let started = tokio::time::Instant::now();
        for expected in [(0, 0), (1, 0), (2, 0)] {
            assert_eq!(batch(next_of(&mut src, &mut batches).await), [expected]);
        }
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn stop_is_seen_under_interleaved_traffic() {
        let (tx, mut stop) = watch::channel(false);
        let mut src = interleaved(3_000);
        let clock = src.clock.clone();
        let mut batches = Batches::new(opts(16, 20));
        let mut handed_out = 0;
        while let Some(next) = next(&mut src, &mut batches, &clock, None, &mut stop).await {
            assert!(matches!(next.unwrap(), Next::Batch(_)));
            handed_out += 1;
            if handed_out == 3 {
                tx.send(true).unwrap();
            }
            assert!(handed_out < 50, "stop not seen after {handed_out} batches");
        }
        assert_eq!(handed_out, 3, "nothing is handed out after stop");
        assert_eq!(src.left(), 3_000 - 48, "no event is taken after stop");
    }

    #[tokio::test(start_paused = true)]
    async fn stop_is_seen_while_waiting_on_a_deadline() {
        let (tx, mut stop) = watch::channel(false);
        let mut src = Script::new([command(0, 0)]);
        let clock = src.clock.clone();
        let mut batches = Batches::new(opts(16, 60_000));
        let stopper = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            tx.send(true).unwrap();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            next = next(&mut src, &mut batches, &clock, None, &mut stop) => assert!(next.is_none()),
            () = stopper => unreachable!(),
        }
        assert_eq!(batches.open.len(), 1, "the open batch is left uncommitted");
    }

    /// A `wake` time earlier than every batch deadline returns to the
    /// caller once the clock reaches it, and not before; the open batch
    /// stays open.
    #[tokio::test(start_paused = true)]
    async fn wake_returns_at_its_time_before_a_later_batch_deadline() {
        let (_tx, mut stop) = watch::channel(false);
        let mut src = Script::new([command(0, 0)]);
        let clock = src.clock.clone();
        let mut batches = Batches::new(opts(16, 60_000));
        let wake = Some(Duration::from_millis(20));
        let started = tokio::time::Instant::now();
        let advance = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            clock.advance(Duration::from_millis(20));
            std::future::pending::<()>().await;
        };
        let woken = tokio::select! {
            next = next(&mut src, &mut batches, &clock, wake, &mut stop) => next,
            () = advance => unreachable!(),
        };
        assert_eq!(woken.unwrap().unwrap(), Next::Wake);
        assert!(started.elapsed() >= Duration::from_secs(5), "woke early");
        assert_eq!(ids(&batches.open[&0].commands), [(0, 0)]);

        // A wake time already passed returns at once.
        let again = next(&mut src, &mut batches, &clock, wake, &mut stop).await;
        assert_eq!(again.unwrap().unwrap(), Next::Wake);
    }

    #[tokio::test]
    async fn source_error_is_returned() {
        struct Failing;
        impl EventSource for Failing {
            async fn next(&mut self) -> Result<ConsumerEvent, JournalError> {
                Err(JournalError::Fatal("gone".into()))
            }

            fn try_rebalance(&mut self) -> Option<ConsumerEvent> {
                None
            }
        }
        let (_tx, mut stop) = watch::channel(false);
        let mut batches = Batches::new(opts(4, 20));
        let err = next(
            &mut Failing,
            &mut batches,
            &TestClock::default(),
            None,
            &mut stop,
        )
        .await
        .unwrap()
        .unwrap_err();
        assert!(matches!(err, JournalError::Fatal(m) if m == "gone"));
    }

    #[test]
    fn parses_max_commands_and_wait() {
        assert_eq!("16:20".parse(), Ok(opts(16, 20)));
        assert_eq!(" 1 : 0 ".parse(), Ok(opts(1, 0)));
        assert_eq!("64:5".parse(), Ok(BatchOptions::default()));
        for bad in ["", "16", "16:", ":20", "0:20", "x:20", "16:-1", "16:20:1"] {
            assert!(bad.parse::<BatchOptions>().is_err(), "{bad:?}");
        }
    }
}
