//! The node's limit on effects (LLM and tool calls) running at once.
//!
//! A call takes a [`Permit`] before it runs and frees its place by dropping
//! it. While every place is taken, calls wait, first come, first served. A
//! freed place is handed over under the lock, so a newcomer never takes it
//! while another call waits.
//!
//! A call bound to a moment, an `AtMostOnce` or `Queryable` tool call ordered
//! by a commit, is not limited: its permit ([`EffectLimit::take_now`]) is
//! given at once and only counts it, apart from the places. It neither uses
//! up a place nor frees one, so however many such calls run, the others are
//! served. The effects running are at most the limit plus those calls.
//!
//! Metrics, through the `metrics` facade, without labels: the gauges
//! `truso_effects_running` (both counts together) and `truso_effects_queued`,
//! set at every change, and the histogram `truso_effect_queue_seconds`, the
//! wait of each place taken through [`EffectLimit::acquire_logged`];
//! [`EffectLimit::take_now`] records no wait.
//!
//! While calls wait longer than [`SLOW_QUEUE`], one of them logs a warning
//! every [`STALL_WARNING_EVERY`]; a call that waited that long also logs its
//! wait once it has its place.
//!
//! Waiting and holding are both safe to cancel, since a lost partition aborts
//! its calls: an aborted waiter leaves its queue, or passes on the place it
//! had already been given; an aborted holder drops its permit.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;

use crate::clock::Clock;

/// A call that waited longer than this for its place logs how long; while
/// calls wait longer than this, a warning says so.
const SLOW_QUEUE: Duration = Duration::from_secs(5);
/// Shortest time between two warnings that calls are waiting, over all the
/// calls of a limit.
const STALL_WARNING_EVERY: Duration = Duration::from_secs(30);

/// A limit on the effects running at once, except those counted by
/// [`EffectLimit::take_now`]; clones share it.
#[derive(Clone)]
pub(crate) struct EffectLimit {
    /// Places in all; `None` is no limit.
    max: Option<NonZeroUsize>,
    /// Shared by the clones, the permits and the waiters.
    state: Arc<Mutex<State>>,
}

/// Who runs and who waits. Calls wait only while every place is taken.
#[derive(Default)]
struct State {
    /// Places taken, including those given to waiters that have not run
    /// since; never more than the limit.
    running: usize,
    /// Permits of [`EffectLimit::take_now`] held, which take no place.
    unqueued: usize,
    /// The waiters, in arrival order.
    queue: VecDeque<Arc<Notify>>,
    /// When the last warning that calls are waiting was logged, on the
    /// clock of [`EffectLimit::acquire_logged`].
    warned_at: Option<Duration>,
}

impl State {
    /// Sets the gauges to what the state holds. Called under the lock after
    /// every change, so an older count never replaces a newer one.
    fn publish(&self) {
        metrics::gauge!("truso_effects_running").set(self.in_progress() as f64);
        metrics::gauge!("truso_effects_queued").set(self.queue.len() as f64);
    }

    /// The effects in progress, with a place or without.
    fn in_progress(&self) -> usize {
        self.running + self.unqueued
    }

    /// Gives a place that is no longer used to the next waiter, or frees it
    /// if nobody waits.
    fn hand_over(&mut self) {
        match self.queue.pop_front() {
            // The place stays counted: it is the waiter's now.
            Some(waiter) => waiter.notify_one(),
            None => self.running -= 1,
        }
    }
}

impl EffectLimit {
    /// A limit of `max` places; `None` is no limit.
    pub(crate) fn new(max: Option<NonZeroUsize>) -> Self {
        Self {
            max,
            state: Arc::default(),
        }
    }

    /// Takes a place, waiting while there is none. Without a limit
    /// it returns at once. A call arrives when this is first polled; dropping
    /// the future at any point gives up its turn and loses no place.
    pub(crate) async fn acquire(&self) -> Permit {
        let mut waiting = {
            let mut state = self.lock();
            if self.max.is_none_or(|max| state.running < max.get()) {
                state.running += 1;
                state.publish();
                return self.permit(true);
            }
            let given = Arc::new(Notify::new());
            state.queue.push_back(given.clone());
            state.publish();
            Waiting {
                limit: self,
                given,
                claimed: false,
            }
        };
        waiting.given.notified().await;
        waiting.claimed = true;
        self.permit(true)
    }

    /// A permit without a place, given at once whatever runs: for a call
    /// that must not be delayed. The call counts as running, but no other
    /// call waits because of it.
    pub(crate) fn take_now(&self) -> Permit {
        let mut state = self.lock();
        state.unqueued += 1;
        state.publish();
        drop(state);
        self.permit(false)
    }

    /// A permit already counted in the state, as a place if `place`.
    fn permit(&self, place: bool) -> Permit {
        Permit {
            limit: self.clone(),
            place,
        }
    }

    /// [`EffectLimit::acquire`], timed on `clock`: the wait is recorded in
    /// `truso_effect_queue_seconds`, and one longer than [`SLOW_QUEUE`] is
    /// logged, in the caller's span: while it lasts as a warning, which the
    /// waiting calls share ([`EffectLimit::warn_stalled`]), and at its end.
    /// What runs effects takes its places through this.
    pub(crate) async fn acquire_logged(&self, clock: &dyn Clock) -> Permit {
        let arrived = clock.monotonic();
        let mut acquired = pin!(self.acquire());
        // Just past the threshold: a wait of exactly that long is not slow.
        let mut check_in = SLOW_QUEUE + Duration::from_millis(1);
        let permit = loop {
            tokio::select! {
                biased;
                permit = &mut acquired => break permit,
                () = tokio::time::sleep(check_in) => {
                    check_in = self.warn_stalled(arrived, clock.monotonic());
                }
            }
        };
        let waited = clock.monotonic().saturating_sub(arrived);
        metrics::histogram!("truso_effect_queue_seconds").record(waited.as_secs_f64());
        if waited > SLOW_QUEUE {
            tracing::info!(
                waited_ms = waited.as_millis(),
                "call waited for a place among the node's running effects"
            );
        }
        permit
    }

    /// Logs that calls are waiting, for one that has waited since `arrived`
    /// and still does at `now`, unless one of this limit's calls did so less
    /// than [`STALL_WARNING_EVERY`] ago. Returns how long to wait before
    /// asking again.
    fn warn_stalled(&self, arrived: Duration, now: Duration) -> Duration {
        let (waiting, running) = {
            let mut state = self.lock();
            // The caller was given its place just now, the last to wait.
            if state.queue.is_empty() {
                return STALL_WARNING_EVERY;
            }
            let next = state.warned_at.map(|at| at + STALL_WARNING_EVERY);
            if let Some(left) = next.and_then(|next| next.checked_sub(now))
                && !left.is_zero()
            {
                return left;
            }
            state.warned_at = Some(now);
            (state.queue.len(), state.in_progress())
        };
        tracing::warn!(
            waiting,
            running,
            limit = self.max.map(NonZeroUsize::get),
            waited_ms = now.saturating_sub(arrived).as_millis(),
            "calls are waiting for a place among the node's running effects"
        );
        STALL_WARNING_EVERY
    }

    /// The limit; `None` is no limit.
    #[cfg(test)]
    pub(crate) fn max(&self) -> Option<NonZeroUsize> {
        self.max
    }

    /// Places taken now.
    #[cfg(test)]
    pub(crate) fn running(&self) -> usize {
        self.lock().running
    }

    /// Calls in progress that never waited, which hold no place.
    #[cfg(test)]
    pub(crate) fn unqueued(&self) -> usize {
        self.lock().unqueued
    }

    /// Calls waiting for a place now.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.lock().queue.len()
    }

    /// The shared state.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A call waiting for a place. Dropped before it claims one, it leaves its
/// queue or, if it was already given a place, passes that on.
struct Waiting<'a> {
    /// The limit it waits at.
    limit: &'a EffectLimit,
    /// Notified once, when the place is given; also identifies the waiter in
    /// its queue.
    given: Arc<Notify>,
    /// Whether the place now belongs to a [`Permit`].
    claimed: bool,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if self.claimed {
            return;
        }
        let mut state = self.limit.lock();
        match state.queue.iter().position(|w| Arc::ptr_eq(w, &self.given)) {
            Some(at) => {
                state.queue.remove(at);
            }
            // Only a hand-over takes a waiter off its queue.
            None => state.hand_over(),
        }
        state.publish();
    }
}

/// Counts one effect as running until dropped, which frees its place if it
/// has one.
#[must_use = "dropping the permit ends the effect it counts"]
pub(crate) struct Permit {
    /// The limit it was given by.
    limit: EffectLimit,
    /// Whether it holds a place; one of [`EffectLimit::take_now`] does not.
    place: bool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.limit.lock();
        if self.place {
            state.hand_over();
        } else {
            state.unqueued -= 1;
        }
        state.publish();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
    use tokio::sync::mpsc;
    use tokio::task::{JoinHandle, JoinSet};
    use tokio::time::timeout;

    use super::*;
    use crate::clock::{TestClock, TokioClock};
    use crate::crypt::captured::Lines;

    fn limited(max: usize) -> EffectLimit {
        EffectLimit::new(Some(NonZeroUsize::new(max).unwrap()))
    }

    /// Runs the other tasks until each of them waits: the tests' runtime has
    /// one thread, so one yield polls every woken task; a few cover the
    /// tasks those wake.
    async fn settle() {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    /// Spawns a task that acquires a permit, reports `name` and frees the
    /// permit, and lets it reach its place in the queue.
    async fn waiter(
        limit: &EffectLimit,
        name: &'static str,
        got: &mpsc::UnboundedSender<&'static str>,
    ) -> JoinHandle<()> {
        let (limit, got) = (limit.clone(), got.clone());
        let task = tokio::spawn(async move {
            let _permit = limit.acquire().await;
            got.send(name).unwrap();
        });
        settle().await;
        task
    }

    /// The next name reported; fails instead of hanging if none comes.
    async fn next(got: &mut mpsc::UnboundedReceiver<&'static str>) -> &'static str {
        timeout(Duration::from_secs(1), got.recv())
            .await
            .expect("no waiter got the permit")
            .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn holds_the_bound() {
        let limit = limited(3);
        let held = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let mut tasks = JoinSet::new();
        for _ in 0..10 {
            let (limit, held, most) = (limit.clone(), held.clone(), most.clone());
            tasks.spawn(async move {
                let _permit = limit.acquire().await;
                let now = held.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                tokio::task::yield_now().await;
                held.fetch_sub(1, Ordering::SeqCst);
            });
        }
        let finished = timeout(Duration::from_secs(1), tasks.join_all())
            .await
            .expect("a task never got a permit");
        assert_eq!(finished.len(), 10);
        assert_eq!(most.load(Ordering::SeqCst), 3);
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn waiters_are_served_in_arrival_order() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        for name in ["A", "B", "C"] {
            waiter(&limit, name, &tx).await;
        }
        assert_eq!(limit.queued(), 3);
        drop(held);
        assert_eq!(next(&mut got).await, "A");
        assert_eq!(next(&mut got).await, "B");
        assert_eq!(next(&mut got).await, "C");
    }

    #[tokio::test(start_paused = true)]
    async fn an_aborted_waiter_loses_no_permit() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let a = waiter(&limit, "A", &tx).await;
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled());
        assert_eq!(limit.running(), 1, "the holder keeps its place");
        assert_eq!(limit.queued(), 0, "the aborted waiter left the queue");
        waiter(&limit, "B", &tx).await;
        assert_eq!(limit.queued(), 1);
        drop(held);
        assert_eq!(next(&mut got).await, "B");
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_permit_on_its_way_to_an_aborted_waiter_goes_on() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let a = waiter(&limit, "A", &tx).await;
        waiter(&limit, "B", &tx).await;
        // No await between the two: A has been given the place, but its task
        // has not run since.
        drop(held);
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        a.abort();
        assert_eq!(next(&mut got).await, "B");
        assert!(a.await.unwrap_err().is_cancelled());
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_aborted_holder_frees_its_place() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let holder = tokio::spawn({
            let limit = limit.clone();
            async move {
                let _permit = limit.acquire().await;
                std::future::pending::<()>().await;
            }
        });
        settle().await;
        assert_eq!(limit.running(), 1);
        waiter(&limit, "A", &tx).await;
        assert_eq!(limit.queued(), 1);
        holder.abort();
        assert_eq!(next(&mut got).await, "A");
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn take_now_never_waits_and_uses_up_no_place() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let taken = limit.take_now();
        assert_eq!((limit.running(), limit.unqueued()), (1, 1));
        waiter(&limit, "A", &tx).await;
        assert_eq!(limit.queued(), 1);
        // The place freed goes to the waiter, though `taken` is still held.
        drop(held);
        assert_eq!(next(&mut got).await, "A");
        settle().await;
        assert_eq!((limit.running(), limit.unqueued()), (0, 1));
        // With the place free, `taken` makes nobody wait.
        let second = timeout(Duration::from_secs(1), limit.acquire())
            .await
            .expect("waited for a call that takes no place");
        assert_eq!((limit.running(), limit.queued()), (1, 0));
        drop(taken);
        assert_eq!((limit.running(), limit.unqueued()), (1, 0));
        drop(second);
        assert_eq!((limit.running(), limit.unqueued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_call_that_never_waited_lets_no_waiter_run() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let taken = limit.take_now();
        waiter(&limit, "A", &tx).await;
        drop(taken);
        settle().await;
        assert!(got.try_recv().is_err(), "a waiter ran at the full limit");
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        drop(held);
        assert_eq!(next(&mut got).await, "A");
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_place_given_to_an_aborted_waiter_goes_on_whatever_take_now_holds() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let a = waiter(&limit, "A", &tx).await;
        waiter(&limit, "B", &tx).await;
        // A is given the place, but is aborted before its task runs.
        drop(held);
        let taken = limit.take_now();
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled());
        assert_eq!(next(&mut got).await, "B");
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        assert_eq!(limit.unqueued(), 1);
        drop(taken);
        assert_eq!(limit.unqueued(), 0);
    }

    /// A task that waits for a place with [`EffectLimit::acquire_logged`]
    /// and frees it at once.
    fn logged_waiter(limit: &EffectLimit, clock: &Arc<TokioClock>) -> JoinHandle<()> {
        let (limit, clock) = (limit.clone(), clock.clone());
        tokio::spawn(async move {
            let _permit = limit.acquire_logged(clock.as_ref()).await;
        })
    }

    /// The captured warnings that calls are waiting.
    fn warnings(lines: &Lines) -> Vec<String> {
        let mut all = lines.all();
        all.retain(|line| line.starts_with("WARN") && line.contains("calls are waiting"));
        all
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_queue_warns_now_and_then_while_it_lasts() {
        let (lines, _guard) = Lines::capture();
        let clock = Arc::new(TokioClock::new());
        let limit = limited(1);
        let held = limit.acquire().await;
        let taken = limit.take_now();
        let mut waiters: Vec<_> = (0..50).map(|_| logged_waiter(&limit, &clock)).collect();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(warnings(&lines), Vec::<String>::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        let first = warnings(&lines);
        assert_eq!(first.len(), 1, "{first:?}");
        for field in ["waiting=50", "running=2", "limit=1", "waited_ms=5001"] {
            assert!(first[0].contains(field), "{field}: {first:?}");
        }
        // The one that warned may be gone: another goes on warning.
        for waiter in waiters.drain(..25) {
            waiter.abort();
        }
        tokio::time::sleep(Duration::from_secs(114)).await;
        // At about 5, 35, 65 and 95 s of the 120.
        let all = warnings(&lines);
        assert_eq!(all.len(), 4, "{all:?}");
        assert!(all[3].contains("waiting=25"), "{all:?}");
        drop((held, taken));
        for waiter in waiters {
            waiter.await.unwrap();
        }
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(warnings(&lines).len(), 4, "warned with nobody waiting");
        assert_eq!((limit.running(), limit.queued()), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_that_moves_warns_of_nothing() {
        let (lines, _guard) = Lines::capture();
        let clock = Arc::new(TokioClock::new());
        let limit = limited(1);
        // Always somebody waiting, for 2 minutes, but nobody past 5 s.
        let mut held = limit.acquire().await;
        for _ in 0..24 {
            let waiter = tokio::spawn({
                let (limit, clock) = (limit.clone(), clock.clone());
                async move { limit.acquire_logged(clock.as_ref()).await }
            });
            tokio::time::sleep(SLOW_QUEUE).await;
            assert_eq!(limit.queued(), 1);
            drop(held);
            held = waiter.await.unwrap();
        }
        drop(held);
        assert_eq!(warnings(&lines), Vec::<String>::new());
    }

    /// The gauges of running and queued calls, and the waits, in seconds,
    /// recorded since the last reading. A reading resets the recorder, so
    /// each follows a change that sets the gauges again.
    fn measured(snapshotter: &Snapshotter) -> (f64, f64, Vec<f64>) {
        let (mut running, mut queued, mut waits) = (None, None, Vec::new());
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            let key = key.key();
            assert_eq!(key.labels().count(), 0, "{key:?}");
            match (key.name(), value) {
                ("truso_effects_running", DebugValue::Gauge(n)) => running = Some(n.0),
                ("truso_effects_queued", DebugValue::Gauge(n)) => queued = Some(n.0),
                ("truso_effect_queue_seconds", DebugValue::Histogram(values)) => {
                    waits.extend(values.into_iter().map(|v| v.0));
                }
                (name, value) => panic!("{name}: {value:?}"),
            }
        }
        (running.unwrap(), queued.unwrap(), waits)
    }

    #[tokio::test(start_paused = true)]
    async fn gauges_follow_running_and_queued() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let clock = TestClock::default();
        let limit = limited(1);
        let waiting = || {
            let (limit, clock) = (limit.clone(), clock.clone());
            tokio::spawn(async move {
                let _permit = limit.acquire_logged(&clock).await;
            })
        };

        let held = limit.acquire_logged(&clock).await;
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![0.0]));
        let waiter = waiting();
        settle().await;
        assert_eq!(measured(&snapshotter), (1.0, 1.0, vec![]));
        clock.advance(Duration::from_secs(2));
        drop(held);
        // The place is the waiter's, which has not run since.
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![]));
        waiter.await.unwrap();
        assert_eq!(measured(&snapshotter), (0.0, 0.0, vec![2.0]));

        // Without waiting: counted as running, and no wait is recorded.
        let taken = limit.take_now();
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![]));
        let first = timeout(Duration::from_secs(1), limit.acquire_logged(&clock))
            .await
            .expect("waited for a call that takes no place");
        assert_eq!(measured(&snapshotter), (2.0, 0.0, vec![0.0]));
        drop(taken);
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![]));

        // A cancelled waiter leaves the queue, and records no wait.
        let waiter = waiting();
        settle().await;
        assert_eq!(measured(&snapshotter), (1.0, 1.0, vec![]));
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![]));
        drop(first);
        assert_eq!(measured(&snapshotter), (0.0, 0.0, vec![]));
    }

    #[tokio::test(start_paused = true)]
    async fn unlimited_never_waits() {
        let limit = EffectLimit::new(None);
        let mut held = Vec::new();
        for _ in 0..1000 {
            let permit = timeout(Duration::from_secs(1), limit.acquire())
                .await
                .expect("an unlimited acquire waited");
            held.push(permit);
        }
        assert_eq!((limit.running(), limit.queued()), (1000, 0));
        drop(held);
        assert_eq!(limit.running(), 0);
    }

    /// Counts one running effect until dropped.
    struct Held(Arc<AtomicUsize>);

    impl Drop for Held {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn aborts_on_many_threads_keep_the_bound_and_lose_no_place() {
        const MAX: usize = 4;
        const TASKS: usize = 5_000;
        let limit = limited(MAX);
        let held = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        // A linear congruential generator with a fixed seed: the choices are
        // the same on every run, the interleaving is the scheduler's.
        let mut seed: u64 = 0x5eed;
        let mut below = |n: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        let mut tasks = Vec::new();
        let mut spared = 0;
        for _ in 0..TASKS {
            let holds_for = below(4);
            let waits = below(4) != 0;
            let (limit, held, most) = (limit.clone(), held.clone(), most.clone());
            let task = tokio::spawn(async move {
                // Only calls that wait are counted: the others are not
                // bounded, and a place wrongly handed over when one of them
                // ends shows as one too many.
                let (_permit, _held) = if waits {
                    let permit = limit.acquire().await;
                    let now = held.fetch_add(1, Ordering::SeqCst) + 1;
                    most.fetch_max(now, Ordering::SeqCst);
                    (permit, Some(Held(held)))
                } else {
                    (limit.take_now(), None)
                };
                for _ in 0..holds_for {
                    tokio::task::yield_now().await;
                }
            });
            tasks.push((task, below(2) == 0));
            // Aborts one of the latest tasks: queued, given a place, running
            // or done, as the threads have it.
            let at = tasks.len() - 1 - below(tasks.len().min(16) as u64) as usize;
            if tasks[at].1 {
                tasks[at].0.abort();
            }
        }
        let mut finished = 0;
        for (task, may_abort) in tasks {
            let ended = timeout(Duration::from_secs(30), task)
                .await
                .expect("a task never got a place");
            match ended {
                Ok(()) => finished += 1,
                Err(e) => assert!(e.is_cancelled() && may_abort, "{e}"),
            }
            spared += usize::from(!may_abort);
        }
        assert!(finished >= spared, "{finished} of {spared} finished");
        assert!(most.load(Ordering::SeqCst) <= MAX);
        assert_eq!((limit.running(), limit.queued()), (0, 0));
        assert_eq!(limit.unqueued(), 0);
    }
}
