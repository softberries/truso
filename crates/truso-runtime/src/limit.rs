//! The node's limit on effects (LLM and tool calls) running at once.
//!
//! A call takes a [`Permit`] before it runs and frees its place by dropping
//! it. While every place is taken, calls wait, first come, first served. A
//! freed place is handed over under the lock, so a newcomer never takes it
//! while another call waits.
//!
//! A call bound to a moment, an `AtMostOnce` or `Queryable` tool call ordered
//! by a commit, takes a place at once, even when none is free
//! ([`EffectLimit::take_now`]). The limit can then be exceeded, by at
//! most the number of such calls running; a place freed while it is exceeded
//! goes to nobody.
//!
//! Metrics, through the `metrics` facade, without labels: the gauges
//! `truso_effects_running` and `truso_effects_queued`, set at every change,
//! and the histogram `truso_effect_queue_seconds`, the wait of each place
//! taken through [`EffectLimit::acquire_logged`]; [`EffectLimit::take_now`]
//! records no wait.
//!
//! Waiting and holding are both safe to cancel, since a lost partition aborts
//! its calls: an aborted waiter leaves its queue, or passes on the place it
//! had already been given; an aborted holder drops its permit.

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;

use crate::clock::Clock;

/// A call that waited longer than this for its place logs how long.
const SLOW_QUEUE: Duration = Duration::from_secs(5);

/// A limit on the effects running at once, which only
/// [`EffectLimit::take_now`] exceeds; clones share it.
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
    /// since; over the limit while [`EffectLimit::take_now`] exceeds it.
    running: usize,
    /// The waiters, in arrival order.
    queue: VecDeque<Arc<Notify>>,
}

impl State {
    /// Sets the gauges to what the state holds. Called under the lock after
    /// every change, so an older count never replaces a newer one.
    fn publish(&self) {
        metrics::gauge!("truso_effects_running").set(self.running as f64);
        metrics::gauge!("truso_effects_queued").set(self.queue.len() as f64);
    }

    /// Gives a place that is no longer used to the next waiter, or frees it
    /// if nobody waits or more than `max` places are taken: a waiter runs
    /// only within the limit.
    fn hand_over(&mut self, max: Option<NonZeroUsize>) {
        if max.is_some_and(|max| self.running > max.get()) {
            self.running -= 1;
            return;
        }
        match self.queue.pop_front() {
            // The place stays counted: it is the waiter's now.
            Some(waiter) => waiter.notify_one(),
            None => self.running -= 1,
        }
    }
}

impl EffectLimit {
    /// A limit of `max` effects at once; `None` is no limit.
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
                return Permit {
                    limit: self.clone(),
                };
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
        Permit {
            limit: self.clone(),
        }
    }

    /// A place taken without waiting, even over the limit: for a call that
    /// must not be delayed. It counts like any other, so while it is held
    /// the calls that wait may wait longer.
    pub(crate) fn take_now(&self) -> Permit {
        let mut state = self.lock();
        state.running += 1;
        state.publish();
        drop(state);
        Permit {
            limit: self.clone(),
        }
    }

    /// [`EffectLimit::acquire`], timed on `clock`: the wait is recorded in
    /// `truso_effect_queue_seconds`, and one longer than [`SLOW_QUEUE`] is
    /// logged, in the caller's span. What runs effects takes its places
    /// through this.
    pub(crate) async fn acquire_logged(&self, clock: &dyn Clock) -> Permit {
        let arrived = clock.monotonic();
        let permit = self.acquire().await;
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
            None => state.hand_over(self.limit.max),
        }
        state.publish();
    }
}

/// A place among the running effects, freed when dropped.
#[must_use = "dropping the permit frees its place"]
pub(crate) struct Permit {
    /// The limit the place belongs to.
    limit: EffectLimit,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut state = self.limit.lock();
        state.hand_over(self.limit.max);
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
    use crate::clock::TestClock;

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
    async fn take_now_never_waits_and_is_counted() {
        // Whichever of the two is released first.
        for taken_first in [false, true] {
            let limit = limited(1);
            let (tx, mut got) = mpsc::unbounded_channel();
            let held = limit.acquire().await;
            let taken = limit.take_now();
            assert_eq!(limit.running(), 2);
            waiter(&limit, "A", &tx).await;
            let (first, second) = if taken_first {
                (taken, held)
            } else {
                (held, taken)
            };
            drop(first);
            settle().await;
            assert!(got.try_recv().is_err(), "a waiter ran at the full limit");
            assert_eq!((limit.running(), limit.queued()), (1, 1));
            drop(second);
            assert_eq!(next(&mut got).await, "A");
            settle().await;
            assert_eq!((limit.running(), limit.queued()), (0, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_place_given_to_an_aborted_waiter_is_not_passed_on_over_the_limit() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire().await;
        let a = waiter(&limit, "A", &tx).await;
        waiter(&limit, "B", &tx).await;
        // A is given the place, but is aborted before its task runs; a call
        // that cannot wait has taken the limit over meanwhile.
        drop(held);
        let taken = limit.take_now();
        assert_eq!((limit.running(), limit.queued()), (2, 1));
        a.abort();
        assert!(a.await.unwrap_err().is_cancelled());
        settle().await;
        assert!(got.try_recv().is_err(), "a waiter ran at the full limit");
        assert_eq!((limit.running(), limit.queued()), (1, 1));
        drop(taken);
        assert_eq!(next(&mut got).await, "B");
        settle().await;
        assert_eq!((limit.running(), limit.queued()), (0, 0));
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

        // Without waiting, over the limit too: no wait is recorded.
        let first = limit.take_now();
        assert_eq!(measured(&snapshotter), (1.0, 0.0, vec![]));
        let second = limit.take_now();
        assert_eq!(measured(&snapshotter), (2.0, 0.0, vec![]));
        drop(second);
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
                // Only calls that waited are counted: a place wrongly handed
                // over while the limit is exceeded shows as one too many.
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
    }
}
