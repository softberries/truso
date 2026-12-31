//! The node's limit on effects (LLM and tool calls) running at once.
//!
//! A call takes a [`Permit`] before it runs and frees its place by dropping
//! it. While every place is taken, calls wait in two lanes: a freed place
//! goes to the front lane first, then to the back lane, each in arrival
//! order. The place is handed over under the lock, so a newcomer never takes
//! it while another call waits.
//!
//! A call that must not be delayed takes a place at once, even when none is
//! free ([`EffectLimit::take_now`]). The limit can then be exceeded, by at
//! most the number of such calls running; a place freed while it is exceeded
//! goes to nobody.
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

/// Where a call waits for a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    /// Served before every call in the back lane.
    Front,
    /// Served when the front lane is empty.
    Back,
}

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
    /// Waiters of [`Lane::Front`], in arrival order.
    front: VecDeque<Arc<Notify>>,
    /// Waiters of [`Lane::Back`], in arrival order.
    back: VecDeque<Arc<Notify>>,
}

impl State {
    /// The queue of `lane`.
    fn lane(&mut self, lane: Lane) -> &mut VecDeque<Arc<Notify>> {
        match lane {
            Lane::Front => &mut self.front,
            Lane::Back => &mut self.back,
        }
    }

    /// Gives a place that is no longer used to the next waiter, or frees it
    /// if nobody waits or more than `max` places are taken: a waiter runs
    /// only within the limit.
    fn hand_over(&mut self, max: Option<NonZeroUsize>) {
        if max.is_some_and(|max| self.running > max.get()) {
            self.running -= 1;
            return;
        }
        match self.front.pop_front().or_else(|| self.back.pop_front()) {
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

    /// Takes a place, waiting in `lane` while there is none. Without a limit
    /// it returns at once. A call arrives when this is first polled; dropping
    /// the future at any point gives up its turn and loses no place.
    pub(crate) async fn acquire(&self, lane: Lane) -> Permit {
        let mut waiting = {
            let mut state = self.lock();
            if self.max.is_none_or(|max| state.running < max.get()) {
                state.running += 1;
                return Permit {
                    limit: self.clone(),
                };
            }
            let given = Arc::new(Notify::new());
            state.lane(lane).push_back(given.clone());
            Waiting {
                limit: self,
                lane,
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
        self.lock().running += 1;
        Permit {
            limit: self.clone(),
        }
    }

    /// [`EffectLimit::acquire`], timed on `clock`: a wait longer than
    /// [`SLOW_QUEUE`] is logged, in the caller's span.
    pub(crate) async fn acquire_logged(&self, lane: Lane, clock: &dyn Clock) -> Permit {
        let arrived = clock.monotonic();
        let permit = self.acquire(lane).await;
        let waited = clock.monotonic().saturating_sub(arrived);
        if waited > SLOW_QUEUE {
            tracing::info!(
                waited_ms = waited.as_millis(),
                "call waited for a place among the node's running effects"
            );
        }
        permit
    }

    /// Places taken now.
    #[cfg(test)]
    pub(crate) fn running(&self) -> usize {
        self.lock().running
    }

    /// Calls waiting for a place now, in both lanes.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        let state = self.lock();
        state.front.len() + state.back.len()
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
    /// The lane it waits in.
    lane: Lane,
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
        let queue = state.lane(self.lane);
        match queue.iter().position(|w| Arc::ptr_eq(w, &self.given)) {
            Some(at) => {
                queue.remove(at);
            }
            // Only a hand-over takes a waiter off its queue.
            None => state.hand_over(self.limit.max),
        }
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
        self.limit.lock().hand_over(self.limit.max);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::sync::mpsc;
    use tokio::task::{JoinHandle, JoinSet};
    use tokio::time::timeout;

    use super::*;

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
        lane: Lane,
        name: &'static str,
        got: &mpsc::UnboundedSender<&'static str>,
    ) -> JoinHandle<()> {
        let (limit, got) = (limit.clone(), got.clone());
        let task = tokio::spawn(async move {
            let _permit = limit.acquire(lane).await;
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
                let _permit = limit.acquire(Lane::Back).await;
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
    async fn back_lane_is_first_come_first_served() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire(Lane::Back).await;
        for name in ["A", "B", "C"] {
            waiter(&limit, Lane::Back, name, &tx).await;
        }
        assert_eq!(limit.queued(), 3);
        drop(held);
        assert_eq!(next(&mut got).await, "A");
        assert_eq!(next(&mut got).await, "B");
        assert_eq!(next(&mut got).await, "C");
    }

    #[tokio::test(start_paused = true)]
    async fn front_lane_goes_first() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire(Lane::Back).await;
        waiter(&limit, Lane::Back, "A", &tx).await;
        waiter(&limit, Lane::Back, "B", &tx).await;
        waiter(&limit, Lane::Front, "F", &tx).await;
        drop(held);
        assert_eq!(next(&mut got).await, "F");
        assert_eq!(next(&mut got).await, "A");
        assert_eq!(next(&mut got).await, "B");
    }

    #[tokio::test(start_paused = true)]
    async fn an_aborted_waiter_loses_no_permit() {
        for lane in [Lane::Front, Lane::Back] {
            let limit = limited(1);
            let (tx, mut got) = mpsc::unbounded_channel();
            let held = limit.acquire(Lane::Back).await;
            let a = waiter(&limit, lane, "A", &tx).await;
            a.abort();
            assert!(a.await.unwrap_err().is_cancelled());
            assert_eq!(limit.running(), 1, "{lane:?}: the holder keeps its place");
            assert_eq!(limit.queued(), 0, "{lane:?}: the aborted waiter left");
            waiter(&limit, lane, "B", &tx).await;
            assert_eq!(limit.queued(), 1);
            drop(held);
            assert_eq!(next(&mut got).await, "B");
            settle().await;
            assert_eq!((limit.running(), limit.queued()), (0, 0), "{lane:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_permit_on_its_way_to_an_aborted_waiter_goes_on() {
        let limit = limited(1);
        let (tx, mut got) = mpsc::unbounded_channel();
        let held = limit.acquire(Lane::Back).await;
        let a = waiter(&limit, Lane::Back, "A", &tx).await;
        waiter(&limit, Lane::Back, "B", &tx).await;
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
                let _permit = limit.acquire(Lane::Back).await;
                std::future::pending::<()>().await;
            }
        });
        settle().await;
        assert_eq!(limit.running(), 1);
        waiter(&limit, Lane::Back, "A", &tx).await;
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
            let held = limit.acquire(Lane::Back).await;
            let taken = limit.take_now();
            assert_eq!(limit.running(), 2);
            waiter(&limit, Lane::Front, "A", &tx).await;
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
        let held = limit.acquire(Lane::Back).await;
        let a = waiter(&limit, Lane::Back, "A", &tx).await;
        waiter(&limit, Lane::Back, "B", &tx).await;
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

    #[tokio::test(start_paused = true)]
    async fn unlimited_never_waits() {
        let limit = EffectLimit::new(None);
        let mut held = Vec::new();
        for _ in 0..1000 {
            let permit = timeout(Duration::from_secs(1), limit.acquire(Lane::Back))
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
            let lane = if below(2) == 0 {
                Lane::Front
            } else {
                Lane::Back
            };
            let holds_for = below(4);
            let waits = below(4) != 0;
            let (limit, held, most) = (limit.clone(), held.clone(), most.clone());
            let task = tokio::spawn(async move {
                // Only calls that waited are counted: a place wrongly handed
                // over while the limit is exceeded shows as one too many.
                let (_permit, _held) = if waits {
                    let permit = limit.acquire(lane).await;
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
