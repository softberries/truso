//! A clock that moves only when the test moves it.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use truso_core::Timestamp;
use truso_runtime::Clock;
use truso_storage::BoxFuture;

/// Wall-clock time of a new [`ManualClock`]: 2023-11-14T22:13:20Z.
const START_MS: i64 = 1_700_000_000_000;

/// A [`Clock`] for node tests: it starts at a fixed wall-clock time
/// (2023-11-14T22:13:20Z unless made with [`ManualClock::at`] or
/// [`ManualClock::starting_now`]) with monotonic time zero, and moves only on
/// [`ManualClock::advance`]; its wall-clock time moves with its monotonic
/// time. [`Clock::sleep`] resolves once the clock has been advanced far
/// enough. Clones share one time, so a test can keep a clone of the clock
/// it gives a node.
#[derive(Clone, Debug)]
pub struct ManualClock {
    /// Wall-clock time at creation, in milliseconds since the Unix epoch.
    start_ms: i64,
    /// Time elapsed since creation; sleepers wait on its changes.
    elapsed: Arc<watch::Sender<Duration>>,
}

impl Default for ManualClock {
    fn default() -> Self {
        ManualClock::at(Timestamp::from_millis(START_MS))
    }
}

impl ManualClock {
    /// A clock at its start, 2023-11-14T22:13:20Z.
    pub fn new() -> Self {
        ManualClock::default()
    }

    /// A clock whose wall-clock time starts at `start`.
    pub fn at(start: Timestamp) -> Self {
        ManualClock {
            start_ms: start.as_millis(),
            elapsed: Arc::new(watch::Sender::new(Duration::ZERO)),
        }
    }

    /// A clock whose wall-clock time starts at the real time now: for a
    /// test whose commands get broker timestamps, which are real times.
    pub fn starting_now() -> Self {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        ManualClock::at(Timestamp::from_millis(ms))
    }

    /// Moves the clock, and every clone of it, forward by `by`, and wakes
    /// the sleeps it ends.
    pub fn advance(&self, by: Duration) {
        self.elapsed.send_modify(|elapsed| *elapsed += by);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        let ms = i64::try_from(self.monotonic().as_millis()).unwrap_or(i64::MAX);
        Timestamp::from_millis(self.start_ms.saturating_add(ms))
    }

    fn monotonic(&self) -> Duration {
        *self.elapsed.borrow()
    }

    fn sleep(&self, by: Duration) -> BoxFuture<'_, ()> {
        let until = self.monotonic() + by;
        let mut elapsed = self.elapsed.subscribe();
        Box::pin(async move {
            // The sender lives as long as `self`, which the future borrows.
            let _ = elapsed.wait_for(|elapsed| *elapsed >= until).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use super::*;

    /// Polls `fut` once, without a runtime.
    fn ready<F: Future>(fut: std::pin::Pin<&mut F>) -> bool {
        let mut cx = Context::from_waker(Waker::noop());
        matches!(fut.poll(&mut cx), Poll::Ready(_))
    }

    #[test]
    fn moves_only_when_advanced_and_clones_share_it() {
        let clock = ManualClock::new();
        let clone = clock.clone();
        assert_eq!(clock.monotonic(), Duration::ZERO);
        assert_eq!(clock.now(), Timestamp::from_millis(START_MS));
        clone.advance(Duration::from_millis(1_500));
        assert_eq!(clock.monotonic(), Duration::from_millis(1_500));
        assert_eq!(clock.now(), Timestamp::from_millis(START_MS + 1_500));
    }

    #[test]
    fn manual_clock_starts_where_told() {
        let clock = ManualClock::at(Timestamp::from_millis(42_000));
        assert_eq!(clock.now(), Timestamp::from_millis(42_000));
        assert_eq!(clock.monotonic(), Duration::ZERO);
        clock.advance(Duration::from_millis(5));
        assert_eq!(clock.now(), Timestamp::from_millis(42_005));

        // 2020-01-01T00:00:00Z
        let now = ManualClock::starting_now();
        assert!(now.now().as_millis() > 1_577_836_800_000);
        assert_eq!(now.monotonic(), Duration::ZERO);
    }

    #[test]
    fn sleep_resolves_on_advance() {
        let clock = ManualClock::new();
        let clone = clock.clone();
        let mut sleep = pin!(clock.sleep(Duration::from_millis(20)));
        assert!(!ready(sleep.as_mut()));
        clone.advance(Duration::from_millis(19));
        assert!(!ready(sleep.as_mut()));
        clone.advance(Duration::from_millis(1));
        assert!(ready(sleep.as_mut()));
    }

    #[test]
    fn sleep_of_zero_resolves_at_once() {
        let clock = ManualClock::new();
        assert!(ready(pin!(clock.sleep(Duration::ZERO))));
    }
}
