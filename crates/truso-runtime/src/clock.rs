//! Wall-clock and monotonic time for runtime-side timing.
//!
//! Agents never read this clock: `Ctx::now` is the command record's broker
//! timestamp. The runtime reads it only for its own timing (for example how
//! long a recovery or a step took, and when a timer is due), so tests can
//! substitute a controlled clock. Of the runtime's waits, only the runner's
//! wait for its next event, batch deadline or wake time ([`Clock::sleep`])
//! follows this clock; other waits (retry backoffs, timeouts) use tokio's
//! time directly.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use truso_core::Timestamp;
use truso_storage::BoxFuture;

/// A source of the current time.
pub trait Clock: Send + Sync + 'static {
    /// The current wall-clock time.
    fn now(&self) -> Timestamp;

    /// Monotonic time since the clock was created: never goes back, so the
    /// difference of two readings is an elapsed duration.
    fn monotonic(&self) -> Duration;

    /// Resolves once [`Clock::monotonic`] has advanced by `by` from the
    /// call; at once for a zero `by`. The runner waits for its next batch
    /// deadline or wake time with it (`batch::next`), so a clock that a
    /// test moves by hand moves that wait; no other wait of the runtime
    /// goes through here.
    fn sleep(&self, by: Duration) -> BoxFuture<'_, ()>;
}

/// The operating system's clocks.
#[derive(Clone, Copy, Debug)]
pub struct SystemClock {
    /// When the clock was created; [`Clock::monotonic`] counts from here.
    origin: Instant,
}

impl SystemClock {
    /// A clock whose monotonic time starts now.
    // The one place the runtime reads the monotonic clock.
    #[allow(clippy::disallowed_methods)]
    pub fn new() -> Self {
        SystemClock {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        SystemClock::new()
    }
}

impl Clock for SystemClock {
    // The one place the runtime reads the system clock.
    #[allow(clippy::disallowed_methods)]
    fn now(&self) -> Timestamp {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        Timestamp::from_millis(ms)
    }

    fn monotonic(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, by: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(by))
    }
}

/// A clock for the runtime's unit tests: monotonic time starts at zero and
/// moves only when advanced; clones share one time. Its wall-clock time is
/// the epoch plus its monotonic time, so it moves with it.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestClock(std::sync::Arc<tokio::sync::watch::Sender<Duration>>);

#[cfg(test)]
impl Default for TestClock {
    fn default() -> Self {
        TestClock(std::sync::Arc::new(tokio::sync::watch::Sender::new(
            Duration::ZERO,
        )))
    }
}

#[cfg(test)]
impl TestClock {
    /// Moves the clock, and every clone of it, forward by `by`.
    pub(crate) fn advance(&self, by: Duration) {
        self.0.send_modify(|elapsed| *elapsed += by);
    }
}

#[cfg(test)]
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        let ms = i64::try_from(self.monotonic().as_millis()).unwrap_or(i64::MAX);
        Timestamp::from_millis(ms)
    }

    fn monotonic(&self) -> Duration {
        *self.0.borrow()
    }

    fn sleep(&self, by: Duration) -> BoxFuture<'_, ()> {
        let until = self.monotonic() + by;
        let mut time = self.0.subscribe();
        Box::pin(async move {
            // The sender lives as long as `self`, which the future borrows.
            let _ = time.wait_for(|elapsed| *elapsed >= until).await;
        })
    }
}

/// A clock for the runtime's unit tests under tokio's paused time: its
/// monotonic time is tokio's, counted from the clock's creation, so it moves
/// with `tokio::time::advance` and with every sleep the paused runtime skips.
/// Its wall-clock time stays fixed at the epoch, however far tokio's time
/// moves.
#[cfg(test)]
pub(crate) struct TokioClock(tokio::time::Instant);

#[cfg(test)]
impl TokioClock {
    /// A clock whose monotonic time starts now, in tokio's time.
    pub(crate) fn new() -> Self {
        TokioClock(tokio::time::Instant::now())
    }
}

#[cfg(test)]
impl Clock for TokioClock {
    /// Always the epoch: unlike its monotonic time, it stays fixed.
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(0)
    }

    fn monotonic(&self) -> Duration {
        self.0.elapsed()
    }

    fn sleep(&self, by: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(by))
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    #[test]
    fn system_clock_is_after_2020() {
        // 2020-01-01T00:00:00Z
        assert!(SystemClock::new().now().as_millis() > 1_577_836_800_000);
    }

    #[tokio::test]
    async fn sleep_resolves_on_advance() {
        let clock = TestClock::default();
        let mut sleep = clock.sleep(Duration::from_millis(20));
        assert!((&mut sleep).now_or_never().is_none());
        clock.advance(Duration::from_millis(19));
        assert!((&mut sleep).now_or_never().is_none());
        clock.advance(Duration::from_millis(1));
        assert!((&mut sleep).now_or_never().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn tokio_clock_sleep_resolves_on_advance() {
        let clock = TokioClock::new();
        let mut sleep = clock.sleep(Duration::from_millis(20));
        assert!((&mut sleep).now_or_never().is_none());
        tokio::time::advance(Duration::from_millis(20)).await;
        assert!((&mut sleep).now_or_never().is_some());
        assert_eq!(clock.monotonic(), Duration::from_millis(20));
    }

    #[tokio::test]
    async fn sleep_of_zero_resolves_at_once() {
        let test = TestClock::default();
        assert!(test.sleep(Duration::ZERO).now_or_never().is_some());
        let system = SystemClock::new();
        tokio::time::timeout(Duration::from_secs(5), system.sleep(Duration::ZERO))
            .await
            .expect("resolved");
    }

    #[test]
    fn test_clock_wall_time_moves_with_its_monotonic_time() {
        let clock = TestClock::default();
        assert_eq!(clock.now(), Timestamp::from_millis(0));
        clock.advance(Duration::from_millis(1_500));
        assert_eq!(clock.now(), Timestamp::from_millis(1_500));
    }

    #[test]
    fn monotonic_time_does_not_go_back() {
        let clock = SystemClock::new();
        let first = clock.monotonic();
        assert!(clock.monotonic() >= first);
    }
}
