//! Wall-clock and monotonic time for runtime-side timing.
//!
//! Agents never read this clock: `Ctx::now` is the command record's broker
//! timestamp. The runtime reads it only for its own timing (for example how
//! long a recovery or a step took), so tests can substitute a controlled clock.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use truso_core::Timestamp;

/// A source of the current time.
pub trait Clock: Send + Sync + 'static {
    /// The current wall-clock time.
    fn now(&self) -> Timestamp;

    /// Monotonic time since the clock was created: never goes back, so the
    /// difference of two readings is an elapsed duration.
    fn monotonic(&self) -> Duration;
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
}

/// A clock for the runtime's unit tests: monotonic time starts at zero and
/// moves only when advanced; clones share one time. Its wall-clock time is
/// always the epoch.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct TestClock(std::sync::Arc<std::sync::Mutex<Duration>>);

#[cfg(test)]
impl TestClock {
    /// Moves the clock, and every clone of it, forward by `by`.
    pub(crate) fn advance(&self, by: Duration) {
        *self.0.lock().unwrap() += by;
    }
}

#[cfg(test)]
impl Clock for TestClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(0)
    }

    fn monotonic(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

/// A clock for the runtime's unit tests under tokio's paused time: its
/// monotonic time is tokio's, counted from the clock's creation, so it moves
/// with `tokio::time::advance` and with every sleep the paused runtime skips.
/// Its wall-clock time is always the epoch.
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
    fn now(&self) -> Timestamp {
        Timestamp::from_millis(0)
    }

    fn monotonic(&self) -> Duration {
        self.0.elapsed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_clock_is_after_2020() {
        // 2020-01-01T00:00:00Z
        assert!(SystemClock::new().now().as_millis() > 1_577_836_800_000);
    }

    #[test]
    fn monotonic_time_does_not_go_back() {
        let clock = SystemClock::new();
        let first = clock.monotonic();
        assert!(clock.monotonic() >= first);
    }
}
