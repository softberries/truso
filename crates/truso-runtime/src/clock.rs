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
