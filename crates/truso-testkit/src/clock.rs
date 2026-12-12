//! A clock that moves only when the test moves it.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use truso_core::Timestamp;
use truso_runtime::Clock;

/// Wall-clock time of a new [`ManualClock`]: 2023-11-14T22:13:20Z.
const START_MS: i64 = 1_700_000_000_000;

/// A [`Clock`] for node tests: it starts at 2023-11-14T22:13:20Z with
/// monotonic time zero, and moves only on [`ManualClock::advance`]. Clones
/// share one time, so a test can keep a clone of the clock it gives a node.
#[derive(Clone, Debug, Default)]
pub struct ManualClock {
    /// Time elapsed since creation.
    elapsed: Arc<Mutex<Duration>>,
}

impl ManualClock {
    /// A clock at its start.
    pub fn new() -> Self {
        ManualClock::default()
    }

    /// Moves the clock, and every clone of it, forward by `by`.
    pub fn advance(&self, by: Duration) {
        *self.elapsed.lock().unwrap_or_else(PoisonError::into_inner) += by;
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        let ms = i64::try_from(self.monotonic().as_millis()).unwrap_or(i64::MAX);
        Timestamp::from_millis(START_MS.saturating_add(ms))
    }

    fn monotonic(&self) -> Duration {
        *self.elapsed.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
