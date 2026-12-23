//! Command dedupe: the limits on command ids, and the ids an agent
//! remembers with the arrival times of the inputs that carried them.

use crate::ids::Timestamp;
use crate::step::RejectReason;
use crate::timers::Refused;
use std::collections::BTreeMap;
use std::time::Duration;

/// Longest command id, in bytes.
pub const MAX_COMMAND_ID_BYTES: usize = 256;

/// Checks a command id: 1 to [`MAX_COMMAND_ID_BYTES`] bytes, no control
/// character. The refusal's detail does not name the id.
pub(crate) fn check_id(id: &str) -> Result<(), Refused> {
    let detail = if id.is_empty() {
        "command id is empty".to_owned()
    } else if id.len() > MAX_COMMAND_ID_BYTES {
        format!(
            "command id has {} bytes, more than {MAX_COMMAND_ID_BYTES}",
            id.len()
        )
    } else if id.chars().any(char::is_control) {
        "command id holds a control character".to_owned()
    } else {
        return Ok(());
    };
    Err((RejectReason::CommandIdInvalid, detail))
}

/// Whether `seen` holds `id` and its window is still open at `at`. An `at`
/// before the remembered arrival is inside the window.
pub(crate) fn is_duplicate(
    seen: &BTreeMap<String, Timestamp>,
    id: &str,
    at: Timestamp,
    window: Duration,
) -> bool {
    seen.get(id)
        .is_some_and(|arrival| in_window(*arrival, at, window))
}

/// Remembers in `seen` that `id` arrived at `at`: drops the ids whose window
/// has closed by then, adds `id`, then drops the oldest arrivals (of equal
/// ones the smallest id) while more than `max` are held.
pub(crate) fn remember(
    seen: &mut BTreeMap<String, Timestamp>,
    id: &str,
    at: Timestamp,
    window: Duration,
    max: usize,
) {
    seen.retain(|_, arrival| in_window(*arrival, at, window));
    seen.insert(id.to_owned(), at);
    while seen.len() > max {
        // The first of equal minimums: the smallest id.
        let oldest = seen
            .iter()
            .min_by_key(|(_, arrival)| arrival.as_millis())
            .map(|(id, _)| id.clone());
        let Some(oldest) = oldest else { break };
        seen.remove(&oldest);
    }
}

/// Whether `arrival + window` is after `at`. A sum that does not fit counts
/// as the end of time.
fn in_window(arrival: Timestamp, at: Timestamp, window: Duration) -> bool {
    let window = i64::try_from(window.as_millis()).unwrap_or(i64::MAX);
    arrival.as_millis().saturating_add(window) > at.as_millis()
}
