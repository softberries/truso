//! Named timers: the firing an agent receives, the limits on scheduling,
//! and the journal records a decision's timer operations write.

use crate::envelope::Kind;
use crate::ids::Timestamp;
use crate::step::RejectReason;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

/// Most timers one agent may hold at once.
pub const MAX_TIMERS: usize = 1024;
/// Longest timer id, in bytes.
pub const MAX_TIMER_ID_BYTES: usize = 256;
/// Longest delay a timer may be scheduled with: 3650 days.
pub const MAX_DELAY: Duration = Duration::from_secs(3650 * 24 * 60 * 60);

/// A timer the agent scheduled came due, delivered as
/// [`Input::TimerFired`](crate::Input::TimerFired). The timer is no longer
/// held, whatever the agent decides.
#[derive(Clone, PartialEq, Eq)]
pub struct TimerFired {
    /// Id the agent scheduled the timer under.
    pub id: String,
    /// The due time the timer was scheduled for.
    pub due: Timestamp,
}

/// The id's length only: a timer id is never printed.
impl fmt::Debug for TimerFired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerFired")
            .field("id_len", &self.id.len())
            .field("due", &self.due)
            .finish()
    }
}

/// Payload of a `TimerScheduled` or `TimerFired` record.
#[derive(Serialize, Deserialize)]
pub(crate) struct DueRecord {
    /// The timer's id.
    pub(crate) id: String,
    /// Its due time.
    pub(crate) due: Timestamp,
}

/// Payload of a `TimerCancelled` record.
#[derive(Serialize, Deserialize)]
pub(crate) struct IdRecord {
    /// The timer's id.
    pub(crate) id: String,
}

/// The JSON payload of a `TimerScheduled` or `TimerFired` record.
pub(crate) fn due_payload(id: &str, due: Timestamp) -> Vec<u8> {
    let record = DueRecord {
        id: id.to_owned(),
        due,
    };
    serde_json::to_vec(&record).expect("a string and an integer always encode")
}

/// Why a decision's timer operations reject its input: the reason and a
/// detail naming no timer id.
pub(crate) type Refused = (RejectReason, String);

/// Schedules the timer `id` in `timers`, due `now + after`, and returns its
/// `TimerScheduled` record. An invalid id or too long a delay refuses it.
pub(crate) fn schedule(
    timers: &mut BTreeMap<String, Timestamp>,
    id: &str,
    after: Duration,
    now: Timestamp,
) -> Result<(Kind, Vec<u8>), Refused> {
    check_id(id)?;
    let due = due_time(now, after, "timer delay")?;
    timers.insert(id.to_owned(), due);
    Ok((Kind::TimerScheduled, due_payload(id, due)))
}

/// Cancels the timer `id` if `timers` holds it, and returns its
/// `TimerCancelled` record; nothing for a timer not held. An invalid id
/// refuses it.
pub(crate) fn cancel(
    timers: &mut BTreeMap<String, Timestamp>,
    id: &str,
) -> Result<Option<(Kind, Vec<u8>)>, Refused> {
    check_id(id)?;
    Ok(timers.remove(id).map(|_| {
        let record = IdRecord { id: id.to_owned() };
        let bytes = serde_json::to_vec(&record).expect("a string always encodes");
        (Kind::TimerCancelled, bytes)
    }))
}

/// Refuses more than [`MAX_TIMERS`] timers held.
pub(crate) fn check_count(timers: &BTreeMap<String, Timestamp>) -> Result<(), Refused> {
    if timers.len() > MAX_TIMERS {
        return Err((
            RejectReason::TooManyTimers,
            format!("{} timers held, more than {MAX_TIMERS}", timers.len()),
        ));
    }
    Ok(())
}

/// Checks a timer id: 1 to [`MAX_TIMER_ID_BYTES`] bytes, no control
/// character.
fn check_id(id: &str) -> Result<(), Refused> {
    let detail = if id.is_empty() {
        "timer id is empty".to_owned()
    } else if id.len() > MAX_TIMER_ID_BYTES {
        format!(
            "timer id has {} bytes, more than {MAX_TIMER_ID_BYTES}",
            id.len()
        )
    } else if id.chars().any(char::is_control) {
        "timer id holds a control character".to_owned()
    } else {
        return Ok(());
    };
    Err((RejectReason::TimerIdInvalid, detail))
}

/// `now + after`, if `after` is at most [`MAX_DELAY`] and the sum fits.
/// `what` names the delay in the refusal's detail.
pub(crate) fn due_time(now: Timestamp, after: Duration, what: &str) -> Result<Timestamp, Refused> {
    let too_long = |detail: String| (RejectReason::DelayTooLong, detail);
    if after > MAX_DELAY {
        return Err(too_long(format!("{what} is longer than 3650 days")));
    }
    i64::try_from(after.as_millis())
        .ok()
        .and_then(|ms| now.as_millis().checked_add(ms))
        .map(Timestamp::from_millis)
        .ok_or_else(|| too_long(format!("{what} puts the due time out of range")))
}
