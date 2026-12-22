//! Waits, for a human or for another agent's reply (an ask): the human's
//! reply and the timeout an agent receives, the limit on open waits, and the
//! journal records of opening and closing one.

use crate::envelope::Kind;
use crate::ids::{Timestamp, WaitId};
use crate::messages::AgentRef;
use crate::step::RejectReason;
use crate::timers::{self, Refused};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

/// Most waits one agent may hold open at once, human waits and asks
/// together.
pub const MAX_WAITS: usize = 1024;

/// A human's reply to an open wait, delivered as
/// [`Input::HumanInput`](crate::Input::HumanInput). If the agent accepts
/// it, the wait is closed as answered; if it rejects it, the wait stays
/// open.
#[derive(Clone, PartialEq)]
pub struct HumanInput {
    /// The wait answered.
    pub wait: WaitId,
    /// The reply, as JSON.
    pub reply: serde_json::Value,
}

/// The wait id and the reply's encoded length: a reply is never printed.
impl fmt::Debug for HumanInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HumanInput")
            .field("wait", &self.wait)
            .field("reply_len", &self.reply.to_string().len())
            .finish()
    }
}

/// An open human wait's timeout came due, delivered as
/// [`Input::WaitTimedOut`](crate::Input::WaitTimedOut). The wait is closed,
/// whatever the agent decides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitTimedOut {
    /// The wait that timed out.
    pub wait: WaitId,
    /// The due time the wait was opened with.
    pub due: Timestamp,
}

/// How a wait was closed: the `how` of a `WaitClosed` record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitEnd {
    /// The agent accepted a human's reply, or an ask got its reply or
    /// rejection.
    Answered,
    /// Its timeout came due.
    TimedOut,
    /// The agent closed it with [`Ctx::close_wait`](crate::Ctx::close_wait).
    Closed,
}

/// Payload of a `WaitOpened` record.
#[derive(Serialize, Deserialize)]
pub(crate) struct OpenedRecord {
    /// The wait's id.
    pub(crate) wait: WaitId,
    /// Its due time, if it has a timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) due: Option<Timestamp>,
    /// The agent asked, if the wait is an ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ask: Option<AgentRef>,
}

/// Payload of a `WaitClosed` record.
#[derive(Serialize, Deserialize)]
pub(crate) struct ClosedRecord {
    /// The wait's id.
    pub(crate) wait: WaitId,
    /// How it was closed.
    pub(crate) how: WaitEnd,
}

/// The output `await_human` emits: the wait's id and the author's request.
#[derive(Serialize)]
pub(crate) struct Request<'a, T> {
    /// The wait's id.
    pub(crate) wait: &'a WaitId,
    /// The request, as the agent gave it.
    pub(crate) request: &'a T,
}

/// The JSON payload of a `WaitOpened` record.
pub(crate) fn opened_payload(
    wait: &WaitId,
    due: Option<Timestamp>,
    ask: Option<&AgentRef>,
) -> Vec<u8> {
    let record = OpenedRecord {
        wait: wait.clone(),
        due,
        ask: ask.cloned(),
    };
    serde_json::to_vec(&record).expect("strings and an integer always encode")
}

/// The JSON payload of a `WaitClosed` record.
pub(crate) fn closed_payload(wait: &WaitId, how: WaitEnd) -> Vec<u8> {
    let record = ClosedRecord {
        wait: wait.clone(),
        how,
    };
    serde_json::to_vec(&record).expect("a string and a name always encode")
}

/// Opens `wait` in `waits`, due `now + timeout` if it has a timeout, and
/// returns its `WaitOpened` record, naming the agent asked if it is an ask.
/// Too long a timeout refuses it.
pub(crate) fn open(
    waits: &mut BTreeMap<WaitId, Option<Timestamp>>,
    wait: &WaitId,
    timeout: Option<Duration>,
    ask: Option<&AgentRef>,
    now: Timestamp,
) -> Result<(Kind, Vec<u8>), Refused> {
    let due = timeout
        .map(|timeout| timers::due_time(now, timeout, "wait timeout"))
        .transpose()?;
    waits.insert(wait.clone(), due);
    Ok((Kind::WaitOpened, opened_payload(wait, due, ask)))
}

/// Closes `wait` if it is open in `waits`, and returns its `WaitClosed`
/// record with `closed`; nothing for a wait that is not open.
pub(crate) fn close(
    waits: &mut BTreeMap<WaitId, Option<Timestamp>>,
    wait: &WaitId,
) -> Option<(Kind, Vec<u8>)> {
    waits
        .remove(wait)
        .map(|_| (Kind::WaitClosed, closed_payload(wait, WaitEnd::Closed)))
}

/// Refuses more than [`MAX_WAITS`] open waits.
pub(crate) fn check_count(waits: &BTreeMap<WaitId, Option<Timestamp>>) -> Result<(), Refused> {
    if waits.len() > MAX_WAITS {
        return Err((
            RejectReason::TooManyWaits,
            format!("{} waits open, more than {MAX_WAITS}", waits.len()),
        ));
    }
    Ok(())
}
