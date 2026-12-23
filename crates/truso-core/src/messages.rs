//! Messages between agents: whom one names, what an agent receives (a
//! message, or the reply or timeout of an ask), the limits on sending, and
//! the journal record of a message sent.

use crate::ids::{Timestamp, WaitId};
use crate::step::RejectReason;
use crate::timers::Refused;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::fmt;

/// Most messages one decision may send.
pub const MAX_MESSAGES_PER_DECISION: usize = 64;
/// Longest agent id a message may be sent to, in bytes.
pub const MAX_TARGET_ID_BYTES: usize = 256;
/// Longest agent type name a message may be sent to, in bytes.
pub const MAX_TYPE_NAME_BYTES: usize = 200;
/// Longest ask id a message may name, in bytes: enough for the ask of an
/// agent with an id of [`MAX_TARGET_ID_BYTES`].
pub const MAX_ASK_ID_BYTES: usize = 600;

/// One agent, of any type: its type name and its id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRef {
    /// Name of the agent's type.
    #[serde(rename = "type")]
    pub agent_type: String,
    /// Id of the agent.
    pub id: String,
}

/// Whom to reply to: the agent that asked, and its ask. Comes with a message
/// that asks ([`AgentMessage::reply_to`]) and goes to
/// [`Ctx::reply`](crate::Ctx::reply), at once or in a later step: an agent
/// may keep it in its state.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyTo {
    /// The agent that asked.
    pub(crate) asker: AgentRef,
    /// Its ask.
    pub(crate) ask: WaitId,
}

/// A message another agent sent with [`Ctx::send`](crate::Ctx::send) or
/// [`Ctx::ask`](crate::Ctx::ask), delivered as
/// [`Input::Message`](crate::Input::Message).
#[derive(Clone, PartialEq)]
pub struct AgentMessage<C> {
    /// The agent that sent it.
    pub from: AgentRef,
    /// The message: a command of the receiving agent.
    pub body: C,
    /// Whom to reply to, if the sender asks for a reply. Rejecting the
    /// message tells the sender that its ask was rejected.
    pub reply_to: Option<ReplyTo>,
}

/// Without the body: it is never printed.
impl<C> fmt::Debug for AgentMessage<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentMessage")
            .field("from", &self.from)
            .field("reply_to", &self.reply_to)
            .finish_non_exhaustive()
    }
}

/// What became of an ask ([`Ctx::ask`](crate::Ctx::ask)), delivered as
/// [`Input::Reply`](crate::Input::Reply). The ask is closed, whatever the
/// agent decides.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentReply {
    /// The ask: the id [`Ctx::ask`](crate::Ctx::ask) returned.
    pub ask: WaitId,
    /// The agent that sent the reply.
    pub from: AgentRef,
    /// The reply, or that there is none.
    pub outcome: ReplyOutcome,
}

/// How an ask ended, in an [`AgentReply`].
#[derive(Clone, PartialEq)]
pub enum ReplyOutcome {
    /// The agent asked replied with this value.
    Answered(serde_json::Value),
    /// The ask was rejected: the agent asked rejected it or could not take
    /// it.
    Rejected,
}

/// The value's encoded length only: a reply is never printed.
impl fmt::Debug for ReplyOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReplyOutcome::Answered(value) => f
                .debug_struct("Answered")
                .field("value_len", &value.to_string().len())
                .finish(),
            ReplyOutcome::Rejected => f.write_str("Rejected"),
        }
    }
}

/// An ask's timeout came due before a reply arrived, delivered as
/// [`Input::AskTimedOut`](crate::Input::AskTimedOut). The ask is closed,
/// whatever the agent decides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AskTimedOut {
    /// The ask that timed out.
    pub ask: WaitId,
    /// The due time it was made with.
    pub due: Timestamp,
}

/// What an [`Outgoing`] message is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutgoingKind {
    /// A message that expects no reply.
    Message,
    /// A message that asks for a reply, with the sender's ask.
    Ask(WaitId),
    /// The reply to the target's ask.
    Reply(WaitId),
    /// The target's ask was rejected; there is no body.
    Rejected(WaitId),
}

/// A message to append to the target's commands in the same transaction as
/// the journal.
#[derive(Clone, PartialEq, Eq)]
pub struct Outgoing {
    /// The agent it goes to.
    pub to: AgentRef,
    /// What it is.
    pub what: OutgoingKind,
    /// The body as JSON; empty for [`OutgoingKind::Rejected`].
    pub body: Vec<u8>,
    /// Seq of the matching `MessageSent` journal record.
    pub seq: u64,
}

/// The body's length only: a body is never printed.
impl fmt::Debug for Outgoing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Outgoing")
            .field("to", &self.to)
            .field("what", &self.what)
            .field("body_len", &self.body.len())
            .field("seq", &self.seq)
            .finish()
    }
}

/// A message a decision sends, before its record has a seq.
pub(crate) struct Draft {
    /// The agent it goes to.
    pub(crate) to: AgentRef,
    /// What it is.
    pub(crate) what: OutgoingKind,
    /// The body; `None` for [`OutgoingKind::Rejected`].
    pub(crate) body: Option<Box<RawValue>>,
}

impl Draft {
    /// The body's length in bytes.
    fn body_len(&self) -> usize {
        self.body.as_ref().map_or(0, |body| body.get().len())
    }

    /// The JSON payload of the message's `MessageSent` record.
    pub(crate) fn payload(&self) -> Vec<u8> {
        let (what, ask) = match &self.what {
            OutgoingKind::Message => ("message", None),
            OutgoingKind::Ask(ask) => ("ask", Some(ask)),
            OutgoingKind::Reply(ask) => ("reply", Some(ask)),
            OutgoingKind::Rejected(ask) => ("rejected", Some(ask)),
        };
        let record = SentRecord {
            to: &self.to,
            what,
            body: self.body.as_deref(),
            ask,
        };
        serde_json::to_vec(&record).expect("strings and encoded JSON always encode")
    }

    /// The message to send, recorded by the `MessageSent` record `seq`.
    pub(crate) fn outgoing(self, seq: u64) -> Outgoing {
        let body = self.body.map(|body| Box::<str>::from(body).into());
        Outgoing {
            to: self.to,
            what: self.what,
            body: body.map(String::into_bytes).unwrap_or_default(),
            seq,
        }
    }
}

/// The body's length only: a body is never printed.
impl fmt::Debug for Draft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Draft")
            .field("to", &self.to)
            .field("what", &self.what)
            .field("body_len", &self.body_len())
            .finish()
    }
}

/// Payload of a `MessageSent` record.
#[derive(Serialize)]
struct SentRecord<'a> {
    /// The target.
    to: &'a AgentRef,
    /// `message`, `ask`, `reply` or `rejected`.
    what: &'static str,
    /// The body, as it was encoded.
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<&'a RawValue>,
    /// The ask made, answered or rejected.
    #[serde(skip_serializing_if = "Option::is_none")]
    ask: Option<&'a WaitId>,
}

/// Whether a message may be sent to the agent `id` of type `agent_type`:
/// the type name has 1 to [`MAX_TYPE_NAME_BYTES`] bytes of
/// `A-Z a-z 0-9 . _ -`, the id 1 to [`MAX_TARGET_ID_BYTES`] bytes and no
/// control character. Whether the type exists is not checked.
pub fn check_target(agent_type: &str, id: &str) -> bool {
    let name_byte = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
    (1..=MAX_TYPE_NAME_BYTES).contains(&agent_type.len())
        && agent_type.bytes().all(name_byte)
        && (1..=MAX_TARGET_ID_BYTES).contains(&id.len())
        && !id.chars().any(char::is_control)
}

/// Whether a message may name `id` as the ask it makes, answers or rejects:
/// 1 to [`MAX_ASK_ID_BYTES`] bytes and no control character. The sender and
/// the receiver of a message both decide by this. Whether the ask is open is
/// not checked.
pub fn check_ask_id(id: &str) -> bool {
    (1..=MAX_ASK_ID_BYTES).contains(&id.len()) && !id.chars().any(char::is_control)
}

/// Refuses a message whose target [`check_target`] refuses, or whose ask
/// [`check_ask_id`] does: its receiver would not take it. The detail names
/// neither the type nor an id.
pub(crate) fn check(draft: &Draft) -> Result<(), Refused> {
    let detail = match &draft.what {
        _ if !check_target(&draft.to.agent_type, &draft.to.id) => {
            "a message names an invalid agent type or agent id"
        }
        OutgoingKind::Ask(ask) | OutgoingKind::Reply(ask) | OutgoingKind::Rejected(ask)
            if !check_ask_id(&ask.0) =>
        {
            "a message names an invalid ask id"
        }
        _ => return Ok(()),
    };
    Err((RejectReason::TargetInvalid, detail.to_owned()))
}

/// Refuses more than [`MAX_MESSAGES_PER_DECISION`] messages.
pub(crate) fn check_count(count: usize) -> Result<(), Refused> {
    if count > MAX_MESSAGES_PER_DECISION {
        return Err((
            RejectReason::TooManyMessages,
            format!("{count} messages sent, more than {MAX_MESSAGES_PER_DECISION}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wire shape `MessageSent` records hold, for every kind of message.
    #[test]
    fn sent_payloads_are_pinned() {
        let ask = || WaitId("acct-1:w1".into());
        // The body's bytes are kept: key order and number spelling too.
        let body = r#"{"z":1.50,"a":2}"#;
        for (what, rest, sent) in [
            (
                OutgoingKind::Message,
                r#""message","body":{"z":1.50,"a":2}"#,
                body,
            ),
            (
                OutgoingKind::Ask(ask()),
                r#""ask","body":{"z":1.50,"a":2},"ask":"acct-1:w1""#,
                body,
            ),
            (
                OutgoingKind::Reply(ask()),
                r#""reply","body":{"z":1.50,"a":2},"ask":"acct-1:w1""#,
                body,
            ),
            (
                OutgoingKind::Rejected(ask()),
                r#""rejected","ask":"acct-1:w1""#,
                "",
            ),
        ] {
            let draft = Draft {
                to: AgentRef {
                    agent_type: "ledger".into(),
                    id: "l-1".into(),
                },
                body: (!sent.is_empty()).then(|| RawValue::from_string(sent.into()).unwrap()),
                what,
            };
            let expected = format!(r#"{{"to":{{"type":"ledger","id":"l-1"}},"what":{rest}}}"#);
            assert_eq!(String::from_utf8(draft.payload()).unwrap(), expected);
            assert_eq!(draft.outgoing(7).body, sent.as_bytes());
        }
    }

    #[test]
    fn draft_debug_hides_the_body() {
        let draft = Draft {
            to: AgentRef {
                agent_type: "ledger".into(),
                id: "l-1".into(),
            },
            what: OutgoingKind::Message,
            body: Some(RawValue::from_string(r#""SECRET""#.into()).unwrap()),
        };
        let text = format!("{draft:?}");
        assert!(!text.contains("SECRET"), "{text}");
        assert!(text.contains("body_len: 8"), "{text}");
    }
}
