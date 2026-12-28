//! The pure processing step and journal folding.

use crate::agent::{
    Agent, ConverseRequest, Decision, Input, LateResult, LlmFailure, LlmOutput, LlmRequest,
    LlmResult, Message, ToolOutcome, ToolRequest, ToolResult,
};
use crate::codec::{Codec, CodecError, JsonCodec, json_decode_fault};
use crate::conversation::{
    Compaction, ContextView, Conversation, ConversationCall, ConversationChange, DeferredCall,
    Regeneration, Turn, ViewUpdate, choose_cut,
};
use crate::ctx::{ConversationDraft, Ctx, DraftOp, Operation};
use crate::dedupe;
use crate::envelope::{Cause, Envelope, Kind, Peer};
use crate::ids::{AgentId, CallId, Timestamp, WaitId};
use crate::messages::{
    self, AgentMessage, AgentRef, AgentReply, AskTimedOut, Outgoing, OutgoingKind, ReplyOutcome,
    ReplyTo,
};
use crate::summariser::{ConversationPolicy, render_summary};
use crate::timers::{self, TimerFired};
use crate::waits::{self, HumanInput, WaitEnd, WaitTimedOut};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

/// Codec name of plain UTF-8 text payloads, such as a rejection reason.
pub const TEXT_CODEC: &str = "text";

/// How many times a pending tool call may be ordered to run again
/// (`tool_retry`). The `tool_retry` after that many fails the call with
/// reason `retries_exhausted`.
pub const MAX_TOOL_RETRIES: u32 = 3;

/// `reason` of a `ResultRejected` record for a call this agent never made.
const UNKNOWN_CALL: &str = "unknown_call";
/// `reason` of a `ResultRejected` record for a pending call of the other
/// kind: a tool outcome for an LLM call, or an LLM answer for a tool call.
const KIND_MISMATCH: &str = "kind_mismatch";
/// `reason` of the `ToolFailed` record of a `tool_retry` past
/// [`MAX_TOOL_RETRIES`].
const RETRIES_EXHAUSTED: &str = "retries_exhausted";

/// A call with a recorded intent and no recorded answer yet.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum PendingCall {
    /// An LLM call, with its request.
    Llm(LlmRequest),
    /// A tool call.
    Tool {
        /// The request.
        request: ToolRequest,
        /// How many times the call was ordered to run again (`ToolRetry`
        /// records) since its intent.
        retries: u32,
    },
    /// A regeneration of the context view, started by a `CompactionStarted`
    /// record without a deferred call; answered by an `LlmResult` or
    /// `LlmFailed`.
    Regenerate(Regeneration),
}

/// The in-memory state of one agent instance, as folded from its journal.
pub struct AgentCell<A: Agent> {
    /// Agent state.
    pub state: A::State,
    /// Seq the next journal record of this agent takes.
    pub next_seq: u64,
    /// Calls with a recorded intent and no recorded answer yet, with their
    /// requests, so they can be dispatched again without reading the journal.
    pub pending_calls: BTreeMap<CallId, PendingCall>,
    /// Tool calls recorded as unknown (`ToolUnknown`) whose late outcome
    /// (`LateResult`) is not recorded yet.
    pub unknown_calls: BTreeSet<CallId>,
    /// Whether the agent was erased (an `Erased` record was folded). An
    /// erased cell folds no further record.
    pub erased: bool,
    /// The agent's conversation; empty for an agent that never uses it.
    pub conversation: Conversation,
    /// Timers held, by id, with their due times: scheduled and not yet
    /// fired or cancelled.
    pub timers: BTreeMap<String, Timestamp>,
    /// Waits open, by id, with their due times (`None` for a wait without
    /// a timeout): opened and not yet answered, timed out or closed.
    pub waits: BTreeMap<WaitId, Option<Timestamp>>,
    /// The open waits that are asks, with the agent asked: a subset of the
    /// keys of `waits`. The others wait for a human.
    pub asks: BTreeMap<WaitId, AgentRef>,
    /// The number the agent's next wait takes (`"<agent>:w<n>"`); starts
    /// at 1.
    pub next_wait: u64,
    /// Command ids remembered, with the arrival times of the inputs that
    /// carried them: an input repeating one within
    /// [`Agent::DEDUPE_WINDOW`] is a duplicate.
    pub seen: BTreeMap<String, Timestamp>,
}

impl<A: Agent> Default for AgentCell<A> {
    fn default() -> Self {
        AgentCell {
            state: A::State::default(),
            next_seq: 1,
            pending_calls: BTreeMap::new(),
            unknown_calls: BTreeSet::new(),
            erased: false,
            conversation: Conversation::default(),
            timers: BTreeMap::new(),
            waits: BTreeMap::new(),
            asks: BTreeMap::new(),
            next_wait: 1,
            seen: BTreeMap::new(),
        }
    }
}

impl<A: Agent> AgentCell<A> {
    /// The regeneration in progress, if any: its call id and what it
    /// rebuilds.
    pub fn regenerating(&self) -> Option<(&CallId, &Regeneration)> {
        self.pending_calls
            .iter()
            .find_map(|(call_id, pending)| match pending {
                PendingCall::Regenerate(regeneration) => Some((call_id, regeneration)),
                PendingCall::Llm(_) | PendingCall::Tool { .. } => None,
            })
    }
}

impl<A: Agent> Clone for AgentCell<A> {
    fn clone(&self) -> Self {
        AgentCell {
            state: self.state.clone(),
            next_seq: self.next_seq,
            pending_calls: self.pending_calls.clone(),
            unknown_calls: self.unknown_calls.clone(),
            erased: self.erased,
            conversation: self.conversation.clone(),
            timers: self.timers.clone(),
            waits: self.waits.clone(),
            asks: self.asks.clone(),
            next_wait: self.next_wait,
            seen: self.seen.clone(),
        }
    }
}

impl<A: Agent> PartialEq for AgentCell<A>
where
    A::State: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.state == other.state
            && self.next_seq == other.next_seq
            && self.pending_calls == other.pending_calls
            && self.unknown_calls == other.unknown_calls
            && self.erased == other.erased
            && self.conversation == other.conversation
            && self.timers == other.timers
            && self.waits == other.waits
            && self.asks == other.asks
            && self.next_wait == other.next_wait
            && self.seen == other.seen
    }
}

impl<A: Agent> fmt::Debug for AgentCell<A>
where
    A::State: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentCell")
            .field("state", &self.state)
            .field("next_seq", &self.next_seq)
            .field("pending_calls", &self.pending_calls)
            .field("unknown_calls", &self.unknown_calls)
            .field("erased", &self.erased)
            .field("conversation", &self.conversation)
            // How many only: a timer id is never printed.
            .field("timers", &self.timers.len())
            .field("waits", &self.waits)
            .field("asks", &self.asks)
            .field("next_wait", &self.next_wait)
            // How many only: a command id is never printed.
            .field("seen", &self.seen.len())
            .finish()
    }
}

/// What an incoming record is.
#[derive(Clone, PartialEq, Eq)]
pub enum IncomingKind {
    /// A command for the agent.
    Command,
    /// The result of an LLM call; the payload is its
    /// [`LlmOutput`] as JSON.
    LlmResult,
    /// An LLM call that ended without a result; [`Incoming::reason`] says why.
    LlmFailed,
    /// The result of a tool call; the payload is the returned value as JSON.
    ToolResult,
    /// A tool call that failed for good; [`Incoming::reason`] says why.
    ToolFailed,
    /// A tool call whose outcome is not known; [`Incoming::reason`] says why.
    ToolUnknown,
    /// A tool call the runtime refused to run; [`Incoming::reason`] says why.
    ToolRejected,
    /// An order to run a pending tool call again. `ordinal` is the retry
    /// it asks for (`truso-retry` header): accepted only if it is one more
    /// than the retries the call already had, so a repeated or stray order
    /// is a duplicate. `None` if the header is missing or not a decimal
    /// `u32`.
    ToolRetry {
        /// Which retry of the call this order asks for, counted from 1.
        ordinal: Option<u32>,
    },
    /// An order to erase the agent. The runtime sets `allowed` from whether
    /// the agent can be erased: it has a key, or its type is encrypted.
    Erase {
        /// Whether the agent can be erased; if not, the order is journaled
        /// as rejected with reason `not_encrypted`.
        allowed: bool,
    },
    /// An order to rebuild the context view with the summariser named
    /// `generator` (the policy's own summariser if `None`).
    Regenerate {
        /// Name of the summariser to use (`truso-generator` header).
        generator: Option<String>,
    },
    /// A timer came due: delivered as [`Input::TimerFired`] if the agent
    /// holds the timer `id` with due time `due`, else journaled as rejected
    /// with reason `timer_not_pending`.
    TimerFired {
        /// Id of the timer (`truso-timer-id` header).
        id: String,
        /// Its due time (`truso-due` header).
        due: Timestamp,
    },
    /// A human's reply to the wait `wait`; the payload is the reply as
    /// JSON. Delivered as [`Input::HumanInput`] if the wait is open and not
    /// an ask, else journaled as rejected with reason `wait_not_open`.
    HumanInput {
        /// The wait answered (`truso-wait-id` header).
        wait: WaitId,
    },
    /// The timeout of the wait `wait` came due: delivered as
    /// [`Input::WaitTimedOut`], or [`Input::AskTimedOut`] for an ask, if the
    /// wait is open with due time `due`, else journaled as rejected with reason `wait_not_open`.
    WaitTimedOut {
        /// The wait (`truso-wait-id` header).
        wait: WaitId,
        /// Its due time (`truso-due` header).
        due: Timestamp,
    },
    /// A message from another agent; the payload is its body, decoded as a
    /// command. Delivered as [`Input::Message`].
    Message {
        /// The agent that sent it (`truso-from-type` and `truso-from-id`
        /// headers).
        from: AgentRef,
        /// The sender's ask, if it asks for a reply (`truso-ask-id`
        /// header).
        ask: Option<WaitId>,
    },
    /// Another agent's reply to the ask `ask`; the payload is the reply as
    /// JSON, ignored if `rejected`. Delivered as [`Input::Reply`] if the ask
    /// is open, else journaled as rejected with reason `wait_not_open`.
    Reply {
        /// The agent that sent it (`truso-from-type` and `truso-from-id`
        /// headers).
        from: AgentRef,
        /// The ask answered (`truso-ask-id` header).
        ask: WaitId,
        /// Whether the ask was rejected (`truso-reply-outcome` header).
        rejected: bool,
    },
    /// A record kind this version does not know, with the kind's name;
    /// journaled as rejected.
    Unknown(String),
}

/// As derived, but a timer id is never printed: its length is.
impl fmt::Debug for IncomingKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IncomingKind::Command => f.write_str("Command"),
            IncomingKind::LlmResult => f.write_str("LlmResult"),
            IncomingKind::LlmFailed => f.write_str("LlmFailed"),
            IncomingKind::ToolResult => f.write_str("ToolResult"),
            IncomingKind::ToolFailed => f.write_str("ToolFailed"),
            IncomingKind::ToolUnknown => f.write_str("ToolUnknown"),
            IncomingKind::ToolRejected => f.write_str("ToolRejected"),
            IncomingKind::ToolRetry { ordinal } => f
                .debug_struct("ToolRetry")
                .field("ordinal", ordinal)
                .finish(),
            IncomingKind::Erase { allowed } => {
                f.debug_struct("Erase").field("allowed", allowed).finish()
            }
            IncomingKind::Regenerate { generator } => f
                .debug_struct("Regenerate")
                .field("generator", generator)
                .finish(),
            IncomingKind::TimerFired { id, due } => f
                .debug_struct("TimerFired")
                .field("id_len", &id.len())
                .field("due", due)
                .finish(),
            IncomingKind::HumanInput { wait } => {
                f.debug_struct("HumanInput").field("wait", wait).finish()
            }
            IncomingKind::WaitTimedOut { wait, due } => f
                .debug_struct("WaitTimedOut")
                .field("wait", wait)
                .field("due", due)
                .finish(),
            IncomingKind::Message { from, ask } => f
                .debug_struct("Message")
                .field("from", from)
                .field("ask", ask)
                .finish(),
            IncomingKind::Reply {
                from,
                ask,
                rejected,
            } => f
                .debug_struct("Reply")
                .field("from", from)
                .field("ask", ask)
                .field("rejected", rejected)
                .finish(),
            IncomingKind::Unknown(name) => f.debug_tuple("Unknown").field(name).finish(),
        }
    }
}

/// Why an input was journaled as `InputRejected`; recorded as the record's `reason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// A command whose codec this version cannot decode.
    UnknownCodec,
    /// A record whose kind this version does not know.
    UnknownKind,
    /// A payload that does not decode with its codec.
    DecodeFailed,
    /// The agent rejected the input, panicked, or produced something that
    /// cannot be encoded.
    Agent,
    /// An order to erase an agent that has no key, of a type that is not
    /// encrypted.
    NotEncrypted,
    /// The agent called `converse` while a conversation call was
    /// outstanding, or twice in one decision.
    ConversationCallPending,
    /// An order to regenerate a conversation that has no context view.
    NoView,
    /// An order to regenerate with a summariser the agent type's policy does
    /// not have (or with no policy).
    UnknownGenerator,
    /// An order to regenerate while a compaction or a regeneration is in
    /// progress.
    CompactionRunning,
    /// A timer firing for a timer the agent does not hold with that due
    /// time: fired already, cancelled, replaced or never scheduled.
    TimerNotPending,
    /// The agent scheduled or cancelled a timer with an empty id, one longer
    /// than [`MAX_TIMER_ID_BYTES`](crate::timers::MAX_TIMER_ID_BYTES) bytes,
    /// or one holding a control character.
    TimerIdInvalid,
    /// The agent would hold more than [`MAX_TIMERS`](crate::timers::MAX_TIMERS)
    /// timers.
    TooManyTimers,
    /// The agent scheduled a timer with a delay over
    /// [`MAX_DELAY`](crate::timers::MAX_DELAY), or one whose due time does
    /// not fit, or opened a wait with such a timeout.
    DelayTooLong,
    /// A reply or timeout for a wait that is not open: answered, timed
    /// out or closed already, never opened, or (a timeout) with another due
    /// time.
    WaitNotOpen,
    /// The agent would hold more than [`MAX_WAITS`](crate::waits::MAX_WAITS)
    /// waits open.
    TooManyWaits,
    /// An input repeating the command id of one that took effect less than
    /// [`Agent::DEDUPE_WINDOW`] before.
    DuplicateCommand,
    /// An input whose command id is empty, longer than
    /// [`MAX_COMMAND_ID_BYTES`](crate::dedupe::MAX_COMMAND_ID_BYTES) bytes,
    /// or holds a control character.
    CommandIdInvalid,
    /// The agent sent a message to an agent type that is not set up. Never
    /// returned by [`step_with`]: the runtime finds out and calls
    /// [`refuse`].
    UnknownTarget,
    /// The agent sent a message to an agent type or id that
    /// [`check_target`](crate::messages::check_target) refuses, or one that
    /// names an ask id [`check_ask_id`](crate::messages::check_ask_id)
    /// refuses; or its own type name or id is one the first refuses: the
    /// runtime finds that out and calls [`refuse`].
    TargetInvalid,
    /// The agent sent a message larger than the target's commands may be.
    /// Never returned by [`step_with`]: the runtime finds out and calls
    /// [`refuse`].
    MessageTooLarge,
    /// The agent sent more than
    /// [`MAX_MESSAGES_PER_DECISION`](crate::messages::MAX_MESSAGES_PER_DECISION)
    /// messages in one decision.
    TooManyMessages,
}

impl RejectReason {
    /// The value written to the `reason` field.
    pub fn as_str(self) -> &'static str {
        match self {
            RejectReason::UnknownCodec => "unknown_codec",
            RejectReason::UnknownKind => "unknown_kind",
            RejectReason::DecodeFailed => "decode_failed",
            RejectReason::Agent => "agent",
            RejectReason::NotEncrypted => "not_encrypted",
            RejectReason::ConversationCallPending => "conversation_call_pending",
            RejectReason::NoView => "no_view",
            RejectReason::UnknownGenerator => "unknown_generator",
            RejectReason::CompactionRunning => "compaction_running",
            RejectReason::TimerNotPending => "timer_not_pending",
            RejectReason::TimerIdInvalid => "timer_id_invalid",
            RejectReason::TooManyTimers => "too_many_timers",
            RejectReason::DelayTooLong => "delay_too_long",
            RejectReason::WaitNotOpen => "wait_not_open",
            RejectReason::TooManyWaits => "too_many_waits",
            RejectReason::DuplicateCommand => "duplicate_command",
            RejectReason::CommandIdInvalid => "command_id_invalid",
            RejectReason::UnknownTarget => "unknown_target",
            RejectReason::TargetInvalid => "target_invalid",
            RejectReason::MessageTooLarge => "message_too_large",
            RejectReason::TooManyMessages => "too_many_messages",
        }
    }
}

/// Whether the `reason` of a journal record of `kind` is a fixed runtime
/// code, never agent text: true for [`Kind::InputRejected`]
/// ([`RejectReason::as_str`]) and [`Kind::ResultRejected`] (`unknown_call`,
/// `kind_mismatch`) only. What an agent wrote when it rejected is in the
/// record's payload.
///
/// Such a reason is not sealed for an encrypted type, so that a reader
/// without keys can read it. Journals written before that hold it as sealed
/// text: a reader of these two kinds opens a reason that is sealed text
/// (`enc:` prefix) and takes any other as it is. That is safe only because no
/// fixed code starts with that prefix; a new code must not either. For every
/// other kind the record's `encryption` marker stays the only sign.
pub fn reason_is_code(kind: Kind) -> bool {
    matches!(kind, Kind::InputRejected | Kind::ResultRejected)
}

/// One record read from the commands topic, decoded from its Kafka headers.
#[derive(Clone, PartialEq)]
pub struct Incoming {
    /// What the record is.
    pub kind: IncomingKind,
    /// Raw payload bytes.
    pub payload: Vec<u8>,
    /// Name of the payload codec.
    pub codec: String,
    /// Id of the call an LLM or tool outcome answers. Ignored for commands.
    pub call_id: Option<CallId>,
    /// Idempotency id of the command.
    pub command_id: Option<String>,
    /// Why a call failed, was rejected or has an unknown outcome, for
    /// [`IncomingKind::LlmFailed`], [`IncomingKind::ToolFailed`],
    /// [`IncomingKind::ToolRejected`] and [`IncomingKind::ToolUnknown`].
    pub reason: Option<String>,
    /// Position of the record in the commands topic.
    pub cause: Cause,
    /// Record timestamp; what [`Ctx::now`] returns.
    pub timestamp: Timestamp,
}

/// The payload's length only: it may be a reply or plaintext. The command
/// id's length only: it is never printed.
impl fmt::Debug for Incoming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Incoming")
            .field("kind", &self.kind)
            .field("payload_len", &self.payload.len())
            .field("codec", &self.codec)
            .field("call_id", &self.call_id)
            .field("command_id_len", &self.command_id.as_ref().map(String::len))
            .field("reason", &self.reason)
            .field("cause", &self.cause)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

/// An output to publish to the outputs topic in the same transaction as the journal.
#[derive(Clone, PartialEq, Eq)]
pub struct OutputRecord {
    /// Seq of the matching `OutputEmitted` journal record.
    pub seq: u64,
    /// Encoded output.
    pub payload: Vec<u8>,
    /// Name of the payload codec.
    pub codec: String,
}

/// Seq, codec and the payload's length only: an output may hold a wait
/// request or other content of an encrypted type.
impl fmt::Debug for OutputRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutputRecord")
            .field("seq", &self.seq)
            .field("codec", &self.codec)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

/// An effect to execute after the step commits.
#[derive(Clone, Debug, PartialEq)]
pub enum EffectRequest {
    /// Call an LLM; deliver the result as an `LlmResult` incoming record with
    /// `call_id`, or an `LlmFailed` one if the call fails for good.
    Llm {
        /// Id of the call, as recorded in the `LlmIntent` record.
        call_id: CallId,
        /// The request.
        request: LlmRequest,
    },
    /// Call a tool; deliver its outcome as a `ToolResult`, `ToolFailed`,
    /// `ToolUnknown` or `ToolRejected` incoming record with `call_id`, or
    /// order it to run again with a `ToolRetry` one whose ordinal is
    /// `retries + 1`.
    Tool {
        /// Id of the call, as recorded in the `ToolIntent` record.
        call_id: CallId,
        /// The request.
        request: ToolRequest,
        /// How many times the call had been ordered to run again when this
        /// effect was produced: 0 for its `ToolIntent`, `n` for its `n`-th
        /// `ToolRetry`.
        retries: u32,
    },
    /// Rebuild the context view; deliver the new summary call's output as an
    /// `LlmResult` incoming record with `call_id`, or an `LlmFailed` one if
    /// it cannot be built.
    Regenerate {
        /// Id of the regeneration, as recorded in its `CompactionStarted`
        /// record.
        call_id: CallId,
        /// What to rebuild.
        regeneration: Regeneration,
    },
}

/// Everything one step produces: records, outputs and messages to commit,
/// then effects to run.
#[derive(Clone, Debug, PartialEq)]
pub struct StepOutput {
    /// Journal records, with contiguous seqs starting at the cell's `next_seq`.
    pub journal: Vec<Envelope>,
    /// Outputs to publish.
    pub outputs: Vec<OutputRecord>,
    /// Effects to run once the transaction commits.
    pub effects: Vec<EffectRequest>,
    /// Messages to append to their targets' commands in the step's
    /// transaction, in the order of their `MessageSent` records.
    pub messages: Vec<Outgoing>,
}

/// Failure to fold a journal record into an [`AgentCell`].
#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    /// The record's seq is not the one the cell expects next.
    #[error("journal seq gap: expected {expected}, found {found}")]
    SeqGap {
        /// Seq the cell expected.
        expected: u64,
        /// Seq of the record.
        found: u64,
    },
    /// The record has a kind, codec or shape this version cannot fold.
    #[error("unsupported journal record: {0}")]
    Unsupported(String),
    /// An event, LLM request or tool request payload could not be decoded.
    /// The text gives the fault's category and position, never payload
    /// content ([`crate::codec::json_decode_fault`]).
    #[error("journal payload decode failed: {0}")]
    Decode(#[from] CodecError),
    /// The record was written with a schema version newer than this node's
    /// agent. It is never folded.
    #[error("journal record has schema version {found}, newer than this node's {node}")]
    NewerSchema {
        /// Schema version of the record.
        found: u32,
        /// `SCHEMA_VERSION` of the agent on this node.
        node: u32,
    },
    /// [`Agent::upcast_event`] failed or panicked for an older event.
    #[error("upcast of an event from schema version {from} failed: {reason}")]
    Upcast {
        /// Schema version the event was written with.
        from: u32,
        /// The hook's static reason, never payload content.
        reason: &'static str,
    },
}

/// Builds the journal records of one step, assigning contiguous seqs.
struct Records<'a> {
    agent_id: &'a AgentId,
    schema_version: u32,
    incoming: &'a Incoming,
    next_seq: u64,
    journal: Vec<Envelope>,
}

impl<'a> Records<'a> {
    fn new(agent_id: &'a AgentId, schema_version: u32, incoming: &'a Incoming, seq: u64) -> Self {
        Records {
            agent_id,
            schema_version,
            incoming,
            next_seq: seq,
            journal: Vec::new(),
        }
    }

    /// Appends a record and returns its seq.
    fn push(
        &mut self,
        kind: Kind,
        payload: Vec<u8>,
        codec: &str,
        call_id: Option<&CallId>,
        reason: Option<&str>,
    ) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.journal.push(Envelope {
            schema_version: self.schema_version,
            agent_id: self.agent_id.as_str().to_owned(),
            seq,
            kind: kind as i32,
            cause: Some(self.incoming.cause.clone()),
            timestamp_ms: self.incoming.timestamp.as_millis(),
            trace_id: Vec::new(),
            span_id: Vec::new(),
            payload,
            payload_codec: codec.to_owned(),
            command_id: self.incoming.command_id.clone(),
            encryption: None,
            call_id: call_id.map(|c| c.as_str().to_owned()),
            reason: reason.map(str::to_owned),
            blob: None,
            peer: None,
        });
        seq
    }

    /// Appends the record that stands for the incoming input itself. It
    /// carries the incoming call id only if the input is an LLM or tool
    /// outcome, and the sender only if it is a message or an agent's reply.
    fn push_input(&mut self, kind: Kind, payload: Vec<u8>, codec: &str, reason: Option<&str>) {
        let call_id = match self.incoming.kind {
            IncomingKind::LlmResult
            | IncomingKind::LlmFailed
            | IncomingKind::ToolResult
            | IncomingKind::ToolFailed
            | IncomingKind::ToolUnknown
            | IncomingKind::ToolRejected
            | IncomingKind::ToolRetry { .. } => self.incoming.call_id.clone(),
            IncomingKind::Command
            | IncomingKind::Erase { .. }
            | IncomingKind::Regenerate { .. }
            | IncomingKind::TimerFired { .. }
            | IncomingKind::HumanInput { .. }
            | IncomingKind::WaitTimedOut { .. }
            | IncomingKind::Message { .. }
            | IncomingKind::Reply { .. }
            | IncomingKind::Unknown(_) => None,
        };
        self.push(kind, payload, codec, call_id.as_ref(), reason);
        let (from, ask, outcome) = match &self.incoming.kind {
            IncomingKind::Message { from, ask } => (from, ask.as_ref(), None),
            IncomingKind::Reply {
                from,
                ask,
                rejected,
            } => {
                let outcome = if *rejected { "rejected" } else { "answered" };
                (from, Some(ask), Some(outcome))
            }
            _ => return,
        };
        if let Some(env) = self.journal.last_mut() {
            env.peer = Some(Peer {
                agent_type: from.agent_type.clone(),
                agent_id: from.id.clone(),
                ask: ask.map(|ask| ask.as_str().to_owned()),
                outcome: outcome.map(str::to_owned),
            });
        }
    }

    /// Appends the `InputReceived` record of the input. Its payload is empty
    /// if the input has an answer record (`answered`), which holds what
    /// arrived; but the answer to an ask only closes it, so an agent's reply
    /// is here (empty if the ask was rejected).
    fn push_received(&mut self, answered: bool) {
        let incoming = self.incoming;
        let empty = match incoming.kind {
            IncomingKind::Reply { rejected, .. } => rejected,
            _ => answered,
        };
        let payload = if empty {
            Vec::new()
        } else {
            incoming.payload.clone()
        };
        self.push_input(Kind::InputReceived, payload, &incoming.codec, None);
    }
}

/// An incoming record that reaches the agent.
enum Delivery<C> {
    /// A command, for [`Agent::handle`].
    Command(C),
    /// The result of a pending LLM call, for [`Agent::handle`].
    LlmResult(LlmResult),
    /// The failure of a pending LLM call, for [`Agent::on_llm_failed`].
    LlmFailure(LlmFailure),
    /// The outcome of a pending tool call, for [`Agent::handle`].
    ToolResult(ToolResult),
    /// The outcome of a tool call resolved as unknown, for [`Agent::handle`].
    LateResult(LateResult),
    /// A held timer's firing, for [`Agent::handle`].
    TimerFired(TimerFired),
    /// A reply to an open wait, for [`Agent::handle`].
    HumanInput(HumanInput),
    /// An open wait's timeout, for [`Agent::handle`].
    WaitTimedOut(WaitTimedOut),
    /// A message from another agent, for [`Agent::handle`].
    Message(AgentMessage<C>),
    /// The reply to an open ask, for [`Agent::handle`].
    Reply(AgentReply),
    /// An open ask's timeout, for [`Agent::handle`].
    AskTimedOut(AskTimedOut),
}

/// The journal record of the call an input answers, of the timer it
/// fires, or of the wait it times out or the ask it answers: consumed
/// whatever the agent decides.
struct Answer {
    /// `LlmResult`, `LlmFailed`, `ToolResult`, `ToolFailed`, `ToolUnknown`,
    /// `ToolRejected`, `LateResult`, `TimerFired` or `WaitClosed`.
    kind: Kind,
    /// The result: an LLM call's output or a tool's value, as JSON; empty
    /// if the call did not return one. The timer's id and due time for a
    /// firing; the wait's id and how it closed for a timeout or an agent's
    /// reply.
    payload: Vec<u8>,
    /// Codec of `payload`.
    codec: &'static str,
    /// The call answered; `None` for a firing, a timeout or an agent's
    /// reply.
    call_id: Option<CallId>,
    /// Why the call did not return a result, if it did not.
    reason: Option<String>,
}

impl Answer {
    /// The answer record of `delivery`, if it answers a call. `incoming` is
    /// the record delivered: an LLM output or a tool's value is journaled
    /// as it arrived.
    fn of<C>(delivery: &Delivery<C>, incoming: &Incoming) -> Option<Answer> {
        let (kind, payload, codec, call_id, reason) = match delivery {
            Delivery::Command(_) | Delivery::HumanInput(_) | Delivery::Message(_) => return None,
            Delivery::LlmResult(r) => (
                Kind::LlmResult,
                incoming.payload.clone(),
                JsonCodec::NAME,
                &r.call_id,
                None,
            ),
            Delivery::LlmFailure(f) => (
                Kind::LlmFailed,
                Vec::new(),
                TEXT_CODEC,
                &f.call_id,
                Some(&f.reason),
            ),
            Delivery::ToolResult(r) => {
                let (kind, reason) = match &r.outcome {
                    ToolOutcome::Ok(_) => (Kind::ToolResult, None),
                    ToolOutcome::Failed(reason) => (Kind::ToolFailed, Some(reason)),
                    ToolOutcome::Rejected(reason) => (Kind::ToolRejected, Some(reason)),
                    ToolOutcome::Unknown(reason) => (Kind::ToolUnknown, Some(reason)),
                };
                match reason {
                    None => (
                        kind,
                        incoming.payload.clone(),
                        JsonCodec::NAME,
                        &r.call_id,
                        None,
                    ),
                    Some(reason) => (kind, Vec::new(), TEXT_CODEC, &r.call_id, Some(reason)),
                }
            }
            Delivery::LateResult(r) => match &r.outcome {
                Ok(_) => (
                    Kind::LateResult,
                    incoming.payload.clone(),
                    JsonCodec::NAME,
                    &r.call_id,
                    None,
                ),
                Err(reason) => (
                    Kind::LateResult,
                    Vec::new(),
                    TEXT_CODEC,
                    &r.call_id,
                    Some(reason),
                ),
            },
            Delivery::TimerFired(fired) => {
                return Some(Answer {
                    kind: Kind::TimerFired,
                    payload: timers::due_payload(&fired.id, fired.due),
                    codec: JsonCodec::NAME,
                    call_id: None,
                    reason: None,
                });
            }
            Delivery::WaitTimedOut(timed_out) => {
                return Some(Answer::closed(&timed_out.wait, WaitEnd::TimedOut));
            }
            Delivery::AskTimedOut(timed_out) => {
                return Some(Answer::closed(&timed_out.ask, WaitEnd::TimedOut));
            }
            Delivery::Reply(reply) => {
                return Some(Answer::closed(&reply.ask, WaitEnd::Answered));
            }
        };
        Some(Answer {
            kind,
            payload,
            codec,
            call_id: Some(call_id.clone()),
            reason: reason.cloned(),
        })
    }

    /// The answer that closes `wait`, as `how`.
    fn closed(wait: &WaitId, how: WaitEnd) -> Answer {
        Answer {
            kind: Kind::WaitClosed,
            payload: waits::closed_payload(wait, how),
            codec: JsonCodec::NAME,
            call_id: None,
            reason: None,
        }
    }

    /// Appends the answer record.
    fn push(self, records: &mut Records<'_>) {
        records.push(
            self.kind,
            self.payload,
            self.codec,
            self.call_id.as_ref(),
            self.reason.as_deref(),
        );
    }
}

/// An incoming record that does not reach the agent.
enum Refusal {
    /// An outcome for a call this agent made that is no longer pending (or,
    /// for a tool call resolved as unknown, one that is not a late result).
    Duplicate,
    /// An outcome for a call this agent never made.
    UnknownCall,
    /// An LLM outcome for a pending tool call, or a tool outcome for a
    /// pending LLM call.
    KindMismatch,
    /// An order to run a pending tool call again, below the retry limit:
    /// the call, its request and its retries counting this one.
    Retry(CallId, ToolRequest, u32),
    /// An order to erase the agent that is allowed.
    Erase,
    /// An order to regenerate the context view with the named summariser;
    /// whether it is accepted depends on the policy and the cell.
    Regenerate(Option<String>),
    /// The record cannot be decoded: reason and detail.
    Rejected(RejectReason, String),
}

/// Runs one input through the agent and returns the records to commit.
///
/// Pure: does not mutate the cell, reads no clock, and never panics outward
/// (a panic in the agent becomes an `InputRejected` record). Record order of
/// an accepted decision is `InputReceived`, \[answer\], \[`ConversationChanged`
/// `{"usage": n}`\], (`LlmIntent` | `ToolIntent`)* in call order (a
/// `converse` is an `LlmIntent` in its slot), `ConversationChanged`* in the
/// order of the agent's `append`, `retract` and `converse` calls (a
/// `converse` writes `{"call": {call_id, upto_seq}}`), `Event`*,
/// `OutputEmitted`*, \[`WaitClosed` `answered`\] (when the input is a
/// human's reply), (`TimerScheduled` | `TimerCancelled` | `WaitOpened` |
/// `WaitClosed` | `MessageSent`)* in the order of the agent's `schedule`,
/// `cancel`, `await_human`, `close_wait`, `send`, `ask` and `reply` calls (an
/// `ask` writes `MessageSent`, then `WaitOpened`; a `cancel` of a timer not
/// held or a `close_wait` of a wait not open writes none). The
/// answer is one of
/// `LlmResult`, `LlmFailed`, `ToolResult`, `ToolFailed`, `ToolUnknown`,
/// `ToolRejected`, `LateResult`, `TimerFired`, `WaitClosed` (`timed_out`,
/// or `answered` for an agent's reply).
/// The usage record holds the `usage.input_tokens` of the conversation
/// call's result, when the input is that result. A `converse`'s request
/// holds the turns as they were at the call, and the summary of older turns,
/// rendered by [`render_summary`], after its system text. A `retract` that
/// removes nothing writes no record. A decision that calls `converse` while a
/// conversation call is outstanding, or twice, is rejected with reason
/// `conversation_call_pending`, as an agent rejection.
///
/// Compaction (only with a policy, [`step_with`]): when a decision's
/// `converse` is due (the last conversation call read at least
/// `max_input_tokens`, this input's usage if it has one; or the call would
/// send more than `max_turns` turns) and a cut drops at least one turn, the
/// converse's slot holds `CompactionStarted` (its envelope `call_id` is the
/// converse's `CallId`, its payload the cut and the deferred call), the
/// summary call's `LlmIntent` follows the other intents, then the
/// `ConversationChanged` records without `{"call": ..}`. The effects are the
/// other calls, then the summary call. The summary call's outcome does not
/// reach the agent: it records `InputReceived`, the answer, then
/// \[`ContextViewUpdated`\] if the summary is usable, and the deferred
/// call's `LlmIntent` under its original `CallId`, with the new summary and
/// the turns after the cut (or, unusable, the old summary and every turn), up
/// to its `upto_seq`; the effect is the deferred call. Summariser panics are
/// caught: no compaction (in `request`), an unusable summary (in `summary`),
/// or no summary in the system text (in `render`).
/// The `InputReceived` record of an outcome carries the call id and an empty
/// payload; a result is in the answer record. A `tool_retry` below
/// [`MAX_TOOL_RETRIES`] records `InputReceived`, `ToolRetry` and runs the
/// call again without calling the agent. A `tool_retry` whose ordinal is not
/// the call's next retry (a resent or stray order) is a duplicate. An
/// allowed erase order records only its `Erased` record, with an empty
/// payload; one not allowed records only `InputRejected` with reason
/// `not_encrypted`. Neither calls the agent.
///
/// Timers: a decision's timer operations apply to the cell's timers in call
/// order, `schedule` setting `id -> incoming.timestamp + after`. An invalid
/// id, too long a delay, or more than [`MAX_TIMERS`](crate::timers::MAX_TIMERS)
/// timers rejects the input (`timer_id_invalid`, `delay_too_long`,
/// `too_many_timers`) as an agent rejection. A firing of a held timer with
/// its due time records `InputReceived` (empty payload) and `TimerFired`
/// (`{"id","due"}`) as its answer, which removes the timer whatever the
/// agent decides; any other firing records only `InputRejected` with reason
/// `timer_not_pending` and does not call the agent.
///
/// Waits: `await_human` opens the wait `"<agent>:w<n>"`, `n` from
/// `cell.next_wait` and the waits opened earlier in the decision, due
/// `incoming.timestamp + timeout` if it has one (`WaitOpened`
/// `{"wait"[,"due"]}`). More than [`MAX_WAITS`](crate::waits::MAX_WAITS)
/// waits open, or too long a timeout, rejects the input (`too_many_waits`,
/// `delay_too_long`) as an agent rejection. A human's reply to an open wait
/// records `InputReceived` with the reply as its payload; accepted, it closes the
/// wait (`WaitClosed` `answered`), rejected, it records only
/// `InputRejected` and the wait stays open. A timeout of an open wait with
/// its due time records `InputReceived` (empty payload) and `WaitClosed`
/// `timed_out` as its answer, which closes the wait whatever the agent
/// decides. A reply or timeout for a wait not open records only
/// `InputRejected` with reason `wait_not_open`; a reply that is not JSON,
/// with `decode_failed`. Neither calls the agent.
///
/// Messages: each `send` of an accepted decision records `MessageSent`
/// (`{"to":{"type","id"},"what":"message","body"}`) and returns one
/// [`Outgoing`] with that record's seq. A target that
/// [`check_target`](crate::messages::check_target) refuses, an ask id that
/// [`check_ask_id`](crate::messages::check_ask_id) refuses, or more than
/// [`MAX_MESSAGES_PER_DECISION`](crate::messages::MAX_MESSAGES_PER_DECISION)
/// messages, rejects the input (`target_invalid`, `too_many_messages`) as
/// an agent rejection. A message received is handled as a command is; the
/// record that stands for it (`InputReceived` or `InputRejected`) names its
/// sender in `peer`. A message found undeliverable after the step is
/// refused with [`refuse`].
///
/// Asks: `ask` sends a message with `"what":"ask"` and opens a wait, with an
/// id and a due time as `await_human` does and under the same limits, whose
/// `WaitOpened` record names the agent asked (`"ask":{"type","id"}`). The
/// message asked is received with `reply_to`; `reply` sends one with
/// `"what":"reply"`. If the step of a message that asks ends in
/// `InputRejected`, for whatever reason, a `MessageSent` record with
/// `"what":"rejected"` and no body follows it and its message tells the
/// sender; not if [`check_target`](crate::messages::check_target) refuses the
/// sender. A reply to an open ask records `InputReceived` with the reply as
/// its payload (empty for a rejected ask) and `WaitClosed` `answered` as its
/// answer, which closes the ask whatever the agent decides; both the timeout
/// and [`Ctx::close_wait`] act on an ask as on a human wait. A reply for an
/// ask not open, a human's reply to an ask and an agent's reply to a human
/// wait record only `InputRejected` with reason `wait_not_open`; a reply that
/// is not JSON, with `decode_failed`, and the ask stays open.
///
/// Command ids: the id of an input that would record `InputReceived` (one
/// that reaches the agent, or an accepted order to retry or regenerate) is
/// checked first; any other input keeps its outcome. An id that is empty, too long or holds a control
/// character records only `InputRejected` with reason `command_id_invalid`;
/// one remembered less than [`Agent::DEDUPE_WINDOW`] ago, only
/// `InputRejected` with reason `duplicate_command`. Neither calls the agent.
/// Folding the input's `InputReceived` record remembers the id, so a
/// command the agent rejects is not remembered and its retry is evaluated
/// again.
///
/// Regeneration (only with a policy, [`step_with`]): an order to regenerate
/// records `InputReceived` and `CompactionStarted` without a deferred call,
/// and its effect is [`EffectRequest::Regenerate`]; or it is rejected with
/// reason `unknown_generator`, `no_view` or `compaction_running`. Its
/// outcome records `InputReceived`, the answer and, if the summary is
/// usable, `ContextViewUpdated`. Neither calls the agent. While it is in
/// progress a `converse` is not compacted.
pub fn step<A: Agent>(agent_id: &AgentId, cell: &AgentCell<A>, incoming: Incoming) -> StepOutput {
    step_with(agent_id, cell, incoming, None)
}

/// `step` with the agent type's conversation policy; `step(a, c, i)` is `step_with(a, c, i, None)`.
///
/// With a policy, the summary of older turns is rendered into a
/// conversation call's system text by the policy's
/// [`Summariser::render`](crate::Summariser::render) (left out if it
/// panics) instead of [`render_summary`], and a conversation over the
/// policy's limits is compacted (see [`step`]). Without one, the outcome of
/// a summary call already out sends the deferred call uncompacted.
pub fn step_with<A: Agent>(
    agent_id: &AgentId,
    cell: &AgentCell<A>,
    incoming: Incoming,
    policy: Option<&ConversationPolicy>,
) -> StepOutput {
    let mut records = Records::new(agent_id, A::SCHEMA_VERSION, &incoming, cell.next_seq);

    let delivery = match classify::<A>(agent_id, cell, &incoming) {
        Ok(delivery) => delivery,
        Err(Refusal::Duplicate) => {
            records.push_input(
                Kind::DuplicateResultIgnored,
                incoming.payload.clone(),
                &incoming.codec,
                None,
            );
            return only(records.journal);
        }
        Err(Refusal::UnknownCall) => return result_rejected(records, UNKNOWN_CALL),
        Err(Refusal::KindMismatch) => return result_rejected(records, KIND_MISMATCH),
        Err(Refusal::Retry(call_id, request, retries)) => {
            if let Err((reason, detail)) = check_command_id(cell, &incoming) {
                return rejected(records, reason, detail);
            }
            records.push_input(Kind::InputReceived, Vec::new(), &incoming.codec, None);
            records.push(
                Kind::ToolRetry,
                Vec::new(),
                TEXT_CODEC,
                Some(&call_id),
                None,
            );
            return StepOutput {
                journal: records.journal,
                outputs: Vec::new(),
                effects: vec![EffectRequest::Tool {
                    call_id,
                    request,
                    retries,
                }],
                messages: Vec::new(),
            };
        }
        Err(Refusal::Erase) => {
            records.push_input(Kind::Erased, Vec::new(), TEXT_CODEC, None);
            return only(records.journal);
        }
        Err(Refusal::Regenerate(generator)) => {
            return start_regeneration(records, agent_id, cell, generator.as_deref(), policy);
        }
        Err(Refusal::Rejected(reason, detail)) => return rejected(records, reason, detail),
    };
    // An erase order never gets here: it is a refusal.
    if let Err((reason, detail)) = check_command_id(cell, &incoming) {
        return rejected(records, reason, detail);
    }
    let answer = Answer::of(&delivery, &incoming);
    // What the input itself consumes: the timer firing, the wait timing
    // out, the ask answered, or the human wait answered (closed only if the
    // agent accepts).
    let consumed = match &delivery {
        Delivery::TimerFired(fired) => Consumed::Timer(fired.id.clone()),
        Delivery::WaitTimedOut(timed_out) => Consumed::Wait(timed_out.wait.clone()),
        Delivery::AskTimedOut(timed_out) => Consumed::Wait(timed_out.ask.clone()),
        Delivery::Reply(reply) => Consumed::Wait(reply.ask.clone()),
        Delivery::HumanInput(input) => Consumed::Answered(input.wait.clone()),
        _ => Consumed::Nothing,
    };
    let conversation = &cell.conversation;
    // The LLM call the input answers, if it is an LLM outcome.
    let answered = match &delivery {
        Delivery::LlmResult(result) => Some(&result.call_id),
        Delivery::LlmFailure(failure) => Some(&failure.call_id),
        _ => None,
    };
    let output = match &delivery {
        Delivery::LlmResult(result) => Some(&result.output),
        _ => None,
    };
    let regenerated = answered.and_then(|call_id| match cell.pending_calls.get(call_id) {
        Some(PendingCall::Regenerate(regeneration)) => Some((call_id, regeneration)),
        _ => None,
    });
    if let Some((call_id, regeneration)) = regenerated {
        return finish_regeneration(
            records,
            answer,
            output,
            conversation,
            (call_id, regeneration),
            policy,
        );
    }
    let summarised = conversation
        .compacting
        .as_ref()
        .filter(|compaction| answered == Some(&compaction.summary_call))
        .and_then(|compaction| Some((compaction, compaction.deferred.as_ref()?)));
    if let Some((compaction, deferred)) = summarised {
        return finish_compaction(
            records,
            answer,
            output,
            conversation,
            (compaction, deferred),
            policy,
        );
    }
    let answers_call =
        answered.is_some() && answered == conversation.call.as_ref().map(|call| &call.call_id);
    // The input tokens of the conversation call's result, if the input is it.
    let usage = match &delivery {
        Delivery::LlmResult(result) if answers_call => Some(result.output.usage.input_tokens),
        _ => None,
    };
    // An outstanding call the input does not answer: its turns stay.
    let (floor, busy) = match &conversation.call {
        Some(call) if !answers_call => {
            let protected = conversation.turns.iter();
            (
                protected.filter(|turn| turn.seq <= call.upto_seq).count(),
                true,
            )
        }
        _ => (0, false),
    };
    let draft = ConversationDraft::new(turn_messages(conversation), floor, busy);

    let first_intent_seq =
        cell.next_seq + 1 + u64::from(answer.is_some()) + u64::from(usage.is_some());
    let mut ctx = Ctx::new(
        agent_id,
        incoming.timestamp,
        cell.next_seq,
        first_intent_seq,
        draft,
        cell.next_wait,
    );
    // Agent code (handle, on_llm_failed, and the Serialize impls of its
    // events) runs inside catch_unwind.
    let decision = panic::catch_unwind(AssertUnwindSafe(|| {
        let decision = match delivery {
            Delivery::Command(c) => A::handle(&cell.state, Input::Command(c), &mut ctx),
            Delivery::LlmResult(r) => A::handle(&cell.state, Input::LlmResult(r), &mut ctx),
            Delivery::LlmFailure(f) => A::on_llm_failed(&cell.state, f, &mut ctx),
            Delivery::ToolResult(r) => A::handle(&cell.state, Input::ToolResult(r), &mut ctx),
            Delivery::LateResult(r) => A::handle(&cell.state, Input::LateResult(r), &mut ctx),
            Delivery::TimerFired(t) => A::handle(&cell.state, Input::TimerFired(t), &mut ctx),
            Delivery::HumanInput(h) => A::handle(&cell.state, Input::HumanInput(h), &mut ctx),
            Delivery::WaitTimedOut(w) => A::handle(&cell.state, Input::WaitTimedOut(w), &mut ctx),
            Delivery::Message(m) => A::handle(&cell.state, Input::Message(m), &mut ctx),
            Delivery::Reply(r) => A::handle(&cell.state, Input::Reply(r), &mut ctx),
            Delivery::AskTimedOut(t) => A::handle(&cell.state, Input::AskTimedOut(t), &mut ctx),
        };
        match decision {
            Decision::Accept(events) => events
                .iter()
                .map(|e| JsonCodec::encode(e).map_err(|e| format!("event encoding failed: {e}")))
                .collect::<Result<Vec<_>, _>>(),
            Decision::Reject(reason) => Err(reason),
        }
    }));
    let encoded_events = match decision {
        Ok(Ok(encoded)) => encoded,
        Ok(Err(detail)) => return rejected_by_agent(records, answer, RejectReason::Agent, detail),
        Err(panic) => {
            return rejected_by_agent(
                records,
                answer,
                RejectReason::Agent,
                format!("agent panicked: {}", panic_message(&*panic)),
            );
        }
    };
    if ctx.conversation.refused {
        return rejected_by_agent(
            records,
            answer,
            RejectReason::ConversationCallPending,
            "a conversation call is outstanding".to_owned(),
        );
    }
    if let Some(detail) = ctx.encode_error.take() {
        return rejected_by_agent(records, answer, RejectReason::Agent, detail);
    }
    let operations = std::mem::take(&mut ctx.operations);
    let trailing = match trailing_records(cell, &consumed, operations, incoming.timestamp) {
        Ok(trailing) => trailing,
        Err((reason, detail)) => return rejected_by_agent(records, answer, reason, detail),
    };

    let ops = std::mem::take(&mut ctx.conversation.ops);
    // Seq of the first record after the intents of the decision's calls.
    let after_calls = first_intent_seq + ctx.calls.len() as u64;
    let tokens = usage.unwrap_or(conversation.last_input_tokens);
    let regenerating = cell.regenerating().is_some();
    let started = policy
        .filter(|policy| compaction_due(policy, tokens, &ops, regenerating))
        .and_then(|policy| {
            start_compaction(agent_id, conversation, &ops, &ctx, after_calls, policy)
        });
    let (resolved, started, first_change_seq) = match started {
        // The summary call's intent takes `after_calls`.
        Some((resolved, started)) => (resolved, Some(started), after_calls + 1),
        None => (
            resolve_conversation(conversation, &ops, &ctx.calls, after_calls, false),
            None,
            after_calls,
        ),
    };
    if let (Some(call), None) = (&resolved.converse, &started) {
        let rendered = render_view(conversation.view.as_ref(), policy);
        let messages = ctx.conversation.turns[..call.seqs.len()].to_vec();
        let EffectRequest::Llm { request, .. } = &mut ctx.calls[call.index] else {
            unreachable!("a converse slot holds an LLM call");
        };
        *request = call.request.fill(rendered.as_deref(), messages);
    }
    let changes = resolved.changes;
    let encoded = usage
        .map(|tokens| JsonCodec::encode(&ConversationChange::Usage(tokens)))
        .transpose()
        .and_then(|usage| {
            let changes = changes
                .iter()
                .map(JsonCodec::encode)
                .collect::<Result<Vec<_>, _>>()?;
            Ok((usage, changes))
        });
    let (encoded_usage, encoded_changes) = match encoded {
        Ok(encoded) => encoded,
        Err(e) => {
            let detail = format!("conversation change encoding failed: {e}");
            return rejected_by_agent(records, answer, RejectReason::Agent, detail);
        }
    };

    // The records of the calls' slots, then the summary call's intent.
    let mut encoded_intents = Vec::with_capacity(ctx.calls.len() + 1);
    for (slot, call) in ctx.calls.iter().enumerate() {
        let encoded = match (call, &started) {
            (EffectRequest::Llm { call_id, .. }, Some(started)) if slot == started.slot => {
                JsonCodec::encode(&started.compaction)
                    .map(|bytes| (Kind::CompactionStarted, bytes, call_id))
                    .map_err(|e| format!("compaction encoding failed: {e}"))
            }
            (EffectRequest::Llm { call_id, request }, _) => JsonCodec::encode(request)
                .map(|bytes| (Kind::LlmIntent, bytes, call_id))
                .map_err(|e| format!("LLM request encoding failed: {e}")),
            (
                EffectRequest::Tool {
                    call_id, request, ..
                },
                _,
            ) => JsonCodec::encode(request)
                .map(|bytes| (Kind::ToolIntent, bytes, call_id))
                .map_err(|e| format!("tool request encoding failed: {e}")),
            (EffectRequest::Regenerate { .. }, _) => {
                unreachable!("an agent's calls are LLM and tool calls")
            }
        };
        match encoded {
            Ok(encoded) => encoded_intents.push(encoded),
            Err(detail) => return rejected_by_agent(records, answer, RejectReason::Agent, detail),
        }
    }
    if let Some(started) = &started {
        match JsonCodec::encode(&started.request) {
            Ok(bytes) => {
                encoded_intents.push((Kind::LlmIntent, bytes, &started.compaction.summary_call));
            }
            Err(e) => {
                let detail = format!("summary request encoding failed: {e}");
                return rejected_by_agent(records, answer, RejectReason::Agent, detail);
            }
        }
    }
    records.push_received(answer.is_some());
    if let Some(answer) = answer {
        answer.push(&mut records);
    }
    if let Some(bytes) = encoded_usage {
        push_change(&mut records, bytes);
    }
    for (kind, bytes, call_id) in encoded_intents {
        let seq = records.push(kind, bytes, JsonCodec::NAME, Some(call_id), None);
        debug_assert_eq!(*call_id, CallId::derive(agent_id, seq));
    }
    debug_assert_eq!(records.next_seq, first_change_seq);
    for bytes in encoded_changes {
        push_change(&mut records, bytes);
    }
    let mut effects = ctx.calls;
    if let Some(started) = started {
        effects.remove(started.slot);
        effects.push(EffectRequest::Llm {
            call_id: started.compaction.summary_call,
            request: started.request,
        });
    }
    for bytes in encoded_events {
        records.push(Kind::Event, bytes, JsonCodec::NAME, None, None);
    }
    let mut outputs = Vec::with_capacity(ctx.outputs.len());
    for payload in ctx.outputs {
        let seq = records.push(
            Kind::OutputEmitted,
            payload.clone(),
            JsonCodec::NAME,
            None,
            None,
        );
        outputs.push(OutputRecord {
            seq,
            payload,
            codec: JsonCodec::NAME.to_owned(),
        });
    }
    let mut messages = Vec::new();
    for record in trailing {
        let seq = records.push(record.kind, record.payload, JsonCodec::NAME, None, None);
        messages.extend(record.message.map(|message| message.outgoing(seq)));
    }

    StepOutput {
        journal: records.journal,
        outputs,
        effects,
        messages,
    }
}

/// The step of `incoming` when a message its accepted decision sends cannot
/// be sent (`reason`: [`RejectReason::UnknownTarget`],
/// [`RejectReason::MessageTooLarge`], or [`RejectReason::TargetInvalid`] if
/// the sender's own type name or id is invalid): the records [`step_with`]
/// would have returned had [`Agent::handle`] rejected the input, with `reason`, and no
/// messages of the decision's. The answer to a call or an ask, a firing or a
/// timeout is still consumed.
///
/// `cell` and `incoming` are those of a [`step_with`] that returned
/// messages; the agent is not called again. If `incoming` is an ask, `reply`
/// says whether its sender is told that it was rejected, as [`step_with`]
/// tells it; without it nothing is sent, for when that reply itself cannot
/// be.
pub fn refuse<A: Agent>(
    agent_id: &AgentId,
    cell: &AgentCell<A>,
    incoming: &Incoming,
    reason: RejectReason,
    reply: bool,
) -> StepOutput {
    let mut records = Records::new(agent_id, A::SCHEMA_VERSION, incoming, cell.next_seq);
    let delivery = classify::<A>(agent_id, cell, incoming).ok();
    // Only an ask is answered, with a message, though it is not delivered.
    debug_assert!(
        delivery.is_some() || matches!(incoming.kind, IncomingKind::Message { ask: Some(_), .. }),
        "refused an input whose step sent no message"
    );
    let answer = delivery.and_then(|delivery| Answer::of(&delivery, incoming));
    let detail = match reason {
        RejectReason::UnknownTarget => "a message names an agent type that is not set up",
        RejectReason::MessageTooLarge => "a message is larger than a command may be",
        RejectReason::TargetInvalid => "the sending agent's own type name or id is invalid",
        _ => "a message of the decision was refused",
    };
    if reply {
        return rejected_by_agent(records, answer, reason, detail.to_owned());
    }
    push_rejection(&mut records, answer, reason, detail.to_owned());
    only(records.journal)
}

/// What an input consumes by itself, before the agent's operations apply.
enum Consumed {
    /// Nothing.
    Nothing,
    /// The timer firing, by id: its `TimerFired` record is the answer.
    Timer(String),
    /// The wait timing out or the ask answered: its `WaitClosed` record is
    /// the answer.
    Wait(WaitId),
    /// The human wait answered: closed if the agent accepts.
    Answered(WaitId),
}

/// A record an accepted decision writes after its outputs.
struct Trailing {
    /// Its kind.
    kind: Kind,
    /// Its JSON payload.
    payload: Vec<u8>,
    /// The message it records, if it is a `MessageSent`.
    message: Option<messages::Draft>,
}

impl From<(Kind, Vec<u8>)> for Trailing {
    fn from((kind, payload): (Kind, Vec<u8>)) -> Self {
        Trailing {
            kind,
            payload,
            message: None,
        }
    }
}

/// The records an accepted decision writes after its outputs: `WaitClosed`
/// `answered` if the input is a human's reply, then one record per operation that
/// changes something, in call order. The operations apply to the cell's
/// timers and waits less what the input consumes; the cell's maps are
/// copied only if an operation touches them. The first invalid timer id
/// or message target, too long a delay, or too many timers, waits or
/// messages at the end refuses them all.
fn trailing_records<A: Agent>(
    cell: &AgentCell<A>,
    consumed: &Consumed,
    operations: Vec<Operation>,
    now: Timestamp,
) -> Result<Vec<Trailing>, timers::Refused> {
    let mut records: Vec<Trailing> = Vec::with_capacity(operations.len() + 1);
    if let Consumed::Answered(wait) = consumed {
        let payload = waits::closed_payload(wait, WaitEnd::Answered);
        records.push((Kind::WaitClosed, payload).into());
    }
    if operations.is_empty() {
        return Ok(records);
    }
    let mut held_timers = None;
    let mut held_waits = None;
    let mut sent = 0;
    for operation in operations {
        match operation {
            Operation::Schedule { id, after } => {
                let timers = timers_of(cell, consumed, &mut held_timers);
                records.push(timers::schedule(timers, &id, after, now)?.into());
            }
            Operation::Cancel { id } => {
                let timers = timers_of(cell, consumed, &mut held_timers);
                records.extend(timers::cancel(timers, &id)?.map(Trailing::from));
            }
            Operation::OpenWait { wait, timeout, ask } => {
                let waits = waits_of(cell, consumed, &mut held_waits);
                records.push(waits::open(waits, &wait, timeout, ask.as_ref(), now)?.into());
            }
            Operation::CloseWait { wait } => {
                let waits = waits_of(cell, consumed, &mut held_waits);
                records.extend(waits::close(waits, &wait).map(Trailing::from));
            }
            Operation::Send(message) => {
                messages::check(&message)?;
                sent += 1;
                records.push(Trailing {
                    kind: Kind::MessageSent,
                    payload: message.payload(),
                    message: Some(message),
                });
            }
        }
    }
    if let Some(timers) = &held_timers {
        timers::check_count(timers)?;
    }
    if let Some(waits) = &held_waits {
        waits::check_count(waits)?;
    }
    messages::check_count(sent)?;
    Ok(records)
}

/// The decision's copy of the cell's timers, without the one firing; made
/// on first use.
fn timers_of<'h, A: Agent>(
    cell: &AgentCell<A>,
    consumed: &Consumed,
    held: &'h mut Option<BTreeMap<String, Timestamp>>,
) -> &'h mut BTreeMap<String, Timestamp> {
    held.get_or_insert_with(|| {
        let mut timers = cell.timers.clone();
        if let Consumed::Timer(id) = consumed {
            timers.remove(id);
        }
        timers
    })
}

/// The decision's copy of the cell's open waits, without the one timing out
/// or answered; made on first use.
fn waits_of<'h, A: Agent>(
    cell: &AgentCell<A>,
    consumed: &Consumed,
    held: &'h mut Option<BTreeMap<WaitId, Option<Timestamp>>>,
) -> &'h mut BTreeMap<WaitId, Option<Timestamp>> {
    held.get_or_insert_with(|| {
        let mut waits = cell.waits.clone();
        if let Consumed::Wait(wait) | Consumed::Answered(wait) = consumed {
            waits.remove(wait);
        }
        waits
    })
}

/// The messages of the conversation's turns, oldest first.
fn turn_messages(conversation: &Conversation) -> Vec<Message> {
    conversation
        .turns
        .iter()
        .map(|turn| turn.message.clone())
        .collect()
}

/// Appends a `ConversationChanged` record holding `bytes`.
fn push_change(records: &mut Records<'_>, bytes: Vec<u8>) {
    records.push(
        Kind::ConversationChanged,
        bytes,
        JsonCodec::NAME,
        None,
        None,
    );
}

/// The decision's conversation changes, resolved to records.
struct Resolved {
    /// The `ConversationChanged` payloads, in call order.
    changes: Vec<ConversationChange>,
    /// The decision's `converse`, if it made one.
    converse: Option<Converse>,
}

/// A decision's `converse`, resolved.
struct Converse {
    /// Index of its placeholder in `Ctx::calls`.
    index: usize,
    /// The seqs of the turns at the call, oldest first: its request holds
    /// these turns (the first ones of the decision's working turns).
    seqs: Vec<u64>,
    /// The request, without its messages.
    request: ConverseRequest,
}

impl Converse {
    /// Seq of the last turn its request holds; 0 if it holds none.
    fn upto_seq(&self) -> u64 {
        self.seqs.last().copied().unwrap_or(0)
    }
}

/// The `ConversationChanged` payloads of the decision's `append`, `retract`
/// and `converse` calls (`ops`), in call order; the first takes seq
/// `first_change_seq`, and a turn appended in this decision has the seq of
/// its `Append` record. A `converse` writes `{"call": ..}`, unless
/// `compacted` (its `CompactionStarted` record marks the call instead).
///
/// The turns at a call are the first ones of the decision's final turns: a
/// `retract` after a `converse` cannot reach them.
fn resolve_conversation(
    conversation: &Conversation,
    ops: &[DraftOp],
    calls: &[EffectRequest],
    first_change_seq: u64,
    compacted: bool,
) -> Resolved {
    // The seqs of the working turns, as the ops change them.
    let mut seqs: Vec<u64> = conversation.turns.iter().map(|turn| turn.seq).collect();
    let mut changes = Vec::with_capacity(ops.len());
    let mut converse = None;
    for op in ops {
        let seq = first_change_seq + changes.len() as u64;
        match op {
            DraftOp::Append(message) => {
                seqs.push(seq);
                changes.push(ConversationChange::Append(message.clone()));
            }
            DraftOp::Retract(count) => {
                let removed = usize::try_from(*count).unwrap_or(usize::MAX);
                seqs.truncate(seqs.len().saturating_sub(removed));
                changes.push(ConversationChange::Retract(*count));
            }
            DraftOp::Converse {
                index,
                turns,
                request,
            } => {
                debug_assert_eq!(*turns, seqs.len());
                let call = Converse {
                    index: *index,
                    seqs: seqs.clone(),
                    request: request.clone(),
                };
                if !compacted {
                    let EffectRequest::Llm { call_id, .. } = &calls[*index] else {
                        unreachable!("a converse slot holds an LLM call");
                    };
                    changes.push(ConversationChange::Call(ConversationCall {
                        call_id: call_id.clone(),
                        upto_seq: call.upto_seq(),
                    }));
                }
                converse = Some(call);
            }
        }
    }
    Resolved { changes, converse }
}

/// Whether the decision's `converse` (if it made one) is to be compacted
/// under `policy`: no regeneration is in progress (`regenerating`), and the
/// last conversation call read at least `max_input_tokens` (`tokens`), or
/// the call would send more than `max_turns` turns.
fn compaction_due(
    policy: &ConversationPolicy,
    tokens: u64,
    ops: &[DraftOp],
    regenerating: bool,
) -> bool {
    if regenerating {
        return false;
    }
    let Some(request_turns) = ops.iter().find_map(|op| match op {
        DraftOp::Converse { turns, .. } => Some(*turns),
        _ => None,
    }) else {
        return false;
    };
    policy.max_input_tokens.is_some_and(|max| tokens >= max)
        || policy.max_turns.is_some_and(|max| request_turns > max)
}

/// A compaction a decision starts in its `converse`'s slot.
struct Started {
    /// Index of the `converse`'s slot in `Ctx::calls`.
    slot: usize,
    /// The `CompactionStarted` payload.
    compaction: Compaction,
    /// The summary call's request.
    request: LlmRequest,
}

/// The compaction of the decision's `converse` under `policy`, with the
/// decision's changes resolved for it (the summary call's intent takes seq
/// `after_calls`). `None` if no turn can be dropped ([`choose_cut`]) or a
/// summariser method panics: the call then goes out uncompacted.
fn start_compaction(
    agent_id: &AgentId,
    conversation: &Conversation,
    ops: &[DraftOp],
    ctx: &Ctx,
    after_calls: u64,
    policy: &ConversationPolicy,
) -> Option<(Resolved, Started)> {
    let resolved = resolve_conversation(conversation, ops, &ctx.calls, after_calls + 1, true);
    let call = resolved.converse.as_ref()?;
    let turns: Vec<Turn> = call
        .seqs
        .iter()
        .zip(&ctx.conversation.turns)
        .map(|(seq, message)| Turn {
            seq: *seq,
            message: message.clone(),
        })
        .collect();
    let cut = choose_cut(&turns, policy.keep_recent)?;
    let dropped: Vec<Message> = turns[..cut]
        .iter()
        .map(|turn| turn.message.clone())
        .collect();
    let previous = conversation.view.as_ref().map(|view| view.summary.as_str());
    let summariser = &policy.summariser;
    let (generator, request) = panic::catch_unwind(AssertUnwindSafe(|| {
        (
            summariser.name().to_owned(),
            summariser.request(previous, &dropped),
        )
    }))
    .ok()?;
    let EffectRequest::Llm { call_id, .. } = &ctx.calls[call.index] else {
        unreachable!("a converse slot holds an LLM call");
    };
    let started = Started {
        slot: call.index,
        compaction: Compaction {
            summary_call: CallId::derive(agent_id, after_calls),
            cut_seq: turns[cut - 1].seq,
            generator,
            deferred: Some(DeferredCall {
                call_id: call_id.clone(),
                upto_seq: call.upto_seq(),
                request: call.request.clone(),
            }),
        },
        request,
    };
    Some((resolved, started))
}

/// The step of the summary call's outcome (`output`, `None` for an
/// `LlmFailed`); the agent is not called. Records `InputReceived`, the
/// answer, then, if the summary is usable (a policy whose summariser is
/// named as the compaction's `generator` and finds one in `output`),
/// `ContextViewUpdated` and the deferred call's
/// `LlmIntent` with the new summary and the turns after the cut; otherwise
/// that `LlmIntent` alone, with the old view and every turn. Either way
/// with the deferred call's id and only the turns up to its `upto_seq`.
/// `started` is the compaction and its deferred call.
fn finish_compaction(
    mut records: Records<'_>,
    answer: Option<Answer>,
    output: Option<&LlmOutput>,
    conversation: &Conversation,
    started: (&Compaction, &DeferredCall),
    policy: Option<&ConversationPolicy>,
) -> StepOutput {
    let (compaction, deferred) = started;
    // A summariser other than the one that wrote the summary request does
    // not read its output.
    let same_summariser = |policy: &&ConversationPolicy| {
        panic::catch_unwind(AssertUnwindSafe(|| {
            policy.summariser.name() == compaction.generator
        }))
        .unwrap_or(false)
    };
    let usable = policy
        .filter(same_summariser)
        .zip(output)
        .and_then(|(policy, output)| {
            let summary =
                panic::catch_unwind(AssertUnwindSafe(|| policy.summariser.summary(output)));
            Some((policy, summary.ok()??))
        });
    // The view update, the rendered summary and the seq of the last turn
    // the summary covers.
    let (update, rendered, covered) = match usable {
        Some((policy, summary)) => {
            let rendered = render_by(Some(policy), &compaction.generator, &summary);
            let update = ViewUpdate {
                version: conversation.view.as_ref().map_or(0, |view| view.version) + 1,
                generator: compaction.generator.clone(),
                covers_up_to: compaction.cut_seq,
                summary,
                call_id: compaction.summary_call.clone(),
            };
            (Some(update), rendered, compaction.cut_seq)
        }
        None => (None, render_view(conversation.view.as_ref(), policy), 0),
    };
    let messages = conversation
        .turns
        .iter()
        .filter(|turn| turn.seq > covered && turn.seq <= deferred.upto_seq)
        .map(|turn| turn.message.clone())
        .collect();
    let request = deferred.request.fill(rendered.as_deref(), messages);
    let encoded = update
        .as_ref()
        .map(JsonCodec::encode)
        .transpose()
        .and_then(|update| Ok((update, JsonCodec::encode(&request)?)));
    let (encoded_update, encoded_request) = match encoded {
        Ok(encoded) => encoded,
        // Not reached: both hold only strings, numbers and JSON values.
        Err(e) => {
            let detail = format!("deferred call encoding failed: {e}");
            return rejected_by_agent(records, answer, RejectReason::Agent, detail);
        }
    };
    records.push_input(
        Kind::InputReceived,
        Vec::new(),
        &records.incoming.codec,
        None,
    );
    if let Some(answer) = answer {
        answer.push(&mut records);
    }
    if let Some(bytes) = encoded_update {
        records.push(Kind::ContextViewUpdated, bytes, JsonCodec::NAME, None, None);
    }
    records.push(
        Kind::LlmIntent,
        encoded_request,
        JsonCodec::NAME,
        Some(&deferred.call_id),
        None,
    );
    StepOutput {
        journal: records.journal,
        outputs: Vec::new(),
        effects: vec![EffectRequest::Llm {
            call_id: deferred.call_id.clone(),
            request,
        }],
        messages: Vec::new(),
    }
}

/// The step of an order to regenerate the context view with the summariser
/// named `generator` (the policy's own if `None`); the agent is not called.
/// Rejected (`InputRejected` alone) with reason `unknown_generator` without
/// a policy or a summariser of that name, `no_view` without a view, and
/// `compaction_running` while a compaction or a regeneration is in
/// progress, then as [`check_command_id`] refuses its command id. Otherwise
/// records `InputReceived`, then `CompactionStarted`
/// without a deferred call, whose `summary_call` (also its envelope's call
/// id) derives from the `InputReceived` seq and whose cut is the view's
/// `covers_up_to`; the effect is the regeneration.
fn start_regeneration<A: Agent>(
    mut records: Records<'_>,
    agent_id: &AgentId,
    cell: &AgentCell<A>,
    generator: Option<&str>,
    policy: Option<&ConversationPolicy>,
) -> StepOutput {
    // The summariser's name, if the policy has it; a panicking `name` is
    // taken as an unknown summariser.
    let name = policy.and_then(|policy| {
        panic::catch_unwind(AssertUnwindSafe(|| {
            let name = generator.unwrap_or_else(|| policy.summariser.name());
            policy.named(name).map(|_| name.to_owned())
        }))
        .ok()
        .flatten()
    });
    let Some(generator) = name else {
        let detail = "regenerate refused: the policy has no summariser of that name";
        return rejected(records, RejectReason::UnknownGenerator, detail.to_owned());
    };
    let conversation = &cell.conversation;
    let Some(view) = &conversation.view else {
        let detail = "regenerate refused: the conversation has no context view";
        return rejected(records, RejectReason::NoView, detail.to_owned());
    };
    if conversation.compacting.is_some() || cell.regenerating().is_some() {
        let detail = "regenerate refused: a compaction or regeneration is in progress";
        return rejected(records, RejectReason::CompactionRunning, detail.to_owned());
    }
    let incoming = records.incoming;
    if let Err((reason, detail)) = check_command_id(cell, incoming) {
        return rejected(records, reason, detail);
    }
    let input_seq = records.next_seq;
    let call_id = CallId::derive(agent_id, input_seq);
    let compaction = Compaction {
        summary_call: call_id.clone(),
        cut_seq: view.covers_up_to,
        generator,
        deferred: None,
    };
    let bytes = match JsonCodec::encode(&compaction) {
        Ok(bytes) => bytes,
        // Not reached: it holds only strings and numbers.
        Err(e) => {
            let detail = format!("compaction encoding failed: {e}");
            return rejected(records, RejectReason::Agent, detail);
        }
    };
    records.push_input(
        Kind::InputReceived,
        incoming.payload.clone(),
        &incoming.codec,
        None,
    );
    records.push(
        Kind::CompactionStarted,
        bytes,
        JsonCodec::NAME,
        Some(&call_id),
        None,
    );
    StepOutput {
        journal: records.journal,
        outputs: Vec::new(),
        effects: vec![EffectRequest::Regenerate {
            call_id,
            regeneration: Regeneration {
                cut_seq: compaction.cut_seq,
                generator: compaction.generator,
            },
        }],
        messages: Vec::new(),
    }
}

/// The step of a regeneration's outcome (`output`, `None` for an
/// `LlmFailed`); the agent is not called. Records `InputReceived`, the
/// answer, then `ContextViewUpdated` if the summary is usable: a result,
/// a view to replace, a policy with a summariser named as the
/// regeneration's `generator`, and a summary that summariser finds in
/// `output` (panics caught). The new view is the next version, covers up to
/// the regeneration's `cut_seq` and names its `generator`. No effects.
/// `regenerated` is the regeneration's call id and what it rebuilds.
fn finish_regeneration(
    mut records: Records<'_>,
    answer: Option<Answer>,
    output: Option<&LlmOutput>,
    conversation: &Conversation,
    regenerated: (&CallId, &Regeneration),
    policy: Option<&ConversationPolicy>,
) -> StepOutput {
    let (call_id, regeneration) = regenerated;
    let summary = policy.zip(output).and_then(|(policy, output)| {
        panic::catch_unwind(AssertUnwindSafe(|| {
            policy.named(&regeneration.generator)?.summary(output)
        }))
        .ok()
        .flatten()
    });
    let update = conversation
        .view
        .as_ref()
        .zip(summary)
        .map(|(view, summary)| ViewUpdate {
            version: view.version + 1,
            generator: regeneration.generator.clone(),
            covers_up_to: regeneration.cut_seq,
            summary,
            call_id: call_id.clone(),
        });
    let encoded_update = match update.as_ref().map(JsonCodec::encode).transpose() {
        Ok(encoded) => encoded,
        // Not reached: it holds only strings and numbers.
        Err(e) => {
            let detail = format!("view update encoding failed: {e}");
            return rejected_by_agent(records, answer, RejectReason::Agent, detail);
        }
    };
    records.push_input(
        Kind::InputReceived,
        Vec::new(),
        &records.incoming.codec,
        None,
    );
    if let Some(answer) = answer {
        answer.push(&mut records);
    }
    if let Some(bytes) = encoded_update {
        records.push(Kind::ContextViewUpdated, bytes, JsonCodec::NAME, None, None);
    }
    only(records.journal)
}

/// The view's summary as it goes into a conversation call's system text
/// ([`render_by`] its generator). `None` without a view.
fn render_view(view: Option<&ContextView>, policy: Option<&ConversationPolicy>) -> Option<String> {
    let view = view?;
    render_by(policy, &view.generator, &view.summary)
}

/// `summary`, written by the summariser named `generator`, as it goes into
/// a conversation call's system text: rendered by the policy's summariser
/// of that name if the policy registers one, otherwise by the policy's own
/// (`None` if the render panics), or by [`render_summary`] without a policy.
fn render_by(
    policy: Option<&ConversationPolicy>,
    generator: &str,
    summary: &str,
) -> Option<String> {
    let Some(policy) = policy else {
        return Some(render_summary(summary));
    };
    // `name` is the summarisers' code: it may panic.
    let renderer = panic::catch_unwind(AssertUnwindSafe(|| policy.named(generator)))
        .ok()
        .flatten()
        .unwrap_or(&policy.summariser);
    panic::catch_unwind(AssertUnwindSafe(|| renderer.render(summary))).ok()
}

/// Refuses an input whose command id is invalid or, with dedupe on, repeats
/// one remembered. An input without an id passes.
fn check_command_id<A: Agent>(
    cell: &AgentCell<A>,
    incoming: &Incoming,
) -> Result<(), timers::Refused> {
    let Some(id) = &incoming.command_id else {
        return Ok(());
    };
    dedupe::check_id(id)?;
    if A::DEDUPE_MAX_IDS > 0
        && dedupe::is_duplicate(&cell.seen, id, incoming.timestamp, A::DEDUPE_WINDOW)
    {
        return Err((
            RejectReason::DuplicateCommand,
            "an input with this command id was already accepted".to_owned(),
        ));
    }
    Ok(())
}

/// Remembers the command id of an `InputReceived` record, if it has one and
/// dedupe is on.
fn remember_command<A: Agent>(cell: &mut AgentCell<A>, env: &Envelope) {
    if let Some(id) = &env.command_id
        && A::DEDUPE_MAX_IDS > 0
    {
        dedupe::remember(
            &mut cell.seen,
            id,
            Timestamp::from_millis(env.timestamp_ms),
            A::DEDUPE_WINDOW,
            A::DEDUPE_MAX_IDS,
        );
    }
}

/// Decides whether the incoming record reaches the agent, and decodes it if so.
fn classify<A: Agent>(
    agent_id: &AgentId,
    cell: &AgentCell<A>,
    incoming: &Incoming,
) -> Result<Delivery<A::Command>, Refusal> {
    match &incoming.kind {
        IncomingKind::Command => {
            if incoming.codec != JsonCodec::NAME {
                return Err(Refusal::Rejected(
                    RejectReason::UnknownCodec,
                    format!("unsupported command codec: {:?}", incoming.codec),
                ));
            }
            JsonCodec::decode(&incoming.payload)
                .map(Delivery::Command)
                .map_err(|e| Refusal::Rejected(RejectReason::DecodeFailed, format!("command {e}")))
        }
        IncomingKind::Message { from, ask } => {
            if incoming.codec != JsonCodec::NAME {
                return Err(Refusal::Rejected(
                    RejectReason::UnknownCodec,
                    format!("unsupported message codec: {:?}", incoming.codec),
                ));
            }
            // The fault names no byte of the body.
            let body = serde_json::from_slice(&incoming.payload).map_err(|e| {
                Refusal::Rejected(
                    RejectReason::DecodeFailed,
                    format!(
                        "message decode failed: {}",
                        json_decode_fault(&e, incoming.payload.len())
                    ),
                )
            })?;
            Ok(Delivery::Message(AgentMessage {
                from: from.clone(),
                body,
                reply_to: ask.as_ref().map(|ask| ReplyTo {
                    asker: from.clone(),
                    ask: ask.clone(),
                }),
            }))
        }
        IncomingKind::Reply {
            from,
            ask,
            rejected,
        } => {
            if !cell.asks.contains_key(ask) {
                return Err(Refusal::Rejected(
                    RejectReason::WaitNotOpen,
                    "no ask open with this id".to_owned(),
                ));
            }
            let outcome = if *rejected {
                ReplyOutcome::Rejected
            } else {
                ReplyOutcome::Answered(reply_value(incoming)?)
            };
            Ok(Delivery::Reply(AgentReply {
                ask: ask.clone(),
                from: from.clone(),
                outcome,
            }))
        }
        IncomingKind::Erase { allowed: true } => Err(Refusal::Erase),
        IncomingKind::Erase { allowed: false } => Err(Refusal::Rejected(
            RejectReason::NotEncrypted,
            "erase refused: the agent has no key and its type is not encrypted".to_owned(),
        )),
        IncomingKind::Regenerate { generator } => Err(Refusal::Regenerate(generator.clone())),
        IncomingKind::TimerFired { id, due } => {
            if cell.timers.get(id) != Some(due) {
                return Err(Refusal::Rejected(
                    RejectReason::TimerNotPending,
                    "no timer held with this id and due time".to_owned(),
                ));
            }
            Ok(Delivery::TimerFired(TimerFired {
                id: id.clone(),
                due: *due,
            }))
        }
        IncomingKind::HumanInput { wait } => {
            if !cell.waits.contains_key(wait) || cell.asks.contains_key(wait) {
                return Err(Refusal::Rejected(
                    RejectReason::WaitNotOpen,
                    "no human wait open with this id".to_owned(),
                ));
            }
            Ok(Delivery::HumanInput(HumanInput {
                wait: wait.clone(),
                reply: reply_value(incoming)?,
            }))
        }
        IncomingKind::WaitTimedOut { wait, due } => {
            if cell.waits.get(wait) != Some(&Some(*due)) {
                return Err(Refusal::Rejected(
                    RejectReason::WaitNotOpen,
                    "no wait open with this id and due time".to_owned(),
                ));
            }
            if cell.asks.contains_key(wait) {
                return Ok(Delivery::AskTimedOut(AskTimedOut {
                    ask: wait.clone(),
                    due: *due,
                }));
            }
            Ok(Delivery::WaitTimedOut(WaitTimedOut {
                wait: wait.clone(),
                due: *due,
            }))
        }
        IncomingKind::Unknown(name) => Err(Refusal::Rejected(
            RejectReason::UnknownKind,
            format!("<unsupported kind {name:?}>"),
        )),
        IncomingKind::LlmResult | IncomingKind::LlmFailed => {
            let Some(call_id) = incoming.call_id.as_ref() else {
                return Err(Refusal::UnknownCall);
            };
            match cell.pending_calls.get(call_id) {
                Some(PendingCall::Llm(_) | PendingCall::Regenerate(_)) => {}
                Some(PendingCall::Tool { .. }) => return Err(Refusal::KindMismatch),
                None => return Err(not_pending(agent_id, cell.next_seq, call_id)),
            }
            if incoming.kind == IncomingKind::LlmFailed {
                return Ok(Delivery::LlmFailure(LlmFailure {
                    call_id: call_id.clone(),
                    reason: reason(incoming),
                }));
            }
            let output = JsonCodec::decode(&incoming.payload).map_err(|e| {
                Refusal::Rejected(RejectReason::DecodeFailed, format!("LLM result {e}"))
            })?;
            Ok(Delivery::LlmResult(LlmResult {
                call_id: call_id.clone(),
                output,
            }))
        }
        IncomingKind::ToolResult
        | IncomingKind::ToolFailed
        | IncomingKind::ToolUnknown
        | IncomingKind::ToolRejected
        | IncomingKind::ToolRetry { .. } => {
            let Some(call_id) = incoming.call_id.as_ref() else {
                return Err(Refusal::UnknownCall);
            };
            match cell.pending_calls.get(call_id) {
                Some(PendingCall::Tool { request, retries }) => {
                    classify_tool(incoming, call_id, request, *retries)
                }
                Some(PendingCall::Llm(_) | PendingCall::Regenerate(_)) => {
                    Err(Refusal::KindMismatch)
                }
                None if cell.unknown_calls.contains(call_id) => classify_late(incoming, call_id),
                None => Err(not_pending(agent_id, cell.next_seq, call_id)),
            }
        }
    }
}

/// Classifies a tool outcome for the pending tool call `call_id`, which made
/// `request` and was retried `retries` times.
fn classify_tool<C>(
    incoming: &Incoming,
    call_id: &CallId,
    request: &ToolRequest,
    retries: u32,
) -> Result<Delivery<C>, Refusal> {
    let outcome = match incoming.kind {
        IncomingKind::ToolResult => ToolOutcome::Ok(tool_value(incoming)?),
        IncomingKind::ToolFailed => ToolOutcome::Failed(reason(incoming)),
        IncomingKind::ToolUnknown => ToolOutcome::Unknown(reason(incoming)),
        IncomingKind::ToolRejected => ToolOutcome::Rejected(reason(incoming)),
        // Only the next retry is accepted: a repeated order (a resent
        // `tool_retry`) or a stray one would run the call once more.
        IncomingKind::ToolRetry { ordinal } if ordinal != Some(retries + 1) => {
            return Err(Refusal::Duplicate);
        }
        IncomingKind::ToolRetry { .. } if retries < MAX_TOOL_RETRIES => {
            return Err(Refusal::Retry(
                call_id.clone(),
                request.clone(),
                retries + 1,
            ));
        }
        IncomingKind::ToolRetry { .. } => ToolOutcome::Failed(RETRIES_EXHAUSTED.to_owned()),
        IncomingKind::Command
        | IncomingKind::Erase { .. }
        | IncomingKind::Regenerate { .. }
        | IncomingKind::TimerFired { .. }
        | IncomingKind::HumanInput { .. }
        | IncomingKind::WaitTimedOut { .. }
        | IncomingKind::Message { .. }
        | IncomingKind::Reply { .. }
        | IncomingKind::Unknown(_)
        | IncomingKind::LlmResult
        | IncomingKind::LlmFailed => unreachable!("only tool kinds are classified here"),
    };
    Ok(Delivery::ToolResult(ToolResult {
        call_id: call_id.clone(),
        tool: request.tool.clone(),
        outcome,
    }))
}

/// Classifies a tool outcome for `call_id`, a tool call resolved as unknown:
/// a result or failure is its late result; anything else is a duplicate.
fn classify_late<C>(incoming: &Incoming, call_id: &CallId) -> Result<Delivery<C>, Refusal> {
    let outcome = match incoming.kind {
        IncomingKind::ToolResult => Ok(tool_value(incoming)?),
        IncomingKind::ToolFailed => Err(reason(incoming)),
        _ => return Err(Refusal::Duplicate),
    };
    Ok(Delivery::LateResult(LateResult {
        call_id: call_id.clone(),
        outcome,
    }))
}

/// The value of a `tool_result` record, decoded from JSON.
fn tool_value(incoming: &Incoming) -> Result<serde_json::Value, Refusal> {
    JsonCodec::decode(&incoming.payload)
        .map_err(|e| Refusal::Rejected(RejectReason::DecodeFailed, format!("tool result {e}")))
}

/// The value of a human's or an agent's reply, decoded from JSON.
fn reply_value(incoming: &Incoming) -> Result<serde_json::Value, Refusal> {
    if incoming.codec != JsonCodec::NAME {
        return Err(Refusal::Rejected(
            RejectReason::UnknownCodec,
            format!("unsupported reply codec: {:?}", incoming.codec),
        ));
    }
    // The fault names no byte of the reply.
    serde_json::from_slice(&incoming.payload).map_err(|e| {
        Refusal::Rejected(
            RejectReason::DecodeFailed,
            format!(
                "reply decode failed: {}",
                json_decode_fault(&e, incoming.payload.len())
            ),
        )
    })
}

/// The reason an incoming outcome carries; empty if it carries none.
fn reason(incoming: &Incoming) -> String {
    incoming.reason.clone().unwrap_or_default()
}

/// How an outcome for `call_id`, a call that is not pending (nor unknown),
/// is refused.
fn not_pending(agent_id: &AgentId, next_seq: u64, call_id: &CallId) -> Refusal {
    if issued_before(agent_id, next_seq, call_id) {
        Refusal::Duplicate
    } else {
        Refusal::UnknownCall
    }
}

/// Whether `call_id` is `CallId::derive(agent_id, n)` for a seq `n` this agent
/// has already used. The cell does not keep completed call ids, so this holds
/// for any such seq, not only the seqs of intent records.
fn issued_before(agent_id: &AgentId, next_seq: u64, call_id: &CallId) -> bool {
    call_id
        .as_str()
        .strip_prefix(agent_id.as_str())
        .and_then(|rest| rest.strip_prefix(':'))
        .and_then(|n| n.parse::<u64>().ok())
        .is_some_and(|n| (1..next_seq).contains(&n) && CallId::derive(agent_id, n) == *call_id)
}

/// A step whose only output is the given journal records.
fn only(journal: Vec<Envelope>) -> StepOutput {
    StepOutput {
        journal,
        outputs: Vec::new(),
        effects: Vec::new(),
        messages: Vec::new(),
    }
}

/// A step that records only `ResultRejected`, with `reason` as its reason
/// and the incoming payload.
fn result_rejected(mut records: Records<'_>, reason: &str) -> StepOutput {
    let incoming = records.incoming;
    records.push_input(
        Kind::ResultRejected,
        incoming.payload.clone(),
        &incoming.codec,
        Some(reason),
    );
    only(records.journal)
}

/// A step whose input the agent rejected (or panicked on): the records of
/// [`push_rejection`] and, if the input is an ask, the `MessageSent` record
/// and the message telling its sender so ([`reject_ask`]).
fn rejected_by_agent(
    mut records: Records<'_>,
    answer: Option<Answer>,
    reason: RejectReason,
    detail: String,
) -> StepOutput {
    push_rejection(&mut records, answer, reason, detail);
    let messages = reject_ask(&mut records).into_iter().collect();
    StepOutput {
        messages,
        ..only(records.journal)
    }
}

/// A step whose input did not reach the agent or consumed nothing, rejected
/// as [`rejected_by_agent`] does. Called before any record is pushed.
fn rejected(records: Records<'_>, reason: RejectReason, detail: String) -> StepOutput {
    rejected_by_agent(records, None, reason, detail)
}

/// Appends the `InputRejected` record of the input, with `reason` as its
/// reason and `detail` as its payload. The answer to a pending call or ask
/// resolves it whatever the agent decides (decisions 026 and 030):
/// `InputReceived` and the answer record come first, and no records of the
/// agent's (no conversation usage either). Called before any record is
/// pushed.
fn push_rejection(
    records: &mut Records<'_>,
    answer: Option<Answer>,
    reason: RejectReason,
    detail: String,
) {
    debug_assert!(records.journal.is_empty());
    if let Some(answer) = answer {
        records.push_received(true);
        answer.push(records);
    }
    records.push_input(
        Kind::InputRejected,
        detail.into_bytes(),
        TEXT_CODEC,
        Some(reason.as_str()),
    );
}

/// Tells the sender of an input just rejected that its ask was: appends the
/// `MessageSent` record and returns the message. Nothing for an input that
/// is not an ask, nor for a sender no message can be sent to (its name comes
/// from headers).
fn reject_ask(records: &mut Records<'_>) -> Option<Outgoing> {
    let IncomingKind::Message {
        from,
        ask: Some(ask),
    } = &records.incoming.kind
    else {
        return None;
    };
    let draft = messages::Draft {
        to: from.clone(),
        what: OutgoingKind::Rejected(ask.clone()),
        body: None,
    };
    messages::check(&draft).ok()?;
    let seq = records.push(
        Kind::MessageSent,
        draft.payload(),
        JsonCodec::NAME,
        None,
        None,
    );
    Some(draft.outgoing(seq))
}

/// The message of a caught panic, if it is a string.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Whether [`apply_journal`] reads the payload of a record of `kind`: true
/// for `Event`, `LlmIntent`, `ToolIntent`, `ConversationChanged`,
/// `CompactionStarted`, `ContextViewUpdated`, `TimerScheduled`,
/// `TimerCancelled`, `TimerFired`, `WaitOpened` and `WaitClosed`, false for
/// every other kind.
/// Recovery fetches a payload held in the blob store only for these kinds
/// (decision 038); a record of another kind keeps its reference.
pub fn replay_reads_payload(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Event
            | Kind::LlmIntent
            | Kind::ToolIntent
            | Kind::ConversationChanged
            | Kind::CompactionStarted
            | Kind::ContextViewUpdated
            | Kind::TimerScheduled
            | Kind::TimerCancelled
            | Kind::TimerFired
            | Kind::WaitOpened
            | Kind::WaitClosed
    )
}

/// Folds one journal record into the cell. Used after commit and on recovery.
///
/// A `ConversationChanged` record appends a turn (with the record's seq),
/// retracts the last turns (no more than there are), records the input
/// tokens of a conversation call or marks the conversation call. A
/// `CompactionStarted` record marks the compaction in progress and makes its
/// deferred call the conversation call; one without a deferred call starts a
/// regeneration, a pending call ([`PendingCall::Regenerate`]) under its
/// `summary_call`. A `ContextViewUpdated` record sets
/// the context view and drops the turns it covers. An `LlmResult` or
/// `LlmFailed` record ends the conversation call and the compaction whose
/// call it answers.
///
/// A `TimerScheduled` record sets a timer; `TimerCancelled` and `TimerFired`
/// remove one. A `WaitOpened` record opens a wait, one of `asks` if it names
/// an agent, and advances `next_wait`; `WaitClosed` closes one. A `MessageSent` record only advances
/// `next_seq`.
///
/// An `InputReceived` record with a command id remembers the id with the
/// record's timestamp, forgets those whose [`Agent::DEDUPE_WINDOW`] has
/// closed by then and, past [`Agent::DEDUPE_MAX_IDS`], the oldest.
///
/// An `Erased` record resets the state and the conversation to their
/// defaults, drops pending and unknown calls, timers, waits, asks and remembered
/// command ids, resets `next_wait` and marks the cell erased; an erased cell
/// folds no further record (`Unsupported`).
///
/// A record with a schema version newer than `A::SCHEMA_VERSION` is refused
/// (`NewerSchema`); an `Event` with an older one goes through
/// [`Agent::upcast_event`] before it is decoded. A JSON payload that does not
/// decode is [`ReplayError::Decode`], with a text naming no byte of it. On
/// error the cell is left unchanged.
pub fn apply_journal<A: Agent>(cell: &mut AgentCell<A>, env: &Envelope) -> Result<(), ReplayError> {
    check_next::<A>(cell, env)?;
    let kind = Kind::try_from(env.kind)
        .map_err(|_| ReplayError::Unsupported(format!("unknown kind {}", env.kind)))?;
    match kind {
        Kind::Event => {
            let event: A::Event = if env.schema_version < A::SCHEMA_VERSION {
                decode_upcast::<A>(env)?
            } else {
                decode_json(env, "event")?
            };
            A::apply(&mut cell.state, &event);
        }
        Kind::LlmIntent => {
            let call_id = record_call_id(env)?;
            let request: LlmRequest = decode_json(env, "LLM intent")?;
            cell.pending_calls
                .insert(call_id, PendingCall::Llm(request));
        }
        Kind::LlmResult | Kind::LlmFailed => {
            let call_id = record_call_id(env)?;
            cell.pending_calls.remove(&call_id);
            let conversation = &mut cell.conversation;
            if conversation
                .call
                .as_ref()
                .is_some_and(|call| call.call_id == call_id)
            {
                conversation.call = None;
            }
            if conversation
                .compacting
                .as_ref()
                .is_some_and(|compaction| compaction.summary_call == call_id)
            {
                conversation.compacting = None;
            }
        }
        Kind::ToolResult | Kind::ToolFailed | Kind::ToolRejected => {
            cell.pending_calls.remove(&record_call_id(env)?);
        }
        Kind::ToolIntent => {
            let call_id = record_call_id(env)?;
            let request: ToolRequest = decode_json(env, "tool intent")?;
            cell.pending_calls.insert(
                call_id,
                PendingCall::Tool {
                    request,
                    retries: 0,
                },
            );
        }
        Kind::ToolRetry => {
            if let Some(PendingCall::Tool { retries, .. }) =
                cell.pending_calls.get_mut(&record_call_id(env)?)
            {
                *retries += 1;
            }
        }
        Kind::ToolUnknown => {
            let call_id = record_call_id(env)?;
            cell.pending_calls.remove(&call_id);
            cell.unknown_calls.insert(call_id);
        }
        Kind::LateResult => {
            cell.unknown_calls.remove(&record_call_id(env)?);
        }
        Kind::Erased => {
            cell.state = A::State::default();
            cell.pending_calls.clear();
            cell.unknown_calls.clear();
            cell.conversation = Conversation::default();
            cell.timers.clear();
            cell.waits.clear();
            cell.asks.clear();
            cell.next_wait = 1;
            cell.seen.clear();
            cell.erased = true;
        }
        Kind::ConversationChanged => {
            let change: ConversationChange = decode_json(env, "conversation change")?;
            let conversation = &mut cell.conversation;
            match change {
                ConversationChange::Append(message) => conversation.turns.push(Turn {
                    seq: env.seq,
                    message,
                }),
                ConversationChange::Retract(count) => {
                    let count = usize::try_from(count).unwrap_or(usize::MAX);
                    let keep = conversation.turns.len().saturating_sub(count);
                    conversation.turns.truncate(keep);
                }
                ConversationChange::Usage(tokens) => conversation.last_input_tokens = tokens,
                ConversationChange::Call(call) => conversation.call = Some(call),
            }
        }
        Kind::CompactionStarted => {
            let compaction: Compaction = decode_json(env, "compaction")?;
            match &compaction.deferred {
                Some(deferred) => {
                    let conversation = &mut cell.conversation;
                    conversation.call = Some(ConversationCall {
                        call_id: deferred.call_id.clone(),
                        upto_seq: deferred.upto_seq,
                    });
                    conversation.compacting = Some(compaction);
                }
                None => {
                    cell.pending_calls.insert(
                        compaction.summary_call,
                        PendingCall::Regenerate(Regeneration {
                            cut_seq: compaction.cut_seq,
                            generator: compaction.generator,
                        }),
                    );
                }
            }
        }
        Kind::ContextViewUpdated => {
            let update: ViewUpdate = decode_json(env, "context view")?;
            let conversation = &mut cell.conversation;
            conversation
                .turns
                .retain(|turn| turn.seq > update.covers_up_to);
            conversation.view = Some(ContextView {
                version: update.version,
                generator: update.generator,
                covers_up_to: update.covers_up_to,
                summary: update.summary,
            });
        }
        Kind::TimerScheduled => {
            let record: timers::DueRecord = decode_json(env, "timer")?;
            cell.timers.insert(record.id, record.due);
        }
        Kind::TimerCancelled => {
            let record: timers::IdRecord = decode_json(env, "timer")?;
            cell.timers.remove(&record.id);
        }
        Kind::TimerFired => {
            let record: timers::DueRecord = decode_json(env, "timer")?;
            cell.timers.remove(&record.id);
        }
        Kind::WaitOpened => {
            let record: waits::OpenedRecord = decode_json(env, "wait")?;
            if let Some(asked) = record.ask {
                cell.asks.insert(record.wait.clone(), asked);
            }
            cell.waits.insert(record.wait, record.due);
            cell.next_wait += 1;
        }
        Kind::WaitClosed => {
            let record: waits::ClosedRecord = decode_json(env, "wait")?;
            cell.waits.remove(&record.wait);
            cell.asks.remove(&record.wait);
        }
        Kind::InputReceived => remember_command(cell, env),
        Kind::InputRejected
        | Kind::DuplicateResultIgnored
        | Kind::ResultRejected
        | Kind::OutputEmitted
        | Kind::MessageSent => {}
        Kind::Unspecified => {
            return Err(ReplayError::Unsupported("unspecified kind".to_owned()));
        }
    }
    cell.next_seq += 1;
    Ok(())
}

/// Folds one journal record into the cell without reading its payload or
/// call id: an `Erased` record folds as in [`apply_journal`] (the state and
/// the conversation reset), and so does an `InputReceived` record (its
/// command id remembered); a record of any other known kind, the
/// conversation, timer and wait kinds included, only advances `next_seq`.
/// For records whose payload cannot be read: a cell whose timer and wait
/// records were all skipped holds no timers and no waits, and its
/// `next_wait` does not advance.
///
/// Fails as [`apply_journal`] does on a record of a newer schema version, a
/// seq gap, a cell already erased, and an unknown or unspecified kind (the
/// kind is not encrypted). On error the cell is left unchanged.
pub fn skip_journal<A: Agent>(cell: &mut AgentCell<A>, env: &Envelope) -> Result<(), ReplayError> {
    check_next::<A>(cell, env)?;
    match Kind::try_from(env.kind) {
        Ok(Kind::Erased | Kind::InputReceived) => apply_journal(cell, env),
        Ok(Kind::Unspecified) => Err(ReplayError::Unsupported("unspecified kind".to_owned())),
        Ok(_) => {
            cell.next_seq += 1;
            Ok(())
        }
        Err(_) => Err(ReplayError::Unsupported(format!(
            "unknown kind {}",
            env.kind
        ))),
    }
}

/// Checks that the cell can fold `env`: it is not erased, `env` is not newer
/// than the agent's schema version and has the seq the cell expects next.
fn check_next<A: Agent>(cell: &AgentCell<A>, env: &Envelope) -> Result<(), ReplayError> {
    if cell.erased {
        return Err(ReplayError::Unsupported("record after erase".to_owned()));
    }
    if env.schema_version > A::SCHEMA_VERSION {
        return Err(ReplayError::NewerSchema {
            found: env.schema_version,
            node: A::SCHEMA_VERSION,
        });
    }
    if env.seq != cell.next_seq {
        return Err(ReplayError::SeqGap {
            expected: cell.next_seq,
            found: env.seq,
        });
    }
    Ok(())
}

/// Decodes the JSON payload of a `what` record. A payload that does not
/// decode fails with a text naming no byte of it ([`json_decode_fault`]):
/// the record may have been decrypted for the fold.
fn decode_json<T: serde::de::DeserializeOwned>(
    env: &Envelope,
    what: &str,
) -> Result<T, ReplayError> {
    if env.payload_codec != JsonCodec::NAME {
        return Err(ReplayError::Unsupported(format!(
            "{what} codec {:?}",
            env.payload_codec
        )));
    }
    serde_json::from_slice(&env.payload)
        .map_err(|e| CodecError::Decode(json_decode_fault(&e, env.payload.len())).into())
}

/// Decodes an `Event` record written under an older schema version: parses
/// the payload, runs [`Agent::upcast_event`] with panics caught, then decodes
/// the result. No error names payload content.
fn decode_upcast<A: Agent>(env: &Envelope) -> Result<A::Event, ReplayError> {
    if env.payload_codec != JsonCodec::NAME {
        return Err(ReplayError::Unsupported(format!(
            "event codec {:?}",
            env.payload_codec
        )));
    }
    let value: serde_json::Value = serde_json::from_slice(&env.payload)
        .map_err(|e| CodecError::Decode(json_decode_fault(&e, env.payload.len())))?;
    let from = env.schema_version;
    let upcast = panic::catch_unwind(AssertUnwindSafe(|| A::upcast_event(from, value)))
        .map_err(|_| ReplayError::Upcast {
            from,
            reason: "the hook panicked",
        })?
        .map_err(|e| ReplayError::Upcast {
            from,
            reason: e.reason(),
        })?;
    // The upcast value is not a slice: its length is not reported. The text
    // says the decode failed after the upcast, not on the stored payload.
    serde_json::from_value(upcast).map_err(|e| {
        CodecError::Decode(format!("after the upcast: {}", json_decode_fault(&e, 0))).into()
    })
}

/// The call id of a record of an LLM or tool call.
fn record_call_id(env: &Envelope) -> Result<CallId, ReplayError> {
    env.call_id
        .as_deref()
        .map(CallId::from)
        .ok_or_else(|| ReplayError::Unsupported(format!("{:?} record without call_id", env.kind())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    use crate::agent::Message;
    use crate::conversation::{
        ContextView, Conversation, ConversationCall, ConversationChange, Turn,
    };
    use crate::test_support::{BOOM, compaction, view_update, with_boom_silenced};

    struct Tally;

    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
    struct TallyState {
        total: i64,
        answers: Vec<String>,
        failures: Vec<String>,
        stamps: Vec<(i64, u64, u64)>,
        tools: Vec<String>,
    }

    #[derive(Serialize, Deserialize)]
    enum TallyCmd {
        Add(i64),
        Ask(String),
        Boom,
        Refuse,
        Stamp,
        Use(String),
        Mixed,
        BadArgs,
    }

    /// Tool arguments that never encode.
    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unencodable arguments"))
        }
    }

    #[derive(Serialize, Deserialize)]
    enum TallyEvent {
        Added(i64),
        Answered(String),
        Failed(String),
        Stamped(i64, u64, u64),
        Tooled(String),
    }

    impl Agent for Tally {
        const TYPE: &'static str = "tally";
        type State = TallyState;
        type Command = TallyCmd;
        type Event = TallyEvent;

        fn handle(
            state: &TallyState,
            input: Input<TallyCmd>,
            ctx: &mut Ctx,
        ) -> Decision<TallyEvent> {
            match input {
                Input::Command(TallyCmd::Add(n)) => {
                    ctx.emit(&(state.total + n));
                    Decision::Accept(vec![TallyEvent::Added(n)])
                }
                Input::Command(TallyCmd::Ask(prompt)) => {
                    ctx.call_llm(LlmRequest::prompt("fake", prompt, 64));
                    Decision::Accept(vec![])
                }
                Input::Command(TallyCmd::Boom) => panic!("{BOOM}"),
                Input::Command(TallyCmd::Refuse) => Decision::Reject("refused by tally".into()),
                Input::Command(TallyCmd::Stamp) => {
                    let (a, b) = (ctx.random(), ctx.random());
                    Decision::Accept(vec![TallyEvent::Stamped(ctx.now().as_millis(), a, b)])
                }
                Input::LlmResult(r) if r.text() == "refuse" => {
                    // Records of a rejected decision must not reach the journal.
                    ctx.emit(&"never");
                    Decision::Reject("result refused by tally".into())
                }
                Input::LlmResult(r) if r.text() == "boom" => panic!("{BOOM}"),
                Input::LlmResult(r) => Decision::Accept(vec![TallyEvent::Answered(r.text())]),
                Input::Command(TallyCmd::Use(tool)) => {
                    ctx.call_tool(&tool, &serde_json::json!({ "n": 1 }));
                    ctx.emit(&tool);
                    Decision::Accept(vec![TallyEvent::Added(1)])
                }
                Input::Command(TallyCmd::Mixed) => {
                    let request = LlmRequest::prompt("fake", "p", 64);
                    ctx.call_llm(request.clone());
                    ctx.call_tool("lookup", &7);
                    ctx.call_llm(request);
                    Decision::Accept(vec![])
                }
                Input::Command(TallyCmd::BadArgs) => {
                    ctx.call_tool("lookup", &Unencodable);
                    Decision::Accept(vec![])
                }
                Input::ToolResult(r) if r.outcome == ToolOutcome::Ok("refuse".into()) => {
                    // Records of a rejected decision must not reach the journal.
                    ctx.emit(&"never");
                    Decision::Reject("tool result refused by tally".into())
                }
                Input::ToolResult(r)
                    if matches!(
                        &r.outcome,
                        ToolOutcome::Failed(why) | ToolOutcome::Unknown(why) | ToolOutcome::Rejected(why)
                            if why == "refuse"
                    ) =>
                {
                    Decision::Reject("tool answer refused by tally".into())
                }
                Input::ToolResult(r) if r.outcome == ToolOutcome::Ok("boom".into()) => {
                    panic!("{BOOM}")
                }
                Input::ToolResult(r) => Decision::Accept(vec![TallyEvent::Tooled(format!(
                    "{}:{}:{:?}",
                    r.call_id, r.tool, r.outcome
                ))]),
                Input::LateResult(r) if r.outcome == Ok("refuse".into()) => {
                    Decision::Reject("late result refused by tally".into())
                }
                Input::LateResult(r) => Decision::Accept(vec![TallyEvent::Tooled(format!(
                    "late {}:{:?}",
                    r.call_id, r.outcome
                ))]),
                Input::TimerFired(_) => Decision::Reject("tally holds no timer".into()),
                Input::HumanInput(_) | Input::WaitTimedOut(_) => {
                    Decision::Reject("tally opens no wait".into())
                }
                Input::Message(_) => Decision::Reject("tally takes no message".into()),
                Input::Reply(_) | Input::AskTimedOut(_) => {
                    Decision::Reject("tally makes no ask".into())
                }
            }
        }

        fn on_llm_failed(
            _state: &TallyState,
            failure: LlmFailure,
            ctx: &mut Ctx,
        ) -> Decision<TallyEvent> {
            if failure.reason == "refuse" {
                // Records of a rejected decision must not reach the journal.
                ctx.emit(&"never");
                return Decision::Reject("failure refused by tally".into());
            }
            Decision::Accept(vec![TallyEvent::Failed(format!(
                "{}: {}",
                failure.call_id, failure.reason
            ))])
        }

        fn apply(state: &mut TallyState, event: &TallyEvent) {
            match event {
                TallyEvent::Added(n) => state.total += n,
                TallyEvent::Answered(t) => state.answers.push(t.clone()),
                TallyEvent::Failed(f) => state.failures.push(f.clone()),
                TallyEvent::Stamped(now, a, b) => state.stamps.push((*now, *a, *b)),
                TallyEvent::Tooled(t) => state.tools.push(t.clone()),
            }
        }
    }

    /// An agent that asks once and keeps the default `on_llm_failed`.
    struct Quiet;

    impl Agent for Quiet {
        const TYPE: &'static str = "quiet";
        type State = ();
        type Command = String;
        type Event = ();

        fn handle(_: &(), _: Input<String>, ctx: &mut Ctx) -> Decision<()> {
            ctx.call_llm(LlmRequest::prompt("fake", "q", 64));
            Decision::Accept(vec![])
        }

        fn apply(_: &mut (), _: &()) {}
    }

    fn id() -> AgentId {
        AgentId::from("acct-1")
    }

    fn cause() -> Cause {
        Cause {
            topic: "truso.tally.commands".into(),
            partition: 0,
            offset: 7,
        }
    }

    fn cmd(json: &str) -> Incoming {
        Incoming {
            kind: IncomingKind::Command,
            payload: json.as_bytes().to_vec(),
            codec: "json".into(),
            call_id: None,
            command_id: None,
            reason: None,
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_000_000),
        }
    }

    /// The output of a call that answered `text` and ended its turn.
    fn output(text: &str) -> crate::LlmOutput {
        crate::LlmOutput {
            message: crate::Message {
                role: crate::Role::Assistant,
                content: vec![crate::Block::Text { text: text.into() }],
            },
            stop: crate::StopReason::EndTurn,
            usage: crate::Usage {
                input_tokens: 3,
                output_tokens: 5,
            },
            model: "fake-1".into(),
            latency_ms: 40,
        }
    }

    /// The JSON of [`output`]`(text)`, as an `llm_result` command carries it.
    fn output_json(text: &str) -> Vec<u8> {
        serde_json::to_vec(&output(text)).unwrap()
    }

    fn llm_result(call_id: &str, text: &str) -> Incoming {
        Incoming {
            kind: IncomingKind::LlmResult,
            payload: output_json(text),
            codec: "json".into(),
            call_id: Some(CallId::from(call_id)),
            command_id: None,
            reason: None,
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_000_500),
        }
    }

    fn kinds(out: &StepOutput) -> Vec<Kind> {
        out.journal.iter().map(Envelope::kind).collect()
    }

    fn seqs(out: &StepOutput) -> Vec<u64> {
        out.journal.iter().map(|e| e.seq).collect()
    }

    fn fold(cell: &mut AgentCell<Tally>, out: &StepOutput) {
        for e in &out.journal {
            apply_journal(cell, e).unwrap();
        }
    }

    fn step_and_fold(cell: &mut AgentCell<Tally>, incoming: Incoming) {
        let out = step::<Tally>(&id(), cell, incoming);
        fold(cell, &out);
    }

    fn record(seq: u64, kind: Kind, codec: &str, payload: &[u8]) -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "acct-1".into(),
            seq,
            kind: kind as i32,
            cause: Some(cause()),
            timestamp_ms: 0,
            trace_id: vec![],
            span_id: vec![],
            payload: payload.to_vec(),
            payload_codec: codec.into(),
            command_id: None,
            encryption: None,
            call_id: None,
            reason: None,
            blob: None,
            peer: None,
        }
    }

    /// `replay_reads_payload` must agree with `apply_journal`: a record of a
    /// kind it names false for folds the same with any payload, so recovery
    /// may leave that payload in the blob store; one it names true fails to
    /// fold without its payload.
    #[test]
    fn replay_reads_the_payload_of_exactly_the_kinds_named() {
        let all = (1..=26).map(|n| Kind::try_from(n).unwrap());
        for kind in all {
            let mut env = record(1, kind, JsonCodec::NAME, b"\xff not json");
            env.call_id = Some("acct-1:1".into());
            let folded = apply_journal(&mut AgentCell::<Tally>::default(), &env);
            assert_eq!(
                replay_reads_payload(kind),
                folded.is_err(),
                "{kind:?}: {folded:?}"
            );
            env.payload.clear();
            let folded = apply_journal(&mut AgentCell::<Tally>::default(), &env);
            assert_eq!(replay_reads_payload(kind), folded.is_err(), "{kind:?}");
        }
        assert!(!replay_reads_payload(Kind::Unspecified));
        assert!(replay_reads_payload(Kind::Event));
        assert!(replay_reads_payload(Kind::LlmIntent));
        assert!(replay_reads_payload(Kind::ToolIntent));
        assert!(replay_reads_payload(Kind::ConversationChanged));
        assert!(replay_reads_payload(Kind::CompactionStarted));
        assert!(replay_reads_payload(Kind::ContextViewUpdated));
        assert!(replay_reads_payload(Kind::TimerScheduled));
        assert!(replay_reads_payload(Kind::TimerCancelled));
        assert!(replay_reads_payload(Kind::TimerFired));
        assert!(replay_reads_payload(Kind::WaitOpened));
        assert!(replay_reads_payload(Kind::WaitClosed));
        assert!(!replay_reads_payload(Kind::MessageSent));
    }

    #[test]
    fn command_yields_input_event_output_in_seq_order() {
        let incoming = Incoming {
            command_id: Some("c-1".into()),
            ..cmd(r#"{"Add":2}"#)
        };
        let out = step::<Tally>(&id(), &AgentCell::default(), incoming);
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::Event, Kind::OutputEmitted]
        );
        assert_eq!(seqs(&out), [1, 2, 3]);
        assert_eq!(out.outputs[0].seq, 3);
        assert_eq!(out.outputs[0].payload, b"2");
        assert_eq!(out.outputs[0].codec, "json");
        assert_eq!(out.journal[2].payload, out.outputs[0].payload);
        let first = &out.journal[0];
        assert_eq!(first.payload, br#"{"Add":2}"#);
        assert_eq!(first.payload_codec, "json");
        assert_eq!(first.command_id.as_deref(), Some("c-1"));
        assert_eq!(first.cause, Some(cause()));
        assert_eq!(first.timestamp_ms, 1_700_000_000_000);
        assert_eq!(first.agent_id, "acct-1");
        assert_eq!(first.schema_version, Tally::SCHEMA_VERSION);
    }

    #[test]
    fn step_does_not_mutate_cell() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"q"}"#));
        let before = cell.clone();
        let _ = step::<Tally>(&id(), &cell, cmd(r#"{"Add":2}"#));
        let _ = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "a"));
        assert_eq!(cell, before);
    }

    #[test]
    fn apply_journal_folds_events() {
        let mut cell = AgentCell::<Tally>::default();
        for e in &step::<Tally>(&id(), &cell, cmd(r#"{"Add":2}"#)).journal {
            apply_journal(&mut cell, e).unwrap();
        }
        assert_eq!((cell.state.total, cell.next_seq), (2, 4));
    }

    #[test]
    fn undecodable_command_is_rejected() {
        let out = step::<Tally>(&id(), &AgentCell::default(), cmd("not json"));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        assert_eq!(out.journal[0].payload_codec, "text");
        assert_eq!(out.journal[0].cause, Some(cause()));
    }

    #[test]
    fn unsupported_command_codec_is_rejected() {
        let mut incoming = cmd(r#"{"Add":2}"#);
        incoming.codec = "cbor".into();
        let out = step::<Tally>(&id(), &AgentCell::default(), incoming);
        assert_eq!(kinds(&out), [Kind::InputRejected]);
    }

    #[test]
    fn panicking_handler_is_rejected() {
        let out =
            with_boom_silenced(|| step::<Tally>(&id(), &AgentCell::default(), cmd(r#""Boom""#)));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        assert_eq!(out.journal[0].reason.as_deref(), Some("agent"));
        let reason = String::from_utf8(out.journal[0].payload.clone()).unwrap();
        assert!(reason.contains(BOOM), "{reason}");
    }

    #[test]
    fn explicit_reject_is_rejected() {
        let out = step::<Tally>(&id(), &AgentCell::default(), cmd(r#""Refuse""#));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        let reason = String::from_utf8(out.journal[0].payload.clone()).unwrap();
        assert!(reason.contains("refused by tally"), "{reason}");
    }

    #[test]
    fn llm_call_records_intent_with_derived_id_and_effect() {
        let out = step::<Tally>(&id(), &AgentCell::default(), cmd(r#"{"Ask":"hi"}"#));
        assert_eq!(kinds(&out), [Kind::InputReceived, Kind::LlmIntent]);
        assert_eq!(out.journal[1].call_id.as_deref(), Some("acct-1:2"));
        assert!(
            matches!(&out.effects[0], EffectRequest::Llm { call_id, .. } if call_id.to_string() == "acct-1:2")
        );
        let req: LlmRequest = serde_json::from_slice(&out.journal[1].payload).unwrap();
        assert_eq!(req, LlmRequest::prompt("fake", "hi", 64));
        assert_eq!(out.journal[1].payload_codec, "json");
    }

    #[test]
    fn llm_result_for_pending_call_is_handled_once() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        assert!(cell.pending_calls.contains_key(&CallId::from("acct-1:2")));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "hello"));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LlmResult, Kind::Event]
        );
        assert_eq!(seqs(&out), [3, 4, 5]);
        assert_eq!(out.journal[1].call_id.as_deref(), Some("acct-1:2"));
        assert_eq!(out.journal[1].payload, output_json("hello"));
        assert_eq!(out.journal[1].payload_codec, "json");
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty());
        assert_eq!(cell.state.answers, ["hello"]);
    }

    #[test]
    fn duplicate_llm_result_is_ignored() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        step_and_fold(&mut cell, llm_result("acct-1:2", "hello"));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "again"));
        assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
        assert_eq!(out.journal[0].call_id.as_deref(), Some("acct-1:2"));
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        step_and_fold(&mut cell, llm_result("acct-1:2", "again"));
        assert_eq!(cell.state.answers, ["hello"]);
    }

    #[test]
    fn llm_result_payload_is_the_output_json() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "hello"));
        let answer = &out.journal[1];
        assert_eq!(answer.kind(), Kind::LlmResult);
        assert_eq!(answer.payload_codec, JsonCodec::NAME);
        let journaled: crate::LlmOutput = serde_json::from_slice(&answer.payload).unwrap();
        assert_eq!(journaled, output("hello"));
        // The agent sees the same output, stop reason and usage included.
        fold(&mut cell, &out);
        assert_eq!(cell.state.answers, ["hello"]);
    }

    #[test]
    fn llm_result_that_is_not_output_json_is_rejected() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        for payload in [
            b"hello".to_vec(),
            vec![0xff, 0xfe],
            br#"{"text":"hello"}"#.to_vec(),
            Vec::new(),
        ] {
            let mut incoming = llm_result("acct-1:2", "");
            incoming.payload = payload.clone();
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::InputRejected], "{payload:?}");
            assert_eq!(out.journal[0].reason.as_deref(), Some("decode_failed"));
            assert_eq!(out.journal[0].call_id.as_deref(), Some("acct-1:2"));
            assert!(out.effects.is_empty() && out.outputs.is_empty());
        }
        // The call stays pending.
        assert!(cell.pending_calls.contains_key(&CallId::from("acct-1:2")));
    }

    #[test]
    fn answer_input_received_stays_empty() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "hello"));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LlmResult, Kind::Event]
        );
        // Decision 025: the result is in the answer record only.
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[0].payload_codec, JsonCodec::NAME);
        assert_eq!(out.journal[1].payload, output_json("hello"));
    }

    #[test]
    fn seq_gap_is_an_error() {
        let mut cell = AgentCell::<Tally>::default();
        let err = apply_journal(&mut cell, &record(5, Kind::InputReceived, "json", b"{}"));
        assert!(matches!(
            err,
            Err(ReplayError::SeqGap {
                expected: 1,
                found: 5
            })
        ));
        assert_eq!(cell.next_seq, 1);
    }

    #[test]
    fn unknown_kind_or_codec_is_unsupported() {
        let mut cell = AgentCell::<Tally>::default();
        let mut unknown = record(1, Kind::Event, "json", br#"{"Added":1}"#);
        unknown.kind = 99;
        assert!(matches!(
            apply_journal(&mut cell, &unknown),
            Err(ReplayError::Unsupported(_))
        ));
        assert!(matches!(
            apply_journal(&mut cell, &record(1, Kind::Unspecified, "json", b"")),
            Err(ReplayError::Unsupported(_))
        ));
        assert!(matches!(
            apply_journal(
                &mut cell,
                &record(1, Kind::Event, "cbor", br#"{"Added":1}"#)
            ),
            Err(ReplayError::Unsupported(_))
        ));
        assert!(matches!(
            apply_journal(&mut cell, &record(1, Kind::Event, "json", b"nope")),
            Err(ReplayError::Decode(_))
        ));
        assert_eq!((cell.state.total, cell.next_seq), (0, 1));
    }

    #[test]
    fn decode_error_holds_no_payload_content() {
        // serde quotes the value it could not take; a record of an encrypted
        // type is decrypted before it is folded.
        const MARKER: &str = "MARKER-5c1e";
        let payloads = [
            format!(r#"{{"Added":"{MARKER}"}}"#),
            format!(r#""{MARKER}""#),
            format!(r#"{{"{MARKER}":1}}"#),
        ];
        for payload in payloads {
            let mut cell = AgentCell::<Tally>::default();
            let rec = record(1, Kind::Event, "json", payload.as_bytes());
            let err = apply_journal(&mut cell, &rec).unwrap_err();
            assert!(matches!(err, ReplayError::Decode(_)));
            let shown = format!("{err} {err:?}");
            assert!(!shown.contains(MARKER), "payload content in the error");
            assert!(shown.contains(&format!("{} bytes", payload.len())));
        }
    }

    fn llm_failed(call_id: &str, reason: &str) -> Incoming {
        Incoming {
            kind: IncomingKind::LlmFailed,
            payload: Vec::new(),
            codec: "text".into(),
            call_id: Some(CallId::from(call_id)),
            command_id: None,
            reason: Some(reason.into()),
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_000_500),
        }
    }

    #[test]
    fn result_input_record_has_empty_payload() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "hello"));
        assert_eq!(out.journal[0].kind(), Kind::InputReceived);
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[0].call_id.as_deref(), Some("acct-1:2"));
        assert_eq!(out.journal[1].kind(), Kind::LlmResult);
        assert_eq!(out.journal[1].payload, output_json("hello"));
    }

    #[test]
    fn result_for_unknown_call_is_result_rejected() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_result("other:99", "hello"));
        assert_eq!(kinds(&out), [Kind::ResultRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_call"));
        assert_eq!(out.journal[0].call_id.as_deref(), Some("other:99"));
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        let before = cell.clone();
        fold(&mut cell, &out);
        assert_eq!(cell.next_seq, before.next_seq + 1);
        assert_eq!(cell.pending_calls, before.pending_calls);
    }

    #[test]
    fn result_for_a_call_not_yet_issued_is_result_rejected() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        // next_seq is 3: seq 3 and above were never issued; "acct-1:02",
        // "acct-1:x" and "acct-1:0" are not ids derive gives below next_seq.
        for forged in [
            "acct-1:3",
            "acct-1:99",
            "acct-1:02",
            "acct-1:x",
            "acct-1:0",
            "acct-1",
        ] {
            let out = step::<Tally>(&id(), &cell, llm_result(forged, "hello"));
            assert_eq!(kinds(&out), [Kind::ResultRejected], "{forged}");
            assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_call"));
        }
        let mut no_call = llm_result("acct-1:2", "x");
        no_call.call_id = None;
        assert_eq!(
            kinds(&step::<Tally>(&id(), &cell, no_call)),
            [Kind::ResultRejected]
        );
    }

    #[test]
    fn second_result_is_duplicate_ignored() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        step_and_fold(&mut cell, llm_result("acct-1:2", "hello"));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", "again"));
        assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
        assert_eq!(out.journal[0].reason, None);
    }

    #[test]
    fn unknown_kind_is_rejected_with_reason() {
        let mut incoming = cmd(r#"{"Add":2}"#);
        incoming.kind = IncomingKind::Unknown("timer".into());
        let out = step::<Tally>(&id(), &AgentCell::default(), incoming);
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_kind"));
        let payload = String::from_utf8(out.journal[0].payload.clone()).unwrap();
        assert!(payload.contains(r#""timer""#), "{payload}");
    }

    #[test]
    fn reject_reasons_are_recorded() {
        let cell = AgentCell::<Tally>::default();
        let mut cbor = cmd(r#"{"Add":2}"#);
        cbor.codec = "cbor".into();
        for (out, reason) in [
            (step::<Tally>(&id(), &cell, cbor), "unknown_codec"),
            (
                step::<Tally>(&id(), &cell, cmd("not json")),
                "decode_failed",
            ),
            (step::<Tally>(&id(), &cell, cmd(r#""Refuse""#)), "agent"),
        ] {
            assert_eq!(kinds(&out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
        }
        let names: Vec<_> = [
            RejectReason::UnknownCodec,
            RejectReason::UnknownKind,
            RejectReason::DecodeFailed,
            RejectReason::Agent,
        ]
        .iter()
        .map(|r| r.as_str())
        .collect();
        assert_eq!(
            names,
            ["unknown_codec", "unknown_kind", "decode_failed", "agent"]
        );
    }

    #[test]
    fn llm_failed_removes_pending_and_calls_hook() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_failed("acct-1:2", "provider down"));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LlmFailed, Kind::Event]
        );
        assert_eq!(seqs(&out), [3, 4, 5]);
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[0].call_id.as_deref(), Some("acct-1:2"));
        assert_eq!(out.journal[1].call_id.as_deref(), Some("acct-1:2"));
        assert_eq!(out.journal[1].reason.as_deref(), Some("provider down"));
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty());
        assert_eq!(cell.state.failures, ["acct-1:2: provider down"]);
    }

    #[test]
    fn llm_failed_for_a_call_not_pending_follows_the_result_rules() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        step_and_fold(&mut cell, llm_failed("acct-1:2", "down"));
        let again = step::<Tally>(&id(), &cell, llm_failed("acct-1:2", "down"));
        assert_eq!(kinds(&again), [Kind::DuplicateResultIgnored]);
        let unknown = step::<Tally>(&id(), &cell, llm_failed("acct-1:40", "down"));
        assert_eq!(kinds(&unknown), [Kind::ResultRejected]);
        assert_eq!(unknown.journal[0].reason.as_deref(), Some("unknown_call"));
    }

    #[test]
    fn default_llm_failed_hook_records_nothing_more() {
        let mut cell = AgentCell::<Quiet>::default();
        let out = step::<Quiet>(&id(), &cell, cmd(r#""Ask""#));
        for e in &out.journal {
            apply_journal(&mut cell, e).unwrap();
        }
        let out = step::<Quiet>(&id(), &cell, llm_failed("acct-1:2", "down"));
        assert_eq!(kinds(&out), [Kind::InputReceived, Kind::LlmFailed]);
    }

    #[test]
    fn rejecting_failure_hook_still_records_llm_failed() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_failed("acct-1:2", "refuse"));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LlmFailed, Kind::InputRejected]
        );
        assert_eq!(seqs(&out), [3, 4, 5]);
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        assert_eq!(out.journal[1].reason.as_deref(), Some("refuse"));
        assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
        assert_eq!(out.journal[2].payload, b"failure refused by tally");
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty());
        assert!(cell.state.failures.is_empty());
    }

    /// Steps the result `text` for the pending call `acct-1:2` and checks
    /// that the answer is recorded and the call resolved, though the agent
    /// rejected the result or panicked on it (decision 030).
    fn assert_result_rejected_by_agent_resolves_the_call(text: &str) -> StepOutput {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let out = step::<Tally>(&id(), &cell, llm_result("acct-1:2", text));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LlmResult, Kind::InputRejected]
        );
        assert_eq!(seqs(&out), [3, 4, 5]);
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[1].call_id.as_deref(), Some("acct-1:2"));
        assert_eq!(out.journal[1].payload, output_json(text));
        assert_eq!(out.journal[1].payload_codec, "json");
        assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty());
        assert!(cell.state.answers.is_empty());
        let again = step::<Tally>(&id(), &cell, llm_result("acct-1:2", text));
        assert_eq!(kinds(&again), [Kind::DuplicateResultIgnored]);
        out
    }

    #[test]
    fn rejected_llm_result_is_recorded_and_resolves_the_call() {
        let out = assert_result_rejected_by_agent_resolves_the_call("refuse");
        assert_eq!(out.journal[2].payload, b"result refused by tally");
    }

    #[test]
    fn panic_on_llm_result_is_recorded_and_resolves_the_call() {
        let out = with_boom_silenced(|| assert_result_rejected_by_agent_resolves_the_call("boom"));
        let detail = String::from_utf8(out.journal[2].payload.clone()).unwrap();
        assert!(detail.contains(BOOM), "{detail}");
    }

    #[test]
    fn command_with_call_id_header_does_not_record_it() {
        let cell = AgentCell::<Tally>::default();
        for json in [r#"{"Add":2}"#, r#""Refuse""#, "not json"] {
            let mut incoming = cmd(json);
            incoming.call_id = Some(CallId::from("acct-1:1"));
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(out.journal[0].call_id, None, "{json}");
        }
        let mut unknown = cmd("{}");
        unknown.kind = IncomingKind::Unknown("timer".into());
        unknown.call_id = Some(CallId::from("acct-1:1"));
        assert_eq!(
            step::<Tally>(&id(), &cell, unknown).journal[0].call_id,
            None
        );
    }

    #[test]
    fn pending_calls_hold_the_request() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let request = LlmRequest::prompt("fake", "hi", 64);
        assert_eq!(
            cell.pending_calls[&CallId::from("acct-1:2")],
            PendingCall::Llm(request)
        );
    }

    #[test]
    fn undecodable_intent_is_a_replay_error() {
        let mut cell = AgentCell::<Tally>::default();
        let mut intent = record(1, Kind::LlmIntent, "json", b"nope");
        intent.call_id = Some("acct-1:1".into());
        assert!(matches!(
            apply_journal(&mut cell, &intent),
            Err(ReplayError::Decode(_))
        ));
        intent.payload_codec = "text".into();
        assert!(matches!(
            apply_journal(&mut cell, &intent),
            Err(ReplayError::Unsupported(_))
        ));
        assert_eq!(cell.next_seq, 1);
        assert!(cell.pending_calls.is_empty());
    }

    #[test]
    fn now_is_incoming_timestamp_and_random_is_stable() {
        let cell = AgentCell::<Tally>::default();
        let first = step::<Tally>(&id(), &cell, cmd(r#""Stamp""#));
        let second = step::<Tally>(&id(), &cell, cmd(r#""Stamp""#));
        assert_eq!(first, second);
        let mut folded = cell.clone();
        fold(&mut folded, &first);
        let (now, a, b) = folded.state.stamps[0];
        assert_eq!(now, 1_700_000_000_000);
        assert_ne!(a, b);
        let other = step::<Tally>(&AgentId::from("acct-2"), &cell, cmd(r#""Stamp""#));
        assert_ne!(other.journal[1].payload, first.journal[1].payload);
    }

    // ---- tool calls ----

    /// The call id of the tool call `{"Use":"lookup"}` makes in a fresh cell.
    const TOOL_CALL: &str = "acct-1:2";

    /// A tool outcome of `kind` for `call_id`: JSON `payload` for a result,
    /// `reason` for the others.
    fn tool_in(
        kind: IncomingKind,
        call_id: &str,
        payload: &[u8],
        reason: Option<&str>,
    ) -> Incoming {
        Incoming {
            codec: if kind == IncomingKind::ToolResult {
                "json".into()
            } else {
                "text".into()
            },
            kind,
            payload: payload.to_vec(),
            call_id: Some(CallId::from(call_id)),
            command_id: None,
            reason: reason.map(str::to_owned),
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_000_500),
        }
    }

    fn tool_ok(call_id: &str, json: &str) -> Incoming {
        tool_in(IncomingKind::ToolResult, call_id, json.as_bytes(), None)
    }

    fn tool_reason(kind: IncomingKind, call_id: &str, reason: &str) -> Incoming {
        tool_in(kind, call_id, b"", Some(reason))
    }

    /// An order to run `call_id` again, asking for retry `ordinal`.
    fn tool_retry(call_id: &str, ordinal: Option<u32>) -> Incoming {
        tool_in(IncomingKind::ToolRetry { ordinal }, call_id, b"", None)
    }

    fn lookup_request() -> ToolRequest {
        ToolRequest {
            tool: "lookup".into(),
            args: serde_json::json!({ "n": 1 }),
        }
    }

    /// A cell whose tool call `TOOL_CALL` is pending.
    fn with_pending_tool() -> AgentCell<Tally> {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Use":"lookup"}"#));
        cell
    }

    /// A cell whose tool call `TOOL_CALL` was resolved as unknown.
    fn with_unknown_tool() -> AgentCell<Tally> {
        let mut cell = with_pending_tool();
        step_and_fold(
            &mut cell,
            tool_reason(IncomingKind::ToolUnknown, TOOL_CALL, "timed out"),
        );
        cell
    }

    fn call_ids(out: &StepOutput) -> Vec<Option<&str>> {
        out.journal.iter().map(|e| e.call_id.as_deref()).collect()
    }

    /// Every tool outcome kind, as an input for `call_id`.
    fn every_tool_kind(call_id: &str) -> Vec<Incoming> {
        vec![
            tool_ok(call_id, r#"{"ok":true}"#),
            tool_reason(IncomingKind::ToolFailed, call_id, "down"),
            tool_reason(IncomingKind::ToolUnknown, call_id, "timed out"),
            tool_reason(IncomingKind::ToolRejected, call_id, "not allowed"),
            tool_retry(call_id, Some(1)),
        ]
    }

    /// Asserts that folding `out` into `cell` changes nothing but `next_seq`.
    fn assert_fold_only_advances_seq(cell: &AgentCell<Tally>, out: &StepOutput) {
        let mut after = cell.clone();
        fold(&mut after, out);
        let mut expected = cell.clone();
        expected.next_seq += out.journal.len() as u64;
        assert_eq!(after, expected);
    }

    #[test]
    fn tool_call_records_an_intent_and_a_tool_effect() {
        let cell = AgentCell::<Tally>::default();
        let out = step::<Tally>(&id(), &cell, cmd(r#"{"Use":"lookup"}"#));
        assert_eq!(
            kinds(&out),
            [
                Kind::InputReceived,
                Kind::ToolIntent,
                Kind::Event,
                Kind::OutputEmitted
            ]
        );
        assert_eq!(seqs(&out), [1, 2, 3, 4]);
        assert_eq!(call_ids(&out), [None, Some(TOOL_CALL), None, None]);
        let intent = &out.journal[1];
        assert_eq!(intent.payload_codec, "json");
        let request: ToolRequest = serde_json::from_slice(&intent.payload).unwrap();
        assert_eq!(request, lookup_request());
        assert_eq!(
            out.effects,
            [EffectRequest::Tool {
                call_id: CallId::from(TOOL_CALL),
                request: lookup_request(),
                retries: 0,
            }]
        );
        let mut cell = cell;
        fold(&mut cell, &out);
        assert_eq!(
            cell.pending_calls,
            BTreeMap::from([(
                CallId::from(TOOL_CALL),
                PendingCall::Tool {
                    request: lookup_request(),
                    retries: 0
                }
            )])
        );
        assert_eq!(cell.state.total, 1);
    }

    #[test]
    fn tool_result_for_a_pending_call_reaches_handle() {
        let mut cell = with_pending_tool();
        let out = step::<Tally>(&id(), &cell, tool_ok(TOOL_CALL, r#"{"ok":true}"#));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::ToolResult, Kind::Event]
        );
        assert_eq!(seqs(&out), [5, 6, 7]);
        assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL), None]);
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[1].payload, br#"{"ok":true}"#);
        assert_eq!(out.journal[1].payload_codec, "json");
        assert_eq!(out.journal[1].reason, None);
        assert!(out.effects.is_empty() && out.outputs.is_empty());
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty() && cell.unknown_calls.is_empty());
        assert_eq!(
            cell.state.tools,
            [r#"acct-1:2:lookup:Ok(Object {"ok": Bool(true)})"#]
        );
    }

    #[test]
    fn tool_failed_unknown_and_rejected_reach_handle_with_their_reason() {
        for (kind, record, outcome) in [
            (
                IncomingKind::ToolFailed,
                Kind::ToolFailed,
                "Failed(\"why\")",
            ),
            (
                IncomingKind::ToolUnknown,
                Kind::ToolUnknown,
                "Unknown(\"why\")",
            ),
            (
                IncomingKind::ToolRejected,
                Kind::ToolRejected,
                "Rejected(\"why\")",
            ),
        ] {
            let mut cell = with_pending_tool();
            let out = step::<Tally>(&id(), &cell, tool_reason(kind.clone(), TOOL_CALL, "why"));
            assert_eq!(kinds(&out), [Kind::InputReceived, record, Kind::Event]);
            assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL), None]);
            assert!(out.journal[0].payload.is_empty() && out.journal[1].payload.is_empty());
            assert_eq!(out.journal[1].reason.as_deref(), Some("why"));
            assert!(out.effects.is_empty());
            fold(&mut cell, &out);
            assert!(cell.pending_calls.is_empty(), "{kind:?}");
            assert_eq!(
                cell.unknown_calls.contains(&CallId::from(TOOL_CALL)),
                kind == IncomingKind::ToolUnknown,
                "{kind:?}"
            );
            assert_eq!(cell.state.tools, [format!("acct-1:2:lookup:{outcome}")]);
        }
    }

    #[test]
    fn tool_result_after_unknown_is_a_late_result() {
        let mut cell = with_unknown_tool();
        let out = step::<Tally>(&id(), &cell, tool_ok(TOOL_CALL, "42"));
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LateResult, Kind::Event]
        );
        assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL), None]);
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[1].payload, b"42");
        assert_eq!(out.journal[1].payload_codec, "json");
        assert_eq!(out.journal[1].reason, None);
        assert!(out.effects.is_empty());
        fold(&mut cell, &out);
        assert!(cell.unknown_calls.is_empty() && cell.pending_calls.is_empty());
        assert_eq!(
            cell.state.tools.last().unwrap(),
            "late acct-1:2:Ok(Number(42))"
        );
    }

    #[test]
    fn tool_failure_after_unknown_is_a_late_result() {
        let mut cell = with_unknown_tool();
        let out = step::<Tally>(
            &id(),
            &cell,
            tool_reason(IncomingKind::ToolFailed, TOOL_CALL, "ran and failed"),
        );
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::LateResult, Kind::Event]
        );
        assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL), None]);
        assert!(out.journal[1].payload.is_empty());
        assert_eq!(out.journal[1].reason.as_deref(), Some("ran and failed"));
        fold(&mut cell, &out);
        assert!(cell.unknown_calls.is_empty());
        assert_eq!(
            cell.state.tools.last().unwrap(),
            "late acct-1:2:Err(\"ran and failed\")"
        );
    }

    #[test]
    fn tool_retry_below_the_limit_runs_the_call_again() {
        let mut cell = with_pending_tool();
        for n in 1..=MAX_TOOL_RETRIES {
            let out = step::<Tally>(&id(), &cell, tool_retry(TOOL_CALL, Some(n)));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::ToolRetry]);
            assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL)]);
            assert!(out.journal.iter().all(|e| e.payload.is_empty()));
            assert_eq!(
                out.effects,
                [EffectRequest::Tool {
                    call_id: CallId::from(TOOL_CALL),
                    request: lookup_request(),
                    retries: n,
                }]
            );
            assert!(out.outputs.is_empty());
            fold(&mut cell, &out);
            assert_eq!(
                cell.pending_calls[&CallId::from(TOOL_CALL)],
                PendingCall::Tool {
                    request: lookup_request(),
                    retries: n
                }
            );
        }
        assert!(cell.state.tools.is_empty(), "handle is not called");
    }

    #[test]
    fn tool_retry_past_the_limit_fails_the_call() {
        let mut cell = with_pending_tool();
        for n in 1..=MAX_TOOL_RETRIES {
            step_and_fold(&mut cell, tool_retry(TOOL_CALL, Some(n)));
        }
        let out = step::<Tally>(
            &id(),
            &cell,
            tool_retry(TOOL_CALL, Some(MAX_TOOL_RETRIES + 1)),
        );
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, Kind::ToolFailed, Kind::Event]
        );
        assert_eq!(call_ids(&out), [Some(TOOL_CALL), Some(TOOL_CALL), None]);
        assert_eq!(out.journal[1].reason.as_deref(), Some("retries_exhausted"));
        assert!(out.effects.is_empty());
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty() && cell.unknown_calls.is_empty());
        assert_eq!(
            cell.state.tools,
            ["acct-1:2:lookup:Failed(\"retries_exhausted\")"]
        );
    }

    #[test]
    fn repeated_tool_retry_with_the_same_ordinal_is_a_duplicate() {
        let mut cell = with_pending_tool();
        step_and_fold(&mut cell, tool_retry(TOOL_CALL, Some(1)));
        // A resent order for retry 1, and orders that skip or go back.
        for ordinal in [1, 3, 0, u32::MAX] {
            let out = step::<Tally>(&id(), &cell, tool_retry(TOOL_CALL, Some(ordinal)));
            assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored], "{ordinal}");
            assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
            assert!(out.effects.is_empty(), "{ordinal}");
            assert_fold_only_advances_seq(&cell, &out);
        }
        // The next retry is still accepted.
        let out = step::<Tally>(&id(), &cell, tool_retry(TOOL_CALL, Some(2)));
        assert_eq!(kinds(&out), [Kind::InputReceived, Kind::ToolRetry]);
        assert_eq!(
            out.effects,
            [EffectRequest::Tool {
                call_id: CallId::from(TOOL_CALL),
                request: lookup_request(),
                retries: 2,
            }]
        );
    }

    #[test]
    fn tool_retry_without_an_ordinal_is_a_duplicate() {
        let cell = with_pending_tool();
        let out = step::<Tally>(&id(), &cell, tool_retry(TOOL_CALL, None));
        assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
        assert!(out.effects.is_empty());
        assert_fold_only_advances_seq(&cell, &out);
        // Past the limit too: no ordinal never fails the call.
        let mut cell = with_pending_tool();
        for n in 1..=MAX_TOOL_RETRIES {
            step_and_fold(&mut cell, tool_retry(TOOL_CALL, Some(n)));
        }
        let out = step::<Tally>(&id(), &cell, tool_retry(TOOL_CALL, None));
        assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
        assert_fold_only_advances_seq(&cell, &out);
    }

    #[test]
    fn tool_answer_for_a_resolved_call_is_a_duplicate() {
        let mut cell = with_pending_tool();
        step_and_fold(&mut cell, tool_ok(TOOL_CALL, "1"));
        for incoming in every_tool_kind(TOOL_CALL) {
            let what = incoming.kind.clone();
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored], "{what:?}");
            assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
            assert!(out.effects.is_empty() && out.outputs.is_empty());
            assert_fold_only_advances_seq(&cell, &out);
        }
    }

    #[test]
    fn second_late_result_is_a_duplicate() {
        let mut cell = with_unknown_tool();
        step_and_fold(&mut cell, tool_ok(TOOL_CALL, "1"));
        for incoming in [
            tool_ok(TOOL_CALL, "2"),
            tool_reason(IncomingKind::ToolFailed, TOOL_CALL, "down"),
        ] {
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
            assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
            assert_fold_only_advances_seq(&cell, &out);
        }
    }

    #[test]
    fn tool_unknown_rejected_or_retry_for_an_unknown_call_is_a_duplicate() {
        let cell = with_unknown_tool();
        for incoming in [
            tool_reason(IncomingKind::ToolUnknown, TOOL_CALL, "again"),
            tool_reason(IncomingKind::ToolRejected, TOOL_CALL, "no"),
            tool_retry(TOOL_CALL, Some(1)),
        ] {
            let what = incoming.kind.clone();
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored], "{what:?}");
            assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
            assert!(out.effects.is_empty());
            // The call stays unknown: a late result is still expected.
            assert_fold_only_advances_seq(&cell, &out);
        }
    }

    #[test]
    fn tool_answer_for_a_call_never_issued_is_rejected_as_unknown_call() {
        let cell = with_pending_tool();
        for call_id in ["acct-1:99", "other:2", "acct-1:x"] {
            for incoming in every_tool_kind(call_id) {
                let what = incoming.kind.clone();
                let out = step::<Tally>(&id(), &cell, incoming);
                assert_eq!(kinds(&out), [Kind::ResultRejected], "{call_id} {what:?}");
                assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_call"));
                assert_eq!(call_ids(&out), [Some(call_id)]);
                assert!(out.effects.is_empty());
                assert_fold_only_advances_seq(&cell, &out);
            }
        }
        for mut incoming in every_tool_kind(TOOL_CALL) {
            incoming.call_id = None;
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::ResultRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_call"));
        }
    }

    #[test]
    fn tool_answer_for_a_pending_llm_call_is_rejected_as_kind_mismatch() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        for incoming in every_tool_kind("acct-1:2") {
            let what = incoming.kind.clone();
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::ResultRejected], "{what:?}");
            assert_eq!(out.journal[0].reason.as_deref(), Some("kind_mismatch"));
            assert_eq!(call_ids(&out), [Some("acct-1:2")]);
            assert!(out.effects.is_empty());
            // The LLM call stays pending.
            assert_fold_only_advances_seq(&cell, &out);
        }
    }

    #[test]
    fn llm_result_for_a_tool_call_is_rejected_as_kind_mismatch() {
        let cell = with_pending_tool();
        for incoming in [llm_result(TOOL_CALL, "text"), llm_failed(TOOL_CALL, "down")] {
            let what = incoming.kind.clone();
            let out = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&out), [Kind::ResultRejected], "{what:?}");
            assert_eq!(out.journal[0].reason.as_deref(), Some("kind_mismatch"));
            assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
            // The tool call stays pending.
            assert_fold_only_advances_seq(&cell, &out);
        }
    }

    #[test]
    fn tool_result_that_is_not_json_is_rejected_and_the_call_stays_pending() {
        let cell = with_pending_tool();
        let out = step::<Tally>(&id(), &cell, tool_ok(TOOL_CALL, "not json"));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("decode_failed"));
        assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
        assert!(out.effects.is_empty() && out.outputs.is_empty());
        assert_fold_only_advances_seq(&cell, &out);
    }

    #[test]
    fn late_tool_result_that_is_not_json_is_rejected_and_the_call_stays_unknown() {
        let cell = with_unknown_tool();
        let out = step::<Tally>(&id(), &cell, tool_ok(TOOL_CALL, "not json"));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("decode_failed"));
        assert_eq!(call_ids(&out), [Some(TOOL_CALL)]);
        assert!(out.effects.is_empty() && out.outputs.is_empty());
        // Still unknown: a decodable late result is still taken.
        assert_fold_only_advances_seq(&cell, &out);
        let late = step::<Tally>(&id(), &cell, tool_ok(TOOL_CALL, "1"));
        assert_eq!(kinds(&late)[1], Kind::LateResult);
    }

    #[test]
    fn rejected_tool_answer_with_a_reason_is_recorded_and_resolves_the_call() {
        // Decision 030 for the answers that carry a reason: the answer is
        // journaled with its reason before the agent's rejection, and its
        // fold resolves the call (into `unknown_calls` for an unknown one).
        for (incoming_kind, kind) in [
            (IncomingKind::ToolFailed, Kind::ToolFailed),
            (IncomingKind::ToolUnknown, Kind::ToolUnknown),
            (IncomingKind::ToolRejected, Kind::ToolRejected),
        ] {
            let mut cell = with_pending_tool();
            let tools_before = cell.state.tools.clone();
            let incoming = tool_reason(incoming_kind, TOOL_CALL, "refuse");
            let out = step::<Tally>(&id(), &cell, incoming.clone());
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, kind, Kind::InputRejected],
                "{kind:?}"
            );
            assert_eq!(
                call_ids(&out),
                [Some(TOOL_CALL), Some(TOOL_CALL), Some(TOOL_CALL)]
            );
            assert_eq!(out.journal[1].reason.as_deref(), Some("refuse"));
            assert!(out.journal[1].payload.is_empty());
            assert_eq!(out.journal[1].payload_codec, TEXT_CODEC);
            assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
            assert_eq!(out.journal[2].payload, b"tool answer refused by tally");
            assert!(out.outputs.is_empty() && out.effects.is_empty());
            fold(&mut cell, &out);
            assert!(cell.pending_calls.is_empty(), "{kind:?}");
            let unknown = kind == Kind::ToolUnknown;
            assert_eq!(
                cell.unknown_calls.contains(&CallId::from(TOOL_CALL)),
                unknown,
                "{kind:?}"
            );
            assert_eq!(cell.state.tools, tools_before);
            let again = step::<Tally>(&id(), &cell, incoming);
            assert_eq!(kinds(&again), [Kind::DuplicateResultIgnored], "{kind:?}");
        }
    }

    #[test]
    fn call_ids_follow_call_order_across_llm_and_tool_calls() {
        let mut cell = AgentCell::<Tally>::default();
        let out = step::<Tally>(&id(), &cell, cmd(r#""Mixed""#));
        assert_eq!(
            kinds(&out),
            [
                Kind::InputReceived,
                Kind::LlmIntent,
                Kind::ToolIntent,
                Kind::LlmIntent
            ]
        );
        let intents = &out.journal[1..];
        for env in intents {
            assert_eq!(
                env.call_id.as_deref(),
                Some(CallId::derive(&id(), env.seq).as_str())
            );
        }
        let ids: Vec<CallId> = intents
            .iter()
            .map(|e| CallId::from(e.call_id.as_deref().unwrap()))
            .collect();
        let effect_ids: Vec<&CallId> = out
            .effects
            .iter()
            .map(|e| match e {
                EffectRequest::Llm { call_id, .. }
                | EffectRequest::Tool { call_id, .. }
                | EffectRequest::Regenerate { call_id, .. } => call_id,
            })
            .collect();
        assert_eq!(effect_ids, ids.iter().collect::<Vec<_>>());
        assert!(matches!(out.effects[0], EffectRequest::Llm { .. }));
        assert!(matches!(
            &out.effects[1],
            EffectRequest::Tool { request, .. } if request.tool == "lookup" && request.args == 7
        ));
        assert!(matches!(out.effects[2], EffectRequest::Llm { .. }));
        fold(&mut cell, &out);
        assert!(matches!(
            cell.pending_calls[&ids[1]],
            PendingCall::Tool { retries: 0, .. }
        ));
        assert!(matches!(cell.pending_calls[&ids[0]], PendingCall::Llm(_)));
        assert!(matches!(cell.pending_calls[&ids[2]], PendingCall::Llm(_)));
    }

    #[test]
    fn tool_arguments_that_do_not_encode_reject_the_input() {
        let cell = AgentCell::<Tally>::default();
        let out = step::<Tally>(&id(), &cell, cmd(r#""BadArgs""#));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("agent"));
        let detail = String::from_utf8(out.journal[0].payload.clone()).unwrap();
        assert!(detail.contains("unencodable arguments"), "{detail}");
        assert!(out.effects.is_empty());
    }

    /// Steps `incoming` against `cell` and checks that the answer `answer`
    /// is recorded and the call resolved though the agent rejected it or
    /// panicked (decision 030).
    fn assert_tool_answer_rejected_by_agent_resolves_the_call(
        mut cell: AgentCell<Tally>,
        incoming: Incoming,
        answer: Kind,
    ) -> StepOutput {
        let tools_before = cell.state.tools.clone();
        let out = step::<Tally>(&id(), &cell, incoming.clone());
        assert_eq!(
            kinds(&out),
            [Kind::InputReceived, answer, Kind::InputRejected]
        );
        assert_eq!(
            call_ids(&out),
            [Some(TOOL_CALL), Some(TOOL_CALL), Some(TOOL_CALL)]
        );
        assert!(out.journal[0].payload.is_empty());
        assert_eq!(out.journal[1].payload, incoming.payload);
        assert_eq!(out.journal[1].payload_codec, "json");
        assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
        assert!(out.outputs.is_empty() && out.effects.is_empty());
        fold(&mut cell, &out);
        assert!(cell.pending_calls.is_empty() && cell.unknown_calls.is_empty());
        assert_eq!(cell.state.tools, tools_before);
        let again = step::<Tally>(&id(), &cell, incoming);
        assert_eq!(kinds(&again), [Kind::DuplicateResultIgnored]);
        out
    }

    #[test]
    fn rejected_tool_result_is_recorded_and_resolves_the_call() {
        let out = assert_tool_answer_rejected_by_agent_resolves_the_call(
            with_pending_tool(),
            tool_ok(TOOL_CALL, r#""refuse""#),
            Kind::ToolResult,
        );
        assert_eq!(out.journal[2].payload, b"tool result refused by tally");
    }

    #[test]
    fn panic_on_tool_result_is_recorded_and_resolves_the_call() {
        let out = with_boom_silenced(|| {
            assert_tool_answer_rejected_by_agent_resolves_the_call(
                with_pending_tool(),
                tool_ok(TOOL_CALL, r#""boom""#),
                Kind::ToolResult,
            )
        });
        let detail = String::from_utf8(out.journal[2].payload.clone()).unwrap();
        assert!(detail.contains(BOOM), "{detail}");
    }

    #[test]
    fn rejected_late_result_is_recorded_and_resolves_the_call() {
        let out = assert_tool_answer_rejected_by_agent_resolves_the_call(
            with_unknown_tool(),
            tool_ok(TOOL_CALL, r#""refuse""#),
            Kind::LateResult,
        );
        assert_eq!(out.journal[2].payload, b"late result refused by tally");
    }

    #[test]
    fn undecodable_tool_intent_is_a_replay_error() {
        let mut cell = AgentCell::<Tally>::default();
        let mut intent = record(1, Kind::ToolIntent, "json", b"nope");
        intent.call_id = Some("acct-1:1".into());
        assert!(matches!(
            apply_journal(&mut cell, &intent),
            Err(ReplayError::Decode(_))
        ));
        intent.call_id = None;
        intent.payload = serde_json::to_vec(&lookup_request()).unwrap();
        assert!(matches!(
            apply_journal(&mut cell, &intent),
            Err(ReplayError::Unsupported(_))
        ));
        assert_eq!(cell, AgentCell::default());
    }

    fn erase(allowed: bool) -> Incoming {
        Incoming {
            kind: IncomingKind::Erase { allowed },
            payload: Vec::new(),
            codec: TEXT_CODEC.into(),
            call_id: None,
            command_id: Some("c-erase".into()),
            reason: None,
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_001_000),
        }
    }

    /// A cell after two commands and an LLM call still pending.
    fn busy_cell() -> AgentCell<Tally> {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Add":2}"#));
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        assert_eq!(cell.pending_calls.len(), 1);
        assert_eq!(cell.state.total, 2);
        cell
    }

    #[test]
    fn erase_allowed_records_one_erased_record() {
        let cell = busy_cell();
        let out = step::<Tally>(&id(), &cell, erase(true));
        assert_eq!(kinds(&out), [Kind::Erased]);
        let record = &out.journal[0];
        assert_eq!(record.seq, cell.next_seq);
        assert!(record.payload.is_empty());
        assert_eq!(record.payload_codec, TEXT_CODEC);
        assert_eq!(
            (record.reason.as_deref(), record.call_id.as_deref()),
            (None, None)
        );
        assert_eq!(record.command_id.as_deref(), Some("c-erase"));
        assert!(out.outputs.is_empty() && out.effects.is_empty());
    }

    #[test]
    fn erase_refused_records_input_rejected_not_encrypted() {
        let cell = busy_cell();
        let out = step::<Tally>(&id(), &cell, erase(false));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].seq, cell.next_seq);
        assert_eq!(out.journal[0].reason.as_deref(), Some("not_encrypted"));
        assert_eq!(RejectReason::NotEncrypted.as_str(), "not_encrypted");
        assert!(out.outputs.is_empty() && out.effects.is_empty());
    }

    /// An agent whose `handle` panics on any input.
    struct Panicky;

    impl Agent for Panicky {
        const TYPE: &'static str = "panicky";
        type State = ();
        type Command = String;
        type Event = ();

        fn handle(_: &(), _: Input<String>, _: &mut Ctx) -> Decision<()> {
            panic!("handle must not be called")
        }

        fn apply(_: &mut (), _: &()) {}
    }

    #[test]
    fn erase_does_not_call_the_agent() {
        let cell = AgentCell::<Panicky>::default();
        let out = step::<Panicky>(&id(), &cell, erase(true));
        assert_eq!(kinds(&out), [Kind::Erased]);
        assert_eq!(out.journal[0].seq, 1);
        let out = step::<Panicky>(&id(), &cell, erase(false));
        assert_eq!(kinds(&out), [Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("not_encrypted"));
    }

    #[test]
    fn apply_erased_clears_the_cell() {
        let mut cell = busy_cell();
        cell.unknown_calls.insert(CallId::from("acct-1:9"));
        let next_seq = cell.next_seq;
        let out = step::<Tally>(&id(), &cell, erase(true));
        fold(&mut cell, &out);
        assert_eq!(cell.state, TallyState::default());
        assert!(cell.pending_calls.is_empty() && cell.unknown_calls.is_empty());
        assert!(cell.erased);
        assert_eq!(cell.next_seq, next_seq + 1);
        assert!(cell.clone().erased);
        assert!(!AgentCell::<Tally>::default().erased);
    }

    #[test]
    fn apply_refuses_a_record_after_erased() {
        let mut cell = busy_cell();
        let out = step::<Tally>(&id(), &cell, erase(true));
        fold(&mut cell, &out);
        let erased = cell.clone();
        for env in [
            record(cell.next_seq, Kind::InputReceived, "json", b"{}"),
            record(cell.next_seq, Kind::Erased, TEXT_CODEC, b""),
            record(cell.next_seq, Kind::Event, "json", br#"{"Added":1}"#),
        ] {
            let err = apply_journal(&mut cell, &env);
            assert!(
                matches!(&err, Err(ReplayError::Unsupported(why)) if why == "record after erase"),
                "{err:?}"
            );
            assert_eq!(cell, erased);
        }
    }

    #[test]
    fn skip_journal_advances_seq_without_reading_payloads() {
        let mut cell = busy_cell();
        let before = cell.clone();
        let mut env = record(cell.next_seq, Kind::Event, "json", b"\xff not json");
        skip_journal(&mut cell, &env).unwrap();
        assert_eq!(cell.next_seq, before.next_seq + 1);
        assert_eq!(cell.state, before.state);
        assert_eq!(cell.pending_calls, before.pending_calls);
        // An intent without a call id and with an unreadable payload: the
        // call id is not read either.
        env.seq = cell.next_seq;
        env.kind = Kind::LlmIntent as i32;
        skip_journal(&mut cell, &env).unwrap();
        assert_eq!(cell.next_seq, before.next_seq + 2);
        assert_eq!(cell.pending_calls, before.pending_calls);
    }

    #[test]
    fn skip_journal_checks_seq() {
        let mut cell = busy_cell();
        let before = cell.clone();
        for kind in [Kind::Event, Kind::Erased] {
            let gap = record(before.next_seq + 1, kind, "json", b"");
            let err = skip_journal(&mut cell, &gap);
            assert!(
                matches!(err, Err(ReplayError::SeqGap { expected, found })
                    if expected == before.next_seq && found == before.next_seq + 1),
                "{kind:?}: {err:?}"
            );
            assert_eq!(cell, before);
        }
    }

    #[test]
    fn skip_journal_applies_erased() {
        let mut cell = busy_cell();
        let next_seq = cell.next_seq;
        skip_journal(&mut cell, &record(next_seq, Kind::Erased, TEXT_CODEC, b"")).unwrap();
        assert!(cell.erased);
        assert_eq!(cell.state, TallyState::default());
        assert!(cell.pending_calls.is_empty());
        assert_eq!(cell.next_seq, next_seq + 1);
        let err = skip_journal(&mut cell, &record(next_seq + 1, Kind::Event, "json", b""));
        assert!(
            matches!(&err, Err(ReplayError::Unsupported(why)) if why == "record after erase"),
            "{err:?}"
        );
        assert_eq!(cell.next_seq, next_seq + 1);
    }

    #[test]
    fn skip_journal_refuses_unknown_and_unspecified_kinds() {
        // The kind is cleartext: a record of a kind this version does not
        // know (from a newer writer) stops the fold, as in `apply_journal`.
        let mut cell = busy_cell();
        let before = cell.clone();
        let mut unknown = record(before.next_seq, Kind::Event, "json", b"");
        unknown.kind = 99;
        let unspecified = record(before.next_seq, Kind::Unspecified, "json", b"");
        for env in [unknown, unspecified] {
            let err = skip_journal(&mut cell, &env);
            assert!(matches!(err, Err(ReplayError::Unsupported(_))), "{err:?}");
            assert_eq!(cell, before);
        }
    }

    fn change(seq: u64, change: &ConversationChange) -> Envelope {
        record(
            seq,
            Kind::ConversationChanged,
            JsonCodec::NAME,
            &serde_json::to_vec(change).unwrap(),
        )
    }

    fn answer(seq: u64, kind: Kind, call_id: &str) -> Envelope {
        let mut env = record(seq, kind, JsonCodec::NAME, b"");
        env.call_id = Some(call_id.into());
        env
    }

    fn fold_all(cell: &mut AgentCell<Tally>, records: &[Envelope]) {
        for env in records {
            apply_journal(cell, env).unwrap();
        }
    }

    /// A cell whose conversation holds turns at seqs 1..=6.
    fn talking_cell() -> AgentCell<Tally> {
        let mut cell = AgentCell::<Tally>::default();
        let records: Vec<_> = (1..=6)
            .map(|seq| {
                change(
                    seq,
                    &ConversationChange::Append(Message::user(format!("t{seq}"))),
                )
            })
            .collect();
        fold_all(&mut cell, &records);
        cell
    }

    #[test]
    fn appends_and_retracts_fold_into_turns() {
        let (a, b, c) = (Message::user("a"), Message::user("b"), Message::user("c"));
        let mut cell = AgentCell::<Tally>::default();
        fold_all(
            &mut cell,
            &[
                change(1, &ConversationChange::Append(a.clone())),
                change(2, &ConversationChange::Append(b)),
                change(3, &ConversationChange::Append(c)),
                change(4, &ConversationChange::Retract(2)),
            ],
        );
        assert_eq!(cell.conversation.turns, [Turn { seq: 1, message: a }]);
        assert_eq!(cell.next_seq, 5);
        fold_all(&mut cell, &[change(5, &ConversationChange::Retract(9))]);
        assert!(cell.conversation.turns.is_empty());
    }

    #[test]
    fn usage_and_call_fold() {
        let mut cell = AgentCell::<Tally>::default();
        let call = ConversationCall {
            call_id: "acct-1:3".into(),
            upto_seq: 1,
        };
        fold_all(&mut cell, &[change(1, &ConversationChange::Usage(70))]);
        assert_eq!(cell.conversation.last_input_tokens, 70);
        fold_all(
            &mut cell,
            &[change(2, &ConversationChange::Call(call.clone()))],
        );
        assert_eq!(cell.conversation.call, Some(call));
        // An answer to another call leaves the conversation call outstanding.
        fold_all(&mut cell, &[answer(3, Kind::LlmResult, "acct-1:9")]);
        assert!(cell.conversation.call.is_some());
        fold_all(&mut cell, &[answer(4, Kind::LlmResult, "acct-1:3")]);
        assert_eq!(cell.conversation.call, None);
        assert_eq!(cell.conversation.last_input_tokens, 70);
        // A failure ends the call as a result does.
        let call = ConversationCall {
            call_id: "acct-1:6".into(),
            upto_seq: 1,
        };
        fold_all(
            &mut cell,
            &[
                change(5, &ConversationChange::Call(call)),
                answer(6, Kind::LlmFailed, "acct-1:6"),
            ],
        );
        assert_eq!(cell.conversation.call, None);
    }

    #[test]
    fn compaction_folds_to_a_view() {
        let mut cell = talking_cell();
        let started = record(
            7,
            Kind::CompactionStarted,
            JsonCodec::NAME,
            &serde_json::to_vec(&compaction()).unwrap(),
        );
        fold_all(&mut cell, &[started]);
        let call = cell.conversation.call.clone().unwrap();
        assert_eq!(call.call_id, CallId::from("a:8"));
        assert_eq!(call.upto_seq, 7);
        assert_eq!(cell.conversation.compacting, Some(compaction()));
        fold_all(&mut cell, &[answer(8, Kind::LlmResult, "a:9")]);
        assert!(cell.conversation.compacting.is_none());
        assert!(cell.conversation.call.is_some());
        let updated = record(
            9,
            Kind::ContextViewUpdated,
            JsonCodec::NAME,
            &serde_json::to_vec(&view_update()).unwrap(),
        );
        fold_all(&mut cell, &[updated]);
        let view = cell.conversation.view.clone().unwrap();
        assert_eq!(
            view,
            ContextView {
                version: 1,
                generator: "rolling".into(),
                covers_up_to: 5,
                summary: "s".into(),
            }
        );
        assert!(cell.conversation.turns.iter().all(|t| t.seq > 5));
        assert_eq!(cell.conversation.turns.len(), 1);
    }

    #[test]
    fn erased_resets_the_conversation() {
        let mut cell = talking_cell();
        fold_all(
            &mut cell,
            &[
                record(
                    7,
                    Kind::CompactionStarted,
                    JsonCodec::NAME,
                    &serde_json::to_vec(&compaction()).unwrap(),
                ),
                record(
                    8,
                    Kind::ContextViewUpdated,
                    JsonCodec::NAME,
                    &serde_json::to_vec(&view_update()).unwrap(),
                ),
            ],
        );
        cell.pending_calls.insert(
            CallId::from("a:8"),
            PendingCall::Llm(LlmRequest::prompt("m", "q", 8)),
        );
        assert!(cell.conversation.view.is_some() && cell.conversation.compacting.is_some());
        assert!(!cell.conversation.turns.is_empty());
        fold_all(&mut cell, &[record(9, Kind::Erased, TEXT_CODEC, b"")]);
        assert_eq!(cell.conversation, Conversation::default());
        assert!(cell.pending_calls.is_empty());
    }

    #[test]
    fn bad_conversation_payload_is_a_decode_error_without_content() {
        let mut cell = talking_cell();
        let before = cell.clone();
        for kind in [
            Kind::ConversationChanged,
            Kind::CompactionStarted,
            Kind::ContextViewUpdated,
        ] {
            let env = record(7, kind, JsonCodec::NAME, br#"{"append":"SECRET-MARKER"}"#);
            let err = apply_journal(&mut cell, &env);
            assert!(
                matches!(err, Err(ReplayError::Decode(_))),
                "{kind:?}: {err:?}"
            );
            let text = err.unwrap_err().to_string();
            assert!(!text.contains("SECRET-MARKER"), "{text}");
            assert_eq!(cell, before);
        }
    }

    #[test]
    fn skip_journal_advances_over_the_new_kinds() {
        let mut cell = talking_cell();
        cell.timers.insert("a".into(), Timestamp::from_millis(5));
        cell.waits.insert(crate::WaitId("acct-1:w1".into()), None);
        cell.next_wait = 2;
        let before = cell.clone();
        for (n, kind) in [
            Kind::ConversationChanged,
            Kind::CompactionStarted,
            Kind::ContextViewUpdated,
            Kind::TimerScheduled,
            Kind::TimerCancelled,
            Kind::TimerFired,
            Kind::WaitOpened,
            Kind::WaitClosed,
            Kind::MessageSent,
        ]
        .into_iter()
        .enumerate()
        {
            let env = record(cell.next_seq, kind, JsonCodec::NAME, b"\xff not json");
            skip_journal(&mut cell, &env).unwrap();
            assert_eq!(cell.next_seq, before.next_seq + n as u64 + 1);
            assert_eq!(cell.conversation, before.conversation);
            assert_eq!(cell.timers, before.timers);
            assert_eq!(cell.waits, before.waits);
            assert_eq!(cell.next_wait, before.next_wait);
        }
    }

    #[test]
    fn unknown_kind_after_26_is_refused() {
        let mut cell = talking_cell();
        let before = cell.clone();
        let mut env = record(cell.next_seq, Kind::Event, JsonCodec::NAME, b"{}");
        env.kind = 27;
        for fold in [apply_journal::<Tally>, skip_journal::<Tally>] {
            let err = fold(&mut cell, &env);
            assert!(
                matches!(&err, Err(ReplayError::Unsupported(why)) if why == "unknown kind 27"),
                "{err:?}"
            );
            assert_eq!(cell, before);
        }
    }

    /// Named timers: `Ctx::schedule`, `Ctx::cancel`, firings, and the
    /// records `step_with` writes for them.
    mod timers {
        use super::*;
        use crate::test_support::{Alarm, AlarmState};
        use crate::timers::{MAX_TIMER_ID_BYTES, MAX_TIMERS};

        /// Timestamp of every command.
        const T: i64 = 1_700_000_000_000;

        /// A cell with its whole journal, so a replay can be compared.
        #[derive(Default)]
        struct Run {
            cell: AgentCell<Alarm>,
            journal: Vec<Envelope>,
        }

        impl Run {
            /// Steps `incoming`, folds its records and keeps them.
            fn step(&mut self, incoming: Incoming) -> StepOutput {
                let out = step::<Alarm>(&id(), &self.cell, incoming);
                for env in &out.journal {
                    apply_journal(&mut self.cell, env).unwrap();
                    self.journal.push(env.clone());
                }
                self.assert_replays();
                out
            }

            fn command(&mut self, json: &str) -> StepOutput {
                self.step(cmd(json))
            }

            /// A replay of the whole journal equals the cell.
            fn assert_replays(&self) {
                let mut replayed = AgentCell::<Alarm>::default();
                for env in &self.journal {
                    apply_journal(&mut replayed, env).unwrap();
                }
                assert_eq!(replayed, self.cell);
            }
        }

        fn set(id: &str, after_ms: u64) -> String {
            serde_json::json!({ "Set": { "id": id, "after_ms": after_ms } }).to_string()
        }

        fn unset(id: &str) -> String {
            serde_json::json!({ "Unset": { "id": id } }).to_string()
        }

        /// A firing of the timer `id` due at `due`, arriving at `at`.
        fn fire(id: &str, due: i64, at: i64) -> Incoming {
            Incoming {
                kind: IncomingKind::TimerFired {
                    id: id.to_owned(),
                    due: Timestamp::from_millis(due),
                },
                payload: Vec::new(),
                codec: TEXT_CODEC.into(),
                call_id: None,
                command_id: None,
                reason: None,
                cause: cause(),
                timestamp: Timestamp::from_millis(at),
            }
        }

        fn payload(env: &Envelope) -> &str {
            std::str::from_utf8(&env.payload).unwrap()
        }

        fn timers_of(pairs: &[(&str, i64)]) -> BTreeMap<String, Timestamp> {
            pairs
                .iter()
                .map(|(id, due)| ((*id).to_owned(), Timestamp::from_millis(*due)))
                .collect()
        }

        /// Asserts `out` is one `InputRejected` record with `reason`.
        fn assert_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
            assert!(out.outputs.is_empty() && out.effects.is_empty());
        }

        #[test]
        fn schedule_journals_and_holds_the_timer() {
            let mut run = Run::default();
            let out = run.command(&set("a", 1_500));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
            let record = &out.journal[1];
            assert_eq!(
                payload(record),
                format!(r#"{{"id":"a","due":{}}}"#, T + 1_500)
            );
            assert_eq!(record.payload_codec, "json");
            assert_eq!(
                (record.call_id.as_deref(), record.reason.as_deref()),
                (None, None)
            );
            assert_eq!(run.cell.timers, timers_of(&[("a", T + 1_500)]));
            assert!(out.effects.is_empty() && out.outputs.is_empty());
        }

        #[test]
        fn schedule_replaces_an_existing_timer() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            let out = run.command(&set("a", 5_000));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
            assert_eq!(
                payload(&out.journal[1]),
                format!(r#"{{"id":"a","due":{}}}"#, T + 5_000)
            );
            assert_eq!(run.cell.timers, timers_of(&[("a", T + 5_000)]));
        }

        #[test]
        fn cancel_removes_and_cancel_of_nothing_writes_nothing() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            run.command(&set("b", 2_000));
            let out = run.command(&unset("a"));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerCancelled]);
            assert_eq!(payload(&out.journal[1]), r#"{"id":"a"}"#);
            assert_eq!(out.journal[1].payload_codec, "json");
            assert_eq!(run.cell.timers, timers_of(&[("b", T + 2_000)]));
            let out = run.command(&unset("a"));
            assert_eq!(kinds(&out), [Kind::InputReceived]);
            let out = run.command(&unset("never-set"));
            assert_eq!(kinds(&out), [Kind::InputReceived]);
            assert_eq!(run.cell.timers, timers_of(&[("b", T + 2_000)]));
            // A schedule then a cancel of the same id in one step writes both.
            let out = run.command(r#"{"SetThenUnset":{"id":"c"}}"#);
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::TimerScheduled,
                    Kind::TimerCancelled
                ]
            );
            assert_eq!(
                payload(&out.journal[1]),
                format!(r#"{{"id":"c","due":{}}}"#, T + 1_000)
            );
            assert_eq!(payload(&out.journal[2]), r#"{"id":"c"}"#);
            assert_eq!(run.cell.timers, timers_of(&[("b", T + 2_000)]));
        }

        #[test]
        fn rejected_decision_schedules_nothing() {
            let mut run = Run::default();
            let out = run.command(r#""Refuse""#);
            assert_rejected(&out, "agent");
            assert!(run.cell.timers.is_empty());
        }

        #[test]
        fn firing_is_delivered_once_and_removed() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            let seq = run.cell.next_seq;
            let out = run.step(fire("a", T + 1_000, T + 1_002));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::TimerFired, Kind::Event]
            );
            let input = &out.journal[0];
            assert!(input.payload.is_empty());
            assert_eq!(input.call_id, None);
            assert_eq!(input.timestamp_ms, T + 1_002);
            let fired = &out.journal[1];
            assert_eq!(fired.seq, seq + 1);
            assert_eq!(
                payload(fired),
                format!(r#"{{"id":"a","due":{}}}"#, T + 1_000)
            );
            assert_eq!(fired.payload_codec, "json");
            assert_eq!(fired.call_id, None);
            assert!(run.cell.timers.is_empty());
            // The agent got the id and the due time.
            assert_eq!(run.cell.state.fired, BTreeMap::from([("a".to_owned(), 1)]));
            assert_eq!(run.cell.state.dues, [("a".to_owned(), T + 1_000)]);
        }

        #[test]
        fn repeated_firing_is_rejected() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            run.step(fire("a", T + 1_000, T + 1_000));
            let state = run.cell.state.clone();
            let out = run.step(fire("a", T + 1_000, T + 1_100));
            assert_rejected(&out, "timer_not_pending");
            assert_eq!(run.cell.state, state);
            assert_eq!(run.cell.state.fired["a"], 1);
        }

        #[test]
        fn firing_of_a_replaced_timer_is_rejected() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            run.command(&set("a", 9_000));
            let out = run.step(fire("a", T + 1_000, T + 1_000));
            assert_rejected(&out, "timer_not_pending");
            assert_eq!(run.cell.timers, timers_of(&[("a", T + 9_000)]));
            assert_eq!(run.cell.state, AlarmState::default());
            let out = run.step(fire("a", T + 9_000, T + 9_000));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::TimerFired, Kind::Event]
            );
            assert_eq!(run.cell.state.dues, [("a".to_owned(), T + 9_000)]);
            assert!(run.cell.timers.is_empty());
        }

        #[test]
        fn firing_of_a_cancelled_or_unknown_timer_is_rejected() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            run.command(&unset("a"));
            for incoming in [fire("a", T + 1_000, T + 1_000), fire("zz", T, T)] {
                let out = run.step(incoming);
                assert_rejected(&out, "timer_not_pending");
            }
            assert_eq!(run.cell.state, AlarmState::default());
        }

        #[test]
        fn rejected_firing_consumes_the_timer() {
            let mut run = Run::default();
            run.command(&set("refuse", 10));
            let out = run.step(fire("refuse", T + 10, T + 10));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::TimerFired, Kind::InputRejected]
            );
            assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
            assert!(run.cell.timers.is_empty());
            assert_eq!(run.cell.state, AlarmState::default());
            let out = run.step(fire("refuse", T + 10, T + 10));
            assert_rejected(&out, "timer_not_pending");
        }

        #[test]
        fn zero_delay_fires_once() {
            let mut run = Run::default();
            let out = run.command(&set("now", 0));
            assert_eq!(
                payload(&out.journal[1]),
                format!(r#"{{"id":"now","due":{T}}}"#)
            );
            let out = run.step(fire("now", T, T));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::TimerFired, Kind::Event]
            );
            let out = run.step(fire("now", T, T));
            assert_rejected(&out, "timer_not_pending");
            assert_eq!(run.cell.state.fired["now"], 1);
        }

        #[test]
        fn huge_delay_is_rejected() {
            let mut run = Run::default();
            let out = run.command(r#"{"SetForever":{"id":"h"}}"#);
            assert_rejected(&out, "delay_too_long");
            // Just over the limit.
            let over = crate::timers::MAX_DELAY.as_millis() as u64 + 1;
            assert_rejected(&run.command(&set("h", over)), "delay_too_long");
            assert!(run.cell.timers.is_empty());
            // At the limit it is held.
            let out = run.command(&set("h", over - 1));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
            // A due time past i64 overflows: rejected, not wrapped.
            let mut late = cmd(&set("late", over - 1));
            late.timestamp = Timestamp::from_millis(i64::MAX - 5);
            assert_rejected(&run.step(late), "delay_too_long");
            assert_eq!(run.cell.timers.len(), 1);
        }

        #[test]
        fn invalid_ids_are_rejected() {
            let mut run = Run::default();
            let long = "x".repeat(MAX_TIMER_ID_BYTES + 1);
            for bad in ["", long.as_str(), "a\nb", "tab\there", "\u{7f}"] {
                assert_rejected(&run.command(&set(bad, 10)), "timer_id_invalid");
                assert_rejected(&run.command(&unset(bad)), "timer_id_invalid");
                // The detail names no id.
                let out = run.command(&set(bad, 10));
                if !bad.is_empty() {
                    assert!(!payload(&out.journal[0]).contains(bad));
                }
            }
            assert!(run.cell.timers.is_empty());
            // The longest id and a non-ASCII one are fine.
            let longest = "é".repeat(MAX_TIMER_ID_BYTES / 2);
            let out = run.command(&set(&longest, 10));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
            assert_eq!(run.cell.timers.len(), 1);
        }

        #[test]
        fn the_1025th_timer_is_rejected() {
            let mut run = Run::default();
            // Two steps of half the limit each: the count adds up across
            // steps.
            let half = MAX_TIMERS as u32 / 2;
            for (from, to) in [(0, half), (half, 2 * half)] {
                let out = run.command(&format!(r#"{{"SetMany":{{"from":{from},"to":{to}}}}}"#));
                let mut expected = vec![Kind::InputReceived];
                expected.extend(std::iter::repeat_n(Kind::TimerScheduled, half as usize));
                assert_eq!(kinds(&out), expected);
            }
            assert_eq!(run.cell.timers.len(), MAX_TIMERS);
            // One step going over the limit is rejected as a whole.
            let out = run.command(&format!(
                r#"{{"SetMany":{{"from":{},"to":{}}}}}"#,
                MAX_TIMERS - 1,
                MAX_TIMERS + 1
            ));
            assert_rejected(&out, "too_many_timers");
            assert_eq!(run.cell.timers.len(), MAX_TIMERS);
            let out = run.command(&set("one-more", 10));
            assert_rejected(&out, "too_many_timers");
            assert_eq!(run.cell.timers.len(), MAX_TIMERS);
            // Replacing a held timer keeps the count.
            let out = run.command(&set("t0", 20));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
            // A firing frees a slot.
            run.step(fire("t1", T + 10, T + 10));
            let out = run.command(&set("one-more", 10));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::TimerScheduled]);
        }

        #[test]
        fn erase_drops_timers() {
            let mut run = Run::default();
            run.command(&set("a", 1_000));
            run.step(erase(true));
            assert!(run.cell.erased && run.cell.timers.is_empty());
            // The firing that follows finds no timer: it does not reach
            // the agent.
            let out = step::<Alarm>(&id(), &run.cell, fire("a", T + 1_000, T + 1_000));
            assert_rejected(&out, "timer_not_pending");
        }

        #[test]
        fn call_ids_are_unchanged_by_a_firing() {
            let mut run = Run::default();
            run.command(&set("ask", 5));
            let out = run.step(fire("ask", T + 5, T + 5));
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::TimerFired,
                    Kind::LlmIntent,
                    Kind::Event,
                    Kind::Event
                ]
            );
            let intent = &out.journal[2];
            let expected = CallId::derive(&id(), intent.seq);
            assert_eq!(intent.call_id.as_deref(), Some(expected.as_str()));
            assert_eq!(run.cell.state.calls, [expected.as_str().to_owned()]);
            assert!(run.cell.pending_calls.contains_key(&expected));
            assert!(matches!(
                &out.effects[..],
                [EffectRequest::Llm { call_id, .. }] if *call_id == expected
            ));
        }

        #[test]
        fn reject_reasons_are_pinned() {
            for (reason, text) in [
                (RejectReason::TimerNotPending, "timer_not_pending"),
                (RejectReason::TimerIdInvalid, "timer_id_invalid"),
                (RejectReason::TooManyTimers, "too_many_timers"),
                (RejectReason::DelayTooLong, "delay_too_long"),
            ] {
                assert_eq!(reason.as_str(), text);
            }
        }

        #[test]
        fn debug_never_prints_a_timer_id() {
            let mut run = Run::default();
            run.command(&set("SECRET-ID", 5));
            let fired = fire("SECRET-ID", T + 5, T + 5);
            let delivered = crate::TimerFired {
                id: "SECRET-ID".into(),
                due: Timestamp::from_millis(T),
            };
            for text in [
                format!("{:?}", run.cell),
                format!("{fired:?}"),
                format!("{delivered:?}"),
                format!("{:?}", Input::<()>::TimerFired(delivered.clone())),
            ] {
                assert!(!text.contains("SECRET"), "{text}");
            }
        }
    }

    /// Human waits: `Ctx::await_human`, `Ctx::close_wait`, replies,
    /// timeouts, and the records `step_with` writes for them.
    mod waits {
        use super::*;
        use crate::test_support::{Asker, AskerState};
        use crate::waits::MAX_WAITS;
        use crate::{HumanInput, WaitId};

        /// Timestamp of every command.
        const T: i64 = 1_700_000_000_000;

        /// A cell with its whole journal, so a replay can be compared.
        #[derive(Default)]
        struct Run {
            cell: AgentCell<Asker>,
            journal: Vec<Envelope>,
        }

        impl Run {
            /// Steps `incoming`, folds its records and keeps them.
            fn step(&mut self, incoming: Incoming) -> StepOutput {
                let out = step::<Asker>(&id(), &self.cell, incoming);
                for env in &out.journal {
                    apply_journal(&mut self.cell, env).unwrap();
                    self.journal.push(env.clone());
                }
                self.assert_replays();
                out
            }

            fn command(&mut self, json: &str) -> StepOutput {
                self.step(cmd(json))
            }

            /// Opens one wait, with a timeout of `timeout_ms` if given.
            fn ask(&mut self, question: &str, timeout_ms: Option<u64>) -> StepOutput {
                let json = serde_json::json!({
                    "Ask": { "question": question, "timeout_ms": timeout_ms }
                });
                self.command(&json.to_string())
            }

            /// A replay of the whole journal equals the cell.
            fn assert_replays(&self) {
                let mut replayed = AgentCell::<Asker>::default();
                for env in &self.journal {
                    apply_journal(&mut replayed, env).unwrap();
                }
                assert_eq!(replayed, self.cell);
            }
        }

        /// The wait id `"acct-1:w<n>"`.
        fn w(n: u64) -> WaitId {
            WaitId::derive(&id(), n)
        }

        /// A reply `json` to the wait `wait`.
        fn reply(wait: &WaitId, json: &str) -> Incoming {
            Incoming {
                kind: IncomingKind::HumanInput { wait: wait.clone() },
                payload: json.as_bytes().to_vec(),
                codec: "json".into(),
                call_id: None,
                command_id: None,
                reason: None,
                cause: cause(),
                timestamp: Timestamp::from_millis(T + 100),
            }
        }

        /// The timeout of the wait `wait` due at `due`, arriving at `at`.
        fn timeout(wait: &WaitId, due: i64, at: i64) -> Incoming {
            Incoming {
                kind: IncomingKind::WaitTimedOut {
                    wait: wait.clone(),
                    due: Timestamp::from_millis(due),
                },
                payload: Vec::new(),
                codec: TEXT_CODEC.into(),
                call_id: None,
                command_id: None,
                reason: None,
                cause: cause(),
                timestamp: Timestamp::from_millis(at),
            }
        }

        fn payload(env: &Envelope) -> &str {
            std::str::from_utf8(&env.payload).unwrap()
        }

        fn waits_of(pairs: &[(u64, Option<i64>)]) -> BTreeMap<WaitId, Option<Timestamp>> {
            pairs
                .iter()
                .map(|(n, due)| (w(*n), due.map(Timestamp::from_millis)))
                .collect()
        }

        /// Asserts `out` is one `InputRejected` record with `reason`.
        fn assert_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
            assert!(out.outputs.is_empty() && out.effects.is_empty());
        }

        #[test]
        fn await_human_emits_the_request_and_opens_the_wait() {
            let mut run = Run::default();
            let out = run.ask("pay?", None);
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::Event,
                    Kind::OutputEmitted,
                    Kind::WaitOpened
                ]
            );
            assert_eq!(w(1).to_string(), "acct-1:w1");
            let request = r#"{"wait":"acct-1:w1","request":{"q":"pay?"}}"#;
            assert_eq!(out.outputs.len(), 1);
            assert_eq!(out.outputs[0].payload, request.as_bytes());
            assert_eq!(out.outputs[0].codec, "json");
            assert_eq!(payload(&out.journal[2]), request);
            let opened = &out.journal[3];
            assert_eq!(payload(opened), r#"{"wait":"acct-1:w1"}"#);
            assert_eq!(opened.payload_codec, "json");
            assert_eq!(
                (opened.call_id.as_deref(), opened.reason.as_deref()),
                (None, None)
            );
            assert_eq!(run.cell.waits, waits_of(&[(1, None)]));
            assert_eq!(run.cell.next_wait, 2);
            assert_eq!(run.cell.state.asked, ["acct-1:w1"]);
            assert!(out.effects.is_empty());
            // With a timeout the record holds the due time.
            let out = run.ask("again?", Some(1_500));
            assert_eq!(
                payload(&out.journal[3]),
                format!(r#"{{"wait":"acct-1:w2","due":{}}}"#, T + 1_500)
            );
            assert_eq!(run.cell.waits, waits_of(&[(1, None), (2, Some(T + 1_500))]));
            assert_eq!(run.cell.next_wait, 3);
            // Wait records keep call order with timer records; a wait
            // opened and closed in one step writes both.
            let out = run.command(r#""Interleave""#);
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::Event,
                    Kind::Event,
                    Kind::OutputEmitted,
                    Kind::OutputEmitted,
                    Kind::TimerScheduled,
                    Kind::WaitOpened,
                    Kind::TimerCancelled,
                    Kind::WaitClosed,
                    Kind::WaitOpened,
                ]
            );
            assert_eq!(payload(&out.journal[6]), r#"{"wait":"acct-1:w3"}"#);
            assert_eq!(
                payload(&out.journal[8]),
                r#"{"wait":"acct-1:w3","how":"closed"}"#
            );
            assert_eq!(
                payload(&out.journal[9]),
                format!(r#"{{"wait":"acct-1:w4","due":{}}}"#, T + 2_000)
            );
            assert_eq!(
                run.cell.waits,
                waits_of(&[(1, None), (2, Some(T + 1_500)), (4, Some(T + 2_000))])
            );
            assert_eq!(run.cell.next_wait, 5);
            assert!(run.cell.timers.is_empty());
        }

        #[test]
        fn two_waits_in_one_step_get_consecutive_ids() {
            let mut run = Run::default();
            run.ask("first", None);
            let out = run.command(r#""AskTwice""#);
            let outputs: Vec<&str> = out
                .outputs
                .iter()
                .map(|o| std::str::from_utf8(&o.payload).unwrap())
                .collect();
            assert_eq!(
                outputs,
                [
                    r#"{"wait":"acct-1:w2","request":"one"}"#,
                    r#"{"wait":"acct-1:w3","request":"two"}"#
                ]
            );
            let opened: Vec<&str> = out
                .journal
                .iter()
                .filter(|e| e.kind() == Kind::WaitOpened)
                .map(payload)
                .collect();
            assert_eq!(
                opened,
                [r#"{"wait":"acct-1:w2"}"#, r#"{"wait":"acct-1:w3"}"#]
            );
            assert_eq!(
                run.cell.state.asked,
                ["acct-1:w1", "acct-1:w2", "acct-1:w3"]
            );
            assert_eq!(run.cell.next_wait, 4);
        }

        #[test]
        fn wait_ids_survive_replay() {
            let mut run = Run::default();
            run.command(r#""AskTwice""#);
            run.step(reply(&w(1), r#""yes""#));
            // A cell rebuilt from the journal opens the next id, not a
            // reused one.
            let mut replayed = AgentCell::<Asker>::default();
            for env in &run.journal {
                apply_journal(&mut replayed, env).unwrap();
            }
            assert_eq!(replayed.next_wait, 3);
            assert_eq!(replayed.waits, waits_of(&[(2, None)]));
            run.cell = replayed;
            let out = run.ask("next", None);
            assert_eq!(payload(&out.journal[3]), r#"{"wait":"acct-1:w3"}"#);
        }

        #[test]
        fn reply_is_delivered_and_closes_the_wait() {
            let mut run = Run::default();
            run.ask("pay?", Some(5_000));
            let seq = run.cell.next_seq;
            let out = run.step(reply(&w(1), r#"{"ok":true}"#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::WaitClosed]
            );
            let input = &out.journal[0];
            assert_eq!(payload(input), r#"{"ok":true}"#);
            assert_eq!(input.payload_codec, "json");
            assert_eq!(input.call_id, None);
            let closed = &out.journal[2];
            assert_eq!(closed.seq, seq + 2);
            assert_eq!(payload(closed), r#"{"wait":"acct-1:w1","how":"answered"}"#);
            assert_eq!(closed.payload_codec, "json");
            assert!(run.cell.waits.is_empty());
            assert_eq!(
                run.cell.state.answers,
                BTreeMap::from([("acct-1:w1".to_owned(), vec![serde_json::json!({"ok":true})])])
            );
            // A handler that closes the wait it answers writes nothing
            // more; one that opens a new wait gets the next id, its
            // record after the answered close.
            run.ask("two", None);
            let out = run.step(reply(&w(2), r#"{"close":true}"#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::WaitClosed]
            );
            run.ask("three", None);
            let out = run.step(reply(&w(3), r#"{"again":true}"#));
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::Event,
                    Kind::Event,
                    Kind::OutputEmitted,
                    Kind::WaitClosed,
                    Kind::WaitOpened
                ]
            );
            assert_eq!(
                payload(&out.journal[4]),
                r#"{"wait":"acct-1:w3","how":"answered"}"#
            );
            assert_eq!(payload(&out.journal[5]), r#"{"wait":"acct-1:w4"}"#);
            assert_eq!(run.cell.waits, waits_of(&[(4, None)]));
        }

        #[test]
        fn repeated_reply_is_rejected() {
            let mut run = Run::default();
            run.ask("pay?", None);
            run.step(reply(&w(1), r#""yes""#));
            let state = run.cell.state.clone();
            let out = run.step(reply(&w(1), r#""yes again""#));
            assert_rejected(&out, "wait_not_open");
            assert_eq!(run.cell.state, state);
            // A reply to a wait never opened too.
            let out = run.step(reply(&w(9), r#""who?""#));
            assert_rejected(&out, "wait_not_open");
        }

        #[test]
        fn rejected_reply_leaves_the_wait_open() {
            let mut run = Run::default();
            run.ask("pay?", None);
            let out = run.step(reply(&w(1), r#"{"ok":false}"#));
            // What a rejected command journals: one InputRejected.
            let rejected_command = run_rejected_command();
            assert_eq!(kinds(&out), kinds(&rejected_command));
            assert_rejected(&out, "agent");
            assert_eq!(payload(&out.journal[0]), "reply refused by asker");
            assert_eq!(run.cell.waits, waits_of(&[(1, None)]));
            assert_eq!(run.cell.state.answers, BTreeMap::new());
            // A corrected reply is accepted.
            let out = run.step(reply(&w(1), r#"{"ok":true}"#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::WaitClosed]
            );
            assert!(run.cell.waits.is_empty());
        }

        /// The journal of a command the agent rejects.
        fn run_rejected_command() -> StepOutput {
            let mut run = Run::default();
            run.command(r#""AskThenRefuse""#)
        }

        #[test]
        fn reply_that_is_not_json_is_rejected_and_the_wait_stays_open() {
            let mut run = Run::default();
            run.ask("pay?", None);
            let out = run.step(reply(&w(1), "REPLY-SECRET not json"));
            assert_rejected(&out, "decode_failed");
            assert!(!payload(&out.journal[0]).contains("REPLY-SECRET"));
            assert_eq!(run.cell.waits, waits_of(&[(1, None)]));
            // A reply in another codec is refused as a command would be.
            let mut text = reply(&w(1), r#""fine""#);
            text.codec = "text".into();
            assert_rejected(&run.step(text), "unknown_codec");
            assert_eq!(run.cell.waits, waits_of(&[(1, None)]));
            let out = run.step(reply(&w(1), r#""fine""#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::WaitClosed]
            );
        }

        #[test]
        fn timeout_closes_the_wait_once() {
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            let seq = run.cell.next_seq;
            let out = run.step(timeout(&w(1), T + 1_000, T + 1_003));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::Event]
            );
            let input = &out.journal[0];
            assert!(input.payload.is_empty());
            assert_eq!(input.timestamp_ms, T + 1_003);
            let closed = &out.journal[1];
            assert_eq!(closed.seq, seq + 1);
            assert_eq!(payload(closed), r#"{"wait":"acct-1:w1","how":"timed_out"}"#);
            assert_eq!(closed.payload_codec, "json");
            assert_eq!(closed.call_id, None);
            assert!(run.cell.waits.is_empty());
            assert_eq!(
                run.cell.state.timeouts,
                BTreeMap::from([("acct-1:w1".to_owned(), vec![T + 1_000])])
            );
            let out = run.step(timeout(&w(1), T + 1_000, T + 1_100));
            assert_rejected(&out, "wait_not_open");
            assert_eq!(run.cell.state.timeouts["acct-1:w1"].len(), 1);
            // A wait without a timeout never times out.
            run.ask("open-ended", None);
            let out = run.step(timeout(&w(2), T, T));
            assert_rejected(&out, "wait_not_open");
        }

        #[test]
        fn timeout_with_a_wrong_due_is_rejected() {
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            let out = run.step(timeout(&w(1), T + 999, T + 1_000));
            assert_rejected(&out, "wait_not_open");
            assert_eq!(run.cell.waits, waits_of(&[(1, Some(T + 1_000))]));
            assert_eq!(run.cell.state, {
                let mut s = AskerState::default();
                s.asked.push("acct-1:w1".into());
                s
            });
        }

        #[test]
        fn rejected_timeout_still_closes_the_wait() {
            let mut run = Run::default();
            run.ask("refuse", Some(10));
            let out = run.step(timeout(&w(1), T + 10, T + 10));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::InputRejected]
            );
            assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
            assert!(run.cell.waits.is_empty());
            assert!(run.cell.state.timeouts.is_empty());
            let out = run.step(timeout(&w(1), T + 10, T + 10));
            assert_rejected(&out, "wait_not_open");
            let out = run.step(reply(&w(1), r#""late""#));
            assert_rejected(&out, "wait_not_open");
        }

        #[test]
        fn reply_and_timeout_race_closes_once() {
            // Reply first.
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            run.step(reply(&w(1), r#""yes""#));
            let out = run.step(timeout(&w(1), T + 1_000, T + 1_000));
            assert_rejected(&out, "wait_not_open");
            assert_eq!(run.cell.state.answers.len(), 1);
            assert!(run.cell.state.timeouts.is_empty());
            // Timeout first.
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            run.step(timeout(&w(1), T + 1_000, T + 1_000));
            let out = run.step(reply(&w(1), r#""yes""#));
            assert_rejected(&out, "wait_not_open");
            assert!(run.cell.state.answers.is_empty());
            assert_eq!(run.cell.state.timeouts.len(), 1);
            // Each journal closes the wait exactly once.
            let closes = run
                .journal
                .iter()
                .filter(|e| e.kind() == Kind::WaitClosed)
                .count();
            assert_eq!(closes, 1);
        }

        #[test]
        fn close_wait_closes_and_a_later_reply_is_rejected() {
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            let out = run.command(r#"{"Close":{"wait":"acct-1:w1"}}"#);
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::WaitClosed]);
            assert_eq!(
                payload(&out.journal[1]),
                r#"{"wait":"acct-1:w1","how":"closed"}"#
            );
            assert!(run.cell.waits.is_empty());
            assert_rejected(&run.step(reply(&w(1), r#""yes""#)), "wait_not_open");
            assert_rejected(
                &run.step(timeout(&w(1), T + 1_000, T + 1_000)),
                "wait_not_open",
            );
        }

        #[test]
        fn close_of_an_unknown_wait_writes_nothing() {
            let mut run = Run::default();
            run.ask("pay?", None);
            for wait in ["acct-1:w2", "acct-1:w0", "other:w1", "not a wait"] {
                let json = serde_json::json!({ "Close": { "wait": wait } });
                let out = run.command(&json.to_string());
                assert_eq!(kinds(&out), [Kind::InputReceived]);
            }
            assert_eq!(run.cell.waits, waits_of(&[(1, None)]));
        }

        #[test]
        fn the_1025th_wait_is_rejected() {
            let mut run = Run::default();
            let out = run.command(&format!(r#"{{"AskMany":{{"count":{}}}}}"#, MAX_WAITS + 1));
            assert_rejected(&out, "too_many_waits");
            assert!(run.cell.waits.is_empty());
            assert_eq!(run.cell.next_wait, 1);
            let out = run.command(&format!(r#"{{"AskMany":{{"count":{MAX_WAITS}}}}}"#));
            let opened = kinds(&out)
                .into_iter()
                .filter(|k| *k == Kind::WaitOpened)
                .count();
            assert_eq!(opened, MAX_WAITS);
            assert_eq!(run.cell.waits.len(), MAX_WAITS);
            let out = run.ask("one more", None);
            assert_rejected(&out, "too_many_waits");
            assert_eq!(run.cell.waits.len(), MAX_WAITS);
            assert_eq!(run.cell.next_wait, MAX_WAITS as u64 + 1);
            // A reply that opens a new wait frees the slot it answers.
            let out = run.step(reply(&w(1), r#"{"again":true}"#));
            assert_eq!(*kinds(&out).last().unwrap(), Kind::WaitOpened);
            assert_eq!(run.cell.waits.len(), MAX_WAITS);
            // A close frees a slot.
            run.command(r#"{"Close":{"wait":"acct-1:w2"}}"#);
            let out = run.ask("one more", None);
            assert_eq!(*kinds(&out).last().unwrap(), Kind::WaitOpened);
            // A timeout too long is rejected.
            run.command(r#"{"Close":{"wait":"acct-1:w3"}}"#);
            assert_rejected(&run.command(r#""AskForever""#), "delay_too_long");
            let over = crate::timers::MAX_DELAY.as_millis() as u64 + 1;
            assert_rejected(&run.ask("late", Some(over)), "delay_too_long");
            let out = run.ask("late", Some(over - 1));
            assert_eq!(*kinds(&out).last().unwrap(), Kind::WaitOpened);
        }

        #[test]
        fn rejected_decision_opens_nothing_and_keeps_the_counter() {
            let mut run = Run::default();
            assert_rejected(&run.command(r#""AskThenRefuse""#), "agent");
            let out = run.command(r#""AskUnencodable""#);
            assert_rejected(&out, "agent");
            assert!(!payload(&out.journal[0]).contains("REQUEST-SECRET"));
            assert!(run.cell.waits.is_empty());
            assert_eq!(run.cell.next_wait, 1);
            let out = run.ask("now", None);
            assert_eq!(payload(&out.journal[3]), r#"{"wait":"acct-1:w1"}"#);
        }

        #[test]
        fn erase_drops_waits() {
            let mut run = Run::default();
            run.ask("pay?", Some(1_000));
            run.ask("again?", None);
            run.step(erase(true));
            assert!(run.cell.erased && run.cell.waits.is_empty());
            assert_eq!(run.cell.next_wait, 1);
            let out = step::<Asker>(&id(), &run.cell, reply(&w(2), r#""yes""#));
            assert_rejected(&out, "wait_not_open");
            let out = step::<Asker>(&id(), &run.cell, timeout(&w(1), T + 1_000, T + 1_000));
            assert_rejected(&out, "wait_not_open");
        }

        #[test]
        fn human_input_debug_hides_the_reply() {
            let mut run = Run::default();
            run.ask("REQUEST-SECRET", Some(5));
            let input = HumanInput {
                wait: w(1),
                reply: serde_json::json!({ "REPLY-SECRET": 1 }),
            };
            let incoming = reply(&w(1), r#"{"REPLY-SECRET":1}"#);
            for text in [
                format!("{input:?}"),
                format!("{:?}", Input::<()>::HumanInput(input.clone())),
                format!("{:?}", run.cell),
                format!("{:?}", incoming.kind),
                format!("{incoming:?}"),
            ] {
                assert!(!text.contains("SECRET"), "{text}");
            }
            // Not as bytes either: the payload's length only.
            let text = format!("{incoming:?}");
            assert!(!text.contains("123, 34"), "{text}");
            assert!(text.contains("payload_len"), "{text}");
            let text = format!("{input:?}");
            assert!(text.contains("acct-1:w1"), "{text}");
        }

        #[test]
        fn reject_reasons_are_pinned() {
            assert_eq!(RejectReason::WaitNotOpen.as_str(), "wait_not_open");
            assert_eq!(RejectReason::TooManyWaits.as_str(), "too_many_waits");
        }
    }

    /// Messages between agents: `Ctx::send`, deliveries, `refuse`, and the
    /// records `step_with` writes for them.
    mod messages {
        use super::*;
        use crate::envelope::Peer;
        use crate::messages::OutgoingKind;
        use crate::messages::{
            MAX_MESSAGES_PER_DECISION, MAX_TARGET_ID_BYTES, MAX_TYPE_NAME_BYTES,
        };
        use crate::test_support::{Courier, CourierNote};
        use crate::{AgentRef, ReplyTo, WaitId};

        /// Timestamp of every command.
        const T: i64 = 1_700_000_000_000;

        /// A cell with its whole journal, so a replay can be compared.
        #[derive(Default)]
        struct Run {
            cell: AgentCell<Courier>,
            journal: Vec<Envelope>,
        }

        impl Run {
            /// Steps `incoming`, folds its records and keeps them.
            fn step(&mut self, incoming: Incoming) -> StepOutput {
                let out = step::<Courier>(&id(), &self.cell, incoming);
                self.fold(&out);
                out
            }

            /// Folds the records of `out`; a replay of the whole journal
            /// must equal the cell.
            fn fold(&mut self, out: &StepOutput) {
                for env in &out.journal {
                    apply_journal(&mut self.cell, env).unwrap();
                    self.journal.push(env.clone());
                }
                let mut replayed = AgentCell::<Courier>::default();
                for env in &self.journal {
                    apply_journal(&mut replayed, env).unwrap();
                }
                assert_eq!(replayed, self.cell);
            }

            fn command(&mut self, json: &str) -> StepOutput {
                self.step(cmd(json))
            }
        }

        fn agent(agent_type: &str, id: &str) -> AgentRef {
            AgentRef {
                agent_type: agent_type.into(),
                id: id.into(),
            }
        }

        fn send(to_type: &str, to_id: &str, text: &str) -> String {
            serde_json::json!({
                "Send": { "to_type": to_type, "to_id": to_id, "text": text }
            })
            .to_string()
        }

        /// A message `json` from the agent `d-1` of type `desk`.
        fn message(json: &str, ask: Option<&str>) -> Incoming {
            Incoming {
                kind: IncomingKind::Message {
                    from: agent("desk", "d-1"),
                    ask: ask.map(|ask| WaitId(ask.into())),
                },
                ..cmd(json)
            }
        }

        /// The `peer` of a record that stands for a [`message`].
        fn desk(ask: Option<&str>) -> Option<Peer> {
            Some(Peer {
                agent_type: "desk".into(),
                agent_id: "d-1".into(),
                ask: ask.map(str::to_owned),
                outcome: None,
            })
        }

        fn payload(env: &Envelope) -> &str {
            std::str::from_utf8(&env.payload).unwrap()
        }

        /// Asserts `out` is one `InputRejected` record with `reason`.
        fn assert_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
            assert!(out.outputs.is_empty() && out.effects.is_empty() && out.messages.is_empty());
        }

        #[test]
        fn send_journals_the_message_and_returns_it() {
            let mut run = Run::default();
            let out = run.command(&send("ledger", "l-1", "hi"));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::MessageSent]
            );
            let sent = &out.journal[2];
            assert_eq!(
                payload(sent),
                r#"{"to":{"type":"ledger","id":"l-1"},"what":"message","body":{"Note":{"text":"hi"}}}"#
            );
            assert_eq!(sent.payload_codec, "json");
            assert_eq!((&sent.call_id, &sent.reason), (&None, &None));
            assert!(out.journal.iter().all(|env| env.peer.is_none()));
            assert_eq!(
                out.messages,
                [Outgoing {
                    to: agent("ledger", "l-1"),
                    what: OutgoingKind::Message,
                    body: br#"{"Note":{"text":"hi"}}"#.to_vec(),
                    seq: 3,
                }]
            );
            assert_eq!(sent.seq, 3);
            assert_eq!(run.cell.next_seq, 4);
            assert_eq!(run.cell.state.sent, [agent("ledger", "l-1")]);
        }

        #[test]
        fn messages_keep_call_order() {
            use Kind::*;
            let mut run = Run::default();
            let out = run.command(r#""Interleave""#);
            assert_eq!(
                kinds(&out),
                [
                    InputReceived,
                    OutputEmitted,
                    OutputEmitted,
                    MessageSent,
                    TimerScheduled,
                    MessageSent,
                    WaitOpened,
                    TimerCancelled,
                    MessageSent,
                    TimerScheduled,
                ]
            );
            let sent: Vec<_> = out
                .messages
                .iter()
                .map(|m| (m.to.id.as_str(), m.body.as_slice(), m.seq))
                .collect();
            assert_eq!(
                sent,
                [
                    ("b", &b"1"[..], 4),
                    ("a", &b"2"[..], 6),
                    ("b", &b"3"[..], 9)
                ]
            );
            for m in &out.messages {
                let env = out.journal.iter().find(|env| env.seq == m.seq).unwrap();
                assert_eq!(env.kind(), MessageSent);
                let record: serde_json::Value = serde_json::from_slice(&env.payload).unwrap();
                assert_eq!(record["to"]["id"], m.to.id.as_str());
                assert_eq!(record["body"].to_string().as_bytes(), m.body);
            }
        }

        #[test]
        fn send_to_self_is_allowed() {
            let mut run = Run::default();
            let out = run.command(&send("courier", "acct-1", "me"));
            assert_eq!(out.messages.len(), 1);
            assert_eq!(out.messages[0].to, agent("courier", "acct-1"));
        }

        #[test]
        fn rejected_decision_sends_nothing() {
            let mut run = Run::default();
            assert_rejected(&run.command(r#""SendThenReject""#), "agent");
        }

        #[test]
        fn body_that_does_not_encode_rejects_the_input() {
            let mut run = Run::default();
            let out = run.command(r#""SendUnencodable""#);
            assert_rejected(&out, "agent");
            assert_eq!(payload(&out.journal[0]), "message encoding failed");
        }

        #[test]
        fn invalid_targets_are_rejected() {
            let mut run = Run::default();
            let long_id = "i".repeat(MAX_TARGET_ID_BYTES + 1);
            let long_type = "t".repeat(MAX_TYPE_NAME_BYTES + 1);
            for (to_type, to_id) in [
                ("ledger", ""),
                ("ledger", long_id.as_str()),
                ("ledger", "a\nb"),
                ("", "l-1"),
                (long_type.as_str(), "l-1"),
                ("a/b", "l-1"),
                ("a b", "l-1"),
                ("ż", "l-1"),
            ] {
                let out = run.command(&send(to_type, to_id, "hi"));
                assert_rejected(&out, "target_invalid");
            }
            assert!(run.cell.state.sent.is_empty());
            // The longest type name and id allowed.
            let every = "ABCXYZabcxyz0189._-";
            let name = every.repeat(11)[..MAX_TYPE_NAME_BYTES].to_owned();
            let out = run.command(&send(&name, &long_id[1..], "hi"));
            assert_eq!(out.messages[0].to, agent(&name, &long_id[1..]));
        }

        #[test]
        fn the_65th_message_is_rejected() {
            let mut run = Run::default();
            let out = run.command(r#"{"SendMany":{"n":65}}"#);
            assert_rejected(&out, "too_many_messages");
            let out = run.command(r#"{"SendMany":{"n":64}}"#);
            assert_eq!(out.messages.len(), MAX_MESSAGES_PER_DECISION);
            assert_eq!(out.journal.len(), 1 + MAX_MESSAGES_PER_DECISION);
        }

        #[test]
        fn message_is_delivered_with_its_sender() {
            let mut run = Run::default();
            let body = r#"{"Note":{"text":"hi"}}"#;
            for ask in [None, Some("d-1:w2")] {
                let out = run.step(message(body, ask));
                assert_eq!(kinds(&out), [Kind::InputReceived, Kind::Event]);
                let input = &out.journal[0];
                assert_eq!(input.peer, desk(ask));
                assert_eq!(payload(input), body);
                assert_eq!((&input.call_id, &input.command_id), (&None, &None));
                assert_eq!(out.journal[1].peer, None);
            }
            let note = |reply_to| CourierNote {
                from: Some(agent("desk", "d-1")),
                text: "hi".into(),
                reply_to,
            };
            let to = ReplyTo {
                asker: agent("desk", "d-1"),
                ask: WaitId("d-1:w2".into()),
            };
            assert_eq!(run.cell.state.notes, [note(None), note(Some(to))]);
        }

        #[test]
        fn command_carries_no_peer() {
            let mut run = Run::default();
            let out = run.command(r#"{"Note":{"text":"hi"}}"#);
            assert_eq!(out.journal[0].peer, None);
            assert_eq!(run.cell.state.notes[0].from, None);
        }

        #[test]
        fn message_the_agent_rejects_carries_its_peer() {
            let mut run = Run::default();
            let out = run.step(message(r#""SendThenReject""#, None));
            assert_rejected(&out, "agent");
            assert_eq!(out.journal[0].peer, desk(None));
        }

        #[test]
        fn message_that_does_not_decode_is_rejected() {
            let mut run = Run::default();
            let out = run.step(message(r#"{"Note":{"text":["SECRET"]}}"#, None));
            assert_rejected(&out, "decode_failed");
            assert_eq!(out.journal[0].peer, desk(None));
            let out = run.step(message(r#""SECRET""#, None));
            assert_rejected(&out, "decode_failed");
            assert_eq!(out.journal[0].peer, desk(None));
            let detail = payload(&out.journal[0]);
            assert!(!detail.contains("SECRET"), "{detail}");
            let out = run.step(Incoming {
                codec: "cbor".into(),
                ..message(r#"{"Note":{"text":"hi"}}"#, None)
            });
            assert_rejected(&out, "unknown_codec");
            assert_eq!(out.journal[0].peer, desk(None));
        }

        #[test]
        fn refuse_journals_a_lone_rejection() {
            let mut run = Run::default();
            let incoming = cmd(&send("nobody", "n-1", "SECRET"));
            for (reason, text) in [
                (RejectReason::UnknownTarget, "unknown_target"),
                (RejectReason::MessageTooLarge, "message_too_large"),
            ] {
                let out = refuse::<Courier>(&id(), &run.cell, &incoming, reason, false);
                assert_rejected(&out, text);
                assert!(!payload(&out.journal[0]).contains("SECRET"));
                run.fold(&out);
            }
            assert!(run.cell.state.sent.is_empty());
            // A refused message names its sender.
            let incoming = message(&send("nobody", "n-1", "hi"), None);
            let reason = RejectReason::UnknownTarget;
            let out = refuse::<Courier>(&id(), &run.cell, &incoming, reason, false);
            assert_rejected(&out, "unknown_target");
            assert_eq!(out.journal[0].peer, desk(None));
        }

        #[test]
        fn refuse_on_a_firing_still_consumes_the_timer() {
            let mut run = Run::default();
            run.command(r#""Interleave""#);
            let due = Timestamp::from_millis(T + 1_000);
            assert_eq!(run.cell.timers.get("fire"), Some(&due));
            let firing = Incoming {
                kind: IncomingKind::TimerFired {
                    id: "fire".into(),
                    due,
                },
                payload: Vec::new(),
                codec: TEXT_CODEC.into(),
                timestamp: due,
                ..cmd("")
            };
            let accepted = step::<Courier>(&id(), &run.cell, firing.clone());
            assert_eq!(accepted.messages.len(), 1);
            let reason = RejectReason::UnknownTarget;
            let out = refuse::<Courier>(&id(), &run.cell, &firing, reason, false);
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::TimerFired, Kind::InputRejected]
            );
            assert_eq!(out.journal[2].reason.as_deref(), Some("unknown_target"));
            assert!(out.outputs.is_empty() && out.effects.is_empty() && out.messages.is_empty());
            run.fold(&out);
            assert!(run.cell.timers.is_empty());
        }

        /// `refuse` journals what the step does when `handle` rejects, but
        /// for the reason and the detail.
        #[test]
        fn refuse_matches_a_rejection_by_the_agent() {
            let run = Run::default();
            for incoming in [
                cmd(r#""SendThenReject""#),
                message(r#""SendThenReject""#, Some("d-1:w2")),
            ] {
                let mut expected = step::<Courier>(&id(), &run.cell, incoming.clone());
                let reason = RejectReason::MessageTooLarge;
                let out = refuse::<Courier>(&id(), &run.cell, &incoming, reason, true);
                let rejected = &mut expected.journal[0];
                rejected.reason = Some("message_too_large".into());
                rejected.payload = out.journal[0].payload.clone();
                assert_eq!(out, expected);
            }
        }

        #[test]
        fn outgoing_debug_hides_the_body() {
            let mut run = Run::default();
            let out = run.command(&send("ledger", "l-1", "SECRET"));
            let text = format!("{:?}", out.messages[0]);
            assert!(!text.contains("SECRET"), "{text}");
            // Nor as a list of bytes: "S" is 83.
            assert!(!text.contains("83, 69"), "{text}");
            assert!(text.contains("body_len: 26"), "{text}");
            assert!(text.contains("ledger") && text.contains("l-1"), "{text}");
            let received = crate::AgentMessage {
                from: agent("desk", "d-1"),
                body: "SECRET",
                reply_to: None,
            };
            let text = format!("{received:?}");
            assert!(!text.contains("SECRET") && text.contains("d-1"), "{text}");
        }

        #[test]
        fn reject_reasons_are_pinned() {
            for (reason, text) in [
                (RejectReason::UnknownTarget, "unknown_target"),
                (RejectReason::TargetInvalid, "target_invalid"),
                (RejectReason::MessageTooLarge, "message_too_large"),
                (RejectReason::TooManyMessages, "too_many_messages"),
            ] {
                assert_eq!(reason.as_str(), text);
            }
        }
    }

    /// Asks and replies: `Ctx::ask` and `reply`, the reply, rejection and
    /// timeout of an ask, and the rejected reply an ask gets by itself.
    mod asks {
        use super::*;
        use crate::envelope::Peer;
        use crate::messages::OutgoingKind;
        use crate::test_support::{Asker, Oracle, Questioner};
        use crate::waits::{MAX_WAITS, opened_payload};
        use crate::{AgentReply, ReplyOutcome, ReplyTo};

        /// Timestamp of every command.
        const T: i64 = 1_700_000_000_000;
        /// An ask made by the agent `d-1` of type `desk`.
        const DESK_ASK: &str = "d-1:w2";

        /// A cell with its whole journal, so a replay can be compared.
        struct Run<A: Agent> {
            cell: AgentCell<A>,
            journal: Vec<Envelope>,
        }

        impl<A: Agent> Run<A>
        where
            A::State: PartialEq + fmt::Debug,
        {
            fn new() -> Self {
                Run {
                    cell: AgentCell::default(),
                    journal: Vec::new(),
                }
            }

            /// Steps `incoming` and folds its records.
            fn step(&mut self, incoming: Incoming) -> StepOutput {
                let out = step::<A>(&id(), &self.cell, incoming);
                self.fold(&out);
                out
            }

            /// Folds the records of `out` and keeps them. A replay of the
            /// whole journal must equal the cell, and the asks are waits.
            fn fold(&mut self, out: &StepOutput) {
                for env in &out.journal {
                    apply_journal(&mut self.cell, env).unwrap();
                    self.journal.push(env.clone());
                }
                let mut replayed = AgentCell::<A>::default();
                for env in &self.journal {
                    apply_journal(&mut replayed, env).unwrap();
                }
                assert_eq!(replayed, self.cell);
                let waits = &self.cell.waits;
                assert!(self.cell.asks.keys().all(|ask| waits.contains_key(ask)));
            }

            fn command(&mut self, json: &str) -> StepOutput {
                self.step(cmd(json))
            }
        }

        /// A questioner that asked the oracle `o-1` with a timeout of 1 s.
        fn asked() -> Run<Questioner> {
            let mut run = Run::new();
            run.command(&ask_json("oracle", "o-1", 1_000));
            assert_eq!(run.cell.asks, asks_of(&[1]));
            run
        }

        fn ask_json(to_type: &str, to_id: &str, timeout_ms: u64) -> String {
            serde_json::json!({ "Ask": {
                "to_type": to_type, "to_id": to_id, "text": "hi", "timeout_ms": timeout_ms
            }})
            .to_string()
        }

        fn agent(agent_type: &str, id: &str) -> AgentRef {
            AgentRef {
                agent_type: agent_type.into(),
                id: id.into(),
            }
        }

        /// The wait id `"acct-1:w<n>"`.
        fn w(n: u64) -> WaitId {
            WaitId::derive(&id(), n)
        }

        /// The asks `ns`, all made to the oracle `o-1`.
        fn asks_of(ns: &[u64]) -> BTreeMap<WaitId, AgentRef> {
            ns.iter().map(|n| (w(*n), agent("oracle", "o-1"))).collect()
        }

        /// The oracle's reply `json` to the ask `ask`.
        fn reply(ask: &WaitId, json: &str) -> Incoming {
            Incoming {
                kind: IncomingKind::Reply {
                    from: agent("oracle", "o-1"),
                    ask: ask.clone(),
                    rejected: false,
                },
                ..cmd(json)
            }
        }

        /// The oracle's rejection of the ask `ask`.
        fn rejection(ask: &WaitId) -> Incoming {
            Incoming {
                kind: IncomingKind::Reply {
                    from: agent("oracle", "o-1"),
                    ask: ask.clone(),
                    rejected: true,
                },
                ..cmd("")
            }
        }

        /// A human's reply `json` to the wait `wait`.
        fn human(wait: &WaitId, json: &str) -> Incoming {
            Incoming {
                kind: IncomingKind::HumanInput { wait: wait.clone() },
                ..cmd(json)
            }
        }

        /// The timeout of the ask `ask`, due 1 s after [`T`].
        fn timeout(ask: &WaitId) -> Incoming {
            let due = Timestamp::from_millis(T + 1_000);
            Incoming {
                kind: IncomingKind::WaitTimedOut {
                    wait: ask.clone(),
                    due,
                },
                codec: TEXT_CODEC.into(),
                timestamp: due,
                ..cmd("")
            }
        }

        /// A message `json` from the desk `d-1`, asking [`DESK_ASK`] if `ask`.
        fn message(json: &str, ask: bool) -> Incoming {
            Incoming {
                kind: IncomingKind::Message {
                    from: agent("desk", "d-1"),
                    ask: ask.then(|| WaitId(DESK_ASK.into())),
                },
                ..cmd(json)
            }
        }

        fn payload(env: &Envelope) -> &str {
            std::str::from_utf8(&env.payload).unwrap()
        }

        /// Asserts `out` is one `InputRejected` record with `reason`.
        fn assert_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
            assert!(out.outputs.is_empty() && out.effects.is_empty() && out.messages.is_empty());
        }

        /// Asserts `out` rejects the desk's ask with `reason` and tells it.
        fn assert_ask_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected, Kind::MessageSent]);
            let [rejected, sent] = &out.journal[..] else {
                unreachable!()
            };
            assert_eq!(rejected.reason.as_deref(), Some(reason));
            assert_eq!(
                rejected.peer.as_ref().unwrap().ask.as_deref(),
                Some(DESK_ASK)
            );
            assert_eq!(
                payload(sent),
                r#"{"to":{"type":"desk","id":"d-1"},"what":"rejected","ask":"d-1:w2"}"#
            );
            assert_eq!(sent.payload_codec, "json");
            assert_eq!((&sent.reason, &sent.peer), (&None, &None));
            assert_eq!(
                out.messages,
                [Outgoing {
                    to: agent("desk", "d-1"),
                    what: OutgoingKind::Rejected(WaitId(DESK_ASK.into())),
                    body: Vec::new(),
                    seq: sent.seq,
                }]
            );
            assert!(out.outputs.is_empty() && out.effects.is_empty());
        }

        #[test]
        fn ask_journals_the_message_and_opens_the_wait() {
            let mut run = Run::<Questioner>::new();
            let out = run.command(&ask_json("oracle", "o-1", 1_500));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::MessageSent, Kind::WaitOpened]
            );
            assert_eq!(
                payload(&out.journal[1]),
                concat!(
                    r#"{"to":{"type":"oracle","id":"o-1"},"what":"ask","#,
                    r#""body":{"Answer":{"text":"hi"}},"ask":"acct-1:w1"}"#
                )
            );
            assert_eq!(
                payload(&out.journal[2]),
                format!(
                    r#"{{"wait":"acct-1:w1","due":{},"ask":{{"type":"oracle","id":"o-1"}}}}"#,
                    T + 1_500
                )
            );
            assert_eq!(
                out.messages,
                [Outgoing {
                    to: agent("oracle", "o-1"),
                    what: OutgoingKind::Ask(w(1)),
                    body: br#"{"Answer":{"text":"hi"}}"#.to_vec(),
                    seq: 2,
                }]
            );
            assert!(out.outputs.is_empty() && out.effects.is_empty());
            let due = Timestamp::from_millis(T + 1_500);
            assert_eq!(run.cell.waits, BTreeMap::from([(w(1), Some(due))]));
            assert_eq!(run.cell.asks, asks_of(&[1]));
            assert_eq!(run.cell.next_wait, 2);
        }

        #[test]
        fn refused_asks_open_nothing() {
            let mut run = Run::<Questioner>::new();
            let out = run.command(r#""AskUnencodable""#);
            assert_rejected(&out, "agent");
            assert_eq!(payload(&out.journal[0]), "message encoding failed");
            let out = run.command(&ask_json("a/b", "o-1", 10));
            assert_rejected(&out, "target_invalid");
            let out = run.command(r#"{"OpenMany":{"humans":0,"asks":65}}"#);
            assert_rejected(&out, "too_many_messages");
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            assert_eq!(run.cell.next_wait, 1);
        }

        #[test]
        fn asks_and_human_waits_share_the_counter_and_the_limit() {
            let mut run = Run::<Questioner>::new();
            let out = run.command(r#"{"OpenMany":{"humans":1,"asks":2}}"#);
            assert_eq!(out.messages[0].what, OutgoingKind::Ask(w(2)));
            assert_eq!(out.messages[1].what, OutgoingKind::Ask(w(3)));
            assert_eq!(run.cell.waits.len(), 3);
            assert_eq!(run.cell.asks, asks_of(&[2, 3]));
            assert_eq!(MAX_WAITS, 1024);
            // One over the limit, whichever kind it is.
            for (humans, asks) in [(1_020, 2), (1_021, 1), (1_022, 0)] {
                let json = serde_json::json!({ "OpenMany": { "humans": humans, "asks": asks }});
                assert_rejected(&run.command(&json.to_string()), "too_many_waits");
            }
            run.command(r#"{"OpenMany":{"humans":1020,"asks":1}}"#);
            assert_eq!(run.cell.waits.len(), MAX_WAITS);
            assert_eq!(run.cell.next_wait, 1_025);
            let one_more = ask_json("oracle", "o-1", 10);
            assert_rejected(&run.command(&one_more), "too_many_waits");
            // A reply frees the slot it answers for a new ask.
            let out = run.step(reply(&w(2), r#"{"again":true}"#));
            assert_eq!(out.messages[0].what, OutgoingKind::Ask(w(1_025)));
            assert_eq!(run.cell.waits.len(), MAX_WAITS);
        }

        #[test]
        fn ask_with_too_long_a_timeout_is_rejected() {
            let mut run = Run::<Questioner>::new();
            let max = crate::timers::MAX_DELAY.as_millis() as u64;
            let out = run.command(&ask_json("oracle", "o-1", max + 1));
            assert_rejected(&out, "delay_too_long");
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            let out = run.command(&ask_json("oracle", "o-1", max));
            assert_eq!(out.messages.len(), 1);
        }

        #[test]
        fn asked_message_carries_a_reply_to_and_reply_goes_to_the_asker() {
            let mut run = Run::<Oracle>::new();
            let out = run.step(message(r#"{"Answer":{"text":"hi"}}"#, true));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::MessageSent]);
            assert_eq!(
                payload(&out.journal[1]),
                concat!(
                    r#"{"to":{"type":"desk","id":"d-1"},"what":"reply","#,
                    r#""body":{"answer":"hi"},"ask":"d-1:w2"}"#
                )
            );
            assert_eq!(
                out.messages,
                [Outgoing {
                    to: agent("desk", "d-1"),
                    what: OutgoingKind::Reply(WaitId(DESK_ASK.into())),
                    body: br#"{"answer":"hi"}"#.to_vec(),
                    seq: 2,
                }]
            );
            // Two replies are two messages: the asker refuses the second.
            let out = run.step(message(r#""AnswerTwice""#, true));
            let bodies: Vec<_> = out.messages.iter().map(|m| m.body.as_slice()).collect();
            assert_eq!(bodies, [b"1", b"2"]);
            // A plain message has nobody to reply to.
            let out = run.step(message(r#"{"Answer":{"text":"hi"}}"#, false));
            assert_eq!(kinds(&out), [Kind::InputReceived]);
        }

        #[test]
        fn reply_from_a_stored_reply_to_in_a_later_step() {
            let mut run = Run::<Oracle>::new();
            let out = run.step(message(r#""Later""#, true));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::Event]);
            assert!(out.messages.is_empty());
            let out = run.command(r#""Flush""#);
            assert_eq!(out.messages.len(), 1);
            assert_eq!(out.messages[0].to, agent("desk", "d-1"));
            assert_eq!(
                out.messages[0].what,
                OutgoingKind::Reply(WaitId(DESK_ASK.into()))
            );
            assert_eq!(out.messages[0].body, br#""late""#);
        }

        #[test]
        fn rejecting_an_ask_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            assert_ask_rejected(&run.step(message(r#""Refuse""#, true)), "agent");
        }

        #[test]
        fn panicking_on_an_ask_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            assert_ask_rejected(&run.step(message(r#""Boom""#, true)), "agent");
        }

        #[test]
        fn undecodable_ask_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            let out = run.step(message(r#""SECRET""#, true));
            assert_ask_rejected(&out, "decode_failed");
            for env in &out.journal {
                assert!(!payload(env).contains("SECRET"));
            }
        }

        #[test]
        fn ask_with_an_unknown_codec_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            let out = run.step(Incoming {
                codec: "cbor".into(),
                ..message(r#""Later""#, true)
            });
            assert_ask_rejected(&out, "unknown_codec");
        }

        #[test]
        fn ask_refused_by_its_command_id_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            let ask = |command_id: &str| Incoming {
                command_id: Some(command_id.into()),
                ..message(r#""Later""#, true)
            };
            run.step(ask("x"));
            assert_ask_rejected(&run.step(ask("x")), "duplicate_command");
            assert_ask_rejected(&run.step(ask("")), "command_id_invalid");
        }

        #[test]
        fn refuse_with_reply_sends_the_rejected_reply() {
            let mut run = Run::<Oracle>::new();
            let incoming = message(r#"{"Answer":{"text":"hi"}}"#, true);
            for (reason, text) in [
                (RejectReason::UnknownTarget, "unknown_target"),
                (RejectReason::MessageTooLarge, "message_too_large"),
            ] {
                let out = refuse::<Oracle>(&id(), &run.cell, &incoming, reason, true);
                assert_ask_rejected(&out, text);
                run.fold(&out);
            }
            // Only an ask gets one.
            let reason = RejectReason::UnknownTarget;
            for plain in [message(r#""Flush""#, false), cmd(r#""Flush""#)] {
                let out = refuse::<Oracle>(&id(), &run.cell, &plain, reason, true);
                assert_rejected(&out, "unknown_target");
            }
        }

        /// An ask that does not decode sends its rejected reply, which may
        /// turn out undeliverable: the one refused input that never reached
        /// the agent.
        #[test]
        fn refuse_of_an_ask_that_does_not_decode_journals_the_rejection() {
            let run = Run::<Oracle>::new();
            let incoming = message(r#""SECRET""#, true);
            let out = step::<Oracle>(&id(), &run.cell, incoming.clone());
            assert_ask_rejected(&out, "decode_failed");
            let reason = RejectReason::UnknownTarget;
            let out = refuse::<Oracle>(&id(), &run.cell, &incoming, reason, true);
            assert_ask_rejected(&out, "unknown_target");
            let out = refuse::<Oracle>(&id(), &run.cell, &incoming, reason, false);
            assert_rejected(&out, "unknown_target");
        }

        #[test]
        fn refuse_for_an_invalid_target_blames_the_senders_own_name() {
            let run = Run::<Oracle>::new();
            let incoming = message(r#"{"Answer":{"text":"hi"}}"#, true);
            let reason = RejectReason::TargetInvalid;
            let out = refuse::<Oracle>(&id(), &run.cell, &incoming, reason, false);
            assert_rejected(&out, "target_invalid");
            assert_eq!(
                payload(&out.journal[0]),
                "the sending agent's own type name or id is invalid"
            );
        }

        #[test]
        fn refuse_without_reply_sends_nothing() {
            let run = Run::<Oracle>::new();
            let incoming = message(r#"{"Answer":{"text":"hi"}}"#, true);
            let reason = RejectReason::UnknownTarget;
            let out = refuse::<Oracle>(&id(), &run.cell, &incoming, reason, false);
            assert_rejected(&out, "unknown_target");
        }

        #[test]
        fn rejecting_a_plain_message_sends_nothing() {
            let mut run = Run::<Oracle>::new();
            assert_rejected(&run.step(message(r#""Refuse""#, false)), "agent");
            assert_rejected(&run.step(message(r#""Boom""#, false)), "agent");
            assert_rejected(&run.step(message(r#""SECRET""#, false)), "decode_failed");
        }

        /// The sender comes from headers: one that cannot be sent to gets
        /// no rejected reply.
        #[test]
        fn rejecting_an_ask_of_an_invalid_sender_sends_nothing() {
            let mut run = Run::<Oracle>::new();
            for from in [agent("a/b", "d-1"), agent("desk", ""), agent("desk", "a\n")] {
                let out = run.step(Incoming {
                    kind: IncomingKind::Message {
                        from,
                        ask: Some(WaitId(DESK_ASK.into())),
                    },
                    ..cmd(r#""Refuse""#)
                });
                assert_rejected(&out, "agent");
            }
        }

        #[test]
        fn reply_is_delivered_and_closes_the_ask() {
            let mut run = asked();
            let out = run.step(reply(&w(1), r#"{"answer":"hi"}"#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::Event]
            );
            let input = &out.journal[0];
            assert_eq!(payload(input), r#"{"answer":"hi"}"#);
            assert_eq!(input.payload_codec, "json");
            assert_eq!(
                input.peer,
                Some(Peer {
                    agent_type: "oracle".into(),
                    agent_id: "o-1".into(),
                    ask: Some("acct-1:w1".into()),
                    outcome: Some("answered".into()),
                })
            );
            let closed = &out.journal[1];
            assert_eq!(payload(closed), r#"{"wait":"acct-1:w1","how":"answered"}"#);
            assert_eq!((&closed.peer, &closed.call_id), (&None, &None));
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            assert_eq!(
                run.cell.state.answers["acct-1:w1"],
                [serde_json::json!({ "answer": "hi" })]
            );
            // Closing the ask being answered writes nothing more.
            let mut run = asked();
            let out = run.step(reply(&w(1), r#"{"again":true}"#));
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::WaitClosed,
                    Kind::Event,
                    Kind::MessageSent,
                    Kind::WaitOpened
                ]
            );
            assert_eq!(run.cell.asks, asks_of(&[2]));
        }

        #[test]
        fn rejected_outcome_is_delivered_as_rejected() {
            let mut run = asked();
            // A rejected reply has no body: one that came is not kept, and
            // its codec does not matter.
            let out = run.step(Incoming {
                payload: b"stray".to_vec(),
                codec: TEXT_CODEC.into(),
                ..rejection(&w(1))
            });
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::Event]
            );
            assert!(out.journal[0].payload.is_empty());
            let peer = out.journal[0].peer.as_ref().unwrap();
            assert_eq!(peer.outcome.as_deref(), Some("rejected"));
            assert_eq!(peer.ask.as_deref(), Some("acct-1:w1"));
            assert_eq!(
                payload(&out.journal[1]),
                r#"{"wait":"acct-1:w1","how":"answered"}"#
            );
            assert_eq!(
                run.cell.state.rejections["acct-1:w1"],
                [agent("oracle", "o-1")]
            );
            assert!(run.cell.asks.is_empty() && run.cell.state.answers.is_empty());
        }

        #[test]
        fn ask_is_closed_even_if_the_asker_rejects_the_reply() {
            let mut run = asked();
            let out = run.step(reply(&w(1), r#"{"ok":false}"#));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::InputRejected]
            );
            assert_eq!(payload(&out.journal[0]), r#"{"ok":false}"#);
            assert_eq!(out.journal[2].reason.as_deref(), Some("agent"));
            assert!(out.messages.is_empty());
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            assert!(run.cell.state.answers.is_empty());
            let out = run.step(reply(&w(1), r#"{"ok":true}"#));
            assert_rejected(&out, "wait_not_open");
        }

        /// A reply whose decision sends an undeliverable message is
        /// refused, and still closes its ask.
        #[test]
        fn refuse_on_a_reply_still_closes_the_ask() {
            let mut run = asked();
            let incoming = reply(&w(1), r#"{"again":true}"#);
            let reason = RejectReason::UnknownTarget;
            let out = refuse::<Questioner>(&id(), &run.cell, &incoming, reason, true);
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::InputRejected]
            );
            assert_eq!(payload(&out.journal[0]), r#"{"again":true}"#);
            assert!(out.messages.is_empty());
            run.fold(&out);
            assert!(run.cell.waits.is_empty());
        }

        #[test]
        fn late_reply_is_rejected() {
            let mut run = asked();
            run.step(timeout(&w(1)));
            for late in [reply(&w(1), "1"), rejection(&w(1))] {
                assert_rejected(&run.step(late), "wait_not_open");
            }
            assert!(run.cell.state.answers.is_empty() && run.cell.state.rejections.is_empty());
        }

        #[test]
        fn second_reply_is_rejected() {
            let mut run = asked();
            run.step(reply(&w(1), "1"));
            for second in [reply(&w(1), "2"), rejection(&w(1))] {
                let out = run.step(second);
                assert_rejected(&out, "wait_not_open");
                assert!(out.journal[0].peer.is_some());
            }
            assert_eq!(run.cell.state.answers["acct-1:w1"], [serde_json::json!(1)]);
        }

        #[test]
        fn reply_to_a_closed_ask_is_rejected() {
            let mut run = asked();
            run.command(r#"{"Close":{"wait":"acct-1:w1"}}"#);
            assert_rejected(&run.step(reply(&w(1), "1")), "wait_not_open");
        }

        #[test]
        fn reply_to_an_unknown_ask_is_rejected() {
            let mut run = asked();
            for ask in [w(2), WaitId("other:w1".into()), WaitId(String::new())] {
                assert_rejected(&run.step(reply(&ask, "1")), "wait_not_open");
            }
            assert_eq!(run.cell.asks, asks_of(&[1]));
        }

        #[test]
        fn reply_that_is_not_json_is_rejected_and_the_ask_stays_open() {
            let mut run = asked();
            let out = run.step(reply(&w(1), "REPLY-SECRET not json"));
            assert_rejected(&out, "decode_failed");
            assert!(!payload(&out.journal[0]).contains("SECRET"));
            let out = run.step(Incoming {
                codec: "cbor".into(),
                ..reply(&w(1), "1")
            });
            assert_rejected(&out, "unknown_codec");
            assert_eq!(run.cell.asks, asks_of(&[1]));
            run.step(reply(&w(1), "1"));
            assert!(run.cell.asks.is_empty());
        }

        #[test]
        fn ask_timeout_is_delivered_as_ask_timed_out() {
            let mut run = asked();
            let out = run.step(timeout(&w(1)));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::WaitClosed, Kind::Event]
            );
            assert!(out.journal[0].payload.is_empty() && out.journal[0].peer.is_none());
            assert_eq!(
                payload(&out.journal[1]),
                r#"{"wait":"acct-1:w1","how":"timed_out"}"#
            );
            assert_eq!(run.cell.state.timeouts["acct-1:w1"], [T + 1_000]);
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
        }

        #[test]
        fn reply_and_timeout_race_closes_once() {
            for reply_first in [true, false] {
                let mut run = asked();
                let (first, second) = (reply(&w(1), "1"), timeout(&w(1)));
                let (first, second) = match reply_first {
                    true => (first, second),
                    false => (second, first),
                };
                run.step(first);
                assert_rejected(&run.step(second), "wait_not_open");
                assert_eq!(run.cell.state.answers.len(), usize::from(reply_first));
                assert_eq!(run.cell.state.timeouts.len(), usize::from(!reply_first));
                let closes = run
                    .journal
                    .iter()
                    .filter(|env| env.kind() == Kind::WaitClosed);
                assert_eq!(closes.count(), 1);
            }
        }

        #[test]
        fn human_reply_to_an_ask_and_agent_reply_to_a_human_wait_are_rejected() {
            let mut run = Run::<Questioner>::new();
            run.command(r#"{"OpenMany":{"humans":1,"asks":1}}"#);
            assert_rejected(&run.step(human(&w(2), "1")), "wait_not_open");
            assert_rejected(&run.step(reply(&w(1), "1")), "wait_not_open");
            assert_rejected(&run.step(rejection(&w(1))), "wait_not_open");
            assert_eq!(run.cell.waits.len(), 2);
            assert_eq!(run.cell.asks, asks_of(&[2]));
        }

        #[test]
        fn close_wait_closes_an_ask() {
            let mut run = asked();
            let out = run.command(r#"{"Close":{"wait":"acct-1:w1"}}"#);
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::WaitClosed]);
            assert_eq!(
                payload(&out.journal[1]),
                r#"{"wait":"acct-1:w1","how":"closed"}"#
            );
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            assert_rejected(&run.step(timeout(&w(1))), "wait_not_open");
            // Closed in the decision that asks: the message still goes out.
            let out = run.command(r#""AskAndClose""#);
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::MessageSent,
                    Kind::WaitOpened,
                    Kind::WaitClosed
                ]
            );
            assert_eq!(out.messages.len(), 1);
            assert!(run.cell.waits.is_empty() && run.cell.asks.is_empty());
            assert_eq!(run.cell.next_wait, 3);
        }

        #[test]
        fn erase_drops_asks() {
            let mut run = asked();
            run.step(erase(true));
            assert!(run.cell.erased && run.cell.asks.is_empty() && run.cell.waits.is_empty());
            let out = step::<Questioner>(&id(), &run.cell, reply(&w(1), "1"));
            assert_rejected(&out, "wait_not_open");
        }

        #[test]
        fn reply_with_an_invalid_reply_to_is_rejected() {
            let to = r#"{"asker":{"type":"a/b","id":"x"},"ask":"x:w1"}"#;
            assert!(serde_json::from_str::<ReplyTo>(to).is_ok());
            let body = format!(r#"{{"To":{to}}}"#);
            let mut run = Run::<Oracle>::new();
            assert_rejected(&run.command(&body), "target_invalid");
            // Sent while handling an ask, the asker is told.
            assert_ask_rejected(&run.step(message(&body, true)), "target_invalid");
            // An ask id the asker would refuse.
            let to_ask = |ask: &str| {
                let asker = serde_json::json!({ "type": "desk", "id": "d-1" });
                serde_json::json!({ "To": { "asker": asker, "ask": ask } }).to_string()
            };
            let longest = "x".repeat(crate::MAX_ASK_ID_BYTES);
            for ask in [format!("{longest}x"), "d-1\n:w1".into(), String::new()] {
                let out = run.command(&to_ask(&ask));
                assert_rejected(&out, "target_invalid");
                assert_eq!(
                    payload(&out.journal[0]),
                    "a message names an invalid ask id",
                    "the detail does not quote the id"
                );
                assert_ask_rejected(&run.step(message(&to_ask(&ask), true)), "target_invalid");
            }
            assert_eq!(crate::MAX_ASK_ID_BYTES, 600);
            let out = run.command(&to_ask(&longest));
            assert_eq!(out.messages.len(), 1);
            assert_eq!(out.messages[0].what, OutgoingKind::Reply(WaitId(longest)));
        }

        #[test]
        fn reply_debug_hides_the_value() {
            let incoming = reply(&w(1), r#""SECRET""#);
            let reply = AgentReply {
                ask: w(1),
                from: agent("oracle", "o-1"),
                outcome: ReplyOutcome::Answered(serde_json::json!("SECRET")),
            };
            for text in [
                format!("{reply:?}"),
                format!("{:?}", Input::<()>::Reply(reply.clone())),
                format!("{incoming:?}"),
            ] {
                assert!(!text.contains("SECRET"), "{text}");
                assert!(text.contains("acct-1:w1") && text.contains("o-1"), "{text}");
            }
            assert!(format!("{reply:?}").contains("value_len: 8"), "{reply:?}");
        }

        fn bytes(hex: &str) -> Vec<u8> {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect()
        }

        /// Asserts the wire bytes `hex` are a `WaitOpened` record holding
        /// `payload`, and encode back to themselves.
        fn assert_golden(hex: &str, payload: &[u8]) {
            let env = Envelope::decode_from(&bytes(hex)).unwrap();
            assert_eq!(env.kind(), Kind::WaitOpened);
            assert_eq!(env.payload, payload);
            assert_eq!(env.encode_to_vec(), bytes(hex));
        }

        #[test]
        fn wait_opened_for_an_ask_round_trips_its_golden_bytes() {
            let wait = WaitId("agent-1:w1".into());
            let due = Some(Timestamp::from_millis(1_700_000_060_000));
            let to = agent("oracle", "o-1");
            assert_golden(
                concat!(
                    "080112076167656e742d31183820182a170a10747275736f2e742e636f6d6d61",
                    "6e6473100318d6093080d095ffbc314a4c7b2277616974223a226167656e742d",
                    "313a7731222c22647565223a313730303030303036303030302c2261736b223a",
                    "7b2274797065223a226f7261636c65222c226964223a226f2d31227d7d52046a",
                    "736f6e",
                ),
                &opened_payload(&wait, due, Some(&to)),
            );
        }

        /// The bytes M4a wrote, and what a human wait's step writes now.
        #[test]
        fn human_wait_opened_encodes_as_before() {
            let wait = WaitId("agent-1:w1".into());
            let due = Some(Timestamp::from_millis(1_700_000_060_000));
            assert_golden(
                concat!(
                    "080112076167656e742d31183620182a170a10747275736f2e742e636f6d6d61",
                    "6e6473100318d6093080d095ffbc314a297b2277616974223a226167656e742d",
                    "313a7731222c22647565223a313730303030303036303030307d52046a736f6e",
                ),
                &opened_payload(&wait, due, None),
            );
            let mut run = Run::<Asker>::new();
            let out = run.command(r#"{"Ask":{"question":"pay?","timeout_ms":5}}"#);
            assert_eq!(
                payload(out.journal.last().unwrap()),
                format!(r#"{{"wait":"acct-1:w1","due":{}}}"#, T + 5)
            );
            assert!(run.cell.asks.is_empty());
        }
    }

    /// Command dedupe: ids checked and remembered by `step_with`,
    /// `apply_journal` and `skip_journal`.
    mod dedupe {
        use super::*;
        use crate::WaitId;
        use crate::dedupe::MAX_COMMAND_ID_BYTES;
        use crate::test_support::{Asker, Narrow, Off};

        /// Arrival time of the first command.
        const T: i64 = 1_700_000_000_000;
        /// The default window, in milliseconds.
        const DAY: i64 = 24 * 60 * 60 * 1000;

        /// A cell with its whole journal, so a replay can be compared.
        struct Run<A: Agent> {
            cell: AgentCell<A>,
            journal: Vec<Envelope>,
        }

        impl<A: Agent> Run<A>
        where
            A::State: PartialEq + fmt::Debug,
        {
            fn new() -> Self {
                Run {
                    cell: AgentCell::default(),
                    journal: Vec::new(),
                }
            }

            /// Steps `incoming`, folds its records and keeps them. A replay
            /// of the whole journal must equal the cell, and one that skips
            /// every record must remember the same ids.
            fn step(&mut self, incoming: Incoming) -> StepOutput {
                let out = step::<A>(&id(), &self.cell, incoming);
                for env in &out.journal {
                    apply_journal(&mut self.cell, env).unwrap();
                    self.journal.push(env.clone());
                }
                let mut replayed = AgentCell::<A>::default();
                let mut skipped = AgentCell::<A>::default();
                for env in &self.journal {
                    apply_journal(&mut replayed, env).unwrap();
                    skip_journal(&mut skipped, env).unwrap();
                }
                assert_eq!(replayed, self.cell);
                assert_eq!(skipped.seen, self.cell.seen);
                out
            }

            /// Steps the command `json` with `command_id`, arriving at `at`.
            fn send(&mut self, json: &str, command_id: &str, at: i64) -> StepOutput {
                self.step(with_id(cmd(json), command_id, at))
            }
        }

        fn with_id(incoming: Incoming, command_id: &str, at: i64) -> Incoming {
            Incoming {
                command_id: Some(command_id.to_owned()),
                timestamp: Timestamp::from_millis(at),
                ..incoming
            }
        }

        fn reply(wait: &WaitId, json: &str) -> Incoming {
            Incoming {
                kind: IncomingKind::HumanInput { wait: wait.clone() },
                ..cmd(json)
            }
        }

        fn seen_of(pairs: &[(&str, i64)]) -> BTreeMap<String, Timestamp> {
            pairs
                .iter()
                .map(|(id, at)| ((*id).to_owned(), Timestamp::from_millis(*at)))
                .collect()
        }

        /// Asserts `out` is one `InputRejected` record with `reason`.
        fn assert_rejected(out: &StepOutput, reason: &str) {
            assert_eq!(kinds(out), [Kind::InputRejected]);
            assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
            assert!(out.outputs.is_empty() && out.effects.is_empty());
        }

        /// Asserts `out` is an accepted `Add` of [`Tally`], [`Narrow`] or
        /// [`Off`].
        fn assert_added(out: &StepOutput) {
            assert_eq!(kinds(out)[..2], [Kind::InputReceived, Kind::Event]);
        }

        #[test]
        fn repeat_inside_the_window_is_a_duplicate() {
            let mut run = Run::<Tally>::new();
            assert_added(&run.send(r#"{"Add":2}"#, "x", T));
            assert_eq!(run.cell.seen, seen_of(&[("x", T)]));
            assert_rejected(&run.send(r#"{"Add":2}"#, "x", T + 5), "duplicate_command");
            assert_eq!(run.cell.state.total, 2);
            // The duplicate does not extend the window.
            assert_eq!(run.cell.seen, seen_of(&[("x", T)]));
            assert_added(&run.send(r#"{"Add":2}"#, "y", T + 6));
            assert_eq!(run.cell.state.total, 4);
        }

        #[test]
        fn repeat_after_the_window_is_handled() {
            let mut run = Run::<Tally>::new();
            run.send(r#"{"Add":2}"#, "x", T);
            let early = run.send(r#"{"Add":2}"#, "x", T + DAY - 1);
            assert_rejected(&early, "duplicate_command");
            assert_added(&run.send(r#"{"Add":2}"#, "x", T + DAY));
            assert_eq!(run.cell.state.total, 4);
            assert_eq!(run.cell.seen, seen_of(&[("x", T + DAY)]));
            // Another id's input drops the ids out of the window.
            assert_added(&run.send(r#"{"Add":2}"#, "y", T + 2 * DAY));
            assert_eq!(run.cell.seen, seen_of(&[("y", T + 2 * DAY)]));
        }

        #[test]
        fn same_id_for_two_agents_is_not_a_duplicate() {
            let mut cells = BTreeMap::new();
            for agent in ["acct-1", "acct-2"] {
                let cell = cells
                    .entry(agent)
                    .or_insert_with(AgentCell::<Tally>::default);
                let incoming = with_id(cmd(r#"{"Add":2}"#), "x", T);
                let out = step::<Tally>(&AgentId::from(agent), cell, incoming);
                assert_added(&out);
                fold(cell, &out);
                assert_eq!(cell.state.total, 2);
                assert_eq!(cell.seen, seen_of(&[("x", T)]));
            }
        }

        #[test]
        fn command_without_an_id_is_never_a_duplicate() {
            let mut run = Run::<Tally>::new();
            for _ in 0..3 {
                assert_added(&run.step(cmd(r#"{"Add":2}"#)));
            }
            assert_eq!(run.cell.state.total, 6);
            assert!(run.cell.seen.is_empty());
        }

        #[test]
        fn rejected_command_is_not_remembered() {
            let mut run = Run::<Tally>::new();
            // The retry gets the agent's own rejection: `handle` ran again.
            for at in [T, T + 1] {
                let out = run.send(r#""Refuse""#, "x", at);
                assert_rejected(&out, "agent");
                assert_eq!(out.journal[0].payload, b"refused by tally");
                assert!(run.cell.seen.is_empty());
            }
            assert_added(&run.send(r#"{"Add":2}"#, "x", T + 2));
            assert_eq!(run.cell.seen, seen_of(&[("x", T + 2)]));
        }

        #[test]
        fn invalid_ids_are_rejected() {
            let long = "SECRET".repeat(43)[..MAX_COMMAND_ID_BYTES + 1].to_owned();
            let mut run = Run::<Tally>::new();
            for bad in ["", &long, "SECRET\nid"] {
                let out = run.send(r#"{"Add":2}"#, bad, T);
                assert_rejected(&out, "command_id_invalid");
                let detail = std::str::from_utf8(&out.journal[0].payload).unwrap();
                assert!(!detail.contains("SECRET"), "{detail}");
            }
            assert_eq!(run.cell.state.total, 0);
            assert!(run.cell.seen.is_empty());
            // The longest id allowed.
            assert_added(&run.send(r#"{"Add":2}"#, &long[1..], T));
        }

        #[test]
        fn the_cap_evicts_the_oldest() {
            let mut run = Run::<Narrow>::new();
            // The oldest arrival goes first, whatever the order of the ids.
            assert_added(&run.send("1", "c", T));
            assert_added(&run.send("1", "a", T + 1));
            assert_rejected(&run.send("1", "c", T + 2), "duplicate_command");
            assert_added(&run.send("1", "b", T + 2));
            assert_eq!(run.cell.seen, seen_of(&[("a", T + 1), ("b", T + 2)]));
            assert_added(&run.send("1", "c", T + 3));
            assert_eq!(run.cell.state, 4);
            // Of two ids that arrived together the smallest goes.
            let mut run = Run::<Narrow>::new();
            for id in ["b", "a", "c"] {
                assert_added(&run.send("1", id, T));
            }
            assert_eq!(run.cell.seen, seen_of(&[("b", T), ("c", T)]));
        }

        #[test]
        fn window_survives_time_going_backwards() {
            let mut run = Run::<Narrow>::new();
            run.send("1", "x", T);
            for at in [T - 60_000, -1, i64::MIN] {
                assert_rejected(&run.send("1", "x", at), "duplicate_command");
            }
            // Remembered at the end of time: the window does not overflow.
            assert_added(&run.send("1", "y", i64::MAX - 1));
            assert_rejected(&run.send("1", "y", i64::MAX - 1), "duplicate_command");
            assert_eq!(run.cell.state, 2);
        }

        #[test]
        fn human_reply_with_a_repeated_id_is_a_duplicate() {
            let mut run = Run::<Asker>::new();
            run.step(cmd(r#""AskTwice""#));
            let [first, second] = [1, 2].map(|n| WaitId::derive(&id(), n));
            let out = run.step(with_id(reply(&first, "1"), "r", T));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::Event, Kind::WaitClosed]
            );
            let out = run.step(with_id(reply(&second, "2"), "r", T + 1));
            assert_rejected(&out, "duplicate_command");
            assert!(run.cell.waits.contains_key(&second));
            assert_eq!(run.cell.state.answers.len(), 1);
            let out = run.step(with_id(reply(&second, "2"), "r2", T + 2));
            assert_eq!(kinds(&out)[0], Kind::InputReceived);
            assert!(run.cell.waits.is_empty());
        }

        #[test]
        fn erase_with_a_command_id_is_not_deduped_and_clears_the_window() {
            let mut run = Run::<Tally>::new();
            run.send(r#"{"Add":2}"#, "x", T);
            let out = run.step(with_id(erase(false), "x", T + 1));
            assert_rejected(&out, "not_encrypted");
            assert_eq!(run.cell.seen, seen_of(&[("x", T)]));
            let out = run.step(with_id(erase(true), "x", T + 1));
            assert_eq!(kinds(&out), [Kind::Erased]);
            assert!(run.cell.erased && run.cell.seen.is_empty());
        }

        #[test]
        fn dedupe_off_remembers_nothing() {
            let mut run = Run::<Off>::new();
            for _ in 0..2 {
                assert_added(&run.send("1", "x", T));
                assert!(run.cell.seen.is_empty());
            }
            assert_eq!(run.cell.state, 2);
            // An id is still checked.
            assert_rejected(&run.send("1", "", T), "command_id_invalid");
            // Ids remembered before dedupe was turned off do not count.
            run.cell.seen = seen_of(&[("x", T)]);
            let incoming = with_id(cmd("1"), "x", T + 1);
            assert_added(&step::<Off>(&id(), &run.cell, incoming));
        }

        #[test]
        fn retry_order_is_checked_and_remembered() {
            let mut run = Run::<Tally>::new();
            run.send(r#"{"Use":"lookup"}"#, "x", T);
            let before = run.cell.pending_calls.clone();
            let retry = |ordinal, id| with_id(tool_retry(TOOL_CALL, Some(ordinal)), id, T + 1);
            assert_rejected(&run.step(retry(1, "x")), "duplicate_command");
            assert_rejected(&run.step(retry(1, "bad\n")), "command_id_invalid");
            assert_eq!(run.cell.pending_calls, before);
            assert_eq!(run.cell.seen, seen_of(&[("x", T)]));
            let out = run.step(retry(1, "y"));
            assert_eq!(kinds(&out), [Kind::InputReceived, Kind::ToolRetry]);
            assert_eq!(out.effects.len(), 1);
            assert_eq!(run.cell.seen, seen_of(&[("x", T), ("y", T + 1)]));
            // A stray order journals no `InputReceived`: its id is not checked.
            let out = run.step(retry(1, "bad\n"));
            assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
            assert_eq!(run.cell.seen.len(), 2);
        }

        #[test]
        fn duplicate_debug_and_detail_hide_the_id() {
            let mut run = Run::<Tally>::new();
            run.send(r#"{"Add":2}"#, "SECRET-ID", T);
            let incoming = with_id(cmd(r#"{"Add":2}"#), "SECRET-ID", T + 1);
            let out = run.step(incoming.clone());
            assert_rejected(&out, "duplicate_command");
            for text in [
                format!("{:?}", run.cell),
                format!("{incoming:?}"),
                String::from_utf8(out.journal[0].payload.clone()).unwrap(),
            ] {
                assert!(!text.contains("SECRET"), "{text}");
            }
        }

        #[test]
        fn reject_reasons_are_pinned() {
            for (reason, text) in [
                (RejectReason::DuplicateCommand, "duplicate_command"),
                (RejectReason::CommandIdInvalid, "command_id_invalid"),
            ] {
                assert_eq!(reason.as_str(), text);
            }
        }
    }

    /// The runtime-kept conversation: `Ctx::append`, `retract`, `converse`
    /// and the records `step_with` writes for them.
    mod conversation {
        use super::*;
        use crate::summariser::render_summary;
        use crate::test_support::{Talk, TalkCmd, policy, req};

        fn run_talk(cell: &AgentCell<Talk>, incoming: Incoming) -> (StepOutput, AgentCell<Talk>) {
            run(cell, incoming)
        }

        fn run<A: Agent>(cell: &AgentCell<A>, incoming: Incoming) -> (StepOutput, AgentCell<A>) {
            let out = step_with::<A>(&id(), cell, incoming, None);
            let mut next = cell.clone();
            for env in &out.journal {
                apply_journal(&mut next, env).unwrap();
            }
            (out, next)
        }

        fn talk(command: TalkCmd) -> Incoming {
            cmd(&serde_json::to_string(&command).unwrap())
        }

        fn say(text: &str) -> Incoming {
            talk(TalkCmd::Say(text.into()))
        }

        /// The output of a conversation call that answered `text`, having
        /// read `input_tokens` tokens.
        fn reply_output(text: &str, input_tokens: u64) -> crate::LlmOutput {
            let mut output = output(text);
            output.usage.input_tokens = input_tokens;
            output
        }

        fn llm_result(call_id: &CallId, text: &str, input_tokens: u64) -> Incoming {
            Incoming {
                payload: serde_json::to_vec(&reply_output(text, input_tokens)).unwrap(),
                ..super::llm_result(call_id.as_str(), text)
            }
        }

        fn change(env: &Envelope) -> ConversationChange {
            assert_eq!(env.kind(), Kind::ConversationChanged);
            serde_json::from_slice(&env.payload).unwrap()
        }

        fn intent(env: &Envelope) -> LlmRequest {
            assert_eq!(env.kind(), Kind::LlmIntent);
            serde_json::from_slice(&env.payload).unwrap()
        }

        fn turn_texts<A: Agent>(cell: &AgentCell<A>) -> Vec<String> {
            cell.conversation
                .turns
                .iter()
                .map(|turn| turn.message.text())
                .collect()
        }

        fn rejection_reason(out: &StepOutput) -> Option<&str> {
            out.journal
                .iter()
                .find(|env| env.kind() == Kind::InputRejected)
                .and_then(|env| env.reason.as_deref())
        }

        /// One operation of an [`Ops`] command.
        #[derive(Serialize, Deserialize)]
        enum Op {
            Append(String),
            Retract(usize),
            Converse,
        }

        /// Runs the conversation operations of its command and records
        /// `ctx.conversation().len()` after each one; rejects every result.
        struct Ops;

        impl Agent for Ops {
            const TYPE: &'static str = "ops";
            type State = ();
            type Command = Vec<Op>;
            type Event = usize;

            fn handle(_: &(), input: Input<Vec<Op>>, ctx: &mut Ctx) -> Decision<usize> {
                let Input::Command(ops) = input else {
                    return Decision::Reject("ops rejects results".into());
                };
                let mut lens = Vec::new();
                for op in ops {
                    match op {
                        Op::Append(text) => ctx.append(Message::user(text)),
                        Op::Retract(n) => ctx.retract(n),
                        Op::Converse => {
                            ctx.converse(req());
                        }
                    }
                    lens.push(ctx.conversation().len());
                }
                Decision::Accept(lens)
            }

            fn apply(_: &mut (), _: &usize) {}
        }

        fn ops(ops: &[Op]) -> Incoming {
            cmd(&serde_json::to_string(ops).unwrap())
        }

        fn events(out: &StepOutput) -> Vec<usize> {
            out.journal
                .iter()
                .filter(|env| env.kind() == Kind::Event)
                .map(|env| serde_json::from_slice(&env.payload).unwrap())
                .collect()
        }

        #[test]
        fn say_journals_intent_then_turn_then_call_marker() {
            use Kind::*;
            let (out, cell) = run_talk(&AgentCell::default(), say("hi"));
            assert_eq!(
                kinds(&out),
                [
                    InputReceived,
                    LlmIntent,
                    ConversationChanged,
                    ConversationChanged
                ]
            );
            let call_id = CallId::derive(&id(), 2);
            assert_eq!(out.journal[1].call_id.as_deref(), Some(call_id.as_str()));
            assert_eq!(
                change(&out.journal[2]),
                ConversationChange::Append(Message::user("hi"))
            );
            assert_eq!(
                change(&out.journal[3]),
                ConversationChange::Call(ConversationCall {
                    call_id: call_id.clone(),
                    upto_seq: 3
                })
            );
            assert_eq!(out.journal[2].call_id, None);
            assert_eq!(out.journal[3].call_id, None);
            assert_eq!(intent(&out.journal[1]).messages, vec![Message::user("hi")]);
            assert_eq!(intent(&out.journal[1]).system.as_deref(), Some("Be brief."));
            assert_eq!(
                out.effects,
                vec![EffectRequest::Llm {
                    call_id: call_id.clone(),
                    request: intent(&out.journal[1]),
                }]
            );
            assert_eq!(cell.conversation.call.clone().unwrap().upto_seq, 3);
            assert_eq!(turn_texts(&cell), ["hi"]);
        }

        #[test]
        fn turns_appended_after_converse_are_not_in_the_request() {
            let (out, cell) = run(
                &AgentCell::<Ops>::default(),
                ops(&[Op::Append("a".into()), Op::Converse, Op::Append("b".into())]),
            );
            assert_eq!(intent(&out.journal[1]).messages, vec![Message::user("a")]);
            assert_eq!(turn_texts(&cell), ["a", "b"]);
            let append_a = out.journal[2].seq;
            assert_eq!(
                change(&out.journal[2]),
                ConversationChange::Append(Message::user("a"))
            );
            assert_eq!(cell.conversation.call.unwrap().upto_seq, append_a);
        }

        #[test]
        fn reply_appends_and_records_usage_first() {
            use Kind::*;
            let (_, cell) = run_talk(&AgentCell::default(), say("hi"));
            let call = cell.conversation.call.clone().unwrap().call_id;
            let (out, cell) = run_talk(&cell, llm_result(&call, "yo", 70));
            assert_eq!(
                kinds(&out),
                [
                    InputReceived,
                    LlmResult,
                    ConversationChanged,
                    ConversationChanged,
                    Event
                ]
            );
            assert_eq!(change(&out.journal[2]), ConversationChange::Usage(70));
            assert_eq!(
                change(&out.journal[3]),
                ConversationChange::Append(reply_output("yo", 70).message)
            );
            assert_eq!(cell.conversation.call, None);
            assert_eq!(cell.conversation.last_input_tokens, 70);
            assert_eq!(turn_texts(&cell), ["hi", "yo"]);
            assert_eq!(cell.state.replies, 1);
        }

        #[test]
        fn usage_of_zero_is_recorded_and_counted_before_the_intents() {
            use Kind::*;
            /// Converses on every input, appending the reply first.
            struct Chain;
            impl Agent for Chain {
                const TYPE: &'static str = "chain";
                type State = ();
                type Command = String;
                type Event = ();
                fn handle(_: &(), input: Input<String>, ctx: &mut Ctx) -> Decision<()> {
                    match input {
                        Input::Command(text) => ctx.append(Message::user(text)),
                        Input::LlmResult(result) => ctx.append(result.output.message),
                        _ => return Decision::Reject("chain takes no tool outcome".into()),
                    }
                    ctx.converse(req());
                    Decision::Accept(vec![])
                }
                fn apply(_: &mut (), _: &()) {}
            }
            let (_, cell) = run(&AgentCell::<Chain>::default(), cmd(r#""hi""#));
            let call = cell.conversation.call.clone().unwrap().call_id;
            let (out, cell) = run(&cell, llm_result(&call, "yo", 0));
            assert_eq!(
                kinds(&out),
                [
                    InputReceived,
                    LlmResult,
                    ConversationChanged,
                    LlmIntent,
                    ConversationChanged,
                    ConversationChanged
                ]
            );
            assert_eq!(change(&out.journal[2]), ConversationChange::Usage(0));
            let next = CallId::derive(&id(), out.journal[3].seq);
            assert_eq!(out.journal[3].call_id.as_deref(), Some(next.as_str()));
            assert_eq!(
                intent(&out.journal[3]).messages,
                vec![Message::user("hi"), reply_output("yo", 0).message]
            );
            assert_eq!(
                change(&out.journal[5]),
                ConversationChange::Call(ConversationCall {
                    call_id: next,
                    upto_seq: out.journal[4].seq
                })
            );
            assert_eq!(cell.conversation.last_input_tokens, 0);
        }

        #[test]
        fn rejected_reply_records_no_usage() {
            use Kind::*;
            let (_, cell) = run(
                &AgentCell::<Ops>::default(),
                ops(&[Op::Append("a".into()), Op::Converse]),
            );
            let call = cell.conversation.call.clone().unwrap().call_id;
            let (out, cell) = run(&cell, llm_result(&call, "yo", 70));
            assert_eq!(kinds(&out), [InputReceived, LlmResult, InputRejected]);
            assert_eq!(rejection_reason(&out), Some("agent"));
            assert_eq!(cell.conversation.last_input_tokens, 0);
            assert_eq!(cell.conversation.call, None);
        }

        #[test]
        fn converse_twice_is_rejected() {
            let (out, cell) = run_talk(&AgentCell::default(), talk(TalkCmd::SayTwice("a".into())));
            assert_eq!(kinds(&out), [Kind::InputRejected]);
            assert_eq!(rejection_reason(&out), Some("conversation_call_pending"));
            assert_eq!(
                out.journal[0].payload,
                b"a conversation call is outstanding".to_vec()
            );
            assert!(out.effects.is_empty());
            assert!(cell.conversation.turns.is_empty());
            assert_eq!(cell.conversation.call, None);
        }

        #[test]
        fn converse_while_outstanding_is_rejected() {
            let (_, cell) = run_talk(&AgentCell::default(), say("a"));
            assert!(cell.conversation.call.is_some());
            let (out, after) = run_talk(&cell, say("b"));
            assert_eq!(kinds(&out), [Kind::InputRejected]);
            assert_eq!(rejection_reason(&out), Some("conversation_call_pending"));
            assert!(out.effects.is_empty());
            assert_eq!(turn_texts(&after), ["a"]);
            assert_eq!(after.conversation.call, cell.conversation.call);
        }

        #[test]
        fn retract_cannot_reach_turns_of_an_outstanding_call() {
            let (_, cell) = run_talk(&AgentCell::default(), say("a"));
            let (_, cell) = run_talk(&cell, talk(TalkCmd::Note("b".into())));
            assert_eq!(turn_texts(&cell), ["a", "b"]);
            let (out, cell) = run_talk(&cell, talk(TalkCmd::Undo(5)));
            assert_eq!(
                kinds(&out),
                [Kind::InputReceived, Kind::ConversationChanged]
            );
            assert_eq!(change(&out.journal[1]), ConversationChange::Retract(1));
            assert_eq!(turn_texts(&cell), ["a"]);
        }

        #[test]
        fn retract_after_converse_in_the_same_decision_keeps_the_request_turns() {
            let (out, cell) = run_talk(
                &AgentCell::default(),
                talk(TalkCmd::SayThenUndo("a".into(), 3)),
            );
            let changes: Vec<_> = out
                .journal
                .iter()
                .filter(|env| env.kind() == Kind::ConversationChanged)
                .map(change)
                .collect();
            assert!(
                !changes
                    .iter()
                    .any(|c| matches!(c, ConversationChange::Retract(_))),
                "{changes:?}"
            );
            assert_eq!(turn_texts(&cell), ["a"]);
            assert_eq!(intent(&out.journal[1]).messages, vec![Message::user("a")]);
        }

        #[test]
        fn failed_conversation_call_may_retract_its_turns() {
            let (_, cell) = run_talk(&AgentCell::default(), say("a"));
            let call = cell.conversation.call.clone().unwrap().call_id;
            let (out, cell) = run_talk(&cell, llm_failed(call.as_str(), "down"));
            assert_eq!(
                kinds(&out),
                [
                    Kind::InputReceived,
                    Kind::LlmFailed,
                    Kind::ConversationChanged
                ]
            );
            assert_eq!(change(&out.journal[2]), ConversationChange::Retract(1));
            assert!(cell.conversation.turns.is_empty());
            assert_eq!(cell.conversation.call, None);
        }

        #[test]
        fn reply_with_a_view_renders_it_into_system() {
            let mut cell = AgentCell::<Talk>::default();
            let update = ViewUpdate {
                version: 1,
                generator: "scripted".into(),
                covers_up_to: 0,
                summary: "old".into(),
                call_id: "acct-1:9".into(),
            };
            apply_journal(
                &mut cell,
                &record(
                    1,
                    Kind::ContextViewUpdated,
                    JsonCodec::NAME,
                    &serde_json::to_vec(&update).unwrap(),
                ),
            )
            .unwrap();

            let with_policy = step_with::<Talk>(&id(), &cell, say("x"), Some(&policy(100, 2)));
            assert_eq!(
                intent(&with_policy.journal[1]).system.as_deref(),
                Some("Be brief.\n\n[S] old")
            );
            assert_eq!(
                intent(&with_policy.journal[1]).messages,
                vec![Message::user("x")]
            );

            let (without, _) = run_talk(&cell, say("x"));
            let system = intent(&without.journal[1]).system.unwrap();
            assert!(system.ends_with(&render_summary("old")), "{system}");
            assert!(system.starts_with("Be brief.\n\n"), "{system}");
        }

        #[test]
        fn converse_with_an_empty_conversation_sends_no_messages() {
            let empty_call = |out: &StepOutput| {
                let intent = intent(&out.journal[1]);
                assert!(intent.messages.is_empty());
                let call = change(
                    out.journal
                        .iter()
                        .rfind(|env| env.kind() == Kind::ConversationChanged)
                        .unwrap(),
                );
                assert_eq!(
                    call,
                    ConversationChange::Call(ConversationCall {
                        call_id: CallId::derive(&id(), out.journal[1].seq),
                        upto_seq: 0
                    })
                );
            };
            let (out, _) = run(&AgentCell::<Ops>::default(), ops(&[Op::Converse]));
            empty_call(&out);

            let (out, cell) = run(
                &AgentCell::<Ops>::default(),
                ops(&[Op::Append("a".into()), Op::Retract(1), Op::Converse]),
            );
            empty_call(&out);
            assert!(cell.conversation.turns.is_empty());

            let (_, cell) = run(&AgentCell::<Ops>::default(), ops(&[Op::Append("a".into())]));
            let (out, cell) = run(&cell, ops(&[Op::Retract(5), Op::Converse]));
            empty_call(&out);
            assert_eq!(change(&out.journal[2]), ConversationChange::Retract(1));
            assert!(cell.conversation.turns.is_empty());
        }

        #[test]
        fn ctx_conversation_reflects_the_decision_so_far() {
            let (_, cell) = run(&AgentCell::<Ops>::default(), ops(&[Op::Append("a".into())]));
            let (out, cell) = run(
                &cell,
                ops(&[
                    Op::Append("b".into()),
                    Op::Append("c".into()),
                    Op::Retract(1),
                ]),
            );
            assert_eq!(events(&out), [2, 3, 2]);
            assert_eq!(turn_texts(&cell), ["a", "b"]);
        }

        #[test]
        fn ctx_debug_holds_no_turn_text() {
            const MARK: &str = "SECRET-MARKER";
            let draft = ConversationDraft::new(vec![Message::user(MARK)], 1, true);
            let mut ctx = Ctx::new(&id(), Timestamp::from_millis(0), 1, 2, draft, 1);
            ctx.append(Message::user(MARK));
            let printed = format!("{ctx:?}");
            assert!(!printed.contains(MARK), "{printed}");
            assert!(printed.contains("turns: 2"), "{printed}");
        }

        #[test]
        fn conversation_busy_tells_whether_a_call_is_outstanding() {
            /// Records `conversation_busy()` before anything else.
            struct Probe;
            impl Agent for Probe {
                const TYPE: &'static str = "probe";
                type State = ();
                type Command = Vec<Op>;
                type Event = bool;
                fn handle(_: &(), input: Input<Vec<Op>>, ctx: &mut Ctx) -> Decision<bool> {
                    let busy = ctx.conversation_busy();
                    if let Input::Command(ops) = input {
                        for op in ops {
                            if let Op::Converse = op {
                                ctx.converse(req());
                            }
                        }
                    }
                    Decision::Accept(vec![busy, ctx.conversation_busy()])
                }
                fn apply(_: &mut (), _: &bool) {}
            }
            let busy = |out: &StepOutput| -> Vec<bool> {
                out.journal
                    .iter()
                    .filter(|env| env.kind() == Kind::Event)
                    .map(|env| serde_json::from_slice(&env.payload).unwrap())
                    .collect()
            };
            let (out, cell) = run(&AgentCell::<Probe>::default(), ops(&[Op::Converse]));
            assert_eq!(busy(&out), [false, true]);
            let call = cell.conversation.call.clone().unwrap().call_id;
            let (out, _) = run(&cell, ops(&[]));
            assert_eq!(busy(&out), [true, true]);
            let (out, _) = run(&cell, llm_result(&call, "yo", 1));
            assert_eq!(busy(&out), [false, false]);
        }

        /// Inline compaction: the trigger, the `CompactionStarted` slot, the
        /// summary call and its outcome.
        mod compaction {
            use super::*;
            use crate::conversation::{Compaction, ViewUpdate};
            use crate::summariser::ConversationPolicy;
            use crate::test_support::{Scripted, policy_with, scripted_calls};
            use std::sync::Arc;

            /// A `Talk` cell with its whole journal.
            struct Live {
                cell: AgentCell<Talk>,
                journal: Vec<Envelope>,
            }

            impl Live {
                fn new() -> Live {
                    Live {
                        cell: AgentCell::default(),
                        journal: Vec::new(),
                    }
                }

                /// Steps `incoming` with `policy` and folds the records.
                fn step(
                    &mut self,
                    incoming: Incoming,
                    policy: Option<&ConversationPolicy>,
                ) -> StepOutput {
                    let out = step_with::<Talk>(&id(), &self.cell, incoming, policy);
                    for env in &out.journal {
                        apply_journal(&mut self.cell, env).unwrap();
                        self.journal.push(env.clone());
                    }
                    out
                }

                /// `Say(text)`, then the reply `r{text}` reading `tokens`.
                fn round(&mut self, text: &str, tokens: u64, policy: &ConversationPolicy) {
                    let out = self.step(say(text), Some(policy));
                    assert!(
                        !kinds(&out).contains(&Kind::CompactionStarted),
                        "{:?}",
                        kinds(&out)
                    );
                    let call = self.call();
                    self.step(llm_result(&call, &format!("r{text}"), tokens), Some(policy));
                }

                /// The outstanding conversation call.
                fn call(&self) -> CallId {
                    self.cell.conversation.call.clone().unwrap().call_id
                }

                /// The compaction in progress.
                fn compacting(&self) -> Compaction {
                    self.cell.conversation.compacting.clone().unwrap()
                }

                /// The cell folded from the journal alone: equal to the live
                /// cell, and no summariser method runs.
                fn assert_replays(&self) {
                    let before = scripted_calls();
                    let mut replayed = AgentCell::<Talk>::default();
                    for env in &self.journal {
                        apply_journal(&mut replayed, env).unwrap();
                    }
                    assert_eq!(replayed, self.cell);
                    assert_eq!(scripted_calls(), before);
                }
            }

            /// Four rounds under `policy(100, 2)`, then `Say("5")` under
            /// `policy(4, 2)`, which compacts: turns 1 r1 2 r2 3 r3 4 r4 5,
            /// the cut drops 1..r3.
            fn compacted() -> (Live, StepOutput) {
                let mut live = Live::new();
                for text in ["1", "2", "3", "4"] {
                    live.round(text, 10, &policy(100, 2));
                }
                let out = live.step(say("5"), Some(&policy(4, 2)));
                (live, out)
            }

            /// The output of a summary call: `text`, stopping for `stop`.
            fn summary_output(call: &CallId, text: &str, stop: crate::StopReason) -> Incoming {
                let mut output = reply_output(text, 1);
                output.stop = stop;
                Incoming {
                    payload: serde_json::to_vec(&output).unwrap(),
                    ..super::super::llm_result(call.as_str(), text)
                }
            }

            fn texts(messages: &[Message]) -> Vec<String> {
                messages.iter().map(Message::text).collect()
            }

            fn count(journal: &[Envelope], kind: Kind) -> usize {
                journal.iter().filter(|env| env.kind() == kind).count()
            }

            #[test]
            fn compaction_replaces_the_slot_and_appends_the_summary_intent() {
                use Kind::*;
                let (live, out) = compacted();
                assert_eq!(
                    kinds(&out),
                    [
                        InputReceived,
                        CompactionStarted,
                        LlmIntent,
                        ConversationChanged
                    ]
                );
                let started = &out.journal[1];
                let deferred_id = CallId::derive(&id(), started.seq);
                assert_eq!(started.call_id.as_deref(), Some(deferred_id.as_str()));
                let compaction: Compaction = serde_json::from_slice(&started.payload).unwrap();
                assert_eq!(compaction.deferred.as_ref().unwrap().call_id, deferred_id);
                assert_eq!(
                    compaction.deferred.as_ref().unwrap().upto_seq,
                    out.journal[3].seq
                );
                assert_eq!(compaction.deferred.as_ref().unwrap().request, req());
                assert_eq!(compaction.generator, "scripted");
                assert_eq!(
                    change(&out.journal[3]),
                    ConversationChange::Append(Message::user("5"))
                );
                assert_eq!(out.journal[3].call_id, None);

                let summary = &out.journal[2];
                let summary_call = CallId::derive(&id(), summary.seq);
                assert_eq!(summary.call_id.as_deref(), Some(summary_call.as_str()));
                assert_eq!(compaction.summary_call, summary_call);
                let turns = &live.cell.conversation.turns;
                assert_eq!(
                    texts_of(turns),
                    ["1", "r1", "2", "r2", "3", "r3", "4", "r4", "5"]
                );
                assert_eq!(compaction.cut_seq, turns[5].seq);
                let request = intent(summary);
                assert_eq!(request.model, "sum");
                assert_eq!(texts(&request.messages), ["None|1|r1|2|r2|3|r3"]);
                assert_eq!(
                    out.effects,
                    vec![EffectRequest::Llm {
                        call_id: summary_call.clone(),
                        request
                    }]
                );

                let conversation = &live.cell.conversation;
                assert_eq!(
                    conversation.call,
                    Some(ConversationCall {
                        call_id: deferred_id.clone(),
                        upto_seq: compaction.deferred.as_ref().unwrap().upto_seq
                    })
                );
                assert_eq!(conversation.compacting, Some(compaction));
                assert!(live.cell.pending_calls.contains_key(&summary_call));
                assert!(!live.cell.pending_calls.contains_key(&deferred_id));
                live.assert_replays();
            }

            fn texts_of(turns: &[crate::conversation::Turn]) -> Vec<String> {
                turns.iter().map(|turn| turn.message.text()).collect()
            }

            #[test]
            fn usable_summary_sends_the_deferred_call_under_its_id() {
                use Kind::*;
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                let replies = live.cell.state.replies;
                let out = live.step(
                    llm_result(&compaction.summary_call, "S1", 5),
                    Some(&policy(4, 2)),
                );
                assert_eq!(
                    kinds(&out),
                    [InputReceived, LlmResult, ContextViewUpdated, LlmIntent]
                );
                let summary_call = Some(compaction.summary_call.as_str());
                assert_eq!(out.journal[0].call_id.as_deref(), summary_call);
                assert!(out.journal[0].payload.is_empty());
                assert_eq!(out.journal[1].call_id.as_deref(), summary_call);
                let update: ViewUpdate = serde_json::from_slice(&out.journal[2].payload).unwrap();
                assert_eq!(
                    update,
                    ViewUpdate {
                        version: 1,
                        generator: "scripted".into(),
                        covers_up_to: compaction.cut_seq,
                        summary: "S1".into(),
                        call_id: compaction.summary_call.clone(),
                    }
                );
                assert_eq!(out.journal[2].call_id, None);

                let deferred = &out.journal[3];
                let deferred_id = &compaction.deferred.as_ref().unwrap().call_id;
                assert_eq!(deferred.call_id.as_deref(), Some(deferred_id.as_str()));
                assert_ne!(CallId::derive(&id(), deferred.seq), *deferred_id);
                let request = intent(deferred);
                assert_eq!(request.system.as_deref(), Some("Be brief.\n\n[S] S1"));
                assert_eq!(texts(&request.messages), ["4", "r4", "5"]);
                assert_eq!(
                    out.effects,
                    vec![EffectRequest::Llm {
                        call_id: deferred_id.clone(),
                        request: request.clone()
                    }]
                );

                let cell = &live.cell;
                assert_eq!(cell.conversation.view.as_ref().unwrap().version, 1);
                assert!(cell.conversation.compacting.is_none());
                assert_eq!(
                    cell.conversation.call.as_ref().unwrap().call_id,
                    *deferred_id
                );
                assert_eq!(turn_texts(cell), ["4", "r4", "5"]);
                assert_eq!(cell.state.replies, replies);
                assert_eq!(
                    cell.pending_calls.get(deferred_id),
                    Some(&PendingCall::Llm(request))
                );
                assert!(!cell.pending_calls.contains_key(&compaction.summary_call));
                live.assert_replays();
            }

            #[test]
            fn deferred_request_equals_the_uncompacted_one_apart_from_the_summary() {
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                let out = live.step(
                    llm_result(&compaction.summary_call, "S1", 5),
                    Some(&policy(4, 2)),
                );
                let deferred = intent(&out.journal[3]);

                let mut plain = Live::new();
                for text in ["1", "2", "3", "4"] {
                    plain.round(text, 10, &policy(100, 2));
                }
                let out = plain.step(say("5"), Some(&policy(100, 2)));
                assert!(!kinds(&out).contains(&Kind::CompactionStarted));
                let mut uncompacted = intent(&out.journal[1]);
                let seqs = plain.cell.conversation.turns.iter().map(|turn| turn.seq);
                uncompacted.messages = seqs
                    .zip(uncompacted.messages)
                    .filter(|(seq, _)| *seq > compaction.cut_seq)
                    .map(|(_, message)| message)
                    .collect();
                uncompacted.system = Some("Be brief.\n\n[S] S1".into());
                assert_eq!(deferred, uncompacted);
            }

            #[test]
            fn unusable_failed_or_refused_summary_sends_the_call_uncompacted() {
                use Kind::*;
                /// A case: its name, the summary call's answer, the answer's kind.
                type Case = (&'static str, fn(&CallId) -> Incoming, Kind);
                let cases: [Case; 3] = [
                    ("empty", |call| llm_result(call, "", 5), LlmResult),
                    (
                        "refused",
                        |call| summary_output(call, "S1", crate::StopReason::Refusal),
                        LlmResult,
                    ),
                    ("failed", |call| llm_failed(call.as_str(), "x"), LlmFailed),
                ];
                for (case, answer, answer_kind) in cases {
                    let (mut live, _) = compacted();
                    let compaction = live.compacting();
                    let out = live.step(answer(&compaction.summary_call), Some(&policy(4, 2)));
                    assert_eq!(
                        kinds(&out),
                        [InputReceived, answer_kind, LlmIntent],
                        "{case}"
                    );
                    let deferred = &out.journal[2];
                    let deferred_id = &compaction.deferred.as_ref().unwrap().call_id;
                    assert_eq!(deferred.call_id.as_deref(), Some(deferred_id.as_str()));
                    let request = intent(deferred);
                    assert_eq!(
                        texts(&request.messages),
                        ["1", "r1", "2", "r2", "3", "r3", "4", "r4", "5"],
                        "{case}"
                    );
                    assert_eq!(request.system.as_deref(), Some("Be brief."), "{case}");
                    assert_eq!(
                        out.effects,
                        vec![EffectRequest::Llm {
                            call_id: deferred_id.clone(),
                            request
                        }]
                    );
                    assert_eq!(live.cell.conversation.view, None, "{case}");
                    assert!(live.cell.conversation.compacting.is_none());

                    // Compaction is tried again at the next converse.
                    live.step(llm_result(deferred_id, "r5", 10), Some(&policy(4, 2)));
                    let out = live.step(say("6"), Some(&policy(4, 2)));
                    assert_eq!(out.journal[1].kind(), CompactionStarted, "{case}");
                    live.assert_replays();
                }
            }

            #[test]
            fn reply_to_the_deferred_call_reaches_the_agent_once() {
                use Kind::*;
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                live.step(
                    llm_result(&compaction.summary_call, "S1", 5),
                    Some(&policy(4, 2)),
                );
                let replies = live.cell.state.replies;
                let deferred_id = compaction.deferred.as_ref().unwrap().call_id.clone();
                let out = live.step(llm_result(&deferred_id, "r5", 70), Some(&policy(4, 2)));
                assert_eq!(
                    kinds(&out),
                    [
                        InputReceived,
                        LlmResult,
                        ConversationChanged,
                        ConversationChanged,
                        Event
                    ]
                );
                assert_eq!(change(&out.journal[2]), ConversationChange::Usage(70));
                assert_eq!(live.cell.state.replies, replies + 1);
                assert_eq!(live.cell.conversation.call, None);
                assert_eq!(turn_texts(&live.cell), ["4", "r4", "5", "r5"]);

                let out = live.step(llm_result(&deferred_id, "r5", 70), Some(&policy(4, 2)));
                assert_eq!(kinds(&out), [DuplicateResultIgnored]);
                assert_eq!(live.cell.state.replies, replies + 1);
                live.assert_replays();
            }

            #[test]
            fn duplicate_summary_result_is_ignored() {
                let (mut live, _) = compacted();
                let summary_call = live.compacting().summary_call;
                live.step(llm_result(&summary_call, "S1", 5), Some(&policy(4, 2)));
                let out = live.step(llm_result(&summary_call, "S2", 5), Some(&policy(4, 2)));
                assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
                assert!(out.effects.is_empty());
                assert_eq!(count(&live.journal, Kind::ContextViewUpdated), 1);
                assert_eq!(count(&live.journal, Kind::LlmIntent), 4 + 1 + 1);
                assert_eq!(live.cell.conversation.view.as_ref().unwrap().summary, "S1");
                live.assert_replays();
            }

            #[test]
            fn turns_appended_while_summarising_stay_out_of_the_deferred_request() {
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                let p = policy(4, 2);
                live.step(talk(TalkCmd::Note("late".into())), Some(&p));
                let out = live.step(talk(TalkCmd::Undo(5)), Some(&p));
                assert_eq!(change(&out.journal[1]), ConversationChange::Retract(1));
                assert_eq!(turn_texts(&live.cell).last().unwrap(), "5");
                live.step(talk(TalkCmd::Note("late".into())), Some(&p));

                let out = live.step(llm_result(&compaction.summary_call, "S1", 5), Some(&p));
                let request = intent(&out.journal[3]);
                assert_eq!(texts(&request.messages), ["4", "r4", "5"]);
                assert_eq!(turn_texts(&live.cell), ["4", "r4", "5", "late"]);
                live.assert_replays();
            }

            #[test]
            fn usage_trigger_compacts_on_the_next_converse() {
                let tokens = ConversationPolicy {
                    max_input_tokens: Some(100),
                    max_turns: None,
                    keep_recent: 2,
                    summariser: Arc::new(Scripted::Plain),
                    others: Vec::new(),
                };
                let mut live = Live::new();
                live.round("1", 10, &tokens);
                live.round("2", 50, &tokens);
                // Turns 1 r1 2 r2 3 could be cut, but 50 tokens do not trigger.
                let out = live.step(say("3"), Some(&tokens));
                assert_eq!(out.journal[1].kind(), Kind::LlmIntent);
                let call = live.call();
                live.step(llm_result(&call, "r3", 120), Some(&tokens));
                let out = live.step(say("4"), Some(&tokens));
                assert_eq!(out.journal[1].kind(), Kind::CompactionStarted);
                let summary = intent(&out.journal[2]);
                assert_eq!(texts(&summary.messages), ["None|1|r1|2|r2"]);
                live.assert_replays();
            }

            #[test]
            fn panicking_summariser_costs_money_not_availability() {
                use Kind::*;
                let boom = BOOM.as_bytes();
                let holds_boom = |journal: &[Envelope]| {
                    journal.iter().any(|env| {
                        env.payload.windows(boom.len()).any(|w| w == boom)
                            || env.reason.as_deref().is_some_and(|r| r.contains(BOOM))
                    })
                };
                with_boom_silenced(|| {
                    // A panic in `request`: no compaction, an ordinary call.
                    let mut live = Live::new();
                    for text in ["1", "2", "3", "4"] {
                        live.round(text, 10, &policy(100, 2));
                    }
                    let panicking = policy_with(4, 2, Scripted::PanicRequest);
                    let out = live.step(say("5"), Some(&panicking));
                    assert_eq!(
                        kinds(&out),
                        [
                            InputReceived,
                            LlmIntent,
                            ConversationChanged,
                            ConversationChanged
                        ]
                    );
                    assert_eq!(intent(&out.journal[1]).messages.len(), 9);
                    assert!(!holds_boom(&live.journal));

                    // A panic in `summary`: the summary is unusable.
                    let (mut live, _) = compacted();
                    let compaction = live.compacting();
                    let panicking = policy_with(4, 2, Scripted::PanicSummary);
                    let out = live.step(
                        llm_result(&compaction.summary_call, "S1", 5),
                        Some(&panicking),
                    );
                    assert_eq!(kinds(&out), [InputReceived, LlmResult, LlmIntent]);
                    assert_eq!(intent(&out.journal[2]).messages.len(), 9);
                    assert_eq!(live.cell.conversation.view, None);
                    assert!(!holds_boom(&live.journal));

                    // A panic in `render`: the view is kept, its summary is
                    // left out of the system text.
                    let (mut live, _) = compacted();
                    let compaction = live.compacting();
                    let panicking = policy_with(4, 2, Scripted::PanicRender);
                    let out = live.step(
                        llm_result(&compaction.summary_call, "S1", 5),
                        Some(&panicking),
                    );
                    assert_eq!(
                        kinds(&out),
                        [InputReceived, LlmResult, ContextViewUpdated, LlmIntent]
                    );
                    let request = intent(&out.journal[3]);
                    assert_eq!(request.system.as_deref(), Some("Be brief."));
                    assert_eq!(texts(&request.messages), ["4", "r4", "5"]);
                    live.step(
                        llm_result(&compaction.deferred.as_ref().unwrap().call_id, "r5", 5),
                        Some(&panicking),
                    );
                    let renders = policy_with(100, 2, Scripted::PanicRender);
                    let out = live.step(say("6"), Some(&renders));
                    assert!(live.cell.conversation.view.is_some());
                    assert_eq!(intent(&out.journal[1]).system.as_deref(), Some("Be brief."));
                    assert!(!holds_boom(&live.journal));
                    assert!(!out.journal.iter().any(|env| env.kind() == InputRejected));
                });
            }

            #[test]
            fn summary_result_without_a_policy_is_unusable() {
                use Kind::*;
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                let out = live.step(llm_result(&compaction.summary_call, "S1", 5), None);
                assert_eq!(kinds(&out), [InputReceived, LlmResult, LlmIntent]);
                let request = intent(&out.journal[2]);
                assert_eq!(
                    out.journal[2].call_id,
                    Some(compaction.deferred.as_ref().unwrap().call_id.to_string())
                );
                assert_eq!(request.messages.len(), 9);
                assert_eq!(request.system.as_deref(), Some("Be brief."));
                assert_eq!(live.cell.conversation.view, None);
                live.assert_replays();
            }

            /// [`Scripted`] under another name.
            struct Renamed;

            impl crate::summariser::Summariser for Renamed {
                fn name(&self) -> &str {
                    "renamed"
                }

                fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
                    Scripted::Plain.request(previous, turns)
                }

                fn summary(&self, output: &crate::LlmOutput) -> Option<String> {
                    Scripted::Plain.summary(output)
                }

                fn render(&self, summary: &str) -> String {
                    Scripted::Plain.render(summary)
                }
            }

            #[test]
            fn summary_result_under_another_summariser_is_unusable() {
                use Kind::*;
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                assert_eq!(compaction.generator, "scripted");
                let renamed = ConversationPolicy {
                    summariser: Arc::new(Renamed),
                    ..policy(4, 2)
                };
                let out = live.step(
                    llm_result(&compaction.summary_call, "S1", 5),
                    Some(&renamed),
                );
                assert_eq!(kinds(&out), [InputReceived, LlmResult, LlmIntent]);
                let deferred_id = &compaction.deferred.as_ref().unwrap().call_id;
                assert_eq!(
                    out.journal[2].call_id.as_deref(),
                    Some(deferred_id.as_str())
                );
                let request = intent(&out.journal[2]);
                assert_eq!(request.messages.len(), 9);
                assert_eq!(request.system.as_deref(), Some("Be brief."));
                assert_eq!(
                    out.effects,
                    vec![EffectRequest::Llm {
                        call_id: deferred_id.clone(),
                        request
                    }]
                );
                assert_eq!(live.cell.conversation.view, None);
                assert!(live.cell.conversation.compacting.is_none());
                live.assert_replays();
            }

            #[test]
            fn deferred_call_failing_after_a_usable_summary_reaches_the_agent_once() {
                use Kind::*;
                let p = policy(4, 2);
                let (mut live, _) = compacted();
                let compaction = live.compacting();
                live.step(llm_result(&compaction.summary_call, "S1", 5), Some(&p));
                let view = live.cell.conversation.view.clone().expect("a view");
                assert_eq!(turn_texts(&live.cell), ["4", "r4", "5"]);

                // `Talk::on_llm_failed` retracts one turn: its record shows
                // the hook ran.
                let deferred_id = compaction.deferred.as_ref().unwrap().call_id.clone();
                let out = live.step(llm_failed(deferred_id.as_str(), "down"), Some(&p));
                assert_eq!(kinds(&out), [InputReceived, LlmFailed, ConversationChanged]);
                assert_eq!(
                    out.journal[1].call_id.as_deref(),
                    Some(deferred_id.as_str())
                );
                assert_eq!(change(&out.journal[2]), ConversationChange::Retract(1));
                assert!(out.effects.is_empty());
                assert_eq!(live.cell.conversation.call, None);
                assert!(live.cell.pending_calls.is_empty());
                assert_eq!(live.cell.conversation.view.as_ref(), Some(&view));
                assert_eq!(turn_texts(&live.cell), ["4", "r4"]);

                // A second failure is a duplicate: the hook does not run again.
                let out = live.step(llm_failed(deferred_id.as_str(), "down"), Some(&p));
                assert_eq!(kinds(&out), [DuplicateResultIgnored]);
                assert_eq!(turn_texts(&live.cell), ["4", "r4"]);

                // A later converse is accepted and reads the view.
                let out = live.step(say("6"), Some(&p));
                assert_eq!(
                    kinds(&out),
                    [
                        InputReceived,
                        LlmIntent,
                        ConversationChanged,
                        ConversationChanged
                    ]
                );
                let request = intent(&out.journal[1]);
                assert_eq!(request.system.as_deref(), Some("Be brief.\n\n[S] S1"));
                assert_eq!(texts(&request.messages), ["4", "r4", "6"]);
                assert_eq!(live.cell.conversation.view, Some(view));
                live.assert_replays();
            }

            /// Commands of [`Mix`].
            #[derive(Serialize, Deserialize)]
            enum MixCmd {
                /// `append(user(text))`, then `converse(req())`.
                Say(String),
                /// `call_tool`, `append(user(text))`, `converse(req())`,
                /// `call_llm`, then `append(user("after"))`.
                Mixed(String),
            }

            /// State of [`Mix`].
            #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
            struct MixState {
                /// The call id of its last `converse`.
                conversed: Option<CallId>,
                /// The call ids of its `call_tool` and `call_llm`.
                called: Vec<CallId>,
                /// The results it was handed: `"tool <id>"`, `"llm <id>"`
                /// or `"reply <id>"` (the result of its `converse`).
                resolved: Vec<String>,
            }

            /// Events of [`Mix`].
            #[derive(Serialize, Deserialize)]
            enum MixEvent {
                Conversed(CallId),
                Called(CallId),
                Resolved(String),
            }

            /// Test agent making a `converse` alongside other calls.
            struct Mix;

            impl Agent for Mix {
                const TYPE: &'static str = "mix";
                type State = MixState;
                type Command = MixCmd;
                type Event = MixEvent;

                fn handle(
                    state: &MixState,
                    input: Input<MixCmd>,
                    ctx: &mut Ctx,
                ) -> Decision<MixEvent> {
                    Decision::Accept(match input {
                        Input::Command(MixCmd::Say(text)) => {
                            ctx.append(Message::user(text));
                            vec![MixEvent::Conversed(ctx.converse(req()))]
                        }
                        Input::Command(MixCmd::Mixed(text)) => {
                            let tool = ctx.call_tool("lookup", &serde_json::json!({ "n": 1 }));
                            ctx.append(Message::user(text));
                            let conversed = ctx.converse(req());
                            let llm = ctx.call_llm(LlmRequest::prompt("plain", "p", 16));
                            ctx.append(Message::user("after"));
                            vec![
                                MixEvent::Called(tool),
                                MixEvent::Conversed(conversed),
                                MixEvent::Called(llm),
                            ]
                        }
                        Input::LlmResult(r) if state.conversed.as_ref() == Some(&r.call_id) => {
                            let resolved = format!("reply {}", r.call_id);
                            ctx.append(r.output.message);
                            vec![MixEvent::Resolved(resolved)]
                        }
                        Input::LlmResult(r) => {
                            vec![MixEvent::Resolved(format!("llm {}", r.call_id))]
                        }
                        Input::ToolResult(r) => {
                            vec![MixEvent::Resolved(format!("tool {}", r.call_id))]
                        }
                        Input::LateResult(_)
                        | Input::TimerFired(_)
                        | Input::HumanInput(_)
                        | Input::WaitTimedOut(_)
                        | Input::Message(_)
                        | Input::Reply(_)
                        | Input::AskTimedOut(_) => {
                            return Decision::Reject("mix takes no late result".into());
                        }
                    })
                }

                fn apply(state: &mut MixState, event: &MixEvent) {
                    match event {
                        MixEvent::Conversed(id) => state.conversed = Some(id.clone()),
                        MixEvent::Called(id) => state.called.push(id.clone()),
                        MixEvent::Resolved(what) => state.resolved.push(what.clone()),
                    }
                }
            }

            /// Steps `incoming` on `cell` under `policy`, folds the records
            /// into `cell` and adds them to `journal`.
            fn step_mix(
                cell: &mut AgentCell<Mix>,
                journal: &mut Vec<Envelope>,
                incoming: Incoming,
                policy: Option<&ConversationPolicy>,
            ) -> StepOutput {
                let out = step_with::<Mix>(&id(), cell, incoming, policy);
                for env in &out.journal {
                    apply_journal(cell, env).unwrap();
                    journal.push(env.clone());
                }
                out
            }

            fn mix(command: MixCmd) -> Incoming {
                cmd(&serde_json::to_string(&command).unwrap())
            }

            fn effect_id(effect: &EffectRequest) -> &CallId {
                match effect {
                    EffectRequest::Llm { call_id, .. }
                    | EffectRequest::Tool { call_id, .. }
                    | EffectRequest::Regenerate { call_id, .. } => call_id,
                }
            }

            /// A `converse` made between a tool call and an LLM call, with
            /// `policy` (compacting or not): the record layout, call ids
            /// derived from the seqs of their own slot records, the fold of
            /// the records equal to the live step, and each result handed
            /// to the agent for the right call.
            fn converse_among_other_calls(policy: Option<&ConversationPolicy>) {
                use Kind::*;
                let compacting = policy.is_some();
                let mut cell = AgentCell::<Mix>::default();
                let mut journal = Vec::new();
                // History: 1 r1 2 r2, never compacted (3 turns at most).
                for text in ["1", "2"] {
                    step_mix(
                        &mut cell,
                        &mut journal,
                        mix(MixCmd::Say(text.into())),
                        policy,
                    );
                    let call = cell.conversation.call.clone().unwrap().call_id;
                    let reply = llm_result(&call, &format!("r{text}"), 10);
                    step_mix(&mut cell, &mut journal, reply, policy);
                }
                assert!(journal.iter().all(|env| env.kind() != CompactionStarted));
                assert!(cell.pending_calls.is_empty());
                let history = cell.state.resolved.len();

                // The decision: tool, converse (5 turns), LLM.
                let at = cell.next_seq;
                let out = step_mix(
                    &mut cell,
                    &mut journal,
                    mix(MixCmd::Mixed("q".into())),
                    policy,
                );
                let first = at + 1;
                let derive = |seq: u64| CallId::derive(&id(), seq);
                let (tool_id, converse_id, llm_id) =
                    (derive(first), derive(first + 1), derive(first + 2));
                let expected = if compacting {
                    vec![
                        InputReceived,
                        ToolIntent,
                        CompactionStarted,
                        LlmIntent,
                        LlmIntent,
                        ConversationChanged,
                        ConversationChanged,
                        Event,
                        Event,
                        Event,
                    ]
                } else {
                    vec![
                        InputReceived,
                        ToolIntent,
                        LlmIntent,
                        LlmIntent,
                        ConversationChanged,
                        ConversationChanged,
                        ConversationChanged,
                        Event,
                        Event,
                        Event,
                    ]
                };
                assert_eq!(kinds(&out), expected);
                assert_eq!(seqs(&out), (at..at + 10).collect::<Vec<_>>());
                // Every slot record names the call derived from its own seq.
                for env in &out.journal {
                    if matches!(env.kind(), ToolIntent | LlmIntent | CompactionStarted) {
                        assert_eq!(env.call_id.as_ref(), Some(&derive(env.seq).to_string()));
                    } else {
                        assert_eq!(env.call_id, None, "{:?}", env.kind());
                    }
                }
                assert_eq!(
                    cell.state.called,
                    [tool_id.clone(), llm_id.clone()],
                    "the agent got the ids of its calls"
                );
                assert_eq!(cell.state.conversed.as_ref(), Some(&converse_id));
                assert_eq!(intent(&out.journal[3]).model, "plain");
                let conversation = &cell.conversation;
                let summary_id = derive(first + 3);
                let (effect_ids, upto) = if compacting {
                    let compaction: Compaction =
                        serde_json::from_slice(&out.journal[2].payload).unwrap();
                    assert_eq!(compaction.summary_call, summary_id);
                    assert_eq!(compaction.deferred.as_ref().unwrap().call_id, converse_id);
                    assert_eq!(compaction.deferred.as_ref().unwrap().upto_seq, first + 4);
                    assert_eq!(compaction.cut_seq, conversation.turns[1].seq);
                    let summary = intent(&out.journal[4]);
                    assert_eq!(texts(&summary.messages), ["None|1|r1"]);
                    assert_eq!(
                        change(&out.journal[5]),
                        ConversationChange::Append(Message::user("q"))
                    );
                    assert_eq!(out.journal[5].seq, first + 4);
                    assert_eq!(conversation.compacting.as_ref(), Some(&compaction));
                    (vec![&tool_id, &llm_id, &summary_id], first + 4)
                } else {
                    let request = intent(&out.journal[2]);
                    assert_eq!(texts(&request.messages), ["1", "r1", "2", "r2", "q"]);
                    assert_eq!(
                        change(&out.journal[4]),
                        ConversationChange::Append(Message::user("q"))
                    );
                    assert_eq!(out.journal[4].seq, first + 3);
                    assert_eq!(
                        change(&out.journal[5]),
                        ConversationChange::Call(ConversationCall {
                            call_id: converse_id.clone(),
                            upto_seq: first + 3,
                        })
                    );
                    assert!(matches!(
                        &out.effects[1],
                        EffectRequest::Llm { request: sent, .. } if *sent == request
                    ));
                    (vec![&tool_id, &converse_id, &llm_id], first + 3)
                };
                assert_eq!(
                    out.effects.iter().map(effect_id).collect::<Vec<_>>(),
                    effect_ids
                );
                assert!(matches!(&out.effects[0], EffectRequest::Tool { .. }));
                assert_eq!(
                    conversation.call,
                    Some(ConversationCall {
                        call_id: converse_id.clone(),
                        upto_seq: upto,
                    })
                );
                assert_eq!(turn_texts(&cell), ["1", "r1", "2", "r2", "q", "after"]);
                let pending: Vec<&CallId> = cell.pending_calls.keys().collect();
                let mut sent = effect_ids.clone();
                sent.sort();
                assert_eq!(pending, sent, "the pending calls are the effects");
                let replay = |journal: &[Envelope]| {
                    let mut replayed = AgentCell::<Mix>::default();
                    for env in journal {
                        apply_journal(&mut replayed, env).unwrap();
                    }
                    replayed
                };
                assert_eq!(replay(&journal), cell);

                // The results, out of call order.
                step_mix(
                    &mut cell,
                    &mut journal,
                    llm_result(&llm_id, "plain", 99),
                    policy,
                );
                assert_eq!(
                    cell.conversation.last_input_tokens, 10,
                    "not a conversation reply"
                );
                if compacting {
                    let out = step_mix(
                        &mut cell,
                        &mut journal,
                        llm_result(&summary_id, "S", 5),
                        policy,
                    );
                    assert_eq!(
                        kinds(&out),
                        [InputReceived, LlmResult, ContextViewUpdated, LlmIntent]
                    );
                    assert_eq!(
                        out.journal[3].call_id.as_ref(),
                        Some(&converse_id.to_string())
                    );
                    let deferred = intent(&out.journal[3]);
                    assert_eq!(texts(&deferred.messages), ["2", "r2", "q"]);
                    assert_eq!(deferred.system.as_deref(), Some("Be brief.\n\n[S] S"));
                    assert_eq!(
                        cell.state.resolved[history..],
                        [format!("llm {llm_id}")],
                        "the agent saw the summary"
                    );
                }
                step_mix(
                    &mut cell,
                    &mut journal,
                    tool_ok(tool_id.as_str(), r#"{"ok":true}"#),
                    policy,
                );
                step_mix(
                    &mut cell,
                    &mut journal,
                    llm_result(&converse_id, "rq", 70),
                    policy,
                );
                assert_eq!(
                    cell.state.resolved[history..],
                    [
                        format!("llm {llm_id}"),
                        format!("tool {tool_id}"),
                        format!("reply {converse_id}"),
                    ]
                );
                assert!(cell.pending_calls.is_empty());
                assert_eq!(cell.conversation.call, None);
                assert_eq!(cell.conversation.last_input_tokens, 70);
                assert_eq!(turn_texts(&cell).last().map(String::as_str), Some("rq"));
                assert_eq!(replay(&journal), cell);
            }

            #[test]
            fn converse_among_other_calls_without_a_policy() {
                converse_among_other_calls(None);
            }

            #[test]
            fn converse_among_other_calls_compacted() {
                converse_among_other_calls(Some(&policy(4, 2)));
            }

            #[test]
            fn erase_during_compaction_leaves_no_view_and_no_deferred_call() {
                let (mut live, _) = compacted();
                assert!(live.cell.conversation.compacting.is_some());
                assert!(live.cell.conversation.call.is_some());
                let erase = Incoming {
                    kind: IncomingKind::Erase { allowed: true },
                    ..cmd("null")
                };
                let out = live.step(erase, Some(&policy(4, 2)));
                assert_eq!(kinds(&out), [Kind::Erased]);
                assert_eq!(live.cell.conversation, Conversation::default());
                assert!(live.cell.pending_calls.is_empty());
                live.assert_replays();
            }

            #[test]
            fn replay_of_a_compacting_journal_matches() {
                let p = policy(4, 2);
                let (mut live, _) = compacted();
                live.assert_replays();
                let first = live.compacting();
                live.step(talk(TalkCmd::Note("late".into())), Some(&p));
                live.step(llm_result(&first.summary_call, "S1", 5), Some(&p));
                live.assert_replays();
                live.step(
                    llm_result(&first.deferred.as_ref().unwrap().call_id, "r5", 10),
                    Some(&p),
                );
                live.round("6", 10, &policy(100, 2));
                // Turns 4 r4 5 late r5 6 r6 7: compacts again, folding in S1.
                let out = live.step(say("7"), Some(&p));
                assert_eq!(out.journal[1].kind(), Kind::CompactionStarted);
                assert_eq!(
                    texts(&intent(&out.journal[2]).messages),
                    [r#"Some("S1")|4|r4|5|late|r5"#]
                );
                live.assert_replays();
                let second = live.compacting();
                live.step(llm_result(&second.summary_call, "S2", 5), Some(&p));
                assert_eq!(live.cell.conversation.view.as_ref().unwrap().version, 2);
                live.step(
                    llm_result(&second.deferred.as_ref().unwrap().call_id, "r7", 10),
                    Some(&p),
                );
                live.round("8", 10, &policy(100, 2));
                let out = live.step(say("9"), Some(&p));
                assert_eq!(out.journal[1].kind(), Kind::CompactionStarted);
                let third = live.compacting();
                live.step(llm_failed(third.summary_call.as_str(), "x"), Some(&p));
                live.assert_replays();
                assert_eq!(live.cell.conversation.view.as_ref().unwrap().summary, "S2");
            }

            /// Regeneration: the `regenerate` order, the pending
            /// regeneration and its outcome.
            mod regeneration {
                use super::*;
                use crate::conversation::Regeneration;
                use crate::test_support::policy2;

                /// An order to regenerate with `generator`.
                fn regenerate(generator: Option<&str>) -> Incoming {
                    Incoming {
                        kind: IncomingKind::Regenerate {
                            generator: generator.map(str::to_owned),
                        },
                        payload: Vec::new(),
                        codec: TEXT_CODEC.into(),
                        ..cmd("null")
                    }
                }

                /// [`compacted`] with the summary `S1` and the deferred
                /// call's reply `r5`: view version 1 covering up to the
                /// returned seq, turns 4 r4 5 r5, no call pending.
                fn viewed() -> (Live, u64) {
                    let p = policy(4, 2);
                    let (mut live, _) = compacted();
                    let compaction = live.compacting();
                    live.step(llm_result(&compaction.summary_call, "S1", 5), Some(&p));
                    let deferred = compaction.deferred.as_ref().unwrap();
                    live.step(llm_result(&deferred.call_id, "r5", 10), Some(&p));
                    assert!(live.cell.pending_calls.is_empty());
                    assert_eq!(live.cell.conversation.view.as_ref().unwrap().version, 1);
                    assert_eq!(turn_texts(&live.cell), ["4", "r4", "5", "r5"]);
                    (live, compaction.cut_seq)
                }

                /// The regeneration in progress.
                fn regenerating(live: &Live) -> (CallId, Regeneration) {
                    let (call, regeneration) = live.cell.regenerating().expect("a regeneration");
                    (call.clone(), regeneration.clone())
                }

                fn assert_rejected(out: &StepOutput, reason: &str) {
                    assert_eq!(kinds(out), [Kind::InputRejected], "{reason}");
                    assert_eq!(out.journal[0].reason.as_deref(), Some(reason));
                    assert!(out.effects.is_empty() && out.outputs.is_empty());
                }

                #[test]
                fn regenerate_journals_a_start_and_one_effect() {
                    use Kind::*;
                    let (mut live, c) = viewed();
                    let replies = live.cell.state.replies;
                    let out = live.step(regenerate(None), Some(&policy(4, 2)));
                    assert_eq!(kinds(&out), [InputReceived, CompactionStarted]);
                    let input = &out.journal[0];
                    assert_eq!(input.call_id, None);
                    let call = CallId::derive(&id(), input.seq);
                    let started = &out.journal[1];
                    assert_eq!(started.call_id.as_deref(), Some(call.as_str()));
                    let compaction: Compaction = serde_json::from_slice(&started.payload).unwrap();
                    assert_eq!(
                        compaction,
                        Compaction {
                            summary_call: call.clone(),
                            cut_seq: c,
                            generator: "scripted".into(),
                            deferred: None,
                        }
                    );
                    let regeneration = Regeneration {
                        cut_seq: c,
                        generator: "scripted".into(),
                    };
                    assert_eq!(
                        out.effects,
                        vec![EffectRequest::Regenerate {
                            call_id: call.clone(),
                            regeneration: regeneration.clone(),
                        }]
                    );
                    assert!(out.outputs.is_empty());
                    assert_eq!(live.cell.regenerating(), Some((&call, &regeneration)));
                    let conversation = &live.cell.conversation;
                    assert!(conversation.compacting.is_none() && conversation.call.is_none());
                    assert_eq!(conversation.view.as_ref().unwrap().version, 1);
                    assert_eq!(live.cell.state.replies, replies);
                    live.assert_replays();
                }

                #[test]
                fn regenerate_order_id_is_checked_and_remembered() {
                    let with_id = |incoming: Incoming, id: &str| Incoming {
                        command_id: Some(id.to_owned()),
                        ..incoming
                    };
                    let p = policy(4, 2);
                    let (mut live, _) = viewed();
                    live.step(with_id(talk(TalkCmd::Note("6".into())), "x"), Some(&p));
                    let order = |id| with_id(regenerate(None), id);
                    assert_rejected(&live.step(order("x"), Some(&p)), "duplicate_command");
                    assert_rejected(&live.step(order("bad\n"), Some(&p)), "command_id_invalid");
                    assert_eq!(live.cell.regenerating(), None);
                    assert_eq!(live.cell.seen.len(), 1);
                    // An order refused for another reason keeps that reason.
                    let unknown = with_id(regenerate(Some("nobody")), "bad\n");
                    assert_rejected(&live.step(unknown, Some(&p)), "unknown_generator");
                    let out = live.step(order("y"), Some(&p));
                    assert_eq!(kinds(&out), [Kind::InputReceived, Kind::CompactionStarted]);
                    assert!(live.cell.seen.contains_key("y"));
                    live.assert_replays();
                }

                #[test]
                fn regenerate_with_named_generator() {
                    let (mut live, c) = viewed();
                    let out = live.step(regenerate(Some("other")), Some(&policy2(4, 2)));
                    let compaction: Compaction =
                        serde_json::from_slice(&out.journal[1].payload).unwrap();
                    assert_eq!(compaction.generator, "other");
                    assert_eq!(
                        regenerating(&live).1,
                        Regeneration {
                            cut_seq: c,
                            generator: "other".into()
                        }
                    );
                    live.assert_replays();
                }

                #[test]
                fn regenerate_without_view_is_rejected() {
                    let mut live = Live::new();
                    live.round("1", 10, &policy(100, 2));
                    let out = live.step(regenerate(None), Some(&policy(4, 2)));
                    assert_rejected(&out, "no_view");
                    let out = live.step(regenerate(Some("other")), Some(&policy2(4, 2)));
                    assert_rejected(&out, "no_view");
                    assert!(live.cell.regenerating().is_none());
                    assert_eq!(RejectReason::NoView.as_str(), "no_view");
                    live.assert_replays();
                }

                #[test]
                fn regenerate_unknown_generator_is_rejected() {
                    let (mut live, _) = viewed();
                    let out = live.step(regenerate(Some("nope")), Some(&policy2(4, 2)));
                    assert_rejected(&out, "unknown_generator");
                    let out = live.step(regenerate(Some("other")), Some(&policy(4, 2)));
                    assert_rejected(&out, "unknown_generator");
                    // Without a policy no summariser is known.
                    let out = live.step(regenerate(None), None);
                    assert_rejected(&out, "unknown_generator");
                    let out = live.step(regenerate(Some("scripted")), None);
                    assert_rejected(&out, "unknown_generator");
                    assert!(live.cell.regenerating().is_none());
                    // The generator is checked before the view.
                    let out = Live::new().step(regenerate(Some("nope")), Some(&policy(4, 2)));
                    assert_rejected(&out, "unknown_generator");
                    assert_eq!(RejectReason::UnknownGenerator.as_str(), "unknown_generator");
                    live.assert_replays();
                }

                #[test]
                fn regenerate_during_compaction_is_rejected() {
                    let p = policy(4, 2);
                    let (mut live, _) = viewed();
                    live.round("6", 10, &policy(100, 2));
                    let out = live.step(say("7"), Some(&p));
                    assert_eq!(out.journal[1].kind(), Kind::CompactionStarted);
                    let compacting = live.compacting();
                    let out = live.step(regenerate(None), Some(&p));
                    assert_rejected(&out, "compaction_running");
                    assert!(live.cell.regenerating().is_none());
                    assert_eq!(live.cell.conversation.compacting, Some(compacting));
                    assert_eq!(
                        RejectReason::CompactionRunning.as_str(),
                        "compaction_running"
                    );
                    live.assert_replays();
                }

                #[test]
                fn regenerate_during_regeneration_is_rejected() {
                    let (mut live, _) = viewed();
                    live.step(regenerate(None), Some(&policy2(4, 2)));
                    let first = regenerating(&live);
                    let out = live.step(regenerate(Some("other")), Some(&policy2(4, 2)));
                    assert_rejected(&out, "compaction_running");
                    assert_eq!(regenerating(&live), first);
                    assert_eq!(live.cell.pending_calls.len(), 1);
                    live.assert_replays();
                }

                #[test]
                fn regeneration_result_updates_the_view() {
                    use Kind::*;
                    let p = policy(4, 2);
                    let (mut live, c) = viewed();
                    live.step(regenerate(None), Some(&p));
                    let (call, _) = regenerating(&live);
                    let turns = live.cell.conversation.turns.clone();
                    let replies = live.cell.state.replies;
                    let out = live.step(llm_result(&call, "NEW", 5), Some(&p));
                    assert_eq!(kinds(&out), [InputReceived, LlmResult, ContextViewUpdated]);
                    assert_eq!(out.journal[0].call_id.as_deref(), Some(call.as_str()));
                    assert!(out.journal[0].payload.is_empty());
                    assert_eq!(out.journal[1].call_id.as_deref(), Some(call.as_str()));
                    let update: ViewUpdate =
                        serde_json::from_slice(&out.journal[2].payload).unwrap();
                    assert_eq!(
                        update,
                        ViewUpdate {
                            version: 2,
                            generator: "scripted".into(),
                            covers_up_to: c,
                            summary: "NEW".into(),
                            call_id: call.clone(),
                        }
                    );
                    assert!(out.effects.is_empty() && out.outputs.is_empty());
                    let cell = &live.cell;
                    assert_eq!(
                        cell.conversation.view,
                        Some(ContextView {
                            version: 2,
                            generator: "scripted".into(),
                            covers_up_to: c,
                            summary: "NEW".into(),
                        })
                    );
                    assert_eq!(cell.conversation.turns, turns);
                    assert_eq!(cell.state.replies, replies);
                    assert!(cell.pending_calls.is_empty());
                    assert!(cell.regenerating().is_none());
                    live.assert_replays();
                }

                /// Regenerates with `start`, steps `answer` for it with
                /// `finish`, and checks that the view did not change.
                fn assert_view_left(
                    start: (Option<&str>, &ConversationPolicy),
                    answer: impl FnOnce(&CallId) -> Incoming,
                    answer_kind: Kind,
                    finish: Option<&ConversationPolicy>,
                ) {
                    let (mut live, _) = viewed();
                    let view = live.cell.conversation.view.clone();
                    live.step(regenerate(start.0), Some(start.1));
                    let (call, _) = regenerating(&live);
                    let out = live.step(answer(&call), finish);
                    assert_eq!(kinds(&out), [Kind::InputReceived, answer_kind]);
                    assert!(out.effects.is_empty() && out.outputs.is_empty());
                    assert_eq!(live.cell.conversation.view, view);
                    assert!(live.cell.pending_calls.is_empty());
                    assert_eq!(count(&live.journal, Kind::ContextViewUpdated), 1);
                    live.assert_replays();
                }

                #[test]
                fn regeneration_failure_leaves_view() {
                    let p = policy(4, 2);
                    assert_view_left(
                        (None, &p),
                        |call| llm_failed(call.as_str(), "provider_failed"),
                        Kind::LlmFailed,
                        Some(&p),
                    );
                }

                #[test]
                fn regeneration_unusable_result_leaves_view() {
                    let p = policy(4, 2);
                    assert_view_left(
                        (None, &p),
                        |call| llm_result(call, "", 5),
                        Kind::LlmResult,
                        Some(&p),
                    );
                    assert_view_left(
                        (None, &p),
                        |call| summary_output(call, "NEW", crate::StopReason::MaxTokens),
                        Kind::LlmResult,
                        Some(&p),
                    );
                }

                #[test]
                fn result_under_unregistered_generator_leaves_view() {
                    let p2 = policy2(4, 2);
                    let answer = |call: &CallId| llm_result(call, "NEW", 5);
                    let p = policy(4, 2);
                    assert_view_left((Some("other"), &p2), answer, Kind::LlmResult, Some(&p));
                    assert_view_left((Some("other"), &p2), answer, Kind::LlmResult, None);
                }

                #[test]
                fn duplicate_regeneration_result_is_ignored() {
                    let p = policy(4, 2);
                    let (mut live, _) = viewed();
                    live.step(regenerate(None), Some(&p));
                    let (call, _) = regenerating(&live);
                    live.step(llm_result(&call, "NEW", 5), Some(&p));
                    let out = live.step(llm_result(&call, "NEWER", 5), Some(&p));
                    assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
                    assert!(out.effects.is_empty());
                    let out = live.step(llm_failed(call.as_str(), "x"), Some(&p));
                    assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
                    assert_eq!(count(&live.journal, Kind::ContextViewUpdated), 2);
                    let view = live.cell.conversation.view.as_ref().unwrap();
                    assert_eq!((view.version, view.summary.as_str()), (2, "NEW"));
                    live.assert_replays();
                }

                #[test]
                fn converse_during_regeneration_is_not_compacted() {
                    use Kind::*;
                    let p = policy2(4, 2);
                    let (mut live, _) = viewed();
                    live.step(regenerate(Some("other")), Some(&p));
                    let (regeneration, _) = regenerating(&live);
                    // Five turns are over the trigger of four.
                    let out = live.step(say("6"), Some(&p));
                    assert_eq!(
                        kinds(&out),
                        [
                            InputReceived,
                            LlmIntent,
                            ConversationChanged,
                            ConversationChanged
                        ]
                    );
                    let request = intent(&out.journal[1]);
                    assert_eq!(texts(&request.messages), ["4", "r4", "5", "r5", "6"]);
                    assert_eq!(request.system.as_deref(), Some("Be brief.\n\n[S] S1"));
                    assert!(live.cell.conversation.compacting.is_none());
                    let call = live.call();
                    live.step(llm_result(&call, "r6", 10), Some(&p));
                    live.step(llm_result(&regeneration, "NEW", 5), Some(&p));
                    let view = live.cell.conversation.view.clone().unwrap();
                    assert_eq!((view.generator.as_str(), view.version), ("other", 2));

                    // The regeneration over, the next converse compacts with
                    // the policy's own summariser.
                    let out = live.step(say("7"), Some(&p));
                    assert_eq!(out.journal[1].kind(), CompactionStarted);
                    assert_eq!(live.compacting().generator, "scripted");
                    assert_eq!(
                        texts(&intent(&out.journal[2]).messages),
                        [r#"Some("NEW")|4|r4|5|r5"#]
                    );
                    live.assert_replays();
                }

                /// [`viewed`], regenerated by `other` with [`policy2`]: view
                /// version 2 by `other`, summary `NEW`, nothing pending.
                fn regenerated_by_other() -> Live {
                    let (mut live, _) = viewed();
                    live.step(regenerate(Some("other")), Some(&policy2(4, 2)));
                    let (call, _) = regenerating(&live);
                    live.step(llm_result(&call, "NEW", 5), Some(&policy2(4, 2)));
                    let view = live.cell.conversation.view.as_ref().unwrap();
                    assert_eq!((view.generator.as_str(), view.version), ("other", 2));
                    assert!(live.cell.pending_calls.is_empty());
                    live
                }

                /// The system text of the conversation call `out` starts
                /// (its intent is the second record).
                fn system_of(out: &StepOutput) -> String {
                    assert_eq!(out.journal[1].kind(), Kind::LlmIntent);
                    intent(&out.journal[1]).system.unwrap_or_default()
                }

                #[test]
                fn regenerated_view_is_rendered_by_its_generator() {
                    let mut live = regenerated_by_other();
                    // Not compacted: the view goes into the call as it is.
                    let out = live.step(say("6"), Some(&policy2(100, 2)));
                    let system = system_of(&out);
                    assert!(system.contains("[O] NEW"), "{system}");
                    assert!(!system.contains("[S] "), "{system}");
                    let call = live.call();
                    live.step(llm_result(&call, "r6", 10), Some(&policy2(100, 2)));
                    live.assert_replays();

                    // A live compaction writes the next view with the
                    // policy's own summariser, which then renders it.
                    let p = policy2(4, 2);
                    let out = live.step(say("7"), Some(&p));
                    assert_eq!(out.journal[1].kind(), Kind::CompactionStarted);
                    let compaction = live.compacting();
                    assert_eq!(compaction.generator, "scripted");
                    let out = live.step(llm_result(&compaction.summary_call, "S3", 5), Some(&p));
                    let view = live.cell.conversation.view.as_ref().unwrap();
                    assert_eq!((view.generator.as_str(), view.version), ("scripted", 3));
                    let deferred = out
                        .journal
                        .iter()
                        .find(|env| env.kind() == Kind::LlmIntent)
                        .expect("the deferred call");
                    let system = intent(deferred).system.unwrap_or_default();
                    assert!(system.contains("[S] S3"), "{system}");
                    assert!(!system.contains("[O] "), "{system}");
                    let deferred = compaction.deferred.as_ref().unwrap();
                    live.step(llm_result(&deferred.call_id, "r7", 10), Some(&p));
                    let out = live.step(say("8"), Some(&policy2(100, 2)));
                    let system = system_of(&out);
                    assert!(system.contains("[S] S3"), "{system}");
                    assert!(!system.contains("[O] "), "{system}");
                    live.assert_replays();
                }

                #[test]
                fn view_of_an_unregistered_generator_is_rendered_by_the_policy() {
                    let mut live = regenerated_by_other();
                    // `policy` does not register `other`: its own renders.
                    let out = live.step(say("6"), Some(&policy(100, 2)));
                    let system = system_of(&out);
                    assert!(system.contains("[S] NEW"), "{system}");
                    assert!(!system.contains("[O] "), "{system}");
                    live.assert_replays();
                }

                #[test]
                fn erase_during_regeneration() {
                    let p = policy(4, 2);
                    let (mut live, _) = viewed();
                    live.step(regenerate(None), Some(&p));
                    let (call, _) = regenerating(&live);
                    let erase = Incoming {
                        kind: IncomingKind::Erase { allowed: true },
                        ..cmd("null")
                    };
                    let out = live.step(erase, Some(&p));
                    assert_eq!(kinds(&out), [Kind::Erased]);
                    assert!(live.cell.pending_calls.is_empty());
                    assert!(live.cell.regenerating().is_none());
                    assert_eq!(live.cell.conversation, Conversation::default());
                    live.assert_replays();
                    let out =
                        step_with::<Talk>(&id(), &live.cell, llm_result(&call, "NEW", 5), Some(&p));
                    assert_eq!(kinds(&out), [Kind::DuplicateResultIgnored]);
                    assert!(out.effects.is_empty());
                }

                #[test]
                fn regeneration_replays() {
                    let p = policy2(4, 2);
                    // Success, with a conversation call in between.
                    let (mut live, _) = viewed();
                    live.step(regenerate(Some("other")), Some(&p));
                    live.assert_replays();
                    let (regeneration, _) = regenerating(&live);
                    live.step(say("6"), Some(&p));
                    live.assert_replays();
                    let call = live.call();
                    live.step(llm_result(&call, "r6", 10), Some(&p));
                    live.step(llm_result(&regeneration, "NEW", 5), Some(&p));
                    assert_eq!(live.cell.conversation.view.as_ref().unwrap().version, 2);
                    live.assert_replays();

                    // Failure.
                    let (mut live, _) = viewed();
                    live.step(regenerate(None), Some(&p));
                    let (regeneration, _) = regenerating(&live);
                    live.step(llm_failed(regeneration.as_str(), "x"), Some(&p));
                    assert_eq!(live.cell.conversation.view.as_ref().unwrap().version, 1);
                    live.assert_replays();
                }

                #[test]
                fn summariser_panic_in_regeneration_result() {
                    with_boom_silenced(|| {
                        let panicking = policy_with(4, 2, Scripted::PanicSummary);
                        let (mut live, _) = viewed();
                        let view = live.cell.conversation.view.clone();
                        let out = live.step(regenerate(None), Some(&panicking));
                        assert_eq!(out.effects.len(), 1);
                        let (call, _) = regenerating(&live);
                        let out = live.step(llm_result(&call, "NEW", 5), Some(&panicking));
                        assert_eq!(kinds(&out), [Kind::InputReceived, Kind::LlmResult]);
                        assert_eq!(live.cell.conversation.view, view);
                        assert!(live.cell.pending_calls.is_empty());
                        live.assert_replays();
                    });
                }

                #[test]
                fn debug_of_regeneration_prints_no_content() {
                    const MARK: &str = "SECRET-MARKER";
                    let p = policy(4, 2);
                    let (mut live, _) = viewed();
                    live.step(talk(TalkCmd::Note(MARK.into())), Some(&p));
                    live.step(regenerate(None), Some(&p));
                    let (call, _) = regenerating(&live);
                    live.step(llm_result(&call, MARK, 5), Some(&p));
                    assert_eq!(live.cell.conversation.view.as_ref().unwrap().summary, MARK);

                    // A second regeneration, with the marker in a turn and in
                    // the summary of the view it rebuilds.
                    let out = live.step(regenerate(None), Some(&p));
                    let started: Compaction =
                        serde_json::from_slice(&out.journal[1].payload).unwrap();
                    assert!(
                        live.cell
                            .pending_calls
                            .values()
                            .all(|pending| matches!(pending, PendingCall::Regenerate(_)))
                    );
                    let during = format!("{:?}", live.cell);
                    let (call, _) = regenerating(&live);
                    let out = live.step(llm_result(&call, MARK, 5), Some(&p));
                    let update: ViewUpdate =
                        serde_json::from_slice(&out.journal[2].payload).unwrap();
                    assert_eq!(update.summary, MARK);
                    for text in [
                        during,
                        format!("{started:?}"),
                        format!("{update:?}"),
                        format!("{:?}", live.cell),
                    ] {
                        assert!(!text.contains(MARK), "{text}");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    use crate::agent::{Decision, Input};
    use crate::schema::SchemaError;
    use crate::test_support::{BOOM, with_boom_silenced};
    use serde_json::{Value, json};
    use std::sync::Mutex;

    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
    struct Total {
        total: i64,
    }

    #[derive(Serialize, Deserialize)]
    enum Ev {
        Added { amount: i64, source: String },
    }

    type Upcast = fn(u32, Value) -> Result<Value, SchemaError>;

    fn legacy_source(_: u32, mut v: Value) -> Result<Value, SchemaError> {
        v["Added"]["source"] = json!("legacy");
        Ok(v)
    }

    /// An agent at `VERSION` with the given upcaster.
    struct Versioned<const VERSION: u32, const KIND: u8>;

    // KIND selects the upcaster: 0 default, 1 legacy_source, 2 panic, 3 error,
    // 4 wrong shape.
    fn upcaster(kind: u8) -> Option<Upcast> {
        match kind {
            0 => None,
            1 => Some(legacy_source),
            2 => Some(|_, _| panic!("{BOOM}")),
            3 => Some(|_, _| Err(SchemaError::new("no source"))),
            _ => Some(|_, _| Ok(Value::String("SECRET-MARKER".into()))),
        }
    }

    impl<const VERSION: u32, const KIND: u8> Agent for Versioned<VERSION, KIND> {
        const TYPE: &'static str = "versioned";
        const SCHEMA_VERSION: u32 = VERSION;
        type State = Total;
        type Command = ();
        type Event = Ev;
        fn handle(_: &Total, _: Input<()>, _: &mut Ctx) -> Decision<Ev> {
            Decision::Accept(vec![])
        }
        fn apply(state: &mut Total, event: &Ev) {
            let Ev::Added { amount, .. } = event;
            state.total += amount;
        }
        fn upcast_event(from: u32, event: Value) -> Result<Value, SchemaError> {
            match upcaster(KIND) {
                Some(f) => f(from, event),
                None => Ok(event),
            }
        }
    }

    type V2 = Versioned<2, 1>;
    type V2NoHooks = Versioned<2, 0>;
    type V2PanicUpcast = Versioned<2, 2>;
    type V2ErrUpcast = Versioned<2, 3>;
    type V2WrongShape = Versioned<2, 4>;

    fn record_v(version: u32, seq: u64, kind: Kind, payload: &[u8]) -> Envelope {
        Envelope {
            schema_version: version,
            agent_id: "acct-1".into(),
            seq,
            kind: kind as i32,
            cause: Some(Cause {
                topic: "truso.versioned.commands".into(),
                partition: 0,
                offset: 7,
            }),
            timestamp_ms: 0,
            trace_id: vec![],
            span_id: vec![],
            payload: payload.to_vec(),
            payload_codec: JsonCodec::NAME.into(),
            command_id: None,
            encryption: None,
            call_id: Some("acct-1:1".into()),
            reason: None,
            blob: None,
            peer: None,
        }
    }

    const V1_EVENT: &[u8] = br#"{"Added":{"amount":5}}"#;
    const V2_EVENT: &[u8] = br#"{"Added":{"amount":5,"source":"legacy"}}"#;

    #[test]
    fn old_event_with_an_upcaster_folds_like_the_new_event() {
        let mut old = AgentCell::<V2>::default();
        apply_journal(&mut old, &record_v(1, 1, Kind::Event, V1_EVENT)).unwrap();
        let mut new = AgentCell::<V2>::default();
        apply_journal(&mut new, &record_v(2, 1, Kind::Event, V2_EVENT)).unwrap();
        assert_eq!(old.state, Total { total: 5 });
        assert_eq!(old.state, new.state);
    }

    #[test]
    fn old_event_without_an_upcaster_fails_closed() {
        let mut cell = AgentCell::<V2NoHooks>::default();
        let before = cell.clone();
        let err = apply_journal(&mut cell, &record_v(1, 1, Kind::Event, V1_EVENT));
        assert!(matches!(err, Err(ReplayError::Decode(_))), "{err:?}");
        assert_eq!(cell, before);
    }

    #[test]
    fn newer_record_is_refused_before_the_seq_check() {
        let env = record_v(3, 7, Kind::Event, V2_EVENT);
        let mut cell = AgentCell::<V2>::default();
        let err = apply_journal(&mut cell, &env).unwrap_err();
        assert!(
            matches!(err, ReplayError::NewerSchema { found: 3, node: 2 }),
            "{err:?}"
        );
        let err = skip_journal(&mut cell, &env).unwrap_err();
        assert!(
            matches!(err, ReplayError::NewerSchema { found: 3, node: 2 }),
            "{err:?}"
        );
        assert_eq!(cell, AgentCell::<V2>::default());
    }

    #[test]
    fn newer_record_of_every_kind_is_refused() {
        for n in 1..=26 {
            let kind = Kind::try_from(n).unwrap();
            if kind == Kind::Unspecified {
                continue;
            }
            let env = record_v(3, 1, kind, V2_EVENT);
            for result in [
                apply_journal(&mut AgentCell::<V2>::default(), &env),
                skip_journal(&mut AgentCell::<V2>::default(), &env),
            ] {
                assert!(
                    matches!(result, Err(ReplayError::NewerSchema { found: 3, node: 2 })),
                    "{kind:?}: {result:?}"
                );
            }
        }
    }

    #[test]
    fn panicking_upcaster_is_an_upcast_error() {
        let mut cell = AgentCell::<V2PanicUpcast>::default();
        let before = cell.clone();
        let err =
            with_boom_silenced(|| apply_journal(&mut cell, &record_v(1, 1, Kind::Event, V1_EVENT)));
        assert!(
            matches!(
                err,
                Err(ReplayError::Upcast {
                    from: 1,
                    reason: "the hook panicked"
                })
            ),
            "{err:?}"
        );
        assert_eq!(cell, before);
    }

    #[test]
    fn upcaster_error_carries_the_static_reason() {
        let mut cell = AgentCell::<V2ErrUpcast>::default();
        let err = apply_journal(&mut cell, &record_v(1, 1, Kind::Event, V1_EVENT));
        assert!(
            matches!(
                err,
                Err(ReplayError::Upcast {
                    from: 1,
                    reason: "no source"
                })
            ),
            "{err:?}"
        );
        assert_eq!(cell, AgentCell::default());
    }

    #[test]
    fn upcaster_returning_the_wrong_shape_is_a_decode_error_without_content() {
        let mut cell = AgentCell::<V2WrongShape>::default();
        let err = apply_journal(&mut cell, &record_v(1, 1, Kind::Event, V1_EVENT)).unwrap_err();
        assert!(matches!(err, ReplayError::Decode(_)), "{err:?}");
        assert!(err.to_string().contains("after the upcast"), "{err}");
        assert!(!err.to_string().contains("SECRET-MARKER"), "{err}");
        assert!(!format!("{err:?}").contains("SECRET-MARKER"), "{err:?}");
    }

    static SEEN: Mutex<Vec<u32>> = Mutex::new(Vec::new());

    struct Recording;

    impl Agent for Recording {
        const TYPE: &'static str = "recording";
        const SCHEMA_VERSION: u32 = 3;
        type State = Total;
        type Command = ();
        type Event = Ev;
        fn handle(_: &Total, _: Input<()>, _: &mut Ctx) -> Decision<Ev> {
            Decision::Accept(vec![])
        }
        fn apply(state: &mut Total, event: &Ev) {
            let Ev::Added { amount, .. } = event;
            state.total += amount;
        }
        fn upcast_event(from: u32, event: Value) -> Result<Value, SchemaError> {
            SEEN.lock().unwrap().push(from);
            legacy_source(from, event)
        }
    }

    #[test]
    fn hook_is_called_once_with_the_written_version() {
        SEEN.lock().unwrap().clear();
        let mut cell = AgentCell::<Recording>::default();
        apply_journal(&mut cell, &record_v(1, 1, Kind::Event, V1_EVENT)).unwrap();
        assert_eq!(*SEEN.lock().unwrap(), [1]);
        assert_eq!(cell.state.total, 5);
    }

    #[test]
    fn pending_intents_of_an_older_version_fold_without_a_hook() {
        let llm = serde_json::to_vec(&LlmRequest::prompt("m", "hi", 1)).unwrap();
        let tool = serde_json::to_vec(&ToolRequest {
            tool: "t".into(),
            args: json!({}),
        })
        .unwrap();
        let mut cell = AgentCell::<V2PanicUpcast>::default();
        let mut llm_env = record_v(1, 1, Kind::LlmIntent, &llm);
        llm_env.call_id = Some("acct-1:1".into());
        let mut tool_env = record_v(1, 2, Kind::ToolIntent, &tool);
        tool_env.call_id = Some("acct-1:2".into());
        apply_journal(&mut cell, &llm_env).unwrap();
        apply_journal(&mut cell, &tool_env).unwrap();
        assert_eq!(cell.pending_calls.len(), 2);
    }

    #[derive(Serialize, Deserialize)]
    struct Big {
        n: u128,
    }

    /// The state of [`BigAgent`]: the last `n` folded, whole.
    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
    struct BigState {
        n: u128,
    }

    struct BigAgent<const VERSION: u32>;

    impl<const VERSION: u32> Agent for BigAgent<VERSION> {
        const TYPE: &'static str = "big";
        const SCHEMA_VERSION: u32 = VERSION;
        type State = BigState;
        type Command = ();
        type Event = Big;
        fn handle(_: &BigState, _: Input<()>, _: &mut Ctx) -> Decision<Big> {
            Decision::Accept(vec![])
        }
        fn apply(state: &mut BigState, event: &Big) {
            state.n = event.n;
        }
    }

    /// Integers beyond u64 do not survive `serde_json::Value` without
    /// `arbitrary_precision`. At the current version the payload is decoded
    /// from the slice and `u128::MAX` is exact. Through the upcaster route
    /// (identity upcaster, older version) the observed outcome is a
    /// `ReplayError::Decode` (the value is out of range once parsed to a
    /// `Value`), not a different number; the cell stays unchanged.
    #[test]
    fn u128_event_is_exact_at_the_current_version_and_lossy_through_an_upcaster() {
        let payload = format!(r#"{{"n":{}}}"#, u128::MAX);
        let mut current = AgentCell::<BigAgent<2>>::default();
        apply_journal(
            &mut current,
            &record_v(2, 1, Kind::Event, payload.as_bytes()),
        )
        .unwrap();
        assert_eq!(current.state.n, u128::MAX);

        let mut old = AgentCell::<BigAgent<2>>::default();
        let result = apply_journal(&mut old, &record_v(1, 1, Kind::Event, payload.as_bytes()));
        assert!(matches!(result, Err(ReplayError::Decode(_))), "{result:?}");
        assert_eq!(old, AgentCell::default());
    }

    #[test]
    fn output_record_debug_prints_no_payload() {
        let out = OutputRecord {
            seq: 4,
            payload: br#"{"wait":"a:w1","request":"secret-request"}"#.to_vec(),
            codec: "json".into(),
        };
        let shown = format!("{out:?}");
        assert!(
            !shown.contains("secret") && !shown.contains("115"),
            "{shown}"
        );
        assert!(
            shown.contains("seq: 4") && shown.contains("payload_len: 42"),
            "{shown}"
        );
    }
}
