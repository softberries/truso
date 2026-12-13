//! The pure processing step and journal folding.

use crate::agent::{Agent, Decision, Input, LlmFailure, LlmRequest, LlmResult, ToolRequest};
use crate::codec::{Codec, CodecError, JsonCodec};
use crate::ctx::Ctx;
use crate::envelope::{Cause, Envelope, Kind};
use crate::ids::{AgentId, CallId, Timestamp};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

/// Codec name of plain UTF-8 text payloads, such as an LLM result or a
/// rejection reason.
pub const TEXT_CODEC: &str = "text";

/// `reason` of a `ResultRejected` record.
const UNKNOWN_CALL: &str = "unknown_call";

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
}

impl<A: Agent> Default for AgentCell<A> {
    fn default() -> Self {
        AgentCell {
            state: A::State::default(),
            next_seq: 1,
            pending_calls: BTreeMap::new(),
            unknown_calls: BTreeSet::new(),
        }
    }
}

impl<A: Agent> Clone for AgentCell<A> {
    fn clone(&self) -> Self {
        AgentCell {
            state: self.state.clone(),
            next_seq: self.next_seq,
            pending_calls: self.pending_calls.clone(),
            unknown_calls: self.unknown_calls.clone(),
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
            .finish()
    }
}

/// What an incoming record is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IncomingKind {
    /// A command for the agent.
    Command,
    /// The result of an LLM call; the payload is the response text as UTF-8.
    LlmResult,
    /// An LLM call that ended without a result; [`Incoming::reason`] says why.
    LlmFailed,
    /// A record kind this version does not know, with the kind's name;
    /// journaled as rejected.
    Unknown(String),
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
}

impl RejectReason {
    /// The value written to the `reason` field.
    pub fn as_str(self) -> &'static str {
        match self {
            RejectReason::UnknownCodec => "unknown_codec",
            RejectReason::UnknownKind => "unknown_kind",
            RejectReason::DecodeFailed => "decode_failed",
            RejectReason::Agent => "agent",
        }
    }
}

/// One record read from the commands topic, decoded from its Kafka headers.
#[derive(Clone, Debug, PartialEq)]
pub struct Incoming {
    /// What the record is.
    pub kind: IncomingKind,
    /// Raw payload bytes.
    pub payload: Vec<u8>,
    /// Name of the payload codec.
    pub codec: String,
    /// Id of the LLM call a result or failure answers. Ignored for other kinds.
    pub call_id: Option<CallId>,
    /// Idempotency id of the command.
    pub command_id: Option<String>,
    /// Why an LLM call failed, for [`IncomingKind::LlmFailed`].
    pub reason: Option<String>,
    /// Position of the record in the commands topic.
    pub cause: Cause,
    /// Record timestamp; what [`Ctx::now`] returns.
    pub timestamp: Timestamp,
}

/// An output to publish to the outputs topic in the same transaction as the journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputRecord {
    /// Seq of the matching `OutputEmitted` journal record.
    pub seq: u64,
    /// Encoded output.
    pub payload: Vec<u8>,
    /// Name of the payload codec.
    pub codec: String,
}

/// An effect to execute after the step commits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EffectRequest {
    /// Call an LLM; deliver the result as an `LlmResult` incoming record with
    /// `call_id`, or an `LlmFailed` one if the call fails for good.
    Llm {
        /// Id of the call, as recorded in the `LlmIntent` record.
        call_id: CallId,
        /// The request.
        request: LlmRequest,
    },
}

/// Everything one step produces: records to commit, then effects to run.
#[derive(Clone, Debug, PartialEq)]
pub struct StepOutput {
    /// Journal records, with contiguous seqs starting at the cell's `next_seq`.
    pub journal: Vec<Envelope>,
    /// Outputs to publish.
    pub outputs: Vec<OutputRecord>,
    /// Effects to run once the transaction commits.
    pub effects: Vec<EffectRequest>,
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
    /// An event or LLM request payload could not be decoded.
    #[error("journal payload decode failed: {0}")]
    Decode(#[from] CodecError),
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
        });
        seq
    }

    /// Appends the record that stands for the incoming input itself. It
    /// carries the incoming call id only if the input is a result or failure.
    fn push_input(&mut self, kind: Kind, payload: Vec<u8>, codec: &str, reason: Option<&str>) {
        let call_id = match self.incoming.kind {
            IncomingKind::LlmResult | IncomingKind::LlmFailed => self.incoming.call_id.clone(),
            IncomingKind::Command | IncomingKind::Unknown(_) => None,
        };
        self.push(kind, payload, codec, call_id.as_ref(), reason);
    }
}

/// An incoming record that reaches the agent.
enum Delivery<C> {
    /// A command, for [`Agent::handle`].
    Command(C),
    /// The result of a pending call, for [`Agent::handle`].
    Result(LlmResult),
    /// The failure of a pending call, for [`Agent::on_llm_failed`].
    Failure(LlmFailure),
}

/// The record of the call an input answers: kind (`LlmResult` or
/// `LlmFailed`), payload, call id, reason.
type Answer = (Kind, Vec<u8>, CallId, Option<String>);

/// An incoming record that does not reach the agent.
enum Refusal {
    /// A result or failure for a call this agent made that is no longer pending.
    Duplicate,
    /// A result or failure for a call this agent never made.
    UnknownCall,
    /// The record cannot be decoded: reason and detail.
    Rejected(RejectReason, String),
}

/// Runs one input through the agent and returns the records to commit.
///
/// Pure: does not mutate the cell, reads no clock, and never panics outward
/// (a panic in the agent becomes an `InputRejected` record). Record order is
/// `InputReceived`, [`LlmResult` | `LlmFailed`], `LlmIntent`*, `Event`*,
/// `OutputEmitted`*. The `InputReceived` record of a result or failure carries
/// the call id and an empty payload; the text is in the `LlmResult` record.
pub fn step<A: Agent>(agent_id: &AgentId, cell: &AgentCell<A>, incoming: Incoming) -> StepOutput {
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
        Err(Refusal::UnknownCall) => {
            records.push_input(
                Kind::ResultRejected,
                incoming.payload.clone(),
                &incoming.codec,
                Some(UNKNOWN_CALL),
            );
            return only(records.journal);
        }
        Err(Refusal::Rejected(reason, detail)) => return rejected(records, reason, detail),
    };
    let answer: Option<Answer> = match &delivery {
        Delivery::Command(_) => None,
        Delivery::Result(r) => Some((
            Kind::LlmResult,
            r.text.clone().into_bytes(),
            r.call_id.clone(),
            None,
        )),
        Delivery::Failure(f) => Some((
            Kind::LlmFailed,
            Vec::new(),
            f.call_id.clone(),
            Some(f.reason.clone()),
        )),
    };

    let first_intent_seq = cell.next_seq + 1 + u64::from(answer.is_some());
    let mut ctx = Ctx::new(
        agent_id,
        incoming.timestamp,
        cell.next_seq,
        first_intent_seq,
    );
    // Agent code (handle, on_llm_failed, and the Serialize impls of its
    // events) runs inside catch_unwind.
    let decision = panic::catch_unwind(AssertUnwindSafe(|| {
        let decision = match delivery {
            Delivery::Command(c) => A::handle(&cell.state, Input::Command(c), &mut ctx),
            Delivery::Result(r) => A::handle(&cell.state, Input::LlmResult(r), &mut ctx),
            Delivery::Failure(f) => A::on_llm_failed(&cell.state, f, &mut ctx),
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
        Ok(Err(detail)) => return rejected_by_agent(records, answer, detail),
        Err(panic) => {
            return rejected_by_agent(
                records,
                answer,
                format!("agent panicked: {}", panic_message(&*panic)),
            );
        }
    };
    if let Some(detail) = ctx.emit_error.take() {
        return rejected_by_agent(records, answer, detail);
    }

    let mut encoded_intents = Vec::with_capacity(ctx.llm_calls.len());
    for (_, request) in &ctx.llm_calls {
        match JsonCodec::encode(request) {
            Ok(bytes) => encoded_intents.push(bytes),
            Err(e) => {
                return rejected_by_agent(
                    records,
                    answer,
                    format!("LLM request encoding failed: {e}"),
                );
            }
        }
    }
    let input_payload = if answer.is_some() {
        Vec::new()
    } else {
        incoming.payload.clone()
    };
    records.push_input(Kind::InputReceived, input_payload, &incoming.codec, None);
    if let Some((kind, payload, call_id, reason)) = answer {
        records.push(kind, payload, TEXT_CODEC, Some(&call_id), reason.as_deref());
    }
    let mut effects = Vec::with_capacity(ctx.llm_calls.len());
    for ((call_id, request), bytes) in ctx.llm_calls.into_iter().zip(encoded_intents) {
        let seq = records.push(
            Kind::LlmIntent,
            bytes,
            JsonCodec::NAME,
            Some(&call_id),
            None,
        );
        debug_assert_eq!(call_id, CallId::derive(agent_id, seq));
        effects.push(EffectRequest::Llm { call_id, request });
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

    StepOutput {
        journal: records.journal,
        outputs,
        effects,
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
        IncomingKind::Unknown(name) => Err(Refusal::Rejected(
            RejectReason::UnknownKind,
            format!("<unsupported kind {name:?}>"),
        )),
        IncomingKind::LlmResult | IncomingKind::LlmFailed => {
            let Some(call_id) = incoming.call_id.as_ref() else {
                return Err(Refusal::UnknownCall);
            };
            if !cell.pending_calls.contains_key(call_id) {
                return Err(if issued_before(agent_id, cell.next_seq, call_id) {
                    Refusal::Duplicate
                } else {
                    Refusal::UnknownCall
                });
            }
            if incoming.kind == IncomingKind::LlmFailed {
                return Ok(Delivery::Failure(LlmFailure {
                    call_id: call_id.clone(),
                    reason: incoming.reason.clone().unwrap_or_default(),
                }));
            }
            let text = String::from_utf8(incoming.payload.clone()).map_err(|e| {
                Refusal::Rejected(
                    RejectReason::DecodeFailed,
                    format!("LLM result is not valid UTF-8: {e}"),
                )
            })?;
            Ok(Delivery::Result(LlmResult {
                call_id: call_id.clone(),
                text,
            }))
        }
    }
}

/// Whether `call_id` is `CallId::derive(agent_id, n)` for a seq `n` this agent
/// has already used. The cell does not keep completed call ids, so this holds
/// for any such seq, not only the seqs of `LlmIntent` records.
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
    }
}

/// A step whose input the agent rejected (or panicked on), with `detail` as
/// the `InputRejected` payload. The answer to a pending call resolves it
/// whatever the agent decides (decisions 026 and 030): `InputReceived` and
/// the answer record are recorded first, then `InputRejected`, and no
/// records of the agent's.
fn rejected_by_agent(
    mut records: Records<'_>,
    answer: Option<Answer>,
    detail: String,
) -> StepOutput {
    let Some((kind, payload, call_id, reason)) = answer else {
        return rejected(records, RejectReason::Agent, detail);
    };
    records.push_input(
        Kind::InputReceived,
        Vec::new(),
        &records.incoming.codec,
        None,
    );
    records.push(kind, payload, TEXT_CODEC, Some(&call_id), reason.as_deref());
    records.push_input(
        Kind::InputRejected,
        detail.into_bytes(),
        TEXT_CODEC,
        Some(RejectReason::Agent.as_str()),
    );
    only(records.journal)
}

/// A step that records only `InputRejected`, with `reason` as its reason and
/// `detail` as its payload. Called before any record is pushed.
fn rejected(mut records: Records<'_>, reason: RejectReason, detail: String) -> StepOutput {
    debug_assert!(records.journal.is_empty());
    records.push_input(
        Kind::InputRejected,
        detail.into_bytes(),
        TEXT_CODEC,
        Some(reason.as_str()),
    );
    only(records.journal)
}

/// The message of a caught panic, if it is a string.
fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

/// Folds one journal record into the cell. Used after commit and on recovery.
///
/// On error the cell is left unchanged.
pub fn apply_journal<A: Agent>(cell: &mut AgentCell<A>, env: &Envelope) -> Result<(), ReplayError> {
    if env.seq != cell.next_seq {
        return Err(ReplayError::SeqGap {
            expected: cell.next_seq,
            found: env.seq,
        });
    }
    let kind = Kind::try_from(env.kind)
        .map_err(|_| ReplayError::Unsupported(format!("unknown kind {}", env.kind)))?;
    match kind {
        Kind::Event => {
            let event: A::Event = decode_json(env, "event")?;
            A::apply(&mut cell.state, &event);
        }
        Kind::LlmIntent => {
            let call_id = record_call_id(env)?;
            let request: LlmRequest = decode_json(env, "LLM intent")?;
            cell.pending_calls
                .insert(call_id, PendingCall::Llm(request));
        }
        Kind::LlmResult | Kind::LlmFailed => {
            cell.pending_calls.remove(&record_call_id(env)?);
        }
        Kind::InputReceived
        | Kind::InputRejected
        | Kind::DuplicateResultIgnored
        | Kind::ResultRejected
        | Kind::OutputEmitted => {}
        Kind::Unspecified => {
            return Err(ReplayError::Unsupported("unspecified kind".to_owned()));
        }
        Kind::ToolIntent
        | Kind::ToolResult
        | Kind::ToolFailed
        | Kind::ToolUnknown
        | Kind::ToolRejected
        | Kind::LateResult
        | Kind::ToolRetry => {
            return Err(ReplayError::Unsupported(format!(
                "{kind:?} record: tool calls are not folded yet"
            )));
        }
    }
    cell.next_seq += 1;
    Ok(())
}

/// Decodes the JSON payload of a `what` record.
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
    Ok(JsonCodec::decode(&env.payload)?)
}

/// The call id of an `LlmIntent`, `LlmResult` or `LlmFailed` record.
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
    use std::sync::Arc;

    const BOOM: &str = "tally boom";

    struct Tally;

    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
    struct TallyState {
        total: i64,
        answers: Vec<String>,
        failures: Vec<String>,
        stamps: Vec<(i64, u64, u64)>,
    }

    #[derive(Serialize, Deserialize)]
    enum TallyCmd {
        Add(i64),
        Ask(String),
        Boom,
        Refuse,
        Stamp,
    }

    #[derive(Serialize, Deserialize)]
    enum TallyEvent {
        Added(i64),
        Answered(String),
        Failed(String),
        Stamped(i64, u64, u64),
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
                    ctx.call_llm(LlmRequest {
                        model: "fake".into(),
                        prompt,
                    });
                    Decision::Accept(vec![])
                }
                Input::Command(TallyCmd::Boom) => panic!("{BOOM}"),
                Input::Command(TallyCmd::Refuse) => Decision::Reject("refused by tally".into()),
                Input::Command(TallyCmd::Stamp) => {
                    let (a, b) = (ctx.random(), ctx.random());
                    Decision::Accept(vec![TallyEvent::Stamped(ctx.now().as_millis(), a, b)])
                }
                Input::LlmResult(r) if r.text == "refuse" => {
                    // Records of a rejected decision must not reach the journal.
                    ctx.emit(&"never");
                    Decision::Reject("result refused by tally".into())
                }
                Input::LlmResult(r) if r.text == "boom" => panic!("{BOOM}"),
                Input::LlmResult(r) => Decision::Accept(vec![TallyEvent::Answered(r.text)]),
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
            ctx.call_llm(LlmRequest {
                model: "fake".into(),
                prompt: "q".into(),
            });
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
            command_id: Some("c-1".into()),
            reason: None,
            cause: cause(),
            timestamp: Timestamp::from_millis(1_700_000_000_000),
        }
    }

    fn llm_result(call_id: &str, text: &str) -> Incoming {
        Incoming {
            kind: IncomingKind::LlmResult,
            payload: text.as_bytes().to_vec(),
            codec: "text".into(),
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
        }
    }

    #[test]
    fn command_yields_input_event_output_in_seq_order() {
        let out = step::<Tally>(&id(), &AgentCell::default(), cmd(r#"{"Add":2}"#));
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

    /// Runs `f` with a panic hook that silences the `BOOM` panic and passes every
    /// other panic to the previous hook, which is restored afterwards.
    fn with_boom_silenced<R>(f: impl FnOnce() -> R) -> R {
        let previous = Arc::new(panic::take_hook());
        let delegate = previous.clone();
        panic::set_hook(Box::new(move |info| {
            if info.payload().downcast_ref::<String>().map(String::as_str) != Some(BOOM) {
                delegate(info);
            }
        }));
        let result = f();
        let _ = panic::take_hook();
        match Arc::try_unwrap(previous) {
            Ok(hook) => panic::set_hook(hook),
            Err(_) => unreachable!("silencing hook was dropped above"),
        }
        result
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
        assert_eq!(
            req,
            LlmRequest {
                model: "fake".into(),
                prompt: "hi".into()
            }
        );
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
        assert_eq!(out.journal[1].payload, b"hello");
        assert_eq!(out.journal[1].payload_codec, "text");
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
    fn llm_result_with_invalid_utf8_is_rejected() {
        let mut cell = AgentCell::<Tally>::default();
        step_and_fold(&mut cell, cmd(r#"{"Ask":"hi"}"#));
        let mut incoming = llm_result("acct-1:2", "");
        incoming.payload = vec![0xff, 0xfe];
        let out = step::<Tally>(&id(), &cell, incoming);
        assert_eq!(kinds(&out), [Kind::InputRejected]);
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
    fn tool_kinds_are_not_folded_yet() {
        let mut cell = AgentCell::<Tally>::default();
        for kind in [
            Kind::ToolIntent,
            Kind::ToolResult,
            Kind::ToolFailed,
            Kind::ToolUnknown,
            Kind::ToolRejected,
            Kind::LateResult,
            Kind::ToolRetry,
        ] {
            let mut env = record(1, kind, "json", br#"{"tool":"t","args":{}}"#);
            env.call_id = Some("acct-1:1".into());
            assert!(
                matches!(
                    apply_journal(&mut cell, &env),
                    Err(ReplayError::Unsupported(_))
                ),
                "{kind:?}"
            );
        }
        assert_eq!(cell, AgentCell::default());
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
        assert_eq!(out.journal[1].payload, b"hello");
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
        assert_eq!(out.journal[1].payload, text.as_bytes());
        assert_eq!(out.journal[1].payload_codec, "text");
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
        let request = LlmRequest {
            model: "fake".into(),
            prompt: "hi".into(),
        };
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
}
