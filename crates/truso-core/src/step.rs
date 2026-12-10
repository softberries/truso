//! The pure processing step and journal folding.

use crate::agent::{Agent, Decision, Input, LlmRequest, LlmResult};
use crate::codec::{Codec, CodecError, JsonCodec};
use crate::ctx::Ctx;
use crate::envelope::{Cause, Envelope, Kind};
use crate::ids::{AgentId, CallId, Timestamp};
use std::collections::BTreeSet;
use std::fmt;
use std::panic::{self, AssertUnwindSafe};

/// Codec name of plain UTF-8 text payloads, such as an LLM result or a
/// rejection reason.
pub const TEXT_CODEC: &str = "text";

/// The in-memory state of one agent instance, as folded from its journal.
pub struct AgentCell<A: Agent> {
    /// Agent state.
    pub state: A::State,
    /// Seq the next journal record of this agent takes.
    pub next_seq: u64,
    /// LLM calls with a recorded intent and no recorded result yet.
    pub pending_calls: BTreeSet<CallId>,
}

impl<A: Agent> Default for AgentCell<A> {
    fn default() -> Self {
        AgentCell {
            state: A::State::default(),
            next_seq: 1,
            pending_calls: BTreeSet::new(),
        }
    }
}

impl<A: Agent> Clone for AgentCell<A> {
    fn clone(&self) -> Self {
        AgentCell {
            state: self.state.clone(),
            next_seq: self.next_seq,
            pending_calls: self.pending_calls.clone(),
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
            .finish()
    }
}

/// What an incoming record is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IncomingKind {
    /// A command for the agent.
    Command,
    /// The result of an LLM call; the payload is the response text as UTF-8.
    LlmResult,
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
    /// Id of the LLM call a result answers.
    pub call_id: Option<CallId>,
    /// Idempotency id of the command.
    pub command_id: Option<String>,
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
    /// Call an LLM; deliver the result as an `LlmResult` incoming record with `call_id`.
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
    /// An event payload could not be decoded.
    #[error("journal event decode failed: {0}")]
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
    fn push(&mut self, kind: Kind, payload: Vec<u8>, codec: &str, call_id: Option<&CallId>) -> u64 {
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
        });
        seq
    }

    /// Appends the record that stands for the incoming input itself.
    fn push_input(&mut self, kind: Kind, payload: Vec<u8>, codec: &str) {
        let call_id = self.incoming.call_id.clone();
        self.push(kind, payload, codec, call_id.as_ref());
    }
}

/// Runs one input through `A::handle` and returns the records to commit.
///
/// Pure: does not mutate the cell, reads no clock, and never panics outward
/// (a panic in `handle` becomes an `InputRejected` record). Record order is
/// `InputReceived`, [`LlmResult`], `LlmIntent`*, `Event`*, `OutputEmitted`*.
pub fn step<A: Agent>(agent_id: &AgentId, cell: &AgentCell<A>, incoming: Incoming) -> StepOutput {
    let mut records = Records::new(agent_id, A::SCHEMA_VERSION, &incoming, cell.next_seq);

    let input = match decode_input::<A>(cell, &incoming) {
        Ok(Some(input)) => input,
        Ok(None) => {
            records.push_input(
                Kind::DuplicateResultIgnored,
                incoming.payload.clone(),
                &incoming.codec,
            );
            return only(records.journal);
        }
        Err(reason) => return rejected(records, reason),
    };
    let result_call = match &input {
        Input::LlmResult(r) => Some(r.clone()),
        Input::Command(_) => None,
    };

    let first_intent_seq = cell.next_seq + 1 + u64::from(result_call.is_some());
    let mut ctx = Ctx::new(
        agent_id,
        incoming.timestamp,
        cell.next_seq,
        first_intent_seq,
    );
    // Agent code (handle, and the Serialize impls of its events) runs inside catch_unwind.
    let decision = panic::catch_unwind(AssertUnwindSafe(|| {
        match A::handle(&cell.state, input, &mut ctx) {
            Decision::Accept(events) => events
                .iter()
                .map(|e| JsonCodec::encode(e).map_err(|e| format!("event encoding failed: {e}")))
                .collect::<Result<Vec<_>, _>>(),
            Decision::Reject(reason) => Err(reason),
        }
    }));
    let encoded_events = match decision {
        Ok(Ok(encoded)) => encoded,
        Ok(Err(reason)) => return rejected(records, reason),
        Err(panic) => {
            return rejected(
                records,
                format!("handle panicked: {}", panic_message(&*panic)),
            );
        }
    };
    if let Some(reason) = ctx.emit_error.take() {
        return rejected(records, reason);
    }

    let mut encoded_intents = Vec::with_capacity(ctx.llm_calls.len());
    for (_, request) in &ctx.llm_calls {
        match JsonCodec::encode(request) {
            Ok(bytes) => encoded_intents.push(bytes),
            Err(e) => return rejected(records, format!("LLM request encoding failed: {e}")),
        }
    }
    records.push_input(
        Kind::InputReceived,
        incoming.payload.clone(),
        &incoming.codec,
    );
    if let Some(r) = &result_call {
        records.push(
            Kind::LlmResult,
            r.text.clone().into_bytes(),
            TEXT_CODEC,
            Some(&r.call_id),
        );
    }
    let mut effects = Vec::with_capacity(ctx.llm_calls.len());
    for ((call_id, request), bytes) in ctx.llm_calls.into_iter().zip(encoded_intents) {
        let seq = records.push(Kind::LlmIntent, bytes, JsonCodec::NAME, Some(&call_id));
        debug_assert_eq!(call_id, CallId::derive(agent_id, seq));
        effects.push(EffectRequest::Llm { call_id, request });
    }
    for bytes in encoded_events {
        records.push(Kind::Event, bytes, JsonCodec::NAME, None);
    }
    let mut outputs = Vec::with_capacity(ctx.outputs.len());
    for payload in ctx.outputs {
        let seq = records.push(Kind::OutputEmitted, payload.clone(), JsonCodec::NAME, None);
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

/// Decodes the incoming record into an input for `handle`.
///
/// `Ok(None)` means an LLM result with no pending call (a duplicate);
/// `Err` carries the reason the input is rejected.
fn decode_input<A: Agent>(
    cell: &AgentCell<A>,
    incoming: &Incoming,
) -> Result<Option<Input<A::Command>>, String> {
    match incoming.kind {
        IncomingKind::Command => {
            if incoming.codec != JsonCodec::NAME {
                return Err(format!("unsupported command codec: {:?}", incoming.codec));
            }
            JsonCodec::decode(&incoming.payload)
                .map(|c| Some(Input::Command(c)))
                .map_err(|e| format!("command {e}"))
        }
        IncomingKind::LlmResult => {
            let Some(call_id) = incoming
                .call_id
                .as_ref()
                .filter(|c| cell.pending_calls.contains(*c))
            else {
                return Ok(None);
            };
            let text = String::from_utf8(incoming.payload.clone())
                .map_err(|e| format!("LLM result is not valid UTF-8: {e}"))?;
            Ok(Some(Input::LlmResult(LlmResult {
                call_id: call_id.clone(),
                text,
            })))
        }
    }
}

/// A step whose only output is the given journal records.
fn only(journal: Vec<Envelope>) -> StepOutput {
    StepOutput {
        journal,
        outputs: Vec::new(),
        effects: Vec::new(),
    }
}

/// A step that records only `InputRejected` with `reason` as its payload.
/// Called before any record is pushed.
fn rejected(mut records: Records<'_>, reason: String) -> StepOutput {
    debug_assert!(records.journal.is_empty());
    records.push_input(Kind::InputRejected, reason.into_bytes(), TEXT_CODEC);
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
            if env.payload_codec != JsonCodec::NAME {
                return Err(ReplayError::Unsupported(format!(
                    "event codec {:?}",
                    env.payload_codec
                )));
            }
            let event: A::Event = JsonCodec::decode(&env.payload)?;
            A::apply(&mut cell.state, &event);
        }
        Kind::LlmIntent => {
            cell.pending_calls.insert(record_call_id(env)?);
        }
        Kind::LlmResult => {
            cell.pending_calls.remove(&record_call_id(env)?);
        }
        Kind::InputReceived
        | Kind::InputRejected
        | Kind::DuplicateResultIgnored
        | Kind::OutputEmitted => {}
        Kind::Unspecified => {
            return Err(ReplayError::Unsupported("unspecified kind".to_owned()));
        }
    }
    cell.next_seq += 1;
    Ok(())
}

/// The call id of an `LlmIntent` or `LlmResult` record.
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
                Input::LlmResult(r) => Decision::Accept(vec![TallyEvent::Answered(r.text)]),
            }
        }

        fn apply(state: &mut TallyState, event: &TallyEvent) {
            match event {
                TallyEvent::Added(n) => state.total += n,
                TallyEvent::Answered(t) => state.answers.push(t.clone()),
                TallyEvent::Stamped(now, a, b) => state.stamps.push((*now, *a, *b)),
            }
        }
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
        assert!(cell.pending_calls.contains(&CallId::from("acct-1:2")));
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
        let mut no_call = llm_result("acct-1:2", "x");
        no_call.call_id = None;
        assert_eq!(
            kinds(&step::<Tally>(&id(), &cell, no_call)),
            [Kind::DuplicateResultIgnored]
        );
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
