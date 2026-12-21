//! The in-memory agent harness.

use serde::de::DeserializeOwned;
use std::path::Path;
use std::time::Duration;
use truso_core::{
    Agent, AgentCell, AgentId, Block, CallId, Cause, Codec, Envelope, Incoming, IncomingKind,
    JsonCodec, LlmOutput, LlmRequest, Message, PendingCall, Role, StepOutput, StopReason,
    TEXT_CODEC, Timestamp, ToolRequest, Usage, apply_journal, step,
};

use crate::golden::{self, GoldenError, GoldenFixture, JOURNAL};

/// Timestamp of the first input: 2023-11-14T22:13:20Z.
const START_MS: i64 = 1_700_000_000_000;
/// Topic name recorded in the `Cause` of every harness input.
const HARNESS_TOPIC: &str = "harness";

/// Runs one agent instance in memory, with no Kafka.
///
/// Every input goes through [`step`] and the resulting journal records are folded
/// with [`apply_journal`], exactly as the runtime does. LLM and tool calls are
/// never executed: the test answers them with [`AgentHarness::resolve_llm`] or
/// [`AgentHarness::fail_llm`], and [`AgentHarness::resolve_tool`],
/// [`AgentHarness::fail_tool`], [`AgentHarness::unknown_tool`],
/// [`AgentHarness::reject_tool`] or [`AgentHarness::retry_tool`].
///
/// All methods that deliver an input panic if `handle` is not deterministic,
/// because they run `step` twice on the same input and compare the outputs.
pub struct AgentHarness<A: Agent> {
    agent_id: AgentId,
    cell: AgentCell<A>,
    journal: Vec<Envelope>,
    outputs: Vec<Vec<u8>>,
    now: Timestamp,
    next_offset: i64,
}

impl<A: Agent> AgentHarness<A> {
    /// Creates a harness for the agent instance `agent_id`, with an empty journal.
    pub fn new(agent_id: &str) -> Self {
        AgentHarness {
            agent_id: AgentId::from(agent_id),
            cell: AgentCell::default(),
            journal: Vec::new(),
            outputs: Vec::new(),
            now: Timestamp::from_millis(START_MS),
            next_offset: 0,
        }
    }

    /// Encodes `cmd` as JSON, runs it through the agent and applies the result.
    ///
    /// # Panics
    ///
    /// Panics if the command cannot be encoded or `handle` is not deterministic.
    pub fn send(&mut self, cmd: A::Command) -> &mut Self {
        let payload = JsonCodec::encode(&cmd).expect("command must be encodable as JSON");
        self.send_raw(&payload)
    }

    /// Delivers `payload` as a JSON command without checking it decodes.
    ///
    /// Use it to test how the agent side handles malformed commands.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn send_raw(&mut self, payload: &[u8]) -> &mut Self {
        self.deliver(
            IncomingKind::Command,
            payload.to_vec(),
            JsonCodec::NAME,
            None,
            None,
        )
    }

    /// Delivers an assistant message of one text block `text` as the result
    /// of the LLM call `call_id`: stop reason `EndTurn`, no token usage,
    /// latency 0, and the model the call asked for (empty if the call is
    /// not a pending LLM call).
    ///
    /// A result for a call this agent made that is no longer pending is
    /// journaled as ignored; one for a call it never made, as rejected.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn resolve_llm(&mut self, call_id: &CallId, text: &str) -> &mut Self {
        let model = match self.cell.pending_calls.get(call_id) {
            Some(PendingCall::Llm(request)) => request.model.clone(),
            _ => String::new(),
        };
        self.resolve_llm_with(
            call_id,
            LlmOutput {
                message: Message {
                    role: Role::Assistant,
                    content: vec![Block::Text {
                        text: text.to_owned(),
                    }],
                },
                stop: StopReason::EndTurn,
                usage: Usage::default(),
                model,
                latency_ms: 0,
            },
        )
    }

    /// Delivers `output`, encoded as JSON, as the result of the LLM call
    /// `call_id`. Same rules as [`AgentHarness::resolve_llm`].
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn resolve_llm_with(&mut self, call_id: &CallId, output: LlmOutput) -> &mut Self {
        let payload = JsonCodec::encode(&output).expect("an LLM output encodes as JSON");
        self.deliver(
            IncomingKind::LlmResult,
            payload,
            JsonCodec::NAME,
            Some(call_id.clone()),
            None,
        )
    }

    /// Delivers the failure of the LLM call `call_id`, for `reason`, as the
    /// runtime does once the call has failed for good. Same rules as
    /// [`AgentHarness::resolve_llm`] for calls that are not pending.
    ///
    /// # Panics
    ///
    /// Panics if `on_llm_failed` is not deterministic.
    pub fn fail_llm(&mut self, call_id: &CallId, reason: &str) -> &mut Self {
        self.deliver(
            IncomingKind::LlmFailed,
            Vec::new(),
            TEXT_CODEC,
            Some(call_id.clone()),
            Some(reason.to_owned()),
        )
    }

    /// Delivers `value` as the result of the tool call `call_id`, encoded as
    /// JSON. A result for a call resolved as unknown is its late result.
    ///
    /// A result for a call this agent made that is no longer pending is
    /// journaled as ignored; one for a call it never made, as rejected.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn resolve_tool(&mut self, call_id: &CallId, value: serde_json::Value) -> &mut Self {
        let payload = JsonCodec::encode(&value).expect("a JSON value encodes as JSON");
        self.deliver(
            IncomingKind::ToolResult,
            payload,
            JsonCodec::NAME,
            Some(call_id.clone()),
            None,
        )
    }

    /// Delivers the failure of the tool call `call_id`, for `reason`. A
    /// failure for a call resolved as unknown is its late result. Same rules
    /// as [`AgentHarness::resolve_tool`] for calls that are not pending.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn fail_tool(&mut self, call_id: &CallId, reason: &str) -> &mut Self {
        self.tool_outcome(IncomingKind::ToolFailed, call_id, Some(reason))
    }

    /// Delivers an unknown outcome of the tool call `call_id`, for `reason`.
    /// Same rules as [`AgentHarness::resolve_tool`] for calls that are not
    /// pending.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn unknown_tool(&mut self, call_id: &CallId, reason: &str) -> &mut Self {
        self.tool_outcome(IncomingKind::ToolUnknown, call_id, Some(reason))
    }

    /// Delivers the rejection of the tool call `call_id` by the runtime, for
    /// `reason`. Same rules as [`AgentHarness::resolve_tool`] for calls that
    /// are not pending.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn reject_tool(&mut self, call_id: &CallId, reason: &str) -> &mut Self {
        self.tool_outcome(IncomingKind::ToolRejected, call_id, Some(reason))
    }

    /// Orders the pending tool call `call_id` to run again. Past
    /// [`MAX_TOOL_RETRIES`](truso_core::MAX_TOOL_RETRIES) retries the call
    /// fails and the agent gets the failure.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn retry_tool(&mut self, call_id: &CallId) -> &mut Self {
        // The order the runtime sends: for the call's next retry.
        let retries = match self.cell.pending_calls.get(call_id) {
            Some(PendingCall::Tool { retries, .. }) => *retries,
            _ => 0,
        };
        let kind = IncomingKind::ToolRetry {
            ordinal: Some(retries + 1),
        };
        self.tool_outcome(kind, call_id, None)
    }

    /// Moves the timestamp given to later steps forward by `by` (millisecond resolution).
    pub fn advance(&mut self, by: Duration) -> &mut Self {
        let ms = i64::try_from(by.as_millis()).expect("duration fits in i64 milliseconds");
        self.now = Timestamp::from_millis(self.now.as_millis() + ms);
        self
    }

    /// The current agent state.
    pub fn state(&self) -> &A::State {
        &self.cell.state
    }

    /// Every journal record so far, in seq order.
    pub fn journal(&self) -> &[Envelope] {
        &self.journal
    }

    /// Every output emitted so far, decoded from JSON as `T`.
    ///
    /// # Panics
    ///
    /// Panics if an output does not decode as `T`.
    pub fn outputs<T: DeserializeOwned>(&self) -> Vec<T> {
        self.outputs
            .iter()
            .map(|bytes| JsonCodec::decode(bytes).expect("output decodes as the requested type"))
            .collect()
    }

    /// LLM calls whose intent is journaled and that have no result or failure yet.
    pub fn pending_llm(&self) -> Vec<(CallId, LlmRequest)> {
        self.cell
            .pending_calls
            .iter()
            .filter_map(|(call_id, pending)| match pending {
                PendingCall::Llm(request) => Some((call_id.clone(), request.clone())),
                PendingCall::Tool { .. } => None,
            })
            .collect()
    }

    /// Tool calls whose intent is journaled and that have no outcome yet.
    pub fn pending_tools(&self) -> Vec<(CallId, ToolRequest)> {
        self.cell
            .pending_calls
            .iter()
            .filter_map(|(call_id, pending)| match pending {
                PendingCall::Tool { request, .. } => Some((call_id.clone(), request.clone())),
                PendingCall::Llm(_) => None,
            })
            .collect()
    }

    /// Asserts that folding the whole journal into a fresh cell gives the live state.
    ///
    /// States are compared as JSON, so `State` needs no `PartialEq`.
    ///
    /// # Panics
    ///
    /// Panics if the journal cannot be folded or the result differs.
    pub fn assert_replay_matches(&self) {
        let mut replayed = AgentCell::<A>::default();
        for record in &self.journal {
            apply_journal(&mut replayed, record).expect("journal folds without error");
        }
        let live = serde_json::to_value(&self.cell.state).expect("state encodes as JSON");
        let folded = serde_json::to_value(&replayed.state).expect("state encodes as JSON");
        assert_eq!(folded, live, "replayed state differs from live state");
        assert_eq!(
            replayed.next_seq, self.cell.next_seq,
            "replayed next_seq differs"
        );
        assert_eq!(
            replayed.pending_calls, self.cell.pending_calls,
            "replayed pending calls differ"
        );
        assert_eq!(
            replayed.unknown_calls, self.cell.unknown_calls,
            "replayed unknown calls differ"
        );
    }

    /// Saves the journal and the cell as a golden fixture in `dir`, created
    /// if needed: `journal.b64`, `snapshots.b64` (one snapshot, of the
    /// current cell, as the runtime would write it unsealed and inline) and
    /// `state.json` (see [`GoldenFixture`]). Run it once with the version
    /// to keep, then check the files in.
    ///
    /// Refuses with [`GoldenError::Exists`] naming the file, writing
    /// nothing, if `dir` holds any of `journal.b64`, `snapshots.b64` and
    /// `state.json`: a fixture is never overwritten. If a write fails after
    /// that, the files this call created are removed (best effort), so a
    /// retry is possible.
    pub fn save_fixture(&self, dir: impl AsRef<Path>) -> Result<(), GoldenError> {
        let files = golden::render(&self.agent_id, &self.journal, &self.cell)?;
        golden::save(dir.as_ref(), files)
    }

    /// A harness that continues from the golden fixture in `dir`: its
    /// journal is the fixture's, folded with the current code of `A`, so
    /// calls pending at the end of the journal are pending here. Its agent
    /// is the fixture's (that of the first journal record, else of the
    /// first snapshot); later inputs take command offsets after the last
    /// record's and its timestamp. No outputs are known. The fixture's
    /// snapshots and expected state are not used.
    ///
    /// Fails as [`GoldenFixture::load`] does, with [`GoldenError::Replay`]
    /// if a record does not fold (for example it is newer than `A`), and
    /// with [`GoldenError::Malformed`] if the fixture names no agent.
    pub fn from_fixture(dir: impl AsRef<Path>) -> Result<Self, GoldenError> {
        let fixture = GoldenFixture::load(dir)?;
        let cell = fixture.replay::<A>()?;
        let agent_id = fixture.agent().ok_or(GoldenError::Malformed {
            file: JOURNAL,
            line: 0,
            what: "the fixture names no agent",
        })?;
        let journal = fixture.journal().to_vec();
        let (now, next_offset) =
            journal
                .last()
                .map_or((Timestamp::from_millis(START_MS), 0), |last| {
                    let offset = last.cause.as_ref().map_or(-1, |cause| cause.offset);
                    (Timestamp::from_millis(last.timestamp_ms), offset + 1)
                });
        Ok(AgentHarness {
            agent_id,
            cell,
            journal,
            outputs: Vec::new(),
            now,
            next_offset,
        })
    }

    /// Delivers a tool outcome with an empty payload.
    fn tool_outcome(
        &mut self,
        kind: IncomingKind,
        call_id: &CallId,
        reason: Option<&str>,
    ) -> &mut Self {
        self.deliver(
            kind,
            Vec::new(),
            TEXT_CODEC,
            Some(call_id.clone()),
            reason.map(str::to_owned),
        )
    }

    fn deliver(
        &mut self,
        kind: IncomingKind,
        payload: Vec<u8>,
        codec: &str,
        call_id: Option<CallId>,
        reason: Option<String>,
    ) -> &mut Self {
        let incoming = Incoming {
            kind,
            payload,
            codec: codec.to_owned(),
            call_id,
            command_id: None,
            reason,
            cause: Cause {
                topic: HARNESS_TOPIC.to_owned(),
                partition: 0,
                offset: self.next_offset,
            },
            timestamp: self.now,
        };
        self.next_offset += 1;
        let out = step::<A>(&self.agent_id, &self.cell, incoming.clone());
        let again = step::<A>(&self.agent_id, &self.cell, incoming);
        assert!(
            out == again,
            "handle is not deterministic: two runs on the same input differ\nfirst:  {out:?}\nsecond: {again:?}"
        );
        self.commit(out);
        self
    }

    fn commit(&mut self, out: StepOutput) {
        for record in &out.journal {
            apply_journal(&mut self.cell, record).expect("step output folds into the cell");
        }
        self.journal.extend(out.journal);
        self.outputs
            .extend(out.outputs.into_iter().map(|o| o.payload));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::time::{SystemTime, UNIX_EPOCH};
    use truso_core::{Agent, Ctx, Decision, Input, Kind, ToolRequest};

    struct Clocky;

    #[derive(Serialize, Deserialize, Default, Clone)]
    struct ClockyState {
        stamps: Vec<u128>,
    }

    #[derive(Serialize, Deserialize)]
    struct Stamp;

    #[derive(Serialize, Deserialize)]
    struct Stamped(u128);

    impl Agent for Clocky {
        const TYPE: &'static str = "clocky";
        type State = ClockyState;
        type Command = Stamp;
        type Event = Stamped;

        fn handle(_: &ClockyState, _: Input<Stamp>, _: &mut Ctx) -> Decision<Stamped> {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            Decision::Accept(vec![Stamped(nanos)])
        }

        fn apply(state: &mut ClockyState, event: &Stamped) {
            state.stamps.push(event.0);
        }
    }

    #[test]
    #[should_panic(expected = "handle is not deterministic")]
    fn clock_reading_agent_fails_double_run() {
        AgentHarness::<Clocky>::new("a").send(Stamp);
    }

    /// Asks the model the command's text; records each result's stop
    /// reason, model and text.
    struct Asker;

    impl Agent for Asker {
        const TYPE: &'static str = "asker";
        type State = Vec<String>;
        type Command = String;
        type Event = String;

        fn handle(_: &Vec<String>, input: Input<String>, ctx: &mut Ctx) -> Decision<String> {
            match input {
                Input::Command(text) => {
                    ctx.call_llm(LlmRequest::prompt("m-1", text, 32));
                    Decision::Accept(vec![])
                }
                Input::LlmResult(r) => Decision::Accept(vec![format!(
                    "{:?} {} {}",
                    r.output.stop,
                    r.output.model,
                    r.text()
                )]),
                _ => Decision::Reject("unexpected input".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    #[test]
    fn harness_llm_results_carry_the_output() {
        let mut h = AgentHarness::<Asker>::new("q");
        h.send("one".into());
        let (first, request) = h.pending_llm().remove(0);
        assert_eq!(request, LlmRequest::prompt("m-1", "one", 32));
        h.resolve_llm(&first, "yes");
        h.send("two".into());
        let (second, _) = h.pending_llm().remove(0);
        h.resolve_llm_with(
            &second,
            LlmOutput {
                message: Message {
                    role: Role::Assistant,
                    content: vec![Block::Text { text: "no".into() }],
                },
                stop: StopReason::Refusal,
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 2,
                },
                model: "m-2".into(),
                latency_ms: 9,
            },
        );
        assert_eq!(h.state(), &["EndTurn m-1 yes", "Refusal m-2 no"]);
        let answer = h
            .journal()
            .iter()
            .rfind(|e| e.kind() == Kind::LlmResult)
            .unwrap();
        assert_eq!(answer.payload_codec, JsonCodec::NAME);
        let journaled: LlmOutput = serde_json::from_slice(&answer.payload).unwrap();
        assert_eq!(
            (journaled.stop, journaled.latency_ms),
            (StopReason::Refusal, 9)
        );
        h.assert_replay_matches();
    }

    /// Calls the tool named by the command; records every outcome it gets.
    struct Toolish;

    impl Agent for Toolish {
        const TYPE: &'static str = "toolish";
        type State = Vec<String>;
        type Command = String;
        type Event = String;

        fn handle(_: &Vec<String>, input: Input<String>, ctx: &mut Ctx) -> Decision<String> {
            match input {
                Input::Command(tool) => {
                    ctx.call_tool(&tool, &serde_json::json!({ "q": tool }));
                    Decision::Accept(vec![])
                }
                Input::ToolResult(r) => {
                    Decision::Accept(vec![format!("{} {:?}", r.tool, r.outcome)])
                }
                Input::LateResult(r) => Decision::Accept(vec![format!("late {:?}", r.outcome)]),
                _ => Decision::Reject("unexpected input".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    #[test]
    fn harness_tool_round_trip() {
        let mut h = AgentHarness::<Toolish>::new("t");
        let call = |seq| CallId::derive(&AgentId::from("t"), seq);

        h.send("lookup".into());
        assert_eq!(
            h.pending_tools(),
            [(
                call(2),
                ToolRequest {
                    tool: "lookup".into(),
                    args: serde_json::json!({ "q": "lookup" }),
                }
            )]
        );
        assert!(h.pending_llm().is_empty());
        h.resolve_tool(&call(2), serde_json::json!({ "v": 1 }));
        assert!(h.pending_tools().is_empty());

        let pending = |h: &AgentHarness<Toolish>| h.pending_tools()[0].0.clone();
        h.send("a".into());
        let a = pending(&h);
        h.retry_tool(&a);
        assert_eq!(h.pending_tools().len(), 1, "a retried call stays pending");
        h.fail_tool(&a, "down");
        h.send("b".into());
        let b = pending(&h);
        h.reject_tool(&b, "not allowed");
        h.send("c".into());
        let c = pending(&h);
        h.unknown_tool(&c, "timed out");
        assert!(h.pending_tools().is_empty());
        h.resolve_tool(&c, serde_json::json!(3));
        // Answered already: ignored.
        h.resolve_tool(&call(2), serde_json::json!(0));

        assert_eq!(
            h.state(),
            &[
                r#"lookup Ok(Object {"v": Number(1)})"#,
                r#"a Failed("down")"#,
                r#"b Rejected("not allowed")"#,
                r#"c Unknown("timed out")"#,
                "late Ok(Number(3))",
            ]
        );
        let kinds: Vec<Kind> = h.journal().iter().map(Envelope::kind).collect();
        assert_eq!(kinds.last(), Some(&Kind::DuplicateResultIgnored));
        assert!(kinds.contains(&Kind::ToolRetry) && kinds.contains(&Kind::LateResult));
        h.assert_replay_matches();
    }
}
