//! The in-memory agent harness.

use serde::de::DeserializeOwned;
use std::time::Duration;
use truso_core::{
    Agent, AgentCell, AgentId, CallId, Cause, Codec, Envelope, Incoming, IncomingKind, JsonCodec,
    LlmRequest, PendingCall, StepOutput, TEXT_CODEC, Timestamp, apply_journal, step,
};

/// Timestamp of the first input: 2023-11-14T22:13:20Z.
const START_MS: i64 = 1_700_000_000_000;
/// Topic name recorded in the `Cause` of every harness input.
const HARNESS_TOPIC: &str = "harness";

/// Runs one agent instance in memory, with no Kafka.
///
/// Every input goes through [`step`] and the resulting journal records are folded
/// with [`apply_journal`], exactly as the runtime does. LLM calls are never
/// executed: the test answers them with [`AgentHarness::resolve_llm`] or
/// [`AgentHarness::fail_llm`].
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

    /// Delivers `text` as the result of the LLM call `call_id`.
    ///
    /// A result for a call this agent made that is no longer pending is
    /// journaled as ignored; one for a call it never made, as rejected.
    ///
    /// # Panics
    ///
    /// Panics if `handle` is not deterministic.
    pub fn resolve_llm(&mut self, call_id: &CallId, text: &str) -> &mut Self {
        self.deliver(
            IncomingKind::LlmResult,
            text.as_bytes().to_vec(),
            TEXT_CODEC,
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
    use truso_core::{Agent, Ctx, Decision, Input};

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
}
