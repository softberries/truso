//! The in-memory agent harness.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::path::Path;
use std::time::Duration;
use truso_core::{
    Agent, AgentCell, AgentId, AgentRef, Block, CallId, Cause, Codec, ContextView,
    ConversationPolicy, Envelope, Incoming, IncomingKind, JsonCodec, LlmOutput, LlmRequest,
    Message, Outgoing, PendingCall, Regeneration, Role, StepOutput, StopReason, TEXT_CODEC,
    Timestamp, ToolRequest, Usage, WaitId, apply_journal, step_with,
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
/// never executed: the test answers them (and a regeneration,
/// [`AgentHarness::regenerate`]) with [`AgentHarness::resolve_llm`] or
/// [`AgentHarness::fail_llm`], and [`AgentHarness::resolve_tool`],
/// [`AgentHarness::fail_tool`], [`AgentHarness::unknown_tool`],
/// [`AgentHarness::reject_tool`] or [`AgentHarness::retry_tool`]. Timers and
/// waits are not run either: the test moves the clock
/// ([`AgentHarness::advance`]) and delivers what came due
/// ([`AgentHarness::fire_due`], [`AgentHarness::fire_timer`],
/// [`AgentHarness::time_out`]) or a reply ([`AgentHarness::reply`]).
///
/// Messages are not carried anywhere: what the agent sends is kept in
/// [`AgentHarness::sent`], and the test delivers what another agent would
/// send ([`AgentHarness::deliver`], [`AgentHarness::deliver_ask`],
/// [`AgentHarness::answer`], [`AgentHarness::answer_rejected`]).
///
/// All methods that deliver an input panic if `handle` is not deterministic,
/// because they run `step` twice on the same input and compare the outputs.
pub struct AgentHarness<A: Agent> {
    agent_id: AgentId,
    cell: AgentCell<A>,
    journal: Vec<Envelope>,
    outputs: Vec<Vec<u8>>,
    sent: Vec<Outgoing>,
    now: Timestamp,
    next_offset: i64,
    policy: Option<ConversationPolicy>,
}

impl<A: Agent> AgentHarness<A> {
    /// Creates a harness for the agent instance `agent_id`, with an empty journal.
    pub fn new(agent_id: &str) -> Self {
        AgentHarness {
            agent_id: AgentId::from(agent_id),
            cell: AgentCell::default(),
            journal: Vec::new(),
            outputs: Vec::new(),
            sent: Vec::new(),
            now: Timestamp::from_millis(START_MS),
            next_offset: 0,
            policy: None,
        }
    }

    /// The harness with `policy` as the agent type's conversation policy,
    /// so the conversation is compacted as the runtime would. The summary
    /// call shows in [`AgentHarness::pending_llm`]; answer it with
    /// [`AgentHarness::resolve_llm`] or [`AgentHarness::fail_llm`].
    ///
    /// # Panics
    ///
    /// Panics if `policy.keep_recent` is 0, or `policy.max_turns` is set
    /// and not above `keep_recent`, as `NodeBuilder::build` refuses them.
    pub fn with_conversation(mut self, policy: ConversationPolicy) -> Self {
        assert!(
            policy.keep_recent >= 1,
            "a conversation policy's keep_recent must be at least 1"
        );
        if let Some(max_turns) = policy.max_turns {
            assert!(
                max_turns > policy.keep_recent,
                "a conversation policy with max_turns = {max_turns} and keep_recent = {}: \
                 max_turns must be above keep_recent",
                policy.keep_recent
            );
        }
        self.policy = Some(policy);
        self
    }

    /// The turns kept verbatim, oldest first: those the current view does
    /// not cover.
    pub fn conversation(&self) -> Vec<Message> {
        self.cell
            .conversation
            .turns
            .iter()
            .map(|turn| turn.message.clone())
            .collect()
    }

    /// The current context view, if a compaction has produced one.
    pub fn view(&self) -> Option<ContextView> {
        self.cell.conversation.view.clone()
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
        self.input(
            IncomingKind::Command,
            payload.to_vec(),
            JsonCodec::NAME,
            None,
            None,
        )
    }

    /// Delivers `command`, encoded as JSON, carrying the command id
    /// `command_id`, as a command with the `truso-command-id` header
    /// arrives. An id the agent remembers is journaled as rejected.
    ///
    /// # Panics
    ///
    /// Panics if the command cannot be encoded or `handle` is not
    /// deterministic.
    pub fn send_with_id<C: Serialize>(&mut self, command: &C, command_id: &str) -> &mut Self {
        let payload = JsonCodec::encode(command).expect("command must be encodable as JSON");
        let mut incoming = self.incoming(IncomingKind::Command, payload, JsonCodec::NAME);
        incoming.command_id = Some(command_id.to_owned());
        self.run(incoming)
    }

    /// Delivers the message `body`, encoded as JSON, from the agent `from`,
    /// expecting no reply.
    ///
    /// # Panics
    ///
    /// Panics if `body` cannot be encoded as JSON or the step is not
    /// deterministic.
    pub fn deliver<T: Serialize>(&mut self, from: &AgentRef, body: &T) -> &mut Self {
        self.message(from, None, body)
    }

    /// Delivers the message `body`, encoded as JSON, from the agent `from`,
    /// which asks for a reply with its ask `ask`. A reply, or that the ask
    /// was rejected, shows in [`AgentHarness::sent`].
    ///
    /// # Panics
    ///
    /// Panics if `body` cannot be encoded as JSON or the step is not
    /// deterministic.
    pub fn deliver_ask<T: Serialize>(
        &mut self,
        from: &AgentRef,
        ask: &WaitId,
        body: &T,
    ) -> &mut Self {
        self.message(from, Some(ask.clone()), body)
    }

    /// Delivers the reply `body`, encoded as JSON, to the open ask `ask`,
    /// from the agent asked. The ask is closed, whatever the agent decides.
    ///
    /// # Panics
    ///
    /// Panics if `ask` is not an open ask, `body` cannot be encoded as JSON
    /// or the step is not deterministic.
    pub fn answer<T: Serialize>(&mut self, ask: &WaitId, body: &T) -> &mut Self {
        let from = self.asked("answer", ask);
        let payload = JsonCodec::encode(body).expect("reply must be encodable as JSON");
        self.agent_reply(from, ask, false, payload)
    }

    /// Delivers that the open ask `ask` was rejected, from the agent asked.
    /// The ask is closed, whatever the agent decides.
    ///
    /// # Panics
    ///
    /// Panics if `ask` is not an open ask or the step is not deterministic.
    pub fn answer_rejected(&mut self, ask: &WaitId) -> &mut Self {
        let from = self.asked("answer_rejected", ask);
        self.agent_reply(from, ask, true, Vec::new())
    }

    /// Delivers an assistant message of one text block `text` as the result
    /// of the LLM call `call_id`: stop reason `EndTurn`, no token usage,
    /// latency 0, and the model the call asked for (empty if the call is
    /// not a pending LLM call). `call_id` may also be a pending
    /// regeneration's ([`AgentHarness::pending_regeneration`]).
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
        self.input(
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
        self.input(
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
        self.input(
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

    /// Orders the rebuild of the context view with the summariser named
    /// `generator` (the policy's own summariser if `None`), as the control
    /// command `truso-control: regenerate` does. If accepted, the
    /// regeneration shows in [`AgentHarness::pending_regeneration`]; answer
    /// it with [`AgentHarness::resolve_llm`],
    /// [`AgentHarness::resolve_llm_with`] or [`AgentHarness::fail_llm`].
    /// Without a view, a summariser of that name, or while a compaction or
    /// regeneration runs, it is journaled as rejected.
    ///
    /// # Panics
    ///
    /// Panics if the step is not deterministic.
    pub fn regenerate(&mut self, generator: Option<&str>) -> &mut Self {
        let kind = IncomingKind::Regenerate {
            generator: generator.map(str::to_owned),
        };
        self.input(kind, Vec::new(), TEXT_CODEC, None, None)
    }

    /// The regeneration in progress, if any: its call id and what it
    /// rebuilds. It is not listed by [`AgentHarness::pending_llm`].
    pub fn pending_regeneration(&self) -> Option<(CallId, Regeneration)> {
        self.cell
            .regenerating()
            .map(|(call_id, regeneration)| (call_id.clone(), regeneration.clone()))
    }

    /// The timers the agent holds, as `(id, due time)` in id order.
    pub fn pending_timers(&self) -> Vec<(String, Timestamp)> {
        self.cell
            .timers
            .iter()
            .map(|(id, due)| (id.clone(), *due))
            .collect()
    }

    /// The waits the agent has open, its asks included, as `(wait, due time
    /// of its timeout if it has one)` in wait id order.
    pub fn open_waits(&self) -> Vec<(WaitId, Option<Timestamp>)> {
        self.cell
            .waits
            .iter()
            .map(|(wait, due)| (wait.clone(), *due))
            .collect()
    }

    /// The asks the agent has open, as `(ask, agent asked, due time)` in
    /// wait id order.
    pub fn open_asks(&self) -> Vec<(WaitId, AgentRef, Timestamp)> {
        self.cell
            .asks
            .iter()
            .filter_map(|(ask, to)| {
                // Every ask has a timeout.
                let due = self.cell.waits.get(ask).copied().flatten()?;
                Some((ask.clone(), to.clone(), due))
            })
            .collect()
    }

    /// Delivers the firing of the timer `id`, with the due time the agent
    /// holds it with, whatever the harness's clock says. The timer is
    /// consumed, whether the agent accepts the firing or not.
    ///
    /// # Panics
    ///
    /// Panics if the agent holds no timer `id` (the message does not repeat
    /// the id), or the step is not deterministic.
    pub fn fire_timer(&mut self, id: &str) -> &mut Self {
        let due = *self
            .cell
            .timers
            .get(id)
            .expect("fire_timer: the agent holds no timer with this id");
        self.deliver_firing(id, due)
    }

    /// Delivers the firing of a timer `id` with due time `due` even if the
    /// agent holds no such timer, as a repeated or late firing of the
    /// runtime would arrive. The agent is not called: the input is
    /// journaled as rejected with reason `timer_not_pending`.
    ///
    /// # Panics
    ///
    /// Panics if the step is not deterministic.
    pub fn fire_stale_timer(&mut self, id: &str, due: Timestamp) -> &mut Self {
        self.deliver_firing(id, due)
    }

    /// Delivers `reply`, encoded as JSON, to the wait `wait`. If the wait
    /// is open and the agent accepts it, the wait is closed as answered; if
    /// the agent rejects it, or the wait is not open, it is journaled as
    /// rejected and an open wait stays open.
    ///
    /// # Panics
    ///
    /// Panics if `reply` cannot be encoded as JSON or the step is not
    /// deterministic.
    pub fn reply<T: Serialize>(&mut self, wait: &WaitId, reply: &T) -> &mut Self {
        let payload = JsonCodec::encode(reply).expect("reply must be encodable as JSON");
        let kind = IncomingKind::HumanInput { wait: wait.clone() };
        self.input(kind, payload, JsonCodec::NAME, None, None)
    }

    /// Delivers the timeout of the open wait `wait`, with the due time it
    /// was opened with, whatever the harness's clock says. The wait is
    /// closed, whether the agent accepts the timeout or not.
    ///
    /// # Panics
    ///
    /// Panics if `wait` is not open or has no timeout, or the step is not
    /// deterministic.
    pub fn time_out(&mut self, wait: &WaitId) -> &mut Self {
        let due = self
            .cell
            .waits
            .get(wait)
            .copied()
            .flatten()
            .unwrap_or_else(|| panic!("time_out: wait {wait} is not open or has no timeout"));
        self.deliver_timeout(wait, due)
    }

    /// Delivers every timer firing and wait timeout whose due time is at or
    /// before the harness's clock ([`AgentHarness::advance`]), ordered by
    /// due time, then by id. What came due is found once, before the first
    /// delivery: one that a handler cancels or closes meanwhile is not
    /// delivered, and one it schedules is left for the next call.
    ///
    /// # Panics
    ///
    /// Panics if a step is not deterministic.
    pub fn fire_due(&mut self) -> &mut Self {
        /// What came due.
        enum Due {
            Timer(String),
            Wait(WaitId),
        }
        let mut due: Vec<(Timestamp, String, Due)> = Vec::new();
        for (id, at) in &self.cell.timers {
            if *at <= self.now {
                due.push((*at, id.clone(), Due::Timer(id.clone())));
            }
        }
        for (wait, at) in &self.cell.waits {
            if let Some(at) = at.filter(|at| *at <= self.now) {
                due.push((at, wait.0.clone(), Due::Wait(wait.clone())));
            }
        }
        due.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        for (at, _, item) in due {
            match item {
                Due::Timer(id) if self.cell.timers.get(&id) == Some(&at) => {
                    self.deliver_firing(&id, at);
                }
                Due::Wait(wait) if self.cell.waits.get(&wait) == Some(&Some(at)) => {
                    self.deliver_timeout(&wait, at);
                }
                Due::Timer(_) | Due::Wait(_) => {}
            }
        }
        self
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

    /// Every message sent so far, in the order sent, the automatic
    /// `rejected` replies included.
    pub fn sent(&self) -> &[Outgoing] {
        &self.sent
    }

    /// LLM calls whose intent is journaled and that have no result or failure yet.
    pub fn pending_llm(&self) -> Vec<(CallId, LlmRequest)> {
        self.cell
            .pending_calls
            .iter()
            .filter_map(|(call_id, pending)| match pending {
                PendingCall::Llm(request) => Some((call_id.clone(), request.clone())),
                PendingCall::Tool { .. } | PendingCall::Regenerate(_) => None,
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
                PendingCall::Llm(_) | PendingCall::Regenerate(_) => None,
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
        // Compared with `==` so a failure does not print the turns.
        assert!(
            replayed.conversation == self.cell.conversation,
            "replayed conversation differs"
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
    /// record's and its timestamp. No outputs or sent messages are
    /// known. The fixture's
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
            sent: Vec::new(),
            now,
            next_offset,
            policy: None,
        })
    }

    /// Delivers a tool outcome with an empty payload.
    fn tool_outcome(
        &mut self,
        kind: IncomingKind,
        call_id: &CallId,
        reason: Option<&str>,
    ) -> &mut Self {
        self.input(
            kind,
            Vec::new(),
            TEXT_CODEC,
            Some(call_id.clone()),
            reason.map(str::to_owned),
        )
    }

    /// Delivers a timer firing, with an empty payload.
    fn deliver_firing(&mut self, id: &str, due: Timestamp) -> &mut Self {
        let kind = IncomingKind::TimerFired {
            id: id.to_owned(),
            due,
        };
        self.input(kind, Vec::new(), TEXT_CODEC, None, None)
    }

    /// Delivers a wait timeout, with an empty payload.
    fn deliver_timeout(&mut self, wait: &WaitId, due: Timestamp) -> &mut Self {
        let kind = IncomingKind::WaitTimedOut {
            wait: wait.clone(),
            due,
        };
        self.input(kind, Vec::new(), TEXT_CODEC, None, None)
    }

    /// A message from `from`, making the ask `ask` if any.
    fn message<T: Serialize>(
        &mut self,
        from: &AgentRef,
        ask: Option<WaitId>,
        body: &T,
    ) -> &mut Self {
        let payload = JsonCodec::encode(body).expect("message must be encodable as JSON");
        let kind = IncomingKind::Message {
            from: from.clone(),
            ask,
        };
        self.input(kind, payload, JsonCodec::NAME, None, None)
    }

    /// The agent asked by the open ask `ask`; panics, naming `method`, if
    /// it is not open.
    fn asked(&self, method: &str, ask: &WaitId) -> AgentRef {
        self.cell
            .asks
            .get(ask)
            .unwrap_or_else(|| panic!("{method}: ask {ask} is not open"))
            .clone()
    }

    /// The reply of `from` to `ask`.
    fn agent_reply(
        &mut self,
        from: AgentRef,
        ask: &WaitId,
        rejected: bool,
        payload: Vec<u8>,
    ) -> &mut Self {
        let kind = IncomingKind::Reply {
            from,
            ask: ask.clone(),
            rejected,
        };
        self.input(kind, payload, JsonCodec::NAME, None, None)
    }

    /// The next input, without a command id.
    fn incoming(&self, kind: IncomingKind, payload: Vec<u8>, codec: &str) -> Incoming {
        Incoming {
            kind,
            payload,
            codec: codec.to_owned(),
            call_id: None,
            command_id: None,
            reason: None,
            cause: Cause {
                topic: HARNESS_TOPIC.to_owned(),
                partition: 0,
                offset: self.next_offset,
            },
            timestamp: self.now,
        }
    }

    /// Runs the next input, with no command id.
    fn input(
        &mut self,
        kind: IncomingKind,
        payload: Vec<u8>,
        codec: &str,
        call_id: Option<CallId>,
        reason: Option<String>,
    ) -> &mut Self {
        let mut incoming = self.incoming(kind, payload, codec);
        incoming.call_id = call_id;
        incoming.reason = reason;
        self.run(incoming)
    }

    /// Runs `incoming` through the agent twice and applies the result.
    fn run(&mut self, incoming: Incoming) -> &mut Self {
        self.next_offset += 1;
        let out = step_with::<A>(
            &self.agent_id,
            &self.cell,
            incoming.clone(),
            self.policy.as_ref(),
        );
        let again = step_with::<A>(&self.agent_id, &self.cell, incoming, self.policy.as_ref());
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
        self.sent.extend(out.messages);
        self.outputs
            .extend(out.outputs.into_iter().map(|o| o.payload));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::time::{SystemTime, UNIX_EPOCH};
    use truso_core::{
        Agent, ConversationPolicy, ConverseRequest, Ctx, Decision, Input, Kind, OutgoingKind,
        ReplyOutcome, Summariser, ToolRequest,
    };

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

    // ---- Conversation ----------------------------------------------------

    /// Talks through the runtime-kept conversation: `Say` appends a user
    /// turn and asks the model, a result is appended as a turn.
    struct Talker;

    impl Agent for Talker {
        const TYPE: &'static str = "talker";
        type State = u32;
        type Command = String;
        type Event = ();

        fn handle(_: &u32, input: Input<String>, ctx: &mut Ctx) -> Decision<()> {
            match input {
                Input::Command(text) => {
                    ctx.append(Message::user(text));
                    ctx.converse(ConverseRequest {
                        model: "m".into(),
                        system: None,
                        tools: vec![],
                        max_tokens: 64,
                        params: serde_json::Map::new(),
                    });
                    Decision::Accept(vec![])
                }
                Input::LlmResult(result) => {
                    ctx.append(result.output.message);
                    Decision::Accept(vec![()])
                }
                _ => Decision::Reject("unexpected input".into()),
            }
        }

        fn apply(state: &mut u32, _: &()) {
            *state += 1;
        }
    }

    /// Summariser that asks model `sum` and renders `[S] {summary}`.
    struct Sum;

    impl Summariser for Sum {
        fn name(&self) -> &str {
            "sum"
        }

        fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
            let texts: Vec<String> = turns.iter().map(Message::text).collect();
            LlmRequest::prompt("sum", format!("{previous:?}|{}", texts.join("|")), 32)
        }

        fn summary(&self, output: &LlmOutput) -> Option<String> {
            Some(output.message.text()).filter(|text| !text.is_empty())
        }

        fn render(&self, summary: &str) -> String {
            format!("[S] {summary}")
        }
    }

    fn policy(turns: usize, keep: usize) -> ConversationPolicy {
        ConversationPolicy {
            max_input_tokens: None,
            max_turns: Some(turns),
            keep_recent: keep,
            summariser: std::sync::Arc::new(Sum),
            others: Vec::new(),
        }
    }

    /// One `Say` and the model's reply `r{n}`.
    fn round(h: &mut AgentHarness<Talker>, n: usize) {
        h.send(format!("q{n}"));
        let (call, _) = h.pending_llm().remove(0);
        h.resolve_llm(&call, &format!("r{n}"));
    }

    #[test]
    fn conversation_and_view_follow_a_compaction() {
        let mut h = AgentHarness::<Talker>::new("t").with_conversation(policy(6, 2));
        assert_eq!(h.view(), None);
        for n in 0..3 {
            round(&mut h, n);
        }
        assert_eq!(h.conversation().len(), 6);
        h.send("q3".into());
        // The conversation call waits behind the summary call.
        let pending = h.pending_llm();
        assert_eq!(pending.len(), 1, "only the summary call is out");
        assert_eq!(pending[0].1.model, "sum");
        h.resolve_llm(&pending[0].0, "S");
        let after = h.pending_llm();
        assert_eq!(after.len(), 1, "the delayed call is sent");
        assert_eq!(after[0].1.model, "m");
        assert!(
            after[0]
                .1
                .system
                .as_deref()
                .is_some_and(|s| s.contains("[S] S")),
            "the delayed call reads the rendered summary"
        );
        let view = h.view().unwrap();
        assert_eq!((view.version, view.summary.as_str()), (1, "S"));
        let kept = h
            .cell
            .conversation
            .turns
            .iter()
            .filter(|turn| turn.seq > view.covers_up_to)
            .count();
        assert_eq!(h.conversation().len(), kept);
        assert!(h.conversation().len() < 7, "the conversation was cut");
        h.assert_replay_matches();
    }

    // ---- Regeneration ----------------------------------------------------

    /// [`Sum`], named `other`, rendering `[O] {summary}`.
    struct Other;

    impl Summariser for Other {
        fn name(&self) -> &str {
            "other"
        }

        fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
            Sum.request(previous, turns)
        }

        fn summary(&self, output: &LlmOutput) -> Option<String> {
            Sum.summary(output)
        }

        fn render(&self, summary: &str) -> String {
            format!("[O] {summary}")
        }
    }

    /// [`policy`] with [`Other`] as an extra summariser.
    fn policy2(turns: usize, keep: usize) -> ConversationPolicy {
        ConversationPolicy {
            others: vec![std::sync::Arc::new(Other)],
            ..policy(turns, keep)
        }
    }

    /// A harness on `policy` whose conversation was compacted once: view
    /// version 1 with summary `S`, the delayed call answered, no call
    /// pending.
    fn viewed(policy: ConversationPolicy) -> AgentHarness<Talker> {
        let mut h = AgentHarness::<Talker>::new("t").with_conversation(policy);
        for n in 0..3 {
            round(&mut h, n);
        }
        h.send("q3".into());
        let (summary, _) = h.pending_llm().remove(0);
        h.resolve_llm(&summary, "S");
        let (delayed, _) = h.pending_llm().remove(0);
        h.resolve_llm(&delayed, "r3");
        assert!(h.pending_llm().is_empty());
        assert_eq!(h.view().unwrap().version, 1);
        h
    }

    #[test]
    fn regenerate_then_resolve_updates_view() {
        let mut h = viewed(policy(6, 2));
        let before = h.view().unwrap();
        let conversation = h.conversation();
        h.regenerate(None);
        let (call, regeneration) = h.pending_regeneration().expect("a regeneration");
        assert_eq!(
            regeneration,
            Regeneration {
                cut_seq: before.covers_up_to,
                generator: "sum".into(),
            }
        );
        assert!(h.pending_llm().is_empty(), "a regeneration is no LLM call");
        h.resolve_llm(&call, "S2");
        let after = h.view().unwrap();
        assert_eq!(
            (
                after.version,
                after.summary.as_str(),
                after.generator.as_str()
            ),
            (2, "S2", "sum")
        );
        assert_eq!(after.covers_up_to, before.covers_up_to);
        assert!(h.conversation() == conversation, "the turns are unchanged");
        assert_eq!(h.pending_regeneration(), None);
        h.assert_replay_matches();
    }

    #[test]
    fn regenerate_with_other_generator() {
        let mut h = viewed(policy2(6, 2));
        h.regenerate(Some("other"));
        let (call, regeneration) = h.pending_regeneration().expect("a regeneration");
        assert_eq!(regeneration.generator, "other");
        h.resolve_llm(&call, "O2");
        let view = h.view().unwrap();
        assert_eq!(
            (view.version, view.generator.as_str(), view.summary.as_str()),
            (2, "other", "O2")
        );
        h.assert_replay_matches();
    }

    #[test]
    fn regenerate_rejected_without_view() {
        let mut h = AgentHarness::<Talker>::new("t").with_conversation(policy(6, 2));
        round(&mut h, 0);
        h.regenerate(None);
        let last = h.journal().last().unwrap();
        assert_eq!(last.kind(), Kind::InputRejected);
        assert_eq!(last.reason.as_deref(), Some("no_view"));
        assert_eq!(h.pending_regeneration(), None);
        h.assert_replay_matches();
    }

    #[test]
    fn fail_regeneration_keeps_view() {
        let mut h = viewed(policy(6, 2));
        let before = h.view().unwrap();
        h.regenerate(None);
        let (call, _) = h.pending_regeneration().expect("a regeneration");
        h.fail_llm(&call, "provider_failed");
        assert_eq!(h.view(), Some(before));
        assert_eq!(h.pending_regeneration(), None);
        assert_eq!(h.journal().last().unwrap().kind(), Kind::LlmFailed);
        h.assert_replay_matches();
    }

    #[test]
    fn assert_replay_matches_catches_a_conversation_difference() {
        let mut h = AgentHarness::<Talker>::new("t");
        h.send("SECRET-MARKER".into());
        h.cell.conversation.turns.pop();
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            h.assert_replay_matches();
        }));
        let payload = caught.expect_err("a difference is caught");
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .expect("a text panic");
        assert!(message.contains("conversation"), "{message}");
        assert!(!message.contains("SECRET-MARKER"), "{message}");
    }

    #[test]
    #[should_panic(expected = "keep_recent")]
    fn with_conversation_refuses_keep_recent_0() {
        let _ = AgentHarness::<Talker>::new("t").with_conversation(policy(4, 0));
    }

    #[test]
    #[should_panic(expected = "max_turns = 2 and keep_recent = 2")]
    fn with_conversation_refuses_max_turns_at_keep_recent() {
        let _ = AgentHarness::<Talker>::new("t").with_conversation(policy(2, 2));
    }

    #[test]
    #[should_panic(expected = "max_turns = 1 and keep_recent = 2")]
    fn with_conversation_refuses_max_turns_below_keep_recent() {
        let _ = AgentHarness::<Talker>::new("t").with_conversation(policy(1, 2));
    }

    #[test]
    fn check_catches_a_snapshot_with_another_conversation() {
        let mut h = AgentHarness::<Talker>::new("t").with_conversation(policy(6, 2));
        for n in 0..3 {
            round(&mut h, n);
        }
        h.send("q3".into());
        let (summary, _) = h.pending_llm().remove(0);
        h.resolve_llm(&summary, "S");
        assert!(h.view().is_some() && !h.conversation().is_empty());

        // The snapshot is written from the cell, the expected state from
        // the cell's state: only the conversation differs from the replay.
        h.cell.conversation.turns.pop();
        let dir = tempfile::tempdir().unwrap();
        h.save_fixture(dir.path()).unwrap();
        let result = GoldenFixture::load(dir.path()).unwrap().check::<Talker>();
        assert!(
            matches!(result, Err(GoldenError::StateDiffers { which: "snapshot" })),
            "{result:?}"
        );
    }

    /// Schedules timers and opens waits on command, logs what it receives.
    struct Clockwork;

    #[derive(Serialize, Deserialize)]
    enum ClockCmd {
        Set { id: String, after_ms: u64 },
        Ask { timeout_ms: Option<u64> },
    }

    impl Agent for Clockwork {
        const TYPE: &'static str = "clockwork";
        type State = Vec<String>;
        type Command = ClockCmd;
        type Event = String;

        fn handle(_: &Vec<String>, input: Input<ClockCmd>, ctx: &mut Ctx) -> Decision<String> {
            match input {
                Input::Command(ClockCmd::Set { id, after_ms }) => {
                    ctx.schedule(&id, Duration::from_millis(after_ms));
                    Decision::Accept(vec![])
                }
                Input::Command(ClockCmd::Ask { timeout_ms }) => {
                    ctx.await_human(&"q", timeout_ms.map(Duration::from_millis));
                    Decision::Accept(vec![])
                }
                Input::TimerFired(fired) => Decision::Accept(vec![format!("fired {}", fired.id)]),
                Input::HumanInput(input) if input.reply == serde_json::json!({ "ok": false }) => {
                    Decision::Reject("refused".into())
                }
                Input::HumanInput(input) => {
                    Decision::Accept(vec![format!("answered {}", input.wait)])
                }
                Input::WaitTimedOut(out) => {
                    Decision::Accept(vec![format!("timed out {}", out.wait)])
                }
                _ => Decision::Reject("unexpected".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    fn set(h: &mut AgentHarness<Clockwork>, id: &str, after_ms: u64) {
        h.send(ClockCmd::Set {
            id: id.into(),
            after_ms,
        });
    }

    fn ask(h: &mut AgentHarness<Clockwork>, timeout_ms: Option<u64>) -> WaitId {
        h.send(ClockCmd::Ask { timeout_ms });
        h.open_waits().last().unwrap().0.clone()
    }

    #[test]
    fn harness_fires_due_timers_in_order() {
        let mut h = AgentHarness::<Clockwork>::new("a");
        set(&mut h, "b", 200);
        set(&mut h, "c", 100);
        set(&mut h, "a", 100);
        assert_eq!(h.pending_timers().len(), 3);
        h.advance(Duration::from_millis(150)).fire_due();
        assert_eq!(h.state(), &["fired a", "fired c"]);
        assert_eq!(h.pending_timers().len(), 1);
        h.advance(Duration::from_millis(100)).fire_due();
        assert_eq!(h.state(), &["fired a", "fired c", "fired b"]);
        assert!(h.pending_timers().is_empty());
        // The consumed timer cannot fire again, and a stale firing is only
        // journaled.
        h.fire_stale_timer("b", Timestamp::from_millis(START_MS + 200));
        let last = h.journal().last().unwrap();
        assert_eq!(last.kind(), truso_core::Kind::InputRejected);
        assert_eq!(h.state().len(), 3);
    }

    #[test]
    fn harness_reply_and_time_out() {
        let mut h = AgentHarness::<Clockwork>::new("a");
        let open = ask(&mut h, None);
        let timed = ask(&mut h, Some(1_000));
        assert_eq!((open.0.as_str(), timed.0.as_str()), ("a:w1", "a:w2"));
        assert_eq!(h.open_waits().len(), 2);

        // A refused reply leaves the wait open.
        h.reply(&open, &serde_json::json!({ "ok": false }));
        assert_eq!(h.open_waits().len(), 2);
        h.reply(&open, &serde_json::json!({ "ok": true }));
        assert_eq!(h.state(), &["answered a:w1"]);
        assert_eq!(
            h.open_waits(),
            [(
                timed.clone(),
                Some(Timestamp::from_millis(START_MS + 1_000))
            )]
        );

        h.time_out(&timed);
        assert_eq!(h.state(), &["answered a:w1", "timed out a:w2"]);
        assert!(h.open_waits().is_empty());
        // A reply to a closed wait is rejected without calling the agent.
        h.reply(&timed, &serde_json::json!(1));
        assert_eq!(h.state().len(), 2);
        assert_eq!(
            h.journal().last().unwrap().kind(),
            truso_core::Kind::InputRejected
        );
    }

    #[test]
    fn advance_then_fire_due_fires_only_what_is_due() {
        let mut h = AgentHarness::<Clockwork>::new("a");
        set(&mut h, "t", 1_000);
        let wait = ask(&mut h, Some(5_000));
        let before = h.journal().len();
        h.fire_due();
        assert_eq!(h.journal().len(), before, "nothing is due yet");

        h.advance(Duration::from_millis(1_000)).fire_due();
        assert_eq!(h.state(), &["fired t"]);
        assert_eq!(h.open_waits().len(), 1);

        h.advance(Duration::from_millis(3_999)).fire_due();
        assert_eq!(h.state(), &["fired t"]);
        h.advance(Duration::from_millis(1)).fire_due();
        assert_eq!(
            h.state(),
            &["fired t".to_owned(), format!("timed out {wait}")]
        );
        assert!(h.open_waits().is_empty());
    }

    #[test]
    #[should_panic(expected = "the agent holds no timer")]
    fn fire_timer_panics_for_a_timer_not_held() {
        AgentHarness::<Clockwork>::new("a").fire_timer("x");
    }

    #[test]
    #[should_panic(expected = "has no timeout")]
    fn time_out_panics_for_a_wait_without_a_timeout() {
        let mut h = AgentHarness::<Clockwork>::new("a");
        let wait = ask(&mut h, None);
        h.time_out(&wait);
    }

    // ---- Messages --------------------------------------------------------

    /// Sends, asks and replies on command; logs what it receives.
    struct Courier;

    #[derive(Serialize, Deserialize)]
    enum Parcel {
        Tell(String),
        Ask(String),
        Note(String),
        Refuse,
    }

    impl Agent for Courier {
        const TYPE: &'static str = "courier";
        type State = Vec<String>;
        type Command = Parcel;
        type Event = String;

        fn handle(_: &Vec<String>, input: Input<Parcel>, ctx: &mut Ctx) -> Decision<String> {
            let log = |line: String| Decision::Accept(vec![line]);
            match input {
                Input::Command(Parcel::Tell(to)) => {
                    ctx.send("courier", &to, &Parcel::Note("hi".into()));
                    Decision::Accept(vec![])
                }
                Input::Command(Parcel::Ask(to)) => {
                    ctx.ask(
                        "courier",
                        &to,
                        &Parcel::Note("well?".into()),
                        Duration::from_secs(5),
                    );
                    Decision::Accept(vec![])
                }
                Input::Command(Parcel::Note(text)) => log(format!("command {text}")),
                Input::Message(message) => match message.body {
                    Parcel::Note(text) => {
                        if let Some(to) = &message.reply_to {
                            ctx.reply(to, &text);
                        }
                        log(format!("message {} {text}", message.from.id))
                    }
                    _ => Decision::Reject("refused".into()),
                },
                Input::Reply(reply) => {
                    let outcome = match reply.outcome {
                        ReplyOutcome::Answered(value) => value.to_string(),
                        ReplyOutcome::Rejected => "rejected".into(),
                    };
                    log(format!("reply {} {} {outcome}", reply.ask, reply.from.id))
                }
                Input::AskTimedOut(out) => log(format!("timed out {}", out.ask)),
                _ => Decision::Reject("unexpected".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    fn courier(id: &str) -> AgentRef {
        AgentRef {
            agent_type: "courier".into(),
            id: id.into(),
        }
    }

    #[test]
    fn harness_records_what_was_sent() {
        let mut h = AgentHarness::<Courier>::new("a");
        assert!(h.sent().is_empty());
        h.send(Parcel::Tell("b".into()));
        h.send(Parcel::Ask("c".into()));
        // A rejected input sends nothing.
        h.send(Parcel::Refuse);
        let sent: Vec<_> = h
            .sent()
            .iter()
            .map(|m| (m.to.clone(), m.what.clone(), m.body.clone()))
            .collect();
        let ask = WaitId("a:w1".into());
        assert_eq!(
            sent,
            [
                (
                    courier("b"),
                    OutgoingKind::Message,
                    br#"{"Note":"hi"}"#.to_vec()
                ),
                (
                    courier("c"),
                    OutgoingKind::Ask(ask),
                    br#"{"Note":"well?"}"#.to_vec()
                ),
            ]
        );
        for message in h.sent() {
            let record = &h.journal()[usize::try_from(message.seq).unwrap() - 1];
            assert_eq!(record.kind(), Kind::MessageSent);
        }
        h.assert_replay_matches();
    }

    #[test]
    fn harness_delivers_a_message_and_an_ask() {
        let mut h = AgentHarness::<Courier>::new("b");
        h.deliver(&courier("a"), &Parcel::Note("one".into()));
        assert_eq!(h.state(), &["message a one"]);
        assert!(h.sent().is_empty());
        let peer = h.journal()[0].peer.as_ref().unwrap();
        assert_eq!((peer.agent_id.as_str(), peer.ask.as_deref()), ("a", None));

        let ask = WaitId("a:w7".into());
        h.deliver_ask(&courier("a"), &ask, &Parcel::Note("two".into()));
        h.deliver_ask(&courier("a"), &ask, &Parcel::Refuse);
        let sent: Vec<_> = h
            .sent()
            .iter()
            .map(|m| (m.to.clone(), m.what.clone(), m.body.clone()))
            .collect();
        assert_eq!(
            sent,
            [
                (
                    courier("a"),
                    OutgoingKind::Reply(ask.clone()),
                    br#""two""#.to_vec()
                ),
                (courier("a"), OutgoingKind::Rejected(ask), Vec::new()),
            ]
        );
        h.assert_replay_matches();
    }

    #[test]
    fn harness_answers_and_times_out_an_ask() {
        let mut h = AgentHarness::<Courier>::new("a");
        for to in ["b", "c", "d", "e"] {
            h.send(Parcel::Ask(to.into()));
        }
        let w = |n: u32| WaitId(format!("a:w{n}"));
        let due = Timestamp::from_millis(START_MS + 5_000);
        assert_eq!(
            h.open_asks(),
            [
                (w(1), courier("b"), due),
                (w(2), courier("c"), due),
                (w(3), courier("d"), due),
                (w(4), courier("e"), due),
            ]
        );
        h.answer(&w(1), &serde_json::json!({ "ok": true }));
        h.answer_rejected(&w(2));
        h.time_out(&w(3));
        h.advance(Duration::from_secs(5)).fire_due();
        assert_eq!(
            h.state(),
            &[
                r#"reply a:w1 b {"ok":true}"#,
                "reply a:w2 c rejected",
                "timed out a:w3",
                "timed out a:w4",
            ]
        );
        assert!(h.open_asks().is_empty() && h.open_waits().is_empty());
        assert_eq!(h.sent().len(), 4, "closing an ask sends nothing");
        h.assert_replay_matches();
    }

    #[test]
    #[should_panic(expected = "answer: ask a:w9 is not open")]
    fn answer_panics_for_an_ask_not_open() {
        AgentHarness::<Courier>::new("a").answer(&WaitId("a:w9".into()), &"SECRET");
    }

    #[test]
    fn harness_send_with_id_dedupes() {
        let mut h = AgentHarness::<Courier>::new("a");
        let note = |text: &str| Parcel::Note(text.into());
        h.send_with_id(&note("one"), "id-1");
        h.send_with_id(&note("two"), "id-1");
        h.send_with_id(&note("three"), "id-2");
        assert_eq!(h.state(), &["command one", "command three"]);
        let rejected = h
            .journal()
            .iter()
            .find(|e| e.kind() == Kind::InputRejected)
            .unwrap();
        assert_eq!(rejected.reason.as_deref(), Some("duplicate_command"));
        assert_eq!(rejected.command_id.as_deref(), Some("id-1"));
        // Past the window the id is new again.
        h.advance(Courier::DEDUPE_WINDOW);
        h.send_with_id(&note("four"), "id-1");
        assert_eq!(h.state().len(), 3);
        h.assert_replay_matches();
    }
}
