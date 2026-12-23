//! The context handed to [`Agent::handle`](crate::Agent::handle).

use crate::agent::{ConverseRequest, LlmRequest, Message, ToolRequest};
use crate::codec::{Codec, JsonCodec};
use crate::ids::{AgentId, CallId, Timestamp, WaitId};
use crate::messages::{AgentRef, Draft, OutgoingKind, ReplyTo};
use crate::step::EffectRequest;
use crate::waits;
use serde::Serialize;
use std::fmt;
use std::time::Duration;

/// Deterministic environment for one call of `handle`.
///
/// Everything it returns is derived from the incoming record and the journal
/// position, so running `handle` twice on the same input gives the same result.
pub struct Ctx {
    agent_id: AgentId,
    now: Timestamp,
    rng: u64,
    first_intent_seq: u64,
    /// LLM and tool calls, in the order `handle` made them.
    pub(crate) calls: Vec<EffectRequest>,
    pub(crate) outputs: Vec<Vec<u8>>,
    /// Why an output, tool arguments or a message could not be encoded; the
    /// first such error rejects the whole input.
    pub(crate) encode_error: Option<String>,
    /// The conversation as this decision changes it.
    pub(crate) conversation: ConversationDraft,
    /// Timer, wait and message operations, in the order `handle` made them;
    /// applied only if the input is accepted.
    pub(crate) operations: Vec<Operation>,
    /// The number the next wait opened takes: the cell's counter plus the
    /// waits opened so far in this decision.
    next_wait: u64,
}

/// Counts and lengths only: outputs, calls and wait requests are never
/// printed.
impl fmt::Debug for Ctx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctx")
            .field("agent_id", &self.agent_id)
            .field("now", &self.now)
            .field("first_intent_seq", &self.first_intent_seq)
            .field("calls", &self.calls.len())
            .field("outputs", &self.outputs.len())
            .field("encode_error", &self.encode_error.is_some())
            .field("conversation", &self.conversation)
            .field("operations", &self.operations)
            .field("next_wait", &self.next_wait)
            .finish()
    }
}

impl Ctx {
    /// Creates a context. `step_seq` is the first seq of the step (seeds `random`);
    /// `first_intent_seq` is the seq the first intent record will take;
    /// `conversation` is the cell's conversation as the decision starts;
    /// `next_wait` is the cell's wait counter.
    pub(crate) fn new(
        agent_id: &AgentId,
        now: Timestamp,
        step_seq: u64,
        first_intent_seq: u64,
        conversation: ConversationDraft,
        next_wait: u64,
    ) -> Self {
        Ctx {
            agent_id: agent_id.clone(),
            now,
            rng: seed(agent_id, step_seq),
            first_intent_seq,
            calls: Vec::new(),
            outputs: Vec::new(),
            encode_error: None,
            conversation,
            operations: Vec::new(),
            next_wait,
        }
    }

    /// Id of the agent being handled.
    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    /// The timestamp of the incoming record. The only clock `handle` may read.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    /// A pseudo-random number, stable for the same agent and journal position.
    pub fn random(&mut self) -> u64 {
        // splitmix64
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Emits an output, encoded as JSON. Published only if the step commits.
    ///
    /// If the value cannot be encoded, the whole input is rejected.
    pub fn emit<T: Serialize>(&mut self, output: &T) {
        match JsonCodec::encode(output) {
            Ok(bytes) => self.outputs.push(bytes),
            Err(e) => {
                self.encode_error
                    .get_or_insert_with(|| format!("output encoding failed: {e}"));
            }
        }
    }

    /// Requests an LLM call and returns its id. The call runs only after the
    /// step commits; its result arrives later as [`Input::LlmResult`](crate::Input::LlmResult).
    pub fn call_llm(&mut self, req: LlmRequest) -> CallId {
        let call_id = self.next_call_id();
        self.calls.push(EffectRequest::Llm {
            call_id: call_id.clone(),
            request: req,
        });
        call_id
    }

    /// Requests a call of the tool `tool` with `args`, encoded as JSON, and
    /// returns its id. The call runs only after the step commits; its outcome
    /// arrives later as [`Input::ToolResult`](crate::Input::ToolResult).
    ///
    /// If `args` cannot be encoded, the whole input is rejected.
    pub fn call_tool<T: Serialize>(&mut self, tool: &str, args: &T) -> CallId {
        let call_id = self.next_call_id();
        match serde_json::to_value(args) {
            Ok(args) => self.calls.push(EffectRequest::Tool {
                call_id: call_id.clone(),
                request: ToolRequest {
                    tool: tool.to_owned(),
                    args,
                },
                retries: 0,
            }),
            Err(e) => {
                self.encode_error.get_or_insert_with(|| {
                    format!("arguments of tool {tool:?} failed to encode: {e}")
                });
            }
        }
        call_id
    }

    /// The conversation's turns kept verbatim, oldest first, with this
    /// decision's `append`s and `retract`s so far. Never the summary of
    /// older turns.
    pub fn conversation(&self) -> &[Message] {
        &self.conversation.turns
    }

    /// Adds `message` as the conversation's last turn. Journaled only if the
    /// input is accepted.
    pub fn append(&mut self, message: Message) {
        self.conversation.turns.push(message.clone());
        self.conversation.ops.push(DraftOp::Append(message));
    }

    /// Removes the last `count` turns, for example to roll back a turn
    /// whose call failed. It cannot remove a turn behind the summary, nor
    /// a turn an outstanding conversation call includes (one made in this
    /// decision included): a larger `count` removes what it may. Journaled
    /// only if the input is accepted and something is removed.
    pub fn retract(&mut self, count: usize) {
        let draft = &mut self.conversation;
        let removable = draft.turns.len().saturating_sub(draft.floor);
        let count = count.min(removable);
        if count == 0 {
            return;
        }
        draft.turns.truncate(draft.turns.len() - count);
        draft.ops.push(DraftOp::Retract(count as u64));
    }

    /// Requests a model call whose messages are the conversation's turns
    /// as they are now (with the summary of older turns, if any, after
    /// `request.system`), and returns its id. Turns appended later are not
    /// in it. The call runs only after the step commits; its result arrives
    /// as [`Input::LlmResult`](crate::Input::LlmResult), and the agent
    /// appends the reply itself.
    ///
    /// One conversation call at a time: if one is outstanding
    /// ([`Ctx::conversation_busy`]), or this decision already made one, the
    /// whole input is rejected with reason `conversation_call_pending`.
    pub fn converse(&mut self, request: ConverseRequest) -> CallId {
        let call_id = self.next_call_id();
        if self.conversation.busy {
            self.conversation.refused = true;
            return call_id;
        }
        self.calls.push(EffectRequest::Llm {
            call_id: call_id.clone(),
            request: request.fill(None, Vec::new()),
        });
        let draft = &mut self.conversation;
        draft.ops.push(DraftOp::Converse {
            index: self.calls.len() - 1,
            turns: draft.turns.len(),
            request,
        });
        draft.floor = draft.turns.len();
        draft.busy = true;
        call_id
    }

    /// Whether a conversation call is outstanding and this input does not
    /// answer it (or this decision made one): a [`Ctx::converse`] now would
    /// reject the input.
    pub fn conversation_busy(&self) -> bool {
        self.conversation.busy
    }

    /// Schedules the timer `id` to fire `after` from [`Ctx::now`], replacing
    /// a timer of the same id. Its firing arrives as
    /// [`Input::TimerFired`](crate::Input::TimerFired), never before the
    /// due time. Journaled only if the input is accepted.
    ///
    /// An id that is empty, longer than
    /// [`MAX_TIMER_ID_BYTES`](crate::timers::MAX_TIMER_ID_BYTES) bytes or
    /// holds a control character rejects the whole input with reason
    /// `timer_id_invalid`; a delay over [`MAX_DELAY`](crate::timers::MAX_DELAY)
    /// with `delay_too_long`; more than
    /// [`MAX_TIMERS`](crate::timers::MAX_TIMERS) timers held after the
    /// decision with `too_many_timers`.
    pub fn schedule(&mut self, id: &str, after: Duration) {
        self.operations.push(Operation::Schedule {
            id: id.to_owned(),
            after,
        });
    }

    /// Cancels the timer `id`, if one is held; it will not fire. Journaled
    /// only if the input is accepted and a timer is removed. An invalid id
    /// rejects the input as in [`Ctx::schedule`].
    pub fn cancel(&mut self, id: &str) {
        self.operations
            .push(Operation::Cancel { id: id.to_owned() });
    }

    /// Asks a human: emits the output `{"wait": <id>, "request": request}`
    /// and opens a wait, whose id it returns. The reply arrives as
    /// [`Input::HumanInput`](crate::Input::HumanInput); with a `timeout`,
    /// if no reply is accepted by [`Ctx::now`] + `timeout`, the wait closes
    /// and [`Input::WaitTimedOut`](crate::Input::WaitTimedOut) arrives
    /// instead. Ids are `"<agent>:w<n>"`, `n` counted per agent from 1.
    /// Journaled only if the input is accepted.
    ///
    /// If `request` cannot be encoded, the whole input is rejected. A
    /// timeout over [`MAX_DELAY`](crate::timers::MAX_DELAY) rejects it with
    /// reason `delay_too_long`; more than
    /// [`MAX_WAITS`](crate::waits::MAX_WAITS) waits open after the decision
    /// with `too_many_waits`.
    pub fn await_human<T: Serialize>(&mut self, request: &T, timeout: Option<Duration>) -> WaitId {
        let wait = self.next_wait_id();
        let output = waits::Request {
            wait: &wait,
            request,
        };
        match JsonCodec::encode(&output) {
            Ok(bytes) => self.outputs.push(bytes),
            Err(_) => {
                // The error's text may quote the request: not kept.
                self.encode_error
                    .get_or_insert_with(|| "wait request encoding failed".to_owned());
            }
        }
        self.operations.push(Operation::OpenWait {
            wait: wait.clone(),
            timeout,
            ask: None,
        });
        wait
    }

    /// Closes the wait `wait` (a human wait or an ask) if it is open: a
    /// later reply or timeout is rejected. Journaled only if the input is accepted and the wait is
    /// open (one opened earlier in this decision included). Closing the
    /// wait the input answers or times out writes nothing more.
    pub fn close_wait(&mut self, wait: &WaitId) {
        self.operations
            .push(Operation::CloseWait { wait: wait.clone() });
    }

    /// Sends `body`, encoded as JSON, to the agent `id` of type
    /// `agent_type`, which receives it as
    /// [`Input::Message`](crate::Input::Message) with this agent as its
    /// sender; the body must decode as a command of that type. An agent may
    /// send to itself. Sent only if the input is accepted, in the step's
    /// transaction.
    ///
    /// If `body` cannot be encoded, the whole input is rejected. A target
    /// that [`check_target`](crate::messages::check_target) refuses rejects
    /// it with reason `target_invalid`; more than
    /// [`MAX_MESSAGES_PER_DECISION`](crate::messages::MAX_MESSAGES_PER_DECISION)
    /// messages in the decision with `too_many_messages`.
    pub fn send<T: Serialize>(&mut self, agent_type: &str, id: &str, body: &T) {
        let to = AgentRef {
            agent_type: agent_type.to_owned(),
            id: id.to_owned(),
        };
        self.push_message(to, OutgoingKind::Message, body);
    }

    /// Asks the agent `id` of type `agent_type`: sends it `body` as
    /// [`Ctx::send`] does, with [`AgentMessage::reply_to`](crate::AgentMessage::reply_to)
    /// set, and opens a wait, whose id it returns. Its reply, or that it
    /// rejected the message, arrives as [`Input::Reply`](crate::Input::Reply);
    /// if neither came by [`Ctx::now`] + `timeout`, the ask closes and
    /// [`Input::AskTimedOut`](crate::Input::AskTimedOut) arrives instead.
    /// [`Ctx::close_wait`] gives the ask up. Ids are counted with those of
    /// [`Ctx::await_human`]. Journaled only if the input is accepted.
    ///
    /// The input is rejected as in [`Ctx::send`]; and with reason
    /// `delay_too_long` for a timeout over
    /// [`MAX_DELAY`](crate::timers::MAX_DELAY), with `too_many_waits` for
    /// more than [`MAX_WAITS`](crate::waits::MAX_WAITS) waits open after the
    /// decision, human waits and asks together.
    pub fn ask<T: Serialize>(
        &mut self,
        agent_type: &str,
        id: &str,
        body: &T,
        timeout: Duration,
    ) -> WaitId {
        let ask = self.next_wait_id();
        let to = AgentRef {
            agent_type: agent_type.to_owned(),
            id: id.to_owned(),
        };
        self.push_message(to.clone(), OutgoingKind::Ask(ask.clone()), body);
        self.operations.push(Operation::OpenWait {
            wait: ask.clone(),
            timeout: Some(timeout),
            ask: Some(to),
        });
        ask
    }

    /// Replies `body`, encoded as JSON, to the ask `to` came with
    /// ([`AgentMessage::reply_to`](crate::AgentMessage::reply_to)), in the
    /// step that received it or a later one. The asker receives it as
    /// [`Input::Reply`](crate::Input::Reply) if its ask is still open; a
    /// second reply to one ask is refused there. Sent only if the input is
    /// accepted; it counts as a message, and rejects the input as in
    /// [`Ctx::send`], with `target_invalid` also if `to` names an ask id
    /// that [`check_ask_id`](crate::messages::check_ask_id) refuses.
    pub fn reply<T: Serialize>(&mut self, to: &ReplyTo, body: &T) {
        let what = OutgoingKind::Reply(to.ask.clone());
        self.push_message(to.asker.clone(), what, body);
    }

    /// Records the message `body` to `to`; one that cannot be encoded
    /// rejects the input.
    fn push_message<T: Serialize>(&mut self, to: AgentRef, what: OutgoingKind, body: &T) {
        match serde_json::value::to_raw_value(body) {
            Ok(body) => self.operations.push(Operation::Send(Draft {
                to,
                what,
                body: Some(body),
            })),
            Err(_) => {
                // The error's text may quote the body: not kept.
                self.encode_error
                    .get_or_insert_with(|| "message encoding failed".to_owned());
            }
        }
    }

    /// Takes the id of the next wait opened.
    fn next_wait_id(&mut self) -> WaitId {
        let wait = WaitId::derive(&self.agent_id, self.next_wait);
        self.next_wait += 1;
        wait
    }

    /// The id the next call takes: derived from the seq of its intent record.
    fn next_call_id(&self) -> CallId {
        CallId::derive(
            &self.agent_id,
            self.first_intent_seq + self.calls.len() as u64,
        )
    }
}

/// The cell's conversation as one decision changes it: a working copy of
/// the turn messages and the changes made, in call order.
pub(crate) struct ConversationDraft {
    /// The turns, with the decision's changes so far.
    pub(crate) turns: Vec<Message>,
    /// How many of the first turns `retract` may not remove.
    pub(crate) floor: usize,
    /// Whether a conversation call is outstanding or was made.
    pub(crate) busy: bool,
    /// The decision's changes, in call order.
    pub(crate) ops: Vec<DraftOp>,
    /// Whether `converse` was called while `busy`: the input is rejected.
    pub(crate) refused: bool,
}

impl ConversationDraft {
    /// A draft of `turns` (the cell's turn messages) with no change yet.
    pub(crate) fn new(turns: Vec<Message>, floor: usize, busy: bool) -> Self {
        ConversationDraft {
            turns,
            floor,
            busy,
            ops: Vec::new(),
            refused: false,
        }
    }
}

/// Counts only: the turns are never printed.
impl fmt::Debug for ConversationDraft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConversationDraft")
            .field("turns", &self.turns.len())
            .field("floor", &self.floor)
            .field("busy", &self.busy)
            .field("ops", &self.ops.len())
            .field("refused", &self.refused)
            .finish()
    }
}

/// One change a decision made to the conversation.
pub(crate) enum DraftOp {
    /// `append`.
    Append(Message),
    /// `retract`, with the number of turns it removed (never 0).
    Retract(u64),
    /// `converse`.
    Converse {
        /// Index of its placeholder in `Ctx::calls`.
        index: usize,
        /// How many turns the working copy held at the call: its request
        /// holds these.
        turns: usize,
        /// The request, without its messages.
        request: ConverseRequest,
    },
}

/// One operation a decision made on the agent's timers or waits, or a
/// message it sends. The list keeps call order: the records it writes follow
/// it.
pub(crate) enum Operation {
    /// `schedule`.
    Schedule {
        /// The timer's id.
        id: String,
        /// Delay from the input's timestamp.
        after: Duration,
    },
    /// `cancel`.
    Cancel {
        /// The timer's id.
        id: String,
    },
    /// `await_human` or `ask`.
    OpenWait {
        /// The wait's id.
        wait: WaitId,
        /// Its timeout from the input's timestamp, if any.
        timeout: Option<Duration>,
        /// The agent asked, if it is an ask.
        ask: Option<AgentRef>,
    },
    /// `close_wait`.
    CloseWait {
        /// The wait's id.
        wait: WaitId,
    },
    /// `send`, `ask` or `reply`.
    Send(Draft),
}

/// Lengths only for timer ids and message bodies: they are never printed. A
/// wait id and a message's target are.
impl fmt::Debug for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Operation::Schedule { id, after } => f
                .debug_struct("Schedule")
                .field("id_len", &id.len())
                .field("after", after)
                .finish(),
            Operation::Cancel { id } => {
                f.debug_struct("Cancel").field("id_len", &id.len()).finish()
            }
            Operation::OpenWait { wait, timeout, ask } => f
                .debug_struct("OpenWait")
                .field("wait", wait)
                .field("timeout", timeout)
                .field("ask", ask)
                .finish(),
            Operation::CloseWait { wait } => {
                f.debug_struct("CloseWait").field("wait", wait).finish()
            }
            Operation::Send(draft) => f.debug_tuple("Send").field(draft).finish(),
        }
    }
}

/// FNV-1a 64 over the agent id and the seq: stable across processes and Rust versions.
fn seed(agent_id: &AgentId, seq: u64) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let bytes = agent_id
        .as_str()
        .bytes()
        .chain([0])
        .chain(seq.to_le_bytes());
    bytes.fold(OFFSET, |h, b| (h ^ u64::from(b)).wrapping_mul(PRIME))
}
