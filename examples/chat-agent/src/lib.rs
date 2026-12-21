//! An agent that runs a tool-use loop on any LLM provider: it asks the
//! model, calls every tool the model asks for, sends all the results back
//! in one message, and repeats until the model answers.
//!
//! The conversation is kept by the runtime ([`Ctx::append`],
//! [`Ctx::retract`], [`Ctx::converse`]) and journaled with the agent's
//! events, so it replays exactly: the results of one round are sent in the
//! order of the model's tool uses, not in the order they arrived.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use truso_core::{
    Agent, Block, CallId, ConverseRequest, Ctx, Decision, Input, LlmFailure, Message, Role,
    StopReason, ToolOutcome, ToolSpec,
};
use truso_effects::{HttpTool, HttpToolError, Semantics};

/// The model asked when none is set with [`set_model`].
pub const DEFAULT_MODEL: &str = "claude-opus-5-5";

/// Most tokens the agent asks the model to generate per call.
pub const MAX_TOKENS: u32 = 1024;

/// Name of the one tool the agent offers the model.
pub const LOOKUP: &str = "lookup";

/// The model of every turn that starts after it is first read.
static MODEL: OnceLock<String> = OnceLock::new();

/// Sets the model every turn asks, for the life of the process. Returns
/// `false`, changing nothing, if a model is already set. Call it before the
/// node starts: turns started earlier asked [`DEFAULT_MODEL`].
///
/// The model of a turn is recorded in the turn's first event, so replay and
/// the rest of the turn do not depend on this setting.
pub fn set_model(model: impl Into<String>) -> bool {
    MODEL.set(model.into()).is_ok()
}

/// The model a new turn asks. Reads the setting without writing it.
fn configured_model() -> &'static str {
    MODEL.get().map_or(DEFAULT_MODEL, String::as_str)
}

/// The chat agent.
pub struct ChatAgent;

impl ChatAgent {
    /// The tools offered to the model on every call: [`LOOKUP`].
    pub fn tools() -> Vec<ToolSpec> {
        vec![ToolSpec {
            name: LOOKUP.to_owned(),
            description: "Looks up an order by its id and returns what is known about it."
                .to_owned(),
            input_schema: lookup_schema(),
        }]
    }
}

/// JSON Schema of the [`LOOKUP`] tool's arguments: `{"id": <integer>}`.
fn lookup_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}},
        "required": ["id"]
    })
}

/// The [`LOOKUP`] tool as an idempotent [`HttpTool`] posting to `url`.
///
/// # Errors
///
/// If `url` is not an absolute `http` or `https` URL, or the HTTP client
/// cannot be built.
pub fn http_tool(url: &str) -> Result<HttpTool, HttpToolError> {
    HttpTool::new(LOOKUP, url, Semantics::Idempotent, lookup_schema())
}

/// Chat-agent state. The conversation itself is kept by the runtime
/// ([`Ctx::conversation`]).
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct State {
    /// Tool calls without an outcome yet: Truso call id to the id of the
    /// model's tool use it answers.
    pub waiting: BTreeMap<CallId, String>,
    /// Tool results collected for the next call, in arrival order.
    pub results: Vec<Block>,
    /// The model of the current turn, or of the last one.
    pub model: String,
}

impl State {
    /// Whether a call is pending: a tool call, or a conversation call
    /// (`ctx` is the context of the input being handled).
    pub fn busy(&self, ctx: &Ctx) -> bool {
        !self.waiting.is_empty() || ctx.conversation_busy()
    }
}

/// Commands the agent accepts.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum Cmd {
    /// Starts a turn: sends `text` as a user message to the model. Rejected
    /// while a call is pending.
    Ask {
        /// The text of the user message.
        text: String,
    },
}

/// Events the agent records. The conversation's changes are journaled by
/// the runtime, not in these.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Event {
    /// A turn started.
    Asked {
        /// The model the turn asks.
        model: String,
    },
    /// The model replied.
    Replied {
        /// The tool calls made for its tool uses: Truso call id to the
        /// model's tool-use id. Empty unless it stopped for tool use.
        calls: BTreeMap<CallId, String>,
    },
    /// A tool call got its outcome.
    ToolDone {
        /// Id of the call.
        call_id: CallId,
        /// The [`Block::ToolResult`] sent to the model for it.
        result: Block,
    },
    /// The results of the round were sent to the model, as one user
    /// message, in the order of the model's tool uses.
    ResultsSent,
    /// A call whose outcome was unknown got its outcome after all. Changes
    /// nothing: the model was already told the outcome is unknown.
    Late {
        /// Id of the call.
        call_id: CallId,
        /// The value the tool returned, or why it failed.
        outcome: Result<Value, String>,
    },
    /// An LLM call failed for good; the turn ends without an answer.
    Failed {
        /// Id of the call.
        call_id: CallId,
        /// Why it failed.
        reason: String,
    },
}

/// Output emitted when the model ends a turn:
/// `{"answer": <text>, "stop": <stop reason>}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Answer {
    /// The text of the model's last message.
    pub answer: String,
    /// Why the model stopped.
    pub stop: StopReason,
}

/// Output emitted when an LLM call fails for good:
/// `{"failed": <call id>, "reason": <reason>}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    /// Id of the call that failed.
    pub failed: String,
    /// Why it failed.
    pub reason: String,
}

impl Agent for ChatAgent {
    const TYPE: &'static str = "chat-agent";
    type State = State;
    type Command = Cmd;
    type Event = Event;

    fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
        match input {
            Input::Command(Cmd::Ask { text }) => {
                if state.busy(ctx) {
                    return Decision::Reject("a call is pending".to_owned());
                }
                let model = configured_model().to_owned();
                ctx.append(Message::user(text));
                converse(&model, ctx);
                Decision::Accept(vec![Event::Asked { model }])
            }
            Input::LlmResult(result) => {
                let output = result.output;
                let mut calls = BTreeMap::new();
                if output.stop == StopReason::ToolUse {
                    for block in &output.message.content {
                        if let Block::ToolUse { id, name, input } = block {
                            calls.insert(ctx.call_tool(name, input), id.clone());
                        }
                    }
                }
                if !calls.is_empty() {
                    ctx.append(output.message);
                    return Decision::Accept(vec![Event::Replied { calls }]);
                }
                // The turn ends, a tool-use stop without a tool use too:
                // there is nothing to wait for.
                ctx.emit(&Answer {
                    answer: output.message.text(),
                    stop: output.stop,
                });
                match final_message(output.message) {
                    Some(message) => ctx.append(message),
                    // No text left: the turn is dropped, as a failed one is.
                    None => drop_turn(ctx),
                }
                Decision::Accept(vec![Event::Replied { calls }])
            }
            Input::ToolResult(outcome) => {
                let Some(tool_use_id) = state.waiting.get(&outcome.call_id) else {
                    return Decision::Reject(format!(
                        "no tool call {} is waiting",
                        outcome.call_id
                    ));
                };
                let (content, is_error) = match outcome.outcome {
                    ToolOutcome::Ok(value) => (text_of(value), false),
                    ToolOutcome::Failed(reason)
                    | ToolOutcome::Rejected(reason)
                    | ToolOutcome::Unknown(reason) => (reason, true),
                };
                let result = Block::ToolResult {
                    tool_use_id: tool_use_id.clone(),
                    content,
                    is_error,
                };
                let mut events = vec![Event::ToolDone {
                    call_id: outcome.call_id,
                    result: result.clone(),
                }];
                if state.waiting.len() > 1 {
                    return Decision::Accept(events);
                }
                let mut results = state.results.clone();
                results.push(result);
                sort_results(&mut results, &last_tool_uses(ctx.conversation()));
                ctx.append(Message {
                    role: Role::User,
                    content: results,
                });
                converse(&state.model, ctx);
                events.push(Event::ResultsSent);
                Decision::Accept(events)
            }
            Input::LateResult(late) => Decision::Accept(vec![Event::Late {
                call_id: late.call_id,
                outcome: late.outcome,
            }]),
            _ => Decision::Reject("unsupported input".to_owned()),
        }
    }

    fn on_llm_failed(_state: &State, failure: LlmFailure, ctx: &mut Ctx) -> Decision<Event> {
        ctx.emit(&Failure {
            failed: failure.call_id.to_string(),
            reason: failure.reason.clone(),
        });
        drop_turn(ctx);
        Decision::Accept(vec![Event::Failed {
            call_id: failure.call_id,
            reason: failure.reason,
        }])
    }

    fn apply(state: &mut State, event: &Event) {
        match event {
            Event::Asked { model } => state.model.clone_from(model),
            Event::Replied { calls } => state
                .waiting
                .extend(calls.iter().map(|(k, v)| (k.clone(), v.clone()))),
            Event::ToolDone { call_id, result } => {
                state.waiting.remove(call_id);
                state.results.push(result.clone());
            }
            Event::ResultsSent => state.results.clear(),
            Event::Late { .. } => {}
            Event::Failed { .. } => {
                state.waiting.clear();
                state.results.clear();
            }
        }
    }
}

/// Drops the current turn from the conversation, up to and including the
/// user's text that started it, so the next turn sends a conversation the
/// model can continue.
fn drop_turn(ctx: &mut Ctx) {
    let count = turn_start(ctx.conversation());
    ctx.retract(count);
}

/// How many of the last turns of `conversation` the current turn holds:
/// those after the last user message with text (tool results are never
/// text), and that message. All of them if there is none.
fn turn_start(conversation: &[Message]) -> usize {
    conversation
        .iter()
        .rev()
        .position(|m| m.role == Role::User && m.content.iter().any(is_text))
        .map_or(conversation.len(), |i| i + 1)
}

/// Whether `block` is text.
fn is_text(block: &Block) -> bool {
    matches!(block, Block::Text { .. })
}

/// The message that ends a turn, as the conversation keeps it. Its tool
/// uses are removed: no result will answer them, and both providers refuse
/// a tool use without one. If one was removed, its opaque blocks go too:
/// they may belong to it, and a message of text only is one every
/// provider accepts. `None` if no text is left: an assistant message
/// without text may be refused (Anthropic refuses an empty one).
fn final_message(mut message: Message) -> Option<Message> {
    let has_tool_use = |b: &Block| matches!(b, Block::ToolUse { .. });
    if message.content.iter().any(has_tool_use) {
        message.content.retain(is_text);
    }
    message.content.iter().any(is_text).then_some(message)
}

/// Calls `model` with the conversation as it is now and
/// [`ChatAgent::tools`].
fn converse(model: &str, ctx: &mut Ctx) {
    ctx.converse(ConverseRequest {
        model: model.to_owned(),
        system: None,
        tools: ChatAgent::tools(),
        max_tokens: MAX_TOKENS,
        params: serde_json::Map::new(),
    });
}

/// Sorts tool results into the order of the tool uses `order`. Stable:
/// results the model did not ask for (none, in practice) keep their
/// arrival order, after the others.
fn sort_results(results: &mut [Block], order: &[String]) {
    results.sort_by_key(|block| match block {
        Block::ToolResult { tool_use_id, .. } => order
            .iter()
            .position(|id| id == tool_use_id)
            .unwrap_or(usize::MAX),
        _ => usize::MAX,
    });
}

/// A tool's value as the text of a tool result: a JSON string as its text,
/// anything else as JSON.
fn text_of(value: Value) -> String {
    match value {
        Value::String(text) => text,
        other => other.to_string(),
    }
}

/// The tool-use ids of the last assistant message, in order.
fn last_tool_uses(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .rfind(|m| m.role == Role::Assistant)
        .map(|m| {
            m.content
                .iter()
                .filter_map(|block| match block {
                    Block::ToolUse { id, .. } => Some(id.clone()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use truso_core::{
        ConversationPolicy, Kind, LlmOutput, LlmRequest, RollingSummariser, ToolRequest, Usage,
    };
    use truso_testkit::AgentHarness;

    const AGENT: &str = "chat-1";

    fn ask(text: &str) -> Cmd {
        Cmd::Ask { text: text.into() }
    }

    fn tool_use(id: &str, n: u64) -> Block {
        Block::ToolUse {
            id: id.into(),
            name: LOOKUP.into(),
            input: json!({ "id": n }),
        }
    }

    fn result(id: &str, content: &str, is_error: bool) -> Block {
        Block::ToolResult {
            tool_use_id: id.into(),
            content: content.into(),
            is_error,
        }
    }

    fn assistant(content: Vec<Block>) -> Message {
        Message {
            role: Role::Assistant,
            content,
        }
    }

    fn reply(content: Vec<Block>, stop: StopReason) -> LlmOutput {
        LlmOutput {
            message: assistant(content),
            stop,
            usage: Usage::default(),
            model: DEFAULT_MODEL.into(),
            latency_ms: 0,
        }
    }

    /// The only pending LLM call.
    fn llm_call(h: &AgentHarness<ChatAgent>) -> (CallId, LlmRequest) {
        let mut pending = h.pending_llm();
        assert_eq!(pending.len(), 1, "pending LLM calls: {pending:?}");
        pending.remove(0)
    }

    /// The pending tool calls' ids, in call order.
    fn tool_calls(h: &AgentHarness<ChatAgent>) -> Vec<CallId> {
        let mut calls: Vec<(u64, CallId)> = h
            .pending_tools()
            .into_iter()
            .map(|(id, _)| (seq(&id), id))
            .collect();
        calls.sort();
        calls.into_iter().map(|(_, id)| id).collect()
    }

    fn seq(call: &CallId) -> u64 {
        call.as_str().rsplit(':').next().unwrap().parse().unwrap()
    }

    fn count(h: &AgentHarness<ChatAgent>, kind: Kind) -> usize {
        h.journal().iter().filter(|e| e.kind() == kind).count()
    }

    /// Whether a call is pending: an LLM call or a tool call.
    fn busy(h: &AgentHarness<ChatAgent>) -> bool {
        !h.state().waiting.is_empty() || !h.pending_llm().is_empty()
    }

    /// Sends `Ask` and answers its call with tool uses `ids`, looking up
    /// orders 7, 8, ...; returns the tool calls made, in tool-use order.
    fn ask_with_tools(h: &mut AgentHarness<ChatAgent>, ids: &[&str]) -> Vec<CallId> {
        h.send(ask("Where are my orders?"));
        let (call, _) = llm_call(h);
        let uses = ids.iter().zip(7..).map(|(id, n)| tool_use(id, n)).collect();
        h.resolve_llm_with(&call, reply(uses, StopReason::ToolUse));
        tool_calls(h)
    }

    #[test]
    fn ask_calls_the_model_with_the_user_message_and_tools() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Where is order 7?"));
        let (_, request) = llm_call(&h);
        assert_eq!(
            request,
            LlmRequest {
                model: DEFAULT_MODEL.into(),
                system: None,
                messages: vec![Message::user("Where is order 7?")],
                tools: ChatAgent::tools(),
                max_tokens: MAX_TOKENS,
                params: serde_json::Map::new(),
            }
        );
        assert_eq!(request.tools[0].name, LOOKUP);
        assert_eq!(h.conversation(), [Message::user("Where is order 7?")]);
        assert_eq!(h.state().model, DEFAULT_MODEL);
        assert!(h.pending_tools().is_empty());
        h.assert_replay_matches();
    }

    #[test]
    fn tool_use_stop_calls_each_tool() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Where are orders 7 and 8?"));
        let (call, _) = llm_call(&h);
        let content = vec![
            Block::Text {
                text: "Looking.".into(),
            },
            tool_use("tu_1", 7),
            tool_use("tu_2", 8),
        ];
        h.resolve_llm_with(&call, reply(content.clone(), StopReason::ToolUse));

        let calls = tool_calls(&h);
        assert_eq!(calls.len(), 2);
        let requests: BTreeMap<CallId, ToolRequest> = h.pending_tools().into_iter().collect();
        for (call, n) in calls.iter().zip([7, 8]) {
            assert_eq!(
                requests[call],
                ToolRequest {
                    tool: LOOKUP.into(),
                    args: json!({ "id": n }),
                }
            );
        }
        let waiting: BTreeMap<CallId, String> = calls
            .iter()
            .cloned()
            .zip(["tu_1".to_owned(), "tu_2".to_owned()])
            .collect();
        assert_eq!(h.state().waiting, waiting);
        assert_eq!(h.conversation()[1], assistant(content));
        assert!(h.pending_llm().is_empty());
        assert!(h.outputs::<Answer>().is_empty());
        h.assert_replay_matches();
    }

    #[test]
    fn model_is_called_again_only_after_every_tool_result() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        let calls = ask_with_tools(&mut h, &["tu_1", "tu_2"]);
        // The second result arrives first.
        h.resolve_tool(&calls[1], json!("not found"));
        assert!(h.pending_llm().is_empty(), "called before every result");
        assert_eq!(h.state().results, [result("tu_2", "not found", false)]);

        h.resolve_tool(&calls[0], json!({"status": "shipped"}));
        let (_, request) = llm_call(&h);
        assert_eq!(request.messages.len(), 3);
        assert_eq!(
            request.messages[2],
            Message {
                role: Role::User,
                content: vec![
                    result("tu_1", r#"{"status":"shipped"}"#, false),
                    result("tu_2", "not found", false),
                ],
            }
        );
        assert_eq!(request.messages, h.conversation());
        assert!(h.state().waiting.is_empty());
        assert!(h.state().results.is_empty());
        h.assert_replay_matches();
    }

    #[test]
    fn failed_tool_outcome_is_sent_as_an_error_result() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        let calls = ask_with_tools(&mut h, &["tu_1", "tu_2", "tu_3"]);
        h.unknown_tool(&calls[2], "timed out")
            .fail_tool(&calls[0], "boom")
            .reject_tool(&calls[1], "unknown_tool");
        let (_, request) = llm_call(&h);
        assert_eq!(
            request.messages[2].content,
            [
                result("tu_1", "boom", true),
                result("tu_2", "unknown_tool", true),
                result("tu_3", "timed out", true),
            ]
        );
        h.assert_replay_matches();
    }

    #[test]
    fn end_turn_emits_the_answer() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        let calls = ask_with_tools(&mut h, &["tu_1"]);
        h.resolve_tool(&calls[0], json!({"status": "shipped"}));
        let (call, _) = llm_call(&h);
        let text = Block::Text {
            text: "Order 7 has shipped.".into(),
        };
        h.resolve_llm_with(&call, reply(vec![text.clone()], StopReason::EndTurn));
        assert_eq!(
            h.outputs::<Answer>(),
            [Answer {
                answer: "Order 7 has shipped.".into(),
                stop: StopReason::EndTurn,
            }]
        );
        assert!(h.pending_llm().is_empty() && h.pending_tools().is_empty());
        assert_eq!(h.conversation().len(), 4);
        assert_eq!(h.conversation()[3], assistant(vec![text]));
        assert!(!busy(&h));
        h.assert_replay_matches();
    }

    /// Whether any message of `request` holds a tool use.
    fn sends_a_tool_use(request: &LlmRequest) -> bool {
        request
            .messages
            .iter()
            .flat_map(|m| &m.content)
            .any(|b| matches!(b, Block::ToolUse { .. }))
    }

    /// Answers the pending call with `content` and `stop`, which must end
    /// the turn with `answer`; then starts a new turn and returns its
    /// request.
    fn end_turn_then_ask(
        h: &mut AgentHarness<ChatAgent>,
        content: Vec<Block>,
        stop: StopReason,
        answer: &str,
    ) -> LlmRequest {
        let (call, _) = llm_call(h);
        h.resolve_llm_with(&call, reply(content, stop.clone()));
        let last = h.outputs::<Value>().pop().expect("an output");
        assert_eq!(
            serde_json::from_value::<Answer>(last).expect("an answer"),
            Answer {
                answer: answer.into(),
                stop,
            }
        );
        assert!(h.pending_tools().is_empty() && h.pending_llm().is_empty());
        assert!(!busy(h), "the turn is not over");
        h.send(ask("Where is order 7?"));
        llm_call(h).1
    }

    #[test]
    fn refusal_emits_the_stop_reason() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Do something bad."));
        // A refusal with a tool use in it calls no tool, and the tool use
        // is never sent back: no result would answer it.
        let text = Block::Text {
            text: "I can't help with that.".into(),
        };
        let content = vec![text.clone(), tool_use("tu_1", 7)];
        let next = end_turn_then_ask(
            &mut h,
            content,
            StopReason::Refusal,
            "I can't help with that.",
        );
        assert!(!sends_a_tool_use(&next), "{next:?}");
        assert_eq!(
            next.messages,
            [
                Message::user("Do something bad."),
                assistant(vec![text]),
                Message::user("Where is order 7?"),
            ]
        );
        h.assert_replay_matches();
    }

    #[test]
    fn max_tokens_drops_the_truncated_tool_use() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Where is order 7?"));
        let text = Block::Text {
            text: "Let me look.".into(),
        };
        // The opaque block went with the dropped tool use: dropped too.
        let content = vec![
            Block::Opaque {
                provider: "anthropic".into(),
                data: json!({"type": "thinking", "thinking": "hm", "signature": "s"}),
            },
            text.clone(),
            tool_use("tu_1", 7),
        ];
        let next = end_turn_then_ask(&mut h, content, StopReason::MaxTokens, "Let me look.");
        assert!(!sends_a_tool_use(&next), "{next:?}");
        assert_eq!(next.messages[1], assistant(vec![text]));
        h.assert_replay_matches();
    }

    #[test]
    fn opaque_blocks_are_kept_when_nothing_is_dropped() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Hi"));
        let content = vec![
            Block::Opaque {
                provider: "anthropic".into(),
                data: json!({"type": "thinking", "thinking": "hm", "signature": "s"}),
            },
            Block::Text {
                text: "Hello.".into(),
            },
        ];
        let next = end_turn_then_ask(&mut h, content.clone(), StopReason::EndTurn, "Hello.");
        assert_eq!(next.messages[1], assistant(content));
        h.assert_replay_matches();
    }

    #[test]
    fn reply_without_text_drops_the_turn() {
        // Empty, opaque only, or only a tool use once that is dropped: no
        // message the provider accepts is left, so the turn is dropped as
        // a failed one is, and the conversation stays valid.
        let opaque = Block::Opaque {
            provider: "anthropic".into(),
            data: json!({"type": "thinking", "thinking": "hm", "signature": "s"}),
        };
        for (content, stop) in [
            (vec![], StopReason::EndTurn),
            (vec![opaque.clone()], StopReason::MaxTokens),
            (vec![opaque, tool_use("tu_1", 7)], StopReason::MaxTokens),
        ] {
            let mut h = AgentHarness::<ChatAgent>::new(AGENT);
            h.send(ask("Hi"));
            let (call, _) = llm_call(&h);
            h.resolve_llm(&call, "Hello.");
            let answered = h.conversation();
            h.send(ask("And?"));
            let next = end_turn_then_ask(&mut h, content.clone(), stop, "");
            let mut expected = answered.clone();
            expected.push(Message::user("Where is order 7?"));
            assert_eq!(next.messages, expected, "{content:?}");
            h.assert_replay_matches();
        }
    }

    #[test]
    fn tool_use_stop_without_tool_uses_ends_the_turn() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Where is order 7?"));
        let text = Block::Text {
            text: "Looking.".into(),
        };
        // Nothing to wait for: the turn ends with the text as the answer.
        let next = end_turn_then_ask(&mut h, vec![text.clone()], StopReason::ToolUse, "Looking.");
        assert_eq!(next.messages[1], assistant(vec![text]));
        assert_eq!(count(&h, Kind::ToolIntent), 0);
        h.assert_replay_matches();
    }

    #[test]
    fn ask_does_not_set_the_model() {
        // `handle` reads the setting without writing it: no test calls
        // `set_model`, so it stays unset.
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Hi"));
        assert_eq!(llm_call(&h).1.model, DEFAULT_MODEL);
        assert!(MODEL.get().is_none(), "handle wrote the model setting");
    }

    #[test]
    fn second_ask_while_pending_is_rejected() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("first"));
        // An LLM call is pending.
        h.send(ask("second"));
        assert_eq!(count(&h, Kind::InputRejected), 1);
        let (call, _) = llm_call(&h);
        assert_eq!(h.conversation(), [Message::user("first")]);

        // Tool calls are pending.
        h.resolve_llm_with(&call, reply(vec![tool_use("tu_1", 7)], StopReason::ToolUse));
        let calls = tool_calls(&h);
        h.send(ask("third"));
        assert_eq!(count(&h, Kind::InputRejected), 2);

        // The follow-up LLM call is pending.
        h.resolve_tool(&calls[0], json!("shipped"));
        h.send(ask("fourth"));
        assert_eq!(count(&h, Kind::InputRejected), 3);
        assert_eq!(count(&h, Kind::LlmIntent), 2);
        assert_eq!(h.conversation().len(), 3);
        h.assert_replay_matches();
    }

    #[test]
    fn late_result_calls_nothing() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        let calls = ask_with_tools(&mut h, &["tu_1"]);
        h.unknown_tool(&calls[0], "owner_changed");
        let (follow_up, _) = llm_call(&h);
        let before = (h.state().clone(), h.conversation());
        let (llm, tools) = (count(&h, Kind::LlmIntent), count(&h, Kind::ToolIntent));

        h.resolve_tool(&calls[0], json!("shipped"));
        assert_eq!(count(&h, Kind::LateResult), 1);
        assert_eq!(h.journal().last().unwrap().kind(), Kind::Event);
        assert_eq!(count(&h, Kind::LlmIntent), llm);
        assert_eq!(count(&h, Kind::ToolIntent), tools);
        assert_eq!(llm_call(&h).0, follow_up);
        assert!(h.pending_tools().is_empty());
        assert_eq!((h.state().clone(), h.conversation()), before);
        h.assert_replay_matches();
    }

    #[test]
    fn failed_llm_call_ends_the_turn() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Hi"));
        let (call, _) = llm_call(&h);
        h.resolve_llm(&call, "Hello.");
        let answered = h.conversation();

        let calls = ask_with_tools(&mut h, &["tu_1"]);
        h.resolve_tool(&calls[0], json!("shipped"));
        let (call, _) = llm_call(&h);
        h.fail_llm(&call, "overloaded");
        let last = h.outputs::<Value>().pop().unwrap();
        assert_eq!(
            serde_json::from_value::<Failure>(last).unwrap(),
            Failure {
                failed: call.to_string(),
                reason: "overloaded".into(),
            }
        );
        // Back to the last answered turn; a new turn may start.
        assert_eq!(h.conversation(), answered);
        assert!(!busy(&h));
        h.send(ask("Again?"));
        assert_eq!(llm_call(&h).1.messages.len(), answered.len() + 1);
        h.assert_replay_matches();
    }

    #[test]
    fn replay_of_the_journal_gives_the_same_state() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        // Checked after every phase, so a divergence a later event would
        // hide (such as a later turn setting the model again) is caught.
        // Two rounds of tools, results out of order, one unknown with a
        // late result, then an answer.
        let calls = ask_with_tools(&mut h, &["tu_1", "tu_2"]);
        h.unknown_tool(&calls[1], "owner_changed")
            .resolve_tool(&calls[0], json!({"status": "shipped"}));
        h.assert_replay_matches();
        h.resolve_tool(&calls[1], json!("late"));
        h.assert_replay_matches();
        let (call, _) = llm_call(&h);
        h.resolve_llm_with(
            &call,
            reply(
                vec![
                    Block::Opaque {
                        provider: "anthropic".into(),
                        data: json!({"type": "thinking", "thinking": "hm", "signature": "s"}),
                    },
                    tool_use("tu_3", 9),
                ],
                StopReason::ToolUse,
            ),
        );
        let round_two = tool_calls(&h);
        h.assert_replay_matches();
        h.fail_tool(&round_two[0], "down");
        h.assert_replay_matches();
        let (call, _) = llm_call(&h);
        h.resolve_llm(&call, "Order 7 shipped; 8 is unknown; 9 failed.");
        // A rejected Ask, then a turn whose call fails, then one answered.
        h.send(ask("Thanks"));
        let (call, _) = llm_call(&h);
        h.send(ask("rejected"));
        h.assert_replay_matches();
        h.fail_llm(&call, "down");
        h.assert_replay_matches();
        h.send(ask("Thanks"));
        let (call, _) = llm_call(&h);
        h.resolve_llm(&call, "You're welcome.");

        assert_eq!(h.conversation().len(), 8);
        assert_eq!(h.outputs::<Value>().len(), 3);
        h.assert_replay_matches();
    }

    #[test]
    fn ask_appends_the_user_turn_and_converses() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("hi"));
        assert_eq!(h.conversation(), [Message::user("hi")]);
        let (_, request) = llm_call(&h);
        assert_eq!(request.messages, [Message::user("hi")]);
        assert_eq!(request.tools, ChatAgent::tools());
        h.assert_replay_matches();
    }

    #[test]
    fn failed_llm_call_rolls_the_turn_back() {
        let mut h = AgentHarness::<ChatAgent>::new(AGENT);
        h.send(ask("Hi"));
        let (call, _) = llm_call(&h);
        h.resolve_llm(&call, "Hello.");
        let before = h.conversation();
        assert_eq!(before.len(), 2);

        h.send(ask("And?"));
        let (call, _) = llm_call(&h);
        h.fail_llm(&call, "overloaded");
        assert_eq!(h.conversation(), before);
        assert!(!busy(&h));
        h.assert_replay_matches();
    }

    /// Answers every pending summary call (model `"sum"`) with `"summary"`
    /// until only the conversation call is pending; records its request in
    /// `requests` and returns its id.
    fn conversation_call(
        h: &mut AgentHarness<ChatAgent>,
        requests: &mut Vec<LlmRequest>,
    ) -> CallId {
        loop {
            let pending = h.pending_llm();
            let summaries: Vec<CallId> = pending
                .iter()
                .filter(|(_, request)| request.model == "sum")
                .map(|(call, _)| call.clone())
                .collect();
            if summaries.is_empty() {
                let (call, request) = llm_call(h);
                requests.push(request);
                return call;
            }
            for call in &summaries {
                h.resolve_llm(call, "summary");
            }
        }
    }

    #[test]
    fn long_chat_is_compacted_and_tool_pairs_survive() {
        let policy = ConversationPolicy {
            max_input_tokens: None,
            max_turns: Some(6),
            keep_recent: 2,
            summariser: Arc::new(RollingSummariser {
                model: "sum".into(),
                max_tokens: 256,
            }),
            others: Vec::new(),
        };
        let mut h = AgentHarness::<ChatAgent>::new(AGENT).with_conversation(policy);
        let mut requests = Vec::new();
        for turn in 0..4u64 {
            h.send(ask(&format!("Where is order {turn}?")));
            let call = conversation_call(&mut h, &mut requests);
            let id = format!("tu_{turn}");
            h.resolve_llm_with(&call, reply(vec![tool_use(&id, turn)], StopReason::ToolUse));
            let tools = tool_calls(&h);
            assert_eq!(tools.len(), 1);
            h.resolve_tool(&tools[0], json!("shipped"));
            let call = conversation_call(&mut h, &mut requests);
            h.resolve_llm(&call, &format!("Order {turn} shipped."));
            assert!(!busy(&h));
        }
        assert!(h.view().is_some(), "nothing was compacted");
        assert_eq!(requests.len(), 8);
        for request in &requests {
            let first = &request.messages[0];
            assert!(
                first.role == Role::User
                    && first.content.iter().any(is_text)
                    && !first
                        .content
                        .iter()
                        .any(|b| matches!(b, Block::ToolResult { .. })),
                "the request starts with {first:?}"
            );
            let blocks = || request.messages.iter().flat_map(|m| &m.content);
            for block in blocks() {
                if let Block::ToolResult { tool_use_id, .. } = block {
                    assert!(
                        blocks()
                            .any(|b| matches!(b, Block::ToolUse { id, .. } if id == tool_use_id)),
                        "tool result {tool_use_id} without its tool use"
                    );
                }
            }
        }
        h.assert_replay_matches();
    }
}
