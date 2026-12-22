//! The `Agent` trait and the values that flow through `handle`.

use crate::ctx::Ctx;
use crate::ids::CallId;
use crate::messages::{AgentMessage, AgentReply, AskTimedOut};
use crate::schema::SchemaError;
use crate::timers::TimerFired;
use crate::waits::{HumanInput, WaitTimedOut};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::time::Duration;

/// A durable, stateful agent: a pure decision function plus a deterministic fold.
///
/// `handle` decides what happens for one input and must have no side effects:
/// time comes from [`Ctx::now`], randomness from [`Ctx::random`], and effects are
/// requested through [`Ctx`]. `apply` folds one accepted event into the state and
/// must be deterministic.
pub trait Agent: Send + Sync + 'static {
    /// Agent type name; the default for the topic name.
    const TYPE: &'static str;
    /// Schema version of this agent's events and state, recorded on every
    /// journal record and snapshot. Raise it for every breaking change to
    /// either, and handle the older versions in [`Agent::upcast_event`] and
    /// [`Agent::migrate_state`].
    const SCHEMA_VERSION: u32 = 1;
    /// How long an agent remembers the command id of an input that took
    /// effect. An input repeating the id within the window, counted from the
    /// first one's arrival, is journaled as rejected with reason
    /// `duplicate_command` and does not reach [`Agent::handle`].
    const DEDUPE_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
    /// Most command ids one agent remembers; past it the oldest arrival is
    /// forgotten, even inside [`Agent::DEDUPE_WINDOW`]. 0 turns dedupe off.
    const DEDUPE_MAX_IDS: usize = 1024;
    /// Agent state, rebuilt by folding events.
    type State: Serialize + DeserializeOwned + Default + Clone + Send;
    /// Commands the agent accepts.
    type Command: Serialize + DeserializeOwned + Send;
    /// Events the agent records.
    type Event: Serialize + DeserializeOwned + Send;

    /// Decides the outcome of one input against the current state.
    fn handle(
        state: &Self::State,
        input: Input<Self::Command>,
        ctx: &mut Ctx,
    ) -> Decision<Self::Event>;

    /// Folds one event into the state. Deterministic, no side effects.
    fn apply(state: &mut Self::State, event: &Self::Event);

    /// Decides what happens when an LLM call this agent made ended without a
    /// result (retries exhausted or a permanent error). The call is no longer
    /// pending; calling again is the agent's choice. Same rules as
    /// [`Agent::handle`]. The default records nothing.
    fn on_llm_failed(
        state: &Self::State,
        failure: LlmFailure,
        ctx: &mut Ctx,
    ) -> Decision<Self::Event> {
        let _ = (state, failure, ctx);
        Decision::Accept(vec![])
    }

    /// Rewrites the payload of an event written with schema version `from`
    /// (always lower than [`Agent::SCHEMA_VERSION`]) into the current shape,
    /// before it is decoded. When versions were skipped, the hook chains the
    /// steps itself. Deterministic, no side effects; a panic is an upcast
    /// error. The default returns the event unchanged.
    ///
    /// Return a [`SchemaError`] rather than panicking. Never `unwrap`,
    /// `expect` or panic with text derived from the value (for example
    /// `serde_json::from_value::<Old>(event).unwrap()`, whose message quotes
    /// field values): the panic is caught, but the process's panic hook
    /// still prints its message, which is plaintext for an encrypted type.
    fn upcast_event(from: u32, event: serde_json::Value) -> Result<serde_json::Value, SchemaError> {
        let _ = from;
        Ok(event)
    }

    /// Converts state written with schema version `from` (always lower than
    /// [`Agent::SCHEMA_VERSION`]) into the current shape. `Ok(None)`, the
    /// default, means no migration: the state is discarded and rebuilt from
    /// the journal. Deterministic, no side effects; a panic counts as not
    /// migrated.
    ///
    /// Return a [`SchemaError`] rather than panicking. Never `unwrap`,
    /// `expect` or panic with text derived from the value (for example
    /// `serde_json::from_value::<Old>(state).unwrap()`, whose message quotes
    /// field values): the panic is caught, but the process's panic hook
    /// still prints its message, which is plaintext for an encrypted type.
    fn migrate_state(
        from: u32,
        state: serde_json::Value,
    ) -> Result<Option<serde_json::Value>, SchemaError> {
        let _ = (from, state);
        Ok(None)
    }
}

/// An input delivered to [`Agent::handle`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Input<C> {
    /// A command sent to the agent.
    Command(C),
    /// The result of an LLM call the agent made earlier.
    LlmResult(LlmResult),
    /// The outcome of a tool call the agent made earlier: a result, a
    /// failure, a rejection, or an unknown outcome.
    ToolResult(ToolResult),
    /// The outcome of a tool call delivered earlier as
    /// [`ToolOutcome::Unknown`], arriving after all.
    LateResult(LateResult),
    /// A timer the agent scheduled came due ([`Ctx::schedule`]). The
    /// timer is no longer held, whatever the agent decides.
    TimerFired(TimerFired),
    /// A human's reply to a wait the agent opened ([`Ctx::await_human`]).
    /// Accepting it closes the wait as answered; rejecting it leaves the
    /// wait open.
    HumanInput(HumanInput),
    /// A human wait's timeout came due before a reply was accepted. The wait
    /// is closed, whatever the agent decides.
    WaitTimedOut(WaitTimedOut),
    /// A message another agent sent ([`Ctx::send`] or [`Ctx::ask`]); its
    /// body is a command of this agent. If it asks for a reply, rejecting
    /// it tells the sender so.
    Message(AgentMessage<C>),
    /// The reply to an ask the agent made ([`Ctx::ask`]), or its rejection.
    /// The ask is closed, whatever the agent decides.
    Reply(AgentReply),
    /// An ask's timeout came due before a reply arrived. The ask is closed,
    /// whatever the agent decides.
    AskTimedOut(AskTimedOut),
}

/// The outcome of [`Agent::handle`].
#[derive(Debug)]
pub enum Decision<E> {
    /// The input is accepted and these events are recorded, in order.
    Accept(Vec<E>),
    /// The input is rejected for this reason; nothing is recorded but the rejection.
    Reject(String),
}

/// A request to call an LLM, in a provider-neutral shape (decisions 036 and
/// 042). Journaled as JSON in the call's `LlmIntent` record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LlmRequest {
    /// Model name, interpreted by the provider.
    pub model: String,
    /// System text, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// The conversation so far, oldest first.
    pub messages: Vec<Message>,
    /// Tools the model may ask to call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    /// Most tokens the model may generate.
    pub max_tokens: u32,
    /// Provider-specific parameters, merged into the provider's request
    /// body (for example `temperature`). Keys the provider sets itself are
    /// refused by the provider.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub params: serde_json::Map<String, serde_json::Value>,
}

impl LlmRequest {
    /// A request of one user message holding `text`, with no system text,
    /// tools or params.
    pub fn prompt(
        model: impl Into<String>,
        text: impl Into<String>,
        max_tokens: u32,
    ) -> LlmRequest {
        LlmRequest {
            model: model.into(),
            system: None,
            messages: vec![Message::user(text)],
            tools: Vec::new(),
            max_tokens,
            params: serde_json::Map::new(),
        }
    }
}

/// A model call whose messages the runtime fills in from the conversation
/// (`Ctx::converse`): an [`LlmRequest`] without `messages`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConverseRequest {
    /// Model name, interpreted by the provider.
    pub model: String,
    /// System text, if any. The rendered summary of the conversation, when
    /// there is one, is sent after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
    /// Tools the model may ask to call.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<ToolSpec>,
    /// Most tokens the model may generate.
    pub max_tokens: u32,
    /// Provider-specific parameters, as in [`LlmRequest::params`].
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub params: serde_json::Map<String, serde_json::Value>,
}

impl ConverseRequest {
    /// The `LlmRequest` sent: `messages`, and `system` followed by
    /// `rendered` (joined by `"\n\n"`; `rendered` alone if `system` is
    /// `None`).
    pub(crate) fn fill(&self, rendered: Option<&str>, messages: Vec<Message>) -> LlmRequest {
        let system = match (&self.system, rendered) {
            (Some(system), Some(rendered)) => Some(format!("{system}\n\n{rendered}")),
            (Some(system), None) => Some(system.clone()),
            (None, rendered) => rendered.map(str::to_owned),
        };
        LlmRequest {
            model: self.model.clone(),
            system,
            messages,
            tools: self.tools.clone(),
            max_tokens: self.max_tokens,
            params: self.params.clone(),
        }
    }
}

/// Who wrote a [`Message`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// The user, or the agent on its behalf (tool results included).
    User,
    /// The model.
    Assistant,
}

/// One turn of a conversation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Message {
    /// Who wrote it.
    pub role: Role,
    /// Its blocks, in order.
    pub content: Vec<Block>,
}

impl Message {
    /// A user message of one text block.
    pub fn user(text: impl Into<String>) -> Message {
        Message {
            role: Role::User,
            content: vec![Block::Text { text: text.into() }],
        }
    }

    /// The text of its text blocks, joined in order with nothing between
    /// them; empty if it has none.
    pub fn text(&self) -> String {
        self.content
            .iter()
            .filter_map(|block| match block {
                Block::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }
}

/// One block of a [`Message`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Block {
    /// Text.
    Text {
        /// The text.
        text: String,
    },
    /// The model asks for a tool call.
    ToolUse {
        /// Id the provider gave the call; its result names it.
        id: String,
        /// Name of the tool.
        name: String,
        /// Arguments, as JSON.
        input: serde_json::Value,
    },
    /// The result of a tool call the model asked for.
    ToolResult {
        /// Id of the [`Block::ToolUse`] it answers.
        tool_use_id: String,
        /// The result, as text.
        content: String,
        /// Whether the call failed.
        is_error: bool,
    },
    /// A block Truso does not interpret (for example a thinking block),
    /// kept as received and sent back unchanged, only to the provider that
    /// produced it.
    Opaque {
        /// Name of the provider that produced it.
        provider: String,
        /// The block as the provider sent it.
        data: serde_json::Value,
    },
}

/// A tool the model may ask to call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    /// Name of the tool.
    pub name: String,
    /// What the tool does, for the model.
    pub description: String,
    /// JSON Schema of its arguments.
    pub input_schema: serde_json::Value,
}

/// Why the model stopped generating.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StopReasonJson", into = "StopReasonJson")]
pub enum StopReason {
    /// The model finished its turn.
    EndTurn,
    /// The model asks for one or more tool calls.
    ToolUse,
    /// The output reached `max_tokens`.
    MaxTokens,
    /// The model declined to answer. A successful call, not a failure.
    Refusal,
    /// Another reason, as the provider named it.
    Other(String),
}

/// The JSON shape of [`StopReason`]: internally tagged, so `Other` carries
/// its name in a field.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StopReasonJson {
    EndTurn,
    ToolUse,
    MaxTokens,
    Refusal,
    Other { reason: String },
}

impl From<StopReasonJson> for StopReason {
    fn from(json: StopReasonJson) -> Self {
        match json {
            StopReasonJson::EndTurn => StopReason::EndTurn,
            StopReasonJson::ToolUse => StopReason::ToolUse,
            StopReasonJson::MaxTokens => StopReason::MaxTokens,
            StopReasonJson::Refusal => StopReason::Refusal,
            StopReasonJson::Other { reason } => StopReason::Other(reason),
        }
    }
}

impl From<StopReason> for StopReasonJson {
    fn from(stop: StopReason) -> Self {
        match stop {
            StopReason::EndTurn => StopReasonJson::EndTurn,
            StopReason::ToolUse => StopReasonJson::ToolUse,
            StopReason::MaxTokens => StopReasonJson::MaxTokens,
            StopReason::Refusal => StopReasonJson::Refusal,
            StopReason::Other(reason) => StopReasonJson::Other { reason },
        }
    }
}

/// Tokens a call used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    /// Tokens of the request.
    pub input_tokens: u64,
    /// Tokens generated.
    pub output_tokens: u64,
}

/// What an LLM call returned. Journaled as JSON in the call's `LlmResult`
/// record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LlmOutput {
    /// The model's message.
    pub message: Message,
    /// Why the model stopped.
    pub stop: StopReason,
    /// Tokens used.
    pub usage: Usage,
    /// The model that answered, as the provider named it.
    pub model: String,
    /// How long the call took, in milliseconds, as the runtime measured it.
    pub latency_ms: u64,
}

/// A request to call a tool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolRequest {
    /// Name of the tool, as registered with the runtime.
    pub tool: String,
    /// Arguments, as JSON.
    pub args: serde_json::Value,
}

/// The result of an LLM call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LlmResult {
    /// Id of the call this result answers.
    pub call_id: CallId,
    /// What the call returned.
    pub output: LlmOutput,
}

impl LlmResult {
    /// The text of the output's text blocks, joined; see [`Message::text`].
    pub fn text(&self) -> String {
        self.output.message.text()
    }
}

/// The outcome of a tool call, delivered as [`Input::ToolResult`]. The call
/// is no longer pending; calling again is the agent's choice.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolResult {
    /// Id of the call this outcome answers.
    pub call_id: CallId,
    /// Name of the tool called.
    pub tool: String,
    /// What happened.
    pub outcome: ToolOutcome,
}

/// How a tool call ended.
#[derive(Clone, Debug, PartialEq)]
pub enum ToolOutcome {
    /// The tool ran and returned this value.
    Ok(serde_json::Value),
    /// The call failed for good, for this reason: the tool reported an
    /// error, or the runtime gave up retrying.
    Failed(String),
    /// The runtime refused to run the call (an unknown tool, a tool the agent
    /// type may not call, or arguments that do not match its schema), for
    /// this reason. The tool did not run.
    Rejected(String),
    /// Whether the tool ran is not known, for this reason. If its outcome is
    /// learned later, it arrives as [`Input::LateResult`]. A call found
    /// pending by a new owner that refuses it (as for `Rejected`) ends here,
    /// with the refusal as the reason: the previous owner may have run it.
    Unknown(String),
}

/// The outcome of a tool call that was delivered as [`ToolOutcome::Unknown`],
/// delivered as [`Input::LateResult`]. At most one arrives per call.
#[derive(Clone, Debug, PartialEq)]
pub struct LateResult {
    /// Id of the call this outcome answers.
    pub call_id: CallId,
    /// The value the tool returned, or why it failed.
    pub outcome: Result<serde_json::Value, String>,
}

/// An LLM call that ended without a result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LlmFailure {
    /// Id of the call that failed.
    pub call_id: CallId,
    /// Why it failed, as reported by the runtime.
    pub reason: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A request holding one block of every kind, a system text, a tool and
    /// a param.
    fn full_request() -> LlmRequest {
        LlmRequest {
            model: "claude-opus-5-5".into(),
            system: Some("Be brief.".into()),
            messages: vec![
                Message::user("Refund order 7?"),
                Message {
                    role: Role::Assistant,
                    content: vec![
                        Block::Opaque {
                            provider: "anthropic".into(),
                            data: json!({"type": "thinking", "thinking": "hm", "signature": "s1"}),
                        },
                        Block::ToolUse {
                            id: "tu_1".into(),
                            name: "refund".into(),
                            input: json!({"order": 7}),
                        },
                    ],
                },
                Message {
                    role: Role::User,
                    content: vec![Block::ToolResult {
                        tool_use_id: "tu_1".into(),
                        content: "done".into(),
                        is_error: false,
                    }],
                },
            ],
            tools: vec![ToolSpec {
                name: "refund".into(),
                description: "Refunds an order.".into(),
                input_schema: json!({"type": "object"}),
            }],
            max_tokens: 1024,
            params: json!({"effort": "low"}).as_object().unwrap().clone(),
        }
    }

    /// The wire shape `LlmIntent` records hold: changing it breaks replay of
    /// existing journals.
    #[test]
    fn request_json_is_pinned() {
        let golden = concat!(
            r#"{"model":"claude-opus-5-5","system":"Be brief.","messages":["#,
            r#"{"role":"user","content":[{"type":"text","text":"Refund order 7?"}]},"#,
            r#"{"role":"assistant","content":["#,
            r#"{"type":"opaque","provider":"anthropic","data":{"signature":"s1","thinking":"hm","type":"thinking"}},"#,
            r#"{"type":"tool_use","id":"tu_1","name":"refund","input":{"order":7}}]},"#,
            r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"done","is_error":false}]}],"#,
            r#""tools":[{"name":"refund","description":"Refunds an order.","input_schema":{"type":"object"}}],"#,
            r#""max_tokens":1024,"params":{"effort":"low"}}"#,
        );
        assert_eq!(serde_json::to_string(&full_request()).unwrap(), golden);
        let decoded: LlmRequest = serde_json::from_str(golden).unwrap();
        assert_eq!(decoded, full_request());
    }

    /// The wire shape `LlmResult` records hold.
    #[test]
    fn output_json_is_pinned() {
        let output = LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![
                    Block::Text {
                        text: "Refunding.".into(),
                    },
                    Block::ToolUse {
                        id: "tu_2".into(),
                        name: "refund".into(),
                        input: json!({"order": 7}),
                    },
                ],
            },
            stop: StopReason::ToolUse,
            usage: Usage {
                input_tokens: 12,
                output_tokens: 34,
            },
            model: "claude-opus-5-5".into(),
            latency_ms: 250,
        };
        let golden = concat!(
            r#"{"message":{"role":"assistant","content":["#,
            r#"{"type":"text","text":"Refunding."},"#,
            r#"{"type":"tool_use","id":"tu_2","name":"refund","input":{"order":7}}]},"#,
            r#""stop":{"type":"tool_use"},"usage":{"input_tokens":12,"output_tokens":34},"#,
            r#""model":"claude-opus-5-5","latency_ms":250}"#,
        );
        assert_eq!(serde_json::to_string(&output).unwrap(), golden);
        assert_eq!(serde_json::from_str::<LlmOutput>(golden).unwrap(), output);
    }

    #[test]
    fn every_stop_reason_round_trips() {
        for (stop, json) in [
            (StopReason::EndTurn, r#"{"type":"end_turn"}"#),
            (StopReason::ToolUse, r#"{"type":"tool_use"}"#),
            (StopReason::MaxTokens, r#"{"type":"max_tokens"}"#),
            (StopReason::Refusal, r#"{"type":"refusal"}"#),
            (
                StopReason::Other("pause_turn".into()),
                r#"{"type":"other","reason":"pause_turn"}"#,
            ),
        ] {
            assert_eq!(serde_json::to_string(&stop).unwrap(), json);
            assert_eq!(serde_json::from_str::<StopReason>(json).unwrap(), stop);
        }
    }

    #[test]
    fn request_without_optional_fields_round_trips() {
        let request = LlmRequest::prompt("m", "hi", 64);
        assert_eq!(
            request,
            LlmRequest {
                model: "m".into(),
                system: None,
                messages: vec![Message::user("hi")],
                tools: vec![],
                max_tokens: 64,
                params: serde_json::Map::new(),
            }
        );
        let json = serde_json::to_string(&request).unwrap();
        assert_eq!(
            json,
            r#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],"max_tokens":64}"#
        );
        assert_eq!(serde_json::from_str::<LlmRequest>(&json).unwrap(), request);
    }

    #[test]
    fn opaque_block_data_round_trips_unchanged() {
        let data = json!({
            "type": "redacted_thinking",
            "z": {"n": 3.25, "big": 12345678901234_i64, "none": null, "list": [1, null, {"b": 2, "a": 1}]},
            "a": "first",
        });
        let block = Block::Opaque {
            provider: "anthropic".into(),
            data: data.clone(),
        };
        let json = serde_json::to_string(&block).unwrap();
        let Block::Opaque {
            provider,
            data: back,
        } = serde_json::from_str::<Block>(&json).unwrap()
        else {
            panic!("not opaque: {json}");
        };
        assert_eq!(provider, "anthropic");
        assert_eq!(back, data);
        // Encoding again gives the same bytes.
        let again = Block::Opaque {
            provider,
            data: back,
        };
        assert_eq!(serde_json::to_string(&again).unwrap(), json);
    }

    #[test]
    fn message_text_joins_the_text_blocks() {
        let message = Message {
            role: Role::Assistant,
            content: vec![
                Block::Text { text: "a".into() },
                Block::ToolUse {
                    id: "t".into(),
                    name: "n".into(),
                    input: json!({}),
                },
                Block::Text { text: "b".into() },
            ],
        };
        assert_eq!(message.text(), "ab");
        let result = LlmResult {
            call_id: CallId::from("x:2"),
            output: LlmOutput {
                message,
                stop: StopReason::EndTurn,
                usage: Usage::default(),
                model: "m".into(),
                latency_ms: 0,
            },
        };
        assert_eq!(result.text(), "ab");
    }
}
