//! The OpenAI-compatible Chat Completions provider (decision 037), over raw
//! HTTP. Meant for the OpenAI API and for servers that copy its Chat
//! Completions shape (vLLM, Ollama, llama.cpp and the like), so it sends
//! only the widely supported subset.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::Url;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Map, Value, json};
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, Usage};

use crate::http_tool::client;
use crate::llm::{LLM_TIMEOUT, LlmError, LlmProvider};
use crate::provider::{Answers, ProviderError, REDACTED, api_error, bearer, endpoint, send};

/// The chat completions endpoint, under the base URL.
const COMPLETIONS_PATH: &str = "chat/completions";

/// The body key of the most tokens to generate unless
/// [`OpenAiProvider::max_tokens_field`] sets another.
const DEFAULT_MAX_TOKENS_FIELD: &str = "max_completion_tokens";

/// Request body keys the provider sets itself, besides the max-tokens field
/// in use; a request's `params` may not hold them.
const RESERVED: [&str; 4] = ["model", "messages", "tools", "stream"];

/// The [`StopReason::Other`] name of a choice whose `finish_reason` is
/// absent or `null`.
const UNKNOWN_FINISH_REASON: &str = "unknown";

/// `error.code` (or `error.type`) values of a 429 that retrying does not
/// fix: billing, quota and spend limits.
const NOT_RETRYABLE_429: [&str; 6] = [
    "insufficient_quota",
    "credit_balance_exhausted",
    "organization_spend_limit_exceeded",
    "project_spend_limit_exceeded",
    "api_key_spend_limit_exceeded",
    "organization_usage_limit_exceeded",
];

/// How this provider reads answers.
const ANSWERS: Answers = Answers {
    retryable,
    parse: parse_output,
};

/// Calls an OpenAI-compatible Chat Completions API (`POST
/// <base>/chat/completions`), not streamed.
///
/// # Wire format
///
/// Headers `Authorization: Bearer <key>` (only when a key is given) and
/// `content-type: application/json`. The body holds `model`, the max-tokens
/// field (`max_completion_tokens` unless
/// [`OpenAiProvider::max_tokens_field`] names another), `messages`, `tools`
/// (if any, each `{"type": "function", "function": {name, description,
/// parameters}}`), then every key of the request's `params`. A `params` key
/// the provider sets itself (`model`, `messages`, `tools`, `stream` and the
/// max-tokens field in use) is [`LlmError::Permanent`] and nothing is sent;
/// so is every call when the max-tokens field is empty or one of the other
/// four.
///
/// The system text is a first `system` message. A user message's
/// [`Block::ToolResult`]s become one `tool` message each (`tool_call_id`,
/// `content`; `is_error` has no place on the wire and is dropped), followed
/// by one `user` message of its [`Block::Text`]s joined by `\n`. An
/// assistant message becomes one `assistant` message: `content` its texts
/// joined by `\n` (`null` when it has none), `tool_calls` its
/// [`Block::ToolUse`]s with `arguments` the input as a JSON string.
/// [`Block::Opaque`] blocks are never sent; a message left with nothing to
/// send is skipped. A tool use in a user message or a tool result in an
/// assistant message is permanent.
///
/// The first choice's `message.content`, when not empty, is a
/// [`Block::Text`]; each `tool_calls` entry a [`Block::ToolUse`] whose
/// input is its `arguments` parsed (arguments that are not JSON are
/// permanent, naming the tool). A non-empty `message.refusal` is a
/// [`Block::Text`] and [`StopReason::Refusal`]. Otherwise `finish_reason`
/// `stop`, `tool_calls`, `length` and `content_filter` map to
/// [`StopReason::EndTurn`], [`StopReason::ToolUse`],
/// [`StopReason::MaxTokens`] and [`StopReason::Refusal`]; any other string
/// is [`StopReason::Other`] with that string, and an absent or `null`
/// `finish_reason` is [`StopReason::Other`]`("unknown")`; a `finish_reason`
/// of another JSON type is permanent. A missing `usage` counts 0 tokens. Empty
/// `choices` is permanent. No [`Block::Opaque`] is produced.
///
/// # Errors
///
/// A connection failure, a timeout and any other transport failure are
/// [`LlmError::Transient`]. An error status is transient for 408, 429 and
/// every status from 500, permanent otherwise, except that a 429 whose
/// `error.code` or `error.type` is a billing, quota or spend limit is
/// permanent. A numeric `retry-after` header (seconds) is the transient
/// error's `retry_after`. The reason is `<status> <error.type>:
/// <error.message>` (`<status> <error.message>` without a type, or the
/// body's text if it is not error JSON), cut to 2048 bytes.
///
/// The API key never appears in `Debug` output or in an error: any copy of
/// it in an answer is replaced by `[redacted]`. Redirects are not
/// followed. One timeout ([`OpenAiProvider::timeout`], default
/// [`LLM_TIMEOUT`]) bounds the whole request and is also the provider's
/// [`LlmProvider::timeout`].
pub struct OpenAiProvider {
    key: Option<String>,
    /// `Bearer <key>`, marked sensitive.
    auth: Option<HeaderValue>,
    /// The chat completions endpoint.
    url: Url,
    timeout: Duration,
    max_tokens_field: String,
    client: reqwest::Client,
}

impl fmt::Debug for OpenAiProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenAiProvider")
            .field("key", &self.key.as_ref().map(|_| REDACTED))
            .field("url", &self.url.as_str())
            .field("timeout", &self.timeout)
            .field("max_tokens_field", &self.max_tokens_field)
            .finish_non_exhaustive()
    }
}

impl OpenAiProvider {
    /// A provider at `base_url` (such as `https://api.openai.com/v1`; an
    /// absolute `http` or `https` URL without credentials, query or
    /// fragment), sending `api_key` if given, with timeout [`LLM_TIMEOUT`]
    /// and max-tokens field `max_completion_tokens`. Requests go to
    /// `<base_url>/chat/completions`. An empty key is
    /// [`ProviderError::MissingKey`]; pass `None` for a server without
    /// authentication.
    pub fn new(
        base_url: impl Into<String>,
        api_key: Option<String>,
    ) -> Result<OpenAiProvider, ProviderError> {
        let auth = match &api_key {
            Some(key) if key.is_empty() => return Err(ProviderError::MissingKey("api_key")),
            Some(key) => Some(bearer(key)?),
            None => None,
        };
        Ok(OpenAiProvider {
            url: endpoint(&base_url.into(), COMPLETIONS_PATH)?,
            key: api_key,
            auth,
            timeout: LLM_TIMEOUT,
            max_tokens_field: DEFAULT_MAX_TOKENS_FIELD.to_owned(),
            client: client().map_err(ProviderError::Client)?,
        })
    }

    /// Sets the timeout of every request, which is also the provider's
    /// [`LlmProvider::timeout`] (call that one as
    /// `LlmProvider::timeout(&provider)`).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the body key that carries [`LlmRequest::max_tokens`], such as
    /// `max_tokens` for a server that does not know the default
    /// `max_completion_tokens`. The key becomes reserved in `params`. A name
    /// that is empty or one of the keys the provider sets itself (`model`,
    /// `messages`, `tools`, `stream`) makes every call
    /// [`LlmError::Permanent`], naming it, before anything is sent.
    pub fn max_tokens_field(mut self, name: impl Into<String>) -> Self {
        self.max_tokens_field = name.into();
        self
    }

    /// Runs one call.
    async fn call(&self, req: &LlmRequest) -> Result<LlmOutput, LlmError> {
        let body = self.body(req)?;
        let mut request = self
            .client
            .post(self.url.clone())
            .timeout(self.timeout)
            .header(CONTENT_TYPE, "application/json");
        if let Some(auth) = &self.auth {
            request = request.header(AUTHORIZATION, auth.clone());
        }
        send(
            request.body(body.to_string()),
            self.key.as_deref(),
            self.timeout,
            &ANSWERS,
        )
        .await
    }

    /// The request body of `req`, or the permanent error of a max-tokens
    /// field that cannot be used, of a `params` key the provider sets itself
    /// or of a block it cannot send.
    fn body(&self, req: &LlmRequest) -> Result<Value, LlmError> {
        let field = &self.max_tokens_field;
        if field.is_empty() || RESERVED.contains(&field.as_str()) {
            return Err(LlmError::Permanent(format!(
                "max-tokens field {field:?} is empty or set by the OpenAI provider"
            )));
        }
        if let Some(key) = req
            .params
            .keys()
            .find(|key| RESERVED.contains(&key.as_str()) || **key == self.max_tokens_field)
        {
            return Err(LlmError::Permanent(format!(
                "params key {key:?} is set by the OpenAI provider"
            )));
        }
        let mut messages = Vec::new();
        if let Some(system) = &req.system {
            messages.push(json!({"role": "system", "content": system}));
        }
        for message in &req.messages {
            push_message(&mut messages, message)?;
        }
        let mut body = Map::new();
        body.insert("model".to_owned(), json!(req.model));
        body.insert(self.max_tokens_field.clone(), json!(req.max_tokens));
        body.insert("messages".to_owned(), Value::Array(messages));
        if !req.tools.is_empty() {
            let tools = req
                .tools
                .iter()
                .map(|tool| {
                    json!({
                        "type": "function",
                        "function": {
                            "name": tool.name,
                            "description": tool.description,
                            "parameters": tool.input_schema,
                        }
                    })
                })
                .collect();
            body.insert("tools".to_owned(), tools);
        }
        for (key, value) in &req.params {
            body.insert(key.clone(), value.clone());
        }
        Ok(Value::Object(body))
    }
}

impl LlmProvider for OpenAiProvider {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        Box::pin(self.call(req))
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }
}

/// Appends the wire messages of `message` to `out`: none if it has nothing
/// to send.
fn push_message(out: &mut Vec<Value>, message: &Message) -> Result<(), LlmError> {
    let mut texts = Vec::new();
    match message.role {
        Role::User => {
            for block in &message.content {
                match block {
                    Block::Text { text } => texts.push(text.as_str()),
                    Block::ToolResult {
                        tool_use_id,
                        content,
                        ..
                    } => out.push(json!({
                        "role": "tool",
                        "tool_call_id": tool_use_id,
                        "content": content,
                    })),
                    Block::ToolUse { name, .. } => {
                        return Err(LlmError::Permanent(format!(
                            "a user message holds a tool use of {name:?}"
                        )));
                    }
                    Block::Opaque { .. } => {}
                }
            }
            if !texts.is_empty() {
                out.push(json!({"role": "user", "content": texts.join("\n")}));
            }
        }
        Role::Assistant => {
            let mut calls = Vec::new();
            for block in &message.content {
                match block {
                    Block::Text { text } => texts.push(text.as_str()),
                    Block::ToolUse { id, name, input } => calls.push(json!({
                        "id": id,
                        "type": "function",
                        "function": {"name": name, "arguments": input.to_string()},
                    })),
                    Block::ToolResult { tool_use_id, .. } => {
                        return Err(LlmError::Permanent(format!(
                            "an assistant message holds a tool result for {tool_use_id:?}"
                        )));
                    }
                    Block::Opaque { .. } => {}
                }
            }
            let content = if texts.is_empty() {
                Value::Null
            } else {
                json!(texts.join("\n"))
            };
            if calls.is_empty() {
                if !content.is_null() {
                    out.push(json!({"role": "assistant", "content": content}));
                }
            } else {
                out.push(json!({"role": "assistant", "content": content, "tool_calls": calls}));
            }
        }
    }
    Ok(())
}

/// Whether an error answer is worth retrying: 408, 429 and every status
/// from 500, except a 429 for a billing, quota or spend limit.
fn retryable(status: StatusCode, _headers: &HeaderMap, body: &[u8]) -> bool {
    match status.as_u16() {
        429 => !api_error(body).is_some_and(|error| {
            ["code", "type"].iter().any(|field| {
                error
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| NOT_RETRYABLE_429.contains(&value))
            })
        }),
        408 => true,
        code => code >= 500,
    }
}

/// The output of a successful answer's body; why it is not a chat
/// completion otherwise.
fn parse_output(body: &[u8]) -> Result<LlmOutput, String> {
    let answer: Value =
        serde_json::from_slice(body).map_err(|e| format!("body is not JSON: {e}"))?;
    let not_completion = |what: &str| format!("body is not a chat completion: {what}");
    let choice = answer
        .get("choices")
        .and_then(Value::as_array)
        .ok_or_else(|| not_completion("no \"choices\" array"))?
        .first()
        .ok_or("no choices")?;
    let message = choice
        .get("message")
        .ok_or_else(|| not_completion("no choices[0].message"))?;
    let mut content = Vec::new();
    match message.get("content") {
        None | Some(Value::Null) => {}
        Some(Value::String(text)) if text.is_empty() => {}
        Some(Value::String(text)) => content.push(Block::Text { text: text.clone() }),
        Some(_) => return Err(not_completion("message.content is not a string")),
    }
    match message.get("tool_calls") {
        None | Some(Value::Null) => {}
        Some(Value::Array(calls)) => {
            for call in calls {
                content.push(parse_tool_call(call)?);
            }
        }
        Some(_) => return Err(not_completion("message.tool_calls is not an array")),
    }
    let refusal = message
        .get("refusal")
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty());
    let finish_reason = match choice.get("finish_reason") {
        None | Some(Value::Null) => None,
        Some(Value::String(reason)) => Some(reason.as_str()),
        Some(_) => return Err(not_completion("finish_reason is not a string")),
    };
    let stop = match (refusal, finish_reason) {
        (Some(text), _) => {
            content.push(Block::Text {
                text: text.to_owned(),
            });
            StopReason::Refusal
        }
        (None, Some("stop")) => StopReason::EndTurn,
        (None, Some("tool_calls")) => StopReason::ToolUse,
        (None, Some("length")) => StopReason::MaxTokens,
        (None, Some("content_filter")) => StopReason::Refusal,
        (None, Some(other)) => StopReason::Other(other.to_owned()),
        (None, None) => StopReason::Other(UNKNOWN_FINISH_REASON.to_owned()),
    };
    let model = answer
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| not_completion("\"model\" is not a string"))?
        .to_owned();
    let tokens = |name: &str| {
        answer
            .get("usage")
            .and_then(|usage| usage.get(name))
            .and_then(Value::as_u64)
            .unwrap_or(0)
    };
    Ok(LlmOutput {
        message: Message {
            role: Role::Assistant,
            content,
        },
        stop,
        usage: Usage {
            input_tokens: tokens("prompt_tokens"),
            output_tokens: tokens("completion_tokens"),
        },
        model,
        latency_ms: 0,
    })
}

/// A `tool_calls` entry as a [`Block::ToolUse`].
fn parse_tool_call(call: &Value) -> Result<Block, String> {
    if let Some(kind) = call.get("type").and_then(Value::as_str)
        && kind != "function"
    {
        return Err(format!("tool call of unsupported type {kind:?}"));
    }
    let string = |value: Option<&Value>, name: &str| {
        value
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("tool call without a string {name:?}"))
    };
    let function = call.get("function");
    let id = string(call.get("id"), "id")?;
    let name = string(function.and_then(|f| f.get("name")), "function.name")?;
    let arguments = string(
        function.and_then(|f| f.get("arguments")),
        "function.arguments",
    )?;
    let input = serde_json::from_str(&arguments)
        .map_err(|e| format!("tool call of {name:?}: arguments are not JSON: {e}"))?;
    Ok(Block::ToolUse { id, name, input })
}
