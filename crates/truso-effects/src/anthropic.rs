//! The Anthropic Messages API provider (decisions 037, 042), over raw HTTP:
//! there is no official Rust SDK.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use reqwest::{StatusCode, Url};
use serde_json::{Map, Value, json};
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, Usage};

use crate::http_tool::client;
use crate::llm::{LLM_TIMEOUT, LlmError, LlmProvider};
use crate::provider::{Answers, ProviderError, REDACTED, bearer, endpoint, send};

/// The `anthropic-version` header value sent with every request.
pub const ANTHROPIC_VERSION: &str = "2026-10-21";

/// The environment variable [`AnthropicProvider::from_env`] reads.
const API_KEY_VAR: &str = "ANTHROPIC_API_KEY";

/// The base URL unless [`AnthropicProvider::base_url`] sets another.
const DEFAULT_BASE_URL: &str = "https://api.anthropic.com";

/// The provider name of the [`Block::Opaque`] blocks this provider makes
/// and sends back.
const PROVIDER: &str = "anthropic";

/// The beta that turns on the server-side refusal fallback.
const FALLBACK_BETA: &str = "server-side-fallback-2026-07-01";

/// Request body keys the provider sets itself; a request's `params` may not
/// hold them.
const RESERVED: [&str; 6] = [
    "model",
    "max_tokens",
    "system",
    "messages",
    "tools",
    "stream",
];

/// The messages endpoint, under the base URL.
const MESSAGES_PATH: &str = "v1/messages";

/// How this provider reads answers.
const ANSWERS: Answers = Answers {
    retryable: should_retry,
    parse: parse_output,
};

/// The body key the refusal fallback sets.
const FALLBACKS: &str = "fallbacks";

/// Calls the Anthropic Messages API (`POST <base>/v1/messages`), not
/// streamed.
///
/// # Wire format
///
/// Headers `Authorization: Bearer <key>`, `anthropic-version`
/// ([`ANTHROPIC_VERSION`]) and `content-type: application/json`. The body
/// holds `model`, `max_tokens`, `system` (if any), `messages` (each block an
/// object: `text`, `tool_use`, `tool_result`; an opaque block of this
/// provider as received, of another provider dropped), `tools` (if any),
/// then every key of the request's `params`. A `params` key the provider
/// sets itself (`model`, `max_tokens`, `system`, `messages`, `tools`,
/// `stream`, and `fallbacks` with the refusal fallback on) is
/// [`LlmError::Permanent`] and nothing is sent.
///
/// Response blocks of type `text` and `tool_use` map to [`Block::Text`] and
/// [`Block::ToolUse`] (other fields, such as `citations`, are dropped); any
/// other block is kept whole as [`Block::Opaque`] with provider
/// `"anthropic"`, to be sent back unchanged. `stop_reason` `end_turn`,
/// `tool_use`, `max_tokens` and `refusal` map to their [`StopReason`];
/// anything else is [`StopReason::Other`]. A refusal is a successful call.
///
/// # Errors
///
/// A connection failure, a timeout and any other transport failure are
/// [`LlmError::Transient`]. An error status is transient when the answer's
/// `x-should-retry` header says `true`, permanent when it says `false`, and
/// without the header transient for 408, 409, 429 and every status from
/// 500, permanent otherwise. A numeric `retry-after` header (seconds) is
/// the transient error's `retry_after`. The reason is `<status>
/// <error.type>: <error.message>` (`<status> <error.message>` without a
/// type, or the body's text if it is not the API's error JSON), cut to 2048
/// bytes. A success whose body is not a
/// message, or is over [`MAX_BLOB_BYTES`], is permanent.
///
/// The API key never appears in `Debug` output or in an error: any copy of
/// it in an answer is replaced by `[redacted]`. Redirects are not
/// followed. One timeout ([`AnthropicProvider::timeout`], default
/// [`LLM_TIMEOUT`]) bounds the whole request and is also the provider's
/// [`LlmProvider::timeout`].
pub struct AnthropicProvider {
    key: String,
    /// `Bearer <key>`, marked sensitive.
    auth: HeaderValue,
    /// The messages endpoint.
    url: Url,
    timeout: Duration,
    refusal_fallback: bool,
    client: reqwest::Client,
}

impl fmt::Debug for AnthropicProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AnthropicProvider")
            .field("key", &REDACTED)
            .field("url", &self.url.as_str())
            .field("timeout", &self.timeout)
            .field("refusal_fallback", &self.refusal_fallback)
            .finish_non_exhaustive()
    }
}

impl AnthropicProvider {
    /// A provider sending `api_key`, at `https://api.anthropic.com`, with
    /// timeout [`LLM_TIMEOUT`] and the refusal fallback off. An empty key is
    /// [`ProviderError::MissingKey`]`("api_key")`, naming the argument.
    pub fn new(api_key: impl Into<String>) -> Result<AnthropicProvider, ProviderError> {
        let key = api_key.into();
        if key.is_empty() {
            return Err(ProviderError::MissingKey("api_key"));
        }
        Ok(AnthropicProvider {
            auth: bearer(&key)?,
            key,
            url: endpoint(DEFAULT_BASE_URL, MESSAGES_PATH).expect("the default base URL is valid"),
            timeout: LLM_TIMEOUT,
            refusal_fallback: false,
            client: client().map_err(ProviderError::Client)?,
        })
    }

    /// A provider sending the key in the `ANTHROPIC_API_KEY` environment
    /// variable, otherwise as [`AnthropicProvider::new`].
    pub fn from_env() -> Result<AnthropicProvider, ProviderError> {
        from_env_value(std::env::var(API_KEY_VAR).ok())
    }

    /// Sets the base URL, an absolute `http` or `https` URL without
    /// credentials, query or fragment; requests go to `<url>/v1/messages`.
    pub fn base_url(mut self, url: impl Into<String>) -> Result<Self, ProviderError> {
        self.url = endpoint(&url.into(), MESSAGES_PATH)?;
        Ok(self)
    }

    /// Sets the timeout of every request, which is also the provider's
    /// [`LlmProvider::timeout`] (call that one as
    /// `LlmProvider::timeout(&provider)`).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Turns on the server-side refusal fallback: every request carries
    /// `anthropic-beta: server-side-fallback-2026-07-01` and
    /// `"fallbacks": "default"`, and a refused request is retried by the API
    /// on the model it recommends. Off by default: the beta is not
    /// available on every model and platform.
    pub fn refusal_fallback(mut self) -> Self {
        self.refusal_fallback = true;
        self
    }

    /// Runs one call.
    async fn call(&self, req: &LlmRequest) -> Result<LlmOutput, LlmError> {
        let body = self.body(req)?;
        let mut request = self
            .client
            .post(self.url.clone())
            .timeout(self.timeout)
            .header(AUTHORIZATION, self.auth.clone())
            .header("anthropic-version", ANTHROPIC_VERSION)
            .header(CONTENT_TYPE, "application/json");
        if self.refusal_fallback {
            request = request.header("anthropic-beta", FALLBACK_BETA);
        }
        send(
            request.body(body.to_string()),
            Some(&self.key),
            self.timeout,
            &ANSWERS,
        )
        .await
    }

    /// The request body of `req`, or the permanent error of a `params` key
    /// the provider sets itself.
    fn body(&self, req: &LlmRequest) -> Result<Value, LlmError> {
        if let Some(key) = req.params.keys().find(|key| {
            RESERVED.contains(&key.as_str()) || (self.refusal_fallback && key.as_str() == FALLBACKS)
        }) {
            return Err(LlmError::Permanent(format!(
                "params key {key:?} is set by the Anthropic provider"
            )));
        }
        let mut body = Map::new();
        body.insert("model".to_owned(), json!(req.model));
        body.insert("max_tokens".to_owned(), json!(req.max_tokens));
        if let Some(system) = &req.system {
            body.insert("system".to_owned(), json!(system));
        }
        body.insert(
            "messages".to_owned(),
            req.messages.iter().map(message_json).collect(),
        );
        if !req.tools.is_empty() {
            let tools = req
                .tools
                .iter()
                .map(|tool| {
                    json!({
                        "name": tool.name,
                        "description": tool.description,
                        "input_schema": tool.input_schema,
                    })
                })
                .collect();
            body.insert("tools".to_owned(), tools);
        }
        if self.refusal_fallback {
            body.insert(FALLBACKS.to_owned(), json!("default"));
        }
        for (key, value) in &req.params {
            body.insert(key.clone(), value.clone());
        }
        Ok(Value::Object(body))
    }
}

impl LlmProvider for AnthropicProvider {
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

/// [`AnthropicProvider::from_env`] with the variable's value looked up.
fn from_env_value(value: Option<String>) -> Result<AnthropicProvider, ProviderError> {
    match value {
        Some(key) if !key.is_empty() => AnthropicProvider::new(key),
        _ => Err(ProviderError::MissingKey(API_KEY_VAR)),
    }
}

/// A message as the API takes it.
fn message_json(message: &Message) -> Value {
    let role = match message.role {
        Role::User => "user",
        Role::Assistant => "assistant",
    };
    let content: Vec<Value> = message.content.iter().filter_map(block_json).collect();
    json!({"role": role, "content": content})
}

/// A block as the API takes it; `None` for an opaque block of another
/// provider.
fn block_json(block: &Block) -> Option<Value> {
    Some(match block {
        Block::Text { text } => json!({"type": "text", "text": text}),
        Block::ToolUse { id, name, input } => {
            json!({"type": "tool_use", "id": id, "name": name, "input": input})
        }
        Block::ToolResult {
            tool_use_id,
            content,
            is_error,
        } => json!({
            "type": "tool_result",
            "tool_use_id": tool_use_id,
            "content": content,
            "is_error": is_error,
        }),
        Block::Opaque { provider, data } if provider == PROVIDER => data.clone(),
        Block::Opaque { .. } => return None,
    })
}

/// The output of a successful answer's body; why it is not a message
/// otherwise.
fn parse_output(body: &[u8]) -> Result<LlmOutput, String> {
    let answer: Value =
        serde_json::from_slice(body).map_err(|e| format!("body is not JSON: {e}"))?;
    let field = |name: &str| {
        answer
            .get(name)
            .ok_or_else(|| format!("body is not a message: no {name:?}"))
    };
    let content = field("content")?
        .as_array()
        .ok_or("body is not a message: \"content\" is not an array")?
        .iter()
        .map(parse_block)
        .collect::<Result<Vec<_>, _>>()?;
    let stop = match field("stop_reason")?.as_str() {
        Some("end_turn") => StopReason::EndTurn,
        Some("tool_use") => StopReason::ToolUse,
        Some("max_tokens") => StopReason::MaxTokens,
        Some("refusal") => StopReason::Refusal,
        Some(other) => StopReason::Other(other.to_owned()),
        None => return Err("body is not a message: \"stop_reason\" is not a string".to_owned()),
    };
    let model = field("model")?
        .as_str()
        .ok_or("body is not a message: \"model\" is not a string")?
        .to_owned();
    let usage = field("usage")?;
    let tokens = |name: &str| {
        usage
            .get(name)
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("body is not a message: no usage.{name}"))
    };
    Ok(LlmOutput {
        message: Message {
            role: Role::Assistant,
            content,
        },
        stop,
        usage: Usage {
            input_tokens: tokens("input_tokens")?,
            output_tokens: tokens("output_tokens")?,
        },
        model,
        latency_ms: 0,
    })
}

/// A block of the answer.
fn parse_block(block: &Value) -> Result<Block, String> {
    let string = |name: &str| {
        block
            .get(name)
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("content block without a string {name:?}"))
    };
    match block.get("type").and_then(Value::as_str) {
        Some("text") => Ok(Block::Text {
            text: string("text")?,
        }),
        Some("tool_use") => Ok(Block::ToolUse {
            id: string("id")?,
            name: string("name")?,
            input: block
                .get("input")
                .cloned()
                .ok_or("tool_use block without \"input\"")?,
        }),
        Some(_) => Ok(Block::Opaque {
            provider: PROVIDER.to_owned(),
            data: block.clone(),
        }),
        None => Err("content block without a string \"type\"".to_owned()),
    }
}

/// Whether an error answer is worth retrying: as its `x-should-retry`
/// header says, otherwise for 408, 409, 429 and every status from 500.
fn should_retry(status: StatusCode, headers: &HeaderMap, _body: &[u8]) -> bool {
    let said = headers
        .get("x-should-retry")
        .and_then(|value| value.to_str().ok())
        .map(str::trim);
    match said {
        Some(value) if value.eq_ignore_ascii_case("true") => true,
        Some(value) if value.eq_ignore_ascii_case("false") => false,
        _ => matches!(status.as_u16(), 408 | 409 | 429) || status.as_u16() >= 500,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_env_needs_a_non_empty_key() {
        assert_eq!(
            from_env_value(None).unwrap_err(),
            ProviderError::MissingKey("ANTHROPIC_API_KEY")
        );
        assert_eq!(
            from_env_value(Some(String::new())).unwrap_err(),
            ProviderError::MissingKey("ANTHROPIC_API_KEY")
        );
        let provider = from_env_value(Some("k-1".to_owned())).unwrap();
        assert_eq!(
            provider.url.as_str(),
            "https://api.anthropic.com/v1/messages"
        );
    }
}
