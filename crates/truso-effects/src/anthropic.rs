//! The Anthropic Messages API provider (decisions 037, 042), over raw HTTP:
//! there is no official Rust SDK.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{StatusCode, Url};
use serde_json::{Map, Value, json};
use truso_blob::MAX_BLOB_BYTES;
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, Usage};

use crate::http_tool::{Body, client, describe, read_body};
use crate::llm::{LLM_TIMEOUT, LlmError, LlmProvider};
use crate::registry::truncate_reason;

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

/// The body key the refusal fallback sets.
const FALLBACKS: &str = "fallbacks";

/// The most bytes of an error reason.
const MAX_REASON: usize = 2048;

/// The most bytes of an error answer's body read.
const MAX_ERROR_READ: usize = 64 * 1024;

/// What replaces the API key wherever text from outside could carry it.
const REDACTED: &str = "[redacted]";

/// Failure to create an [`AnthropicProvider`]. Never holds the API key.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    /// No API key: the named environment variable is unset, empty or not
    /// UTF-8, or an empty key was given.
    #[error("no API key: {0} is unset or empty")]
    MissingKey(&'static str),
    /// The base URL was refused.
    #[error("invalid base URL {url:?}: {reason}")]
    InvalidUrl {
        /// The URL given, with any credentials removed (`[redacted]` in
        /// place of a URL that does not parse and holds `@`).
        url: String,
        /// Why it was refused.
        reason: String,
    },
    /// The HTTP client could not be built, or the key cannot be sent in a
    /// header.
    #[error("cannot build the HTTP client: {0}")]
    Client(String),
}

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
/// <error.type>: <error.message>` (or the body's text if it is not the
/// API's error JSON), cut to 2048 bytes. A success whose body is not a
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
    /// [`ProviderError::MissingKey`].
    pub fn new(api_key: impl Into<String>) -> Result<AnthropicProvider, ProviderError> {
        let key = api_key.into();
        if key.is_empty() {
            return Err(ProviderError::MissingKey(API_KEY_VAR));
        }
        let mut auth = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| {
            ProviderError::Client("the API key is not a valid HTTP header value".to_owned())
        })?;
        auth.set_sensitive(true);
        Ok(AnthropicProvider {
            key,
            auth,
            url: messages_url(DEFAULT_BASE_URL).expect("the default base URL is valid"),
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
        let url = url.into();
        self.url = messages_url(&url).map_err(|reason| ProviderError::InvalidUrl {
            url: without_credentials(&url),
            reason,
        })?;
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
        let mut response = match request.body(body.to_string()).send().await {
            Ok(response) => response,
            Err(e) => return Err(self.transport(e)),
        };
        let status = response.status();
        if status.is_success() {
            return match read_body(&mut response, MAX_BLOB_BYTES, true).await {
                Ok(Body::Whole(body)) => parse_output(&body).map_err(|reason| {
                    LlmError::Permanent(self.reason(&format!("{} {reason}", status.as_u16())))
                }),
                Ok(Body::Cut(_)) => Err(LlmError::Permanent(format!(
                    "response too large: over {MAX_BLOB_BYTES} bytes"
                ))),
                Err(e) => Err(self.transport(e)),
            };
        }
        let retry = should_retry(status, response.headers());
        let retry_after = retry_after(response.headers());
        // An error answer whose body cannot be read is still classified by
        // its status.
        let body = read_body(&mut response, MAX_ERROR_READ, false)
            .await
            .map(|body| body.bytes().to_vec())
            .unwrap_or_default();
        let reason = self.reason(&error_text(status, &body));
        if retry {
            Err(LlmError::Transient {
                reason,
                retry_after,
            })
        } else {
            Err(LlmError::Permanent(reason))
        }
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

    /// The transient error of a transport failure.
    fn transport(&self, e: reqwest::Error) -> LlmError {
        let reason = if e.is_timeout() {
            format!("timed out after {:?}", self.timeout)
        } else {
            describe(e)
        };
        LlmError::Transient {
            reason: self.reason(&reason),
            retry_after: None,
        }
    }

    /// `text` with every copy of the key replaced, cut to [`MAX_REASON`]
    /// bytes.
    fn reason(&self, text: &str) -> String {
        truncate_reason(&text.replace(&self.key, REDACTED), MAX_REASON).into_owned()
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

/// The messages endpoint under `base`, if `base` is an absolute `http` or
/// `https` URL with a host and without credentials, query or fragment.
fn messages_url(base: &str) -> Result<Url, String> {
    let mut url = Url::parse(base).map_err(|e| e.to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!("scheme {:?} is not http or https", url.scheme()));
    }
    if !url.has_host() {
        return Err("no host".to_owned());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("credentials in the URL are not allowed".to_owned());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("a query or fragment is not allowed".to_owned());
    }
    let path = format!("{}/v1/messages", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

/// `url` without its user name and password; `[redacted]` if it does not
/// parse and holds `@`, which may set off credentials.
fn without_credentials(url: &str) -> String {
    match Url::parse(url) {
        Ok(mut parsed) => {
            // Both fail only for URLs that cannot hold credentials.
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.to_string()
        }
        Err(_) if url.contains('@') => REDACTED.to_owned(),
        Err(_) => url.to_owned(),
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
fn should_retry(status: StatusCode, headers: &HeaderMap) -> bool {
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

/// The delay a `retry-after` header of seconds asks for; `None` without
/// one, or for one that is not a non-negative number (such as a date).
fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: f64 = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

/// `<status> <error.type>: <error.message>` from the API's error JSON, else
/// `<status> <body text>`, or just the status if the body is empty.
fn error_text(status: StatusCode, body: &[u8]) -> String {
    let code = status.as_u16();
    let error = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|answer| {
            let error = answer.get("error")?;
            let kind = error.get("type")?.as_str()?.to_owned();
            let message = error.get("message")?.as_str()?.to_owned();
            Some((kind, message))
        });
    match error {
        Some((kind, message)) => format!("{code} {kind}: {message}"),
        None if body.is_empty() => code.to_string(),
        None => format!("{code} {}", String::from_utf8_lossy(body)),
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

    #[test]
    fn key_that_is_not_a_header_value_is_refused_without_echoing_it() {
        let err = AnthropicProvider::new("bad\nkey").unwrap_err();
        assert!(matches!(err, ProviderError::Client(_)), "{err}");
        assert!(!format!("{err} {err:?}").contains("bad\nkey"));
    }

    #[test]
    fn retry_after_takes_seconds_only() {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers), None);
        for (value, expected) in [
            ("7", Some(Duration::from_secs(7))),
            (" 1.5 ", Some(Duration::from_millis(1500))),
            ("0", Some(Duration::ZERO)),
            ("-1", None),
            ("NaN", None),
            ("Wed, 21 Oct 2026 07:28:00 GMT", None),
        ] {
            headers.insert(RETRY_AFTER, HeaderValue::from_static(value));
            assert_eq!(retry_after(&headers), expected, "{value}");
        }
    }

    #[test]
    fn without_credentials_strips_userinfo() {
        assert_eq!(
            without_credentials("http://user:pass@127.0.0.1:8080/x"),
            "http://127.0.0.1:8080/x"
        );
        assert_eq!(without_credentials("http://user:pass@[::1"), "[redacted]");
        assert_eq!(without_credentials("not a url"), "not a url");
    }
}
