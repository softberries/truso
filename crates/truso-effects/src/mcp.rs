//! Tools served by an MCP server over streamable HTTP (decisions 040, 042).

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::HeaderValue;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientConfig, ErrorCode,
    Implementation, JsonObject, MetaObject, ProtocolVersion, RequestMetaObject,
};
use rmcp::service::{RoleClient, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ServiceError, ServiceExt};
use serde_json::{Value, json};
use truso_blob::MAX_BLOB_BYTES;

use crate::provider::{checked_url, redact, without_credentials};
use crate::tool::{Semantics, Tool, ToolCall, ToolError};

/// The `_meta` key of a call's idempotency key (its call id).
///
/// MCP `_meta` keys are `<prefix>/<name>`, the prefix in reverse DNS
/// notation; prefixes whose second label is `modelcontextprotocol` or `mcp`
/// are reserved for MCP. `dev.truso/` is Truso's prefix (truso.dev).
pub const MCP_META_IDEMPOTENCY_KEY: &str = "dev.truso/idempotency-key";

/// The `_meta` key of a call's id.
pub const MCP_META_CALL_ID: &str = "dev.truso/call-id";

/// The `_meta` key of the id of the agent that made a call.
pub const MCP_META_AGENT_ID: &str = "dev.truso/agent-id";

/// The protocol version asked for in `initialize`: the newest with an
/// `initialize` handshake and sessions.
const PROTOCOL_VERSION: ProtocolVersion = ProtocolVersion::V_2025_11_25;

/// The most bytes of one message from the server (a JSON body or one SSE
/// event): twice [`MAX_BLOB_BYTES`], because a tool result with structured
/// content should also carry it as text, and 64 KiB for the envelope.
const MAX_MESSAGE_BYTES: usize = 2 * MAX_BLOB_BYTES + 64 * 1024;

/// The JSON-RPC error codes that mean the request was refused before the
/// tool ran: parse error, invalid request, method not found, invalid
/// params. Every other code is ambiguous.
const PRE_EXECUTION_CODES: [ErrorCode; 4] = [
    ErrorCode::PARSE_ERROR,
    ErrorCode::INVALID_REQUEST,
    ErrorCode::METHOD_NOT_FOUND,
    ErrorCode::INVALID_PARAMS,
];

/// Options of [`McpServer::connect`]. `Debug` does not show the bearer
/// token.
#[derive(Clone)]
pub struct McpOptions {
    /// A static bearer token, sent as `Authorization: Bearer <token>` with
    /// every request. `None` (the default) sends no `Authorization` header.
    pub bearer_token: Option<String>,
    /// How long connecting (the `initialize` handshake and listing the
    /// tools) may take. Defaults to 10 s.
    pub connect_timeout: Duration,
    /// How long one call may take; the [`Tool::timeout`] of every tool of
    /// the server. Defaults to 30 s.
    pub call_timeout: Duration,
}

impl Default for McpOptions {
    fn default() -> Self {
        McpOptions {
            bearer_token: None,
            connect_timeout: Duration::from_secs(10),
            call_timeout: Duration::from_secs(30),
        }
    }
}

impl fmt::Debug for McpOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpOptions")
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[redacted]"),
            )
            .field("connect_timeout", &self.connect_timeout)
            .field("call_timeout", &self.call_timeout)
            .finish()
    }
}

/// Failure to connect to an MCP server or to make a tool of one. Never
/// holds the bearer token or credentials from the URL.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum McpError {
    /// The server could not be reached, refused the `initialize` handshake
    /// or the tool listing, or did not finish both within the connect
    /// timeout; or the bearer token cannot be sent in a header.
    #[error("cannot connect to the MCP server: {0}")]
    Connect(String),
    /// The server has no tool of this name.
    #[error("the MCP server has no tool {0:?}")]
    UnknownTool(String),
    /// The tool of this name was asked for as [`Semantics::Queryable`]: MCP
    /// has no call to ask whether an earlier call took effect.
    #[error("MCP tool {0:?} cannot be Queryable: MCP has no status call")]
    QueryableNotSupported(String),
    /// The server URL was refused.
    #[error("invalid MCP server URL {url:?}: {reason}")]
    InvalidUrl {
        /// The URL given, with any credentials removed (`[redacted]` in
        /// place of a URL that does not parse and holds `@`).
        url: String,
        /// Why it was refused.
        reason: String,
    },
}

/// The connection to one server, shared by [`McpServer`] and its tools.
struct Session {
    client: RunningService<RoleClient, ClientConfig>,
    /// The server URL (without credentials: they are refused).
    url: String,
    /// The server's tools and their argument schemas, in the server's
    /// order, as listed at connect.
    tools: Vec<(String, Value)>,
    /// Replaced by `[redacted]` in every reason built from server or
    /// transport text.
    bearer_token: Option<String>,
    call_timeout: Duration,
}

/// One MCP server, connected over streamable HTTP, whose tools are offered
/// to agents as [`McpTool`]s (decision 040). Cloning is cheap: clones and
/// the tools made from them share one session.
///
/// # Connection
///
/// [`McpServer::connect`] runs the `initialize` handshake, asking for
/// protocol version `2025-11-25`, then lists the server's tools once; their
/// argument schemas are the tools' [`Tool::schema`]. A tool the server adds
/// later is not seen until a new connect.
///
/// The client is the official Rust SDK (`rmcp`) on this crate's HTTP client:
/// no redirects, no retries of its own, TLS by rustls with the aws-lc-rs
/// provider. Proxies named by `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` are
/// used. A session the server reports expired (`404`) is re-initialised
/// once by the SDK, which then sends again each request the server refused
/// with that `404`: a server answers `404` to a request for an unknown
/// session without running it. A call whose answer is lost any other way
/// (a dropped connection, a timeout) is never sent again.
///
/// # Calls
///
/// A call is a `tools/call` request with the call's arguments (which must
/// be a JSON object) and, in `_meta`, [`MCP_META_IDEMPOTENCY_KEY`] and
/// [`MCP_META_CALL_ID`] (both the call id) and [`MCP_META_AGENT_ID`]. The
/// answer maps to the call's outcome:
///
/// | Answer | Outcome |
/// |---|---|
/// | arguments that are not a JSON object | [`ToolError::Failed`]`("mcp arguments must be an object")`; nothing is sent |
/// | a result with `isError: false` or none, and `structuredContent` | `Ok(<structuredContent>)` |
/// | a result with `isError: false` or none, without `structuredContent` | `Ok({"content": [<content blocks as received>]})` |
/// | either of those over [`MAX_BLOB_BYTES`] as JSON | [`ToolError::Failed`]`("response_too_large: over <n> bytes; the tool ran")` |
/// | a message over twice [`MAX_BLOB_BYTES`] and 64 KiB, which the SDK does not read | [`ToolError::Ambiguous`] (the SDK reports a closed transport) |
/// | a result with `isError: true` | [`ToolError::Failed`]`(<its text blocks, joined by newlines (the content as JSON if none), cut to 2048 bytes>)` |
/// | a JSON-RPC error response, code `-32700`, `-32600`, `-32601` or `-32602` (the request could not be read or routed) | [`ToolError::Failed`]`("json-rpc error <code>: <message>")`, cut to 2048 bytes |
/// | a JSON-RPC error response, any other code | [`ToolError::Ambiguous`]`("json-rpc error <code>: <message>")`, cut to 2048 bytes |
/// | no answer within the call timeout | [`ToolError::Ambiguous`]; the SDK sends `notifications/cancelled` |
/// | any other failure (connecting, the connection dropping, a lost session that cannot be re-initialised, an answer that is not a result) | [`ToolError::Ambiguous`] |
///
/// In every [`ToolError`] reason built from the server's or the transport's
/// text, each copy of the bearer token is replaced by `[redacted]` before
/// the reason is cut. A successful result is passed through as received:
/// it is not searched for the token (nor is an LLM's output).
///
/// Only the four JSON-RPC codes for a request the server could not parse,
/// validate or route mean the tool did not run. Any other code may come
/// from a call that ran: a server error raised mid-execution, a gateway
/// `5xx` whose JSON-RPC body the SDK turns into an error and whose HTTP
/// status it drops, or `-32603`, which the SDK itself reports for a call
/// whose answer was lost with its session (the server restarted while the
/// call ran). Those are ambiguous, as an HTTP `5xx` is for
/// [`crate::HttpTool`].
///
/// MCP has no call to ask whether an earlier call took effect, so an MCP
/// tool cannot be [`Semantics::Queryable`]. Which of the others a tool is
/// is the operator's to declare: the server's annotations are hints.
#[derive(Clone)]
pub struct McpServer {
    session: Arc<Session>,
}

impl fmt::Debug for McpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServer")
            .field("url", &self.session.url)
            .field("tools", &self.tool_names())
            .finish_non_exhaustive()
    }
}

impl McpServer {
    /// Connects to the MCP server at `url` (an absolute `http` or `https`
    /// URL without credentials, query or fragment): initialises a session
    /// and lists the server's tools, within `opts.connect_timeout`.
    pub async fn connect(url: impl Into<String>, opts: McpOptions) -> Result<McpServer, McpError> {
        let url = url.into();
        let parsed = checked_url(&url).map_err(|reason| McpError::InvalidUrl {
            url: without_credentials(&url),
            reason,
        })?;
        let token = opts.bearer_token;
        if let Some(token) = &token
            && HeaderValue::from_str(&format!("Bearer {token}")).is_err()
        {
            return Err(McpError::Connect(
                "the bearer token is not a valid HTTP header value".to_owned(),
            ));
        }
        let failed = |text: String| McpError::Connect(redact(token.as_deref(), &text));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            // As the SDK's own client: no idle connections kept, so a
            // request never waits on a half-read earlier answer.
            .pool_max_idle_per_host(0)
            .build()
            .map_err(|e| failed(e.without_url().to_string()))?;
        let mut config = StreamableHttpClientTransportConfig::with_uri(parsed.as_str())
            .reinit_on_expired_session(true)
            .max_json_response_size(MAX_MESSAGE_BYTES)
            .max_sse_event_size(MAX_MESSAGE_BYTES);
        if let Some(token) = &token {
            config = config.auth_header(token.clone());
        }
        let transport = StreamableHttpClientTransport::with_client(http, config);
        let info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("truso", env!("CARGO_PKG_VERSION")),
        )
        .with_protocol_version(PROTOCOL_VERSION);
        let start = async {
            let client = info
                .serve(transport)
                .await
                .map_err(|e| failed(format!("initialize: {e}")))?;
            let tools = client
                .list_all_tools()
                .await
                .map_err(|e| failed(format!("tools/list: {e}")))?;
            Ok::<_, McpError>((client, tools))
        };
        let (client, tools) = tokio::time::timeout(opts.connect_timeout, start)
            .await
            .map_err(|_| {
                McpError::Connect(format!("timed out after {:?}", opts.connect_timeout))
            })??;
        let tools = tools
            .into_iter()
            .map(|tool| {
                let schema = Value::Object((*tool.input_schema).clone());
                (tool.name.into_owned(), schema)
            })
            .collect();
        Ok(McpServer {
            session: Arc::new(Session {
                client,
                url: parsed.to_string(),
                tools,
                bearer_token: token,
                call_timeout: opts.call_timeout,
            }),
        })
    }

    /// The names of the server's tools, in the order it listed them.
    pub fn tool_names(&self) -> Vec<String> {
        self.session
            .tools
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// The protocol version the server agreed to in `initialize`.
    pub fn protocol_version(&self) -> Option<String> {
        self.session
            .client
            .peer_info()
            .map(|info| info.protocol_version.to_string())
    }

    /// The server's tool `name`, called by agents by the same name, with
    /// the given semantics.
    pub fn tool(&self, name: &str, semantics: Semantics) -> Result<McpTool, McpError> {
        self.tool_as(name, name, semantics)
    }

    /// The server's tool `name`, called by agents as `registered_as` (to
    /// avoid a clash with another tool of the node), with the given
    /// semantics. [`Semantics::Queryable`] is refused.
    pub fn tool_as(
        &self,
        name: &str,
        registered_as: &str,
        semantics: Semantics,
    ) -> Result<McpTool, McpError> {
        let schema = self
            .session
            .tools
            .iter()
            .find(|(tool, _)| tool == name)
            .map(|(_, schema)| schema.clone())
            .ok_or_else(|| McpError::UnknownTool(name.to_owned()))?;
        if semantics == Semantics::Queryable {
            return Err(McpError::QueryableNotSupported(name.to_owned()));
        }
        Ok(McpTool {
            name: registered_as.to_owned(),
            remote: name.to_owned(),
            semantics,
            schema,
            server: self.clone(),
        })
    }
}

/// A tool of an [`McpServer`]; see there for how a call goes and what its
/// outcomes are.
pub struct McpTool {
    name: String,
    remote: String,
    semantics: Semantics,
    schema: Value,
    server: McpServer,
}

impl fmt::Debug for McpTool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpTool")
            .field("name", &self.name)
            .field("remote", &self.remote)
            .field("semantics", &self.semantics)
            .field("server", &self.server.session.url)
            .finish_non_exhaustive()
    }
}

impl McpTool {
    /// Sends `call` and maps the answer to its outcome.
    async fn run(&self, call: &ToolCall) -> Result<Value, ToolError> {
        let Value::Object(args) = &call.args else {
            return Err(ToolError::Failed(
                "mcp arguments must be an object".to_owned(),
            ));
        };
        let session = &self.server.session;
        let mut meta = JsonObject::new();
        meta.insert(
            MCP_META_IDEMPOTENCY_KEY.to_owned(),
            Value::from(call.idempotency_key()),
        );
        meta.insert(
            MCP_META_CALL_ID.to_owned(),
            Value::from(call.call_id.as_str()),
        );
        meta.insert(
            MCP_META_AGENT_ID.to_owned(),
            Value::from(call.agent_id.as_str()),
        );
        let mut params =
            CallToolRequestParams::new(self.remote.clone()).with_arguments(args.clone());
        params.meta = Some(RequestMetaObject(MetaObject(meta)));
        // Dropping the request on timeout makes the SDK send
        // `notifications/cancelled` for it.
        let answer = tokio::time::timeout(session.call_timeout, session.client.call_tool(params))
            .await
            .map_err(|_| {
                ToolError::Ambiguous(format!("timed out after {:?}", session.call_timeout))
            })?;
        let token = session.bearer_token.as_deref();
        match answer {
            Ok(result) => outcome(result, token),
            Err(ServiceError::McpError(error)) => {
                let reason = redact(
                    token,
                    &format!("json-rpc error {}: {}", error.code.0, error.message),
                );
                // Only a request the server could not read or route
                // certainly did not run the tool.
                if PRE_EXECUTION_CODES.contains(&error.code) {
                    Err(ToolError::Failed(reason))
                } else {
                    Err(ToolError::Ambiguous(reason))
                }
            }
            Err(error) => Err(ToolError::Ambiguous(redact(token, &error.to_string()))),
        }
    }
}

impl Tool for McpTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn semantics(&self) -> Semantics {
        self.semantics
    }

    fn schema(&self) -> Value {
        self.schema.clone()
    }

    fn timeout(&self) -> Duration {
        self.server.session.call_timeout
    }

    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'a>> {
        Box::pin(self.run(call))
    }
}

/// The outcome of a `tools/call` result; `token` is replaced in the reason
/// of an error result.
fn outcome(result: CallToolResult, token: Option<&str>) -> Result<Value, ToolError> {
    if result.is_error == Some(true) {
        let text: Vec<&str> = result
            .content
            .iter()
            .filter_map(|block| block.as_text().map(|text| text.text.as_str()))
            .collect();
        let text = if text.is_empty() {
            serde_json::to_string(&result.content).unwrap_or_default()
        } else {
            text.join("\n")
        };
        // `redact` also cuts the reason to 2048 bytes.
        return Err(ToolError::Failed(redact(token, &text)));
    }
    let value = match result.structured_content {
        Some(value) => value,
        None => json!({ "content": result.content }),
    };
    if json_len(&value) > MAX_BLOB_BYTES {
        return Err(ToolError::Failed(format!(
            "response_too_large: over {MAX_BLOB_BYTES} bytes; the tool ran"
        )));
    }
    Ok(value)
}

/// The length of `value` as compact JSON, counted without building it.
fn json_len(value: &Value) -> usize {
    struct Count(usize);
    impl io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // Writing to `Count` cannot fail; a `Value` always serialises.
    let _ = serde_json::to_writer(&mut count, value);
    count.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_keys_follow_the_mcp_rules() {
        for key in [
            MCP_META_IDEMPOTENCY_KEY,
            MCP_META_CALL_ID,
            MCP_META_AGENT_ID,
        ] {
            let (prefix, name) = key.split_once('/').unwrap();
            let labels: Vec<&str> = prefix.split('.').collect();
            for label in &labels {
                let first = label.chars().next().unwrap();
                let last = label.chars().last().unwrap();
                assert!(first.is_ascii_alphabetic(), "{key}");
                assert!(last.is_ascii_alphanumeric(), "{key}");
                assert!(
                    label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
                    "{key}"
                );
            }
            assert!(
                !matches!(labels.get(1), Some(&"modelcontextprotocol" | &"mcp")),
                "{key}: reserved prefix"
            );
            assert!(
                name.starts_with(|c: char| c.is_ascii_alphanumeric()),
                "{key}"
            );
            assert!(name.ends_with(|c: char| c.is_ascii_alphanumeric()), "{key}");
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)),
                "{key}"
            );
        }
    }

    #[test]
    fn json_len_is_the_compact_length() {
        for value in [json!(null), json!({"a": [1, "é"]}), json!("x".repeat(100))] {
            assert_eq!(json_len(&value), value.to_string().len());
        }
    }

    #[test]
    fn options_debug_hides_the_token() {
        let opts = McpOptions {
            bearer_token: Some("tok-123".into()),
            ..McpOptions::default()
        };
        let debug = format!("{opts:?}");
        assert!(!debug.contains("tok-123"), "{debug}");
        assert!(debug.contains("[redacted]"), "{debug}");
    }

    #[test]
    fn error_result_text_is_bounded() {
        let result = CallToolResult::error(vec![rmcp::model::ContentBlock::text("é".repeat(3000))]);
        let Err(ToolError::Failed(text)) = outcome(result, None) else {
            panic!("not Failed");
        };
        assert!(text.len() <= crate::provider::MAX_REASON);
    }

    #[test]
    fn error_result_text_does_not_hold_the_token() {
        let token = "fake-mcp-token-4242";
        for content in [
            vec![rmcp::model::ContentBlock::text(format!(
                "forbidden for token {token}"
            ))],
            // No text block: the reason is the content as JSON.
            vec![rmcp::model::ContentBlock::embedded_text(
                "file:///reason",
                format!("forbidden for token {token}"),
            )],
        ] {
            let Err(ToolError::Failed(text)) = outcome(CallToolResult::error(content), Some(token))
            else {
                panic!("not Failed");
            };
            assert!(!text.contains(token), "{text}");
            assert!(text.contains("[redacted]"), "{text}");
        }
    }
}
