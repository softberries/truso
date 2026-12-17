//! An MCP server for tests: serves three tools over streamable HTTP with
//! the official SDK (`rmcp`) and logs every call it executes, with the ids
//! read from the request's `_meta`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::http::request::Parts;
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorCode, JsonObject,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::tool_server::Invocation;

/// The `_meta` key a call's idempotency key is read from.
pub const META_IDEMPOTENCY_KEY: &str = "dev.truso/idempotency-key";
/// The `_meta` key a call's id is read from.
pub const META_CALL_ID: &str = "dev.truso/call-id";
/// The `_meta` key the calling agent's id is read from.
pub const META_AGENT_ID: &str = "dev.truso/agent-id";

/// The tools the server serves.
const TOOLS: [&str; 3] = ["idem", "amo", "big"];

/// How the server answers calls to one tool, set with
/// [`McpTestServer::respond`]. Every behaviour executes the call first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpBehaviour {
    /// A result whose structured content is the call's result, with the
    /// same JSON as a text block. The default.
    Ok,
    /// A result with only a text block holding the call's result as JSON;
    /// no structured content.
    TextOnly,
    /// A result with `isError: true` and a text block of this many bytes of
    /// `e`.
    ToolError(usize),
    /// A JSON-RPC error response with this code and the message
    /// `tool server refused`.
    RpcError(i32),
    /// A result with `isError: true` and a text block that echoes the
    /// request's `Authorization` header: `refused, Authorization was
    /// <value>` (`<none>` without one).
    EchoAuthToolError,
    /// A JSON-RPC error response with this code and the message `refused,
    /// Authorization was <value>`, echoing the request's `Authorization`
    /// header (`<none>` without one).
    EchoAuthRpcError(i32),
    /// Never answer.
    Hang,
    /// Answer as [`McpBehaviour::Ok`] after this many milliseconds.
    DelayMs(u64),
    /// A result whose structured content is `{"data": <a JSON string of
    /// this many bytes of x>}`, with the same JSON as a text block, so the
    /// message carries it twice. (The SDK drops structured content that is
    /// not an object.)
    Big(usize),
}

/// One `tools/call` request the server received for a tool it serves,
/// executed or not.
#[derive(Clone, Debug, PartialEq)]
pub struct McpRequest {
    /// Name of the tool called.
    pub tool: String,
    /// The request's `_meta`, as received (`null` without one).
    pub meta: Value,
    /// The request's arguments (`null` without them).
    pub arguments: Value,
    /// The HTTP request's `Authorization` header, if any.
    pub authorization: Option<String>,
}

/// What the server knows, behind one lock.
#[derive(Default)]
struct Shared {
    invocations: Vec<Invocation>,
    requests: Vec<McpRequest>,
    /// Result of every executed call, by tool and idempotency key.
    results: HashMap<(String, String), Value>,
    behaviours: HashMap<String, McpBehaviour>,
}

type SharedState = Arc<Mutex<Shared>>;

/// One run of the server between restarts.
struct Run {
    /// Accepts connections; owns every connection task, so aborting it
    /// closes every connection.
    task: JoinHandle<()>,
    /// Cancels the run's MCP sessions.
    sessions: CancellationToken,
}

/// An MCP server for tests, serving streamable HTTP at `/mcp` on
/// `127.0.0.1` on a port chosen by the OS, in session mode. It stops when
/// dropped.
///
/// It serves the tools `idem`, `amo` and `big`, each taking the arguments
/// `{"n": <integer>}` (required). A call to one of them carrying
/// [`META_IDEMPOTENCY_KEY`] and [`META_CALL_ID`] in `_meta` is executed:
/// logged as an [`Invocation`], and its result
/// `{"echo": <arguments>, "call_id": <call id>}` (for
/// [`McpBehaviour::Big`] the big object) remembered. A call repeating an
/// idempotency key already seen for the tool gets the remembered result and
/// is logged again. A call without either key is answered with a JSON-RPC
/// error and not executed; a call to another tool too.
pub struct McpTestServer {
    addr: SocketAddr,
    shared: SharedState,
    run: Mutex<Run>,
}

impl McpTestServer {
    /// Starts the server on the current tokio runtime.
    ///
    /// # Panics
    ///
    /// If no port on `127.0.0.1` can be bound.
    pub async fn start() -> McpTestServer {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the MCP test server on 127.0.0.1");
        let addr = listener.local_addr().expect("MCP test server address");
        let shared = SharedState::default();
        let run = serve(listener, Arc::clone(&shared));
        McpTestServer {
            addr,
            shared,
            run: Mutex::new(run),
        }
    }

    /// The URL of the server's MCP endpoint.
    pub fn url(&self) -> String {
        format!("http://{}/mcp", self.addr)
    }

    /// Every call the server executed, in the order it executed them. The
    /// ids are those read from the call's `_meta`.
    pub fn invocations(&self) -> Vec<Invocation> {
        lock(&self.shared).invocations.clone()
    }

    /// Every `tools/call` request for a tool the server serves, in the order
    /// received.
    pub fn requests(&self) -> Vec<McpRequest> {
        lock(&self.shared).requests.clone()
    }

    /// Sets how later calls to `tool` are answered.
    pub fn respond(&self, tool: &str, behaviour: McpBehaviour) {
        lock(&self.shared)
            .behaviours
            .insert(tool.to_owned(), behaviour);
    }

    /// Restarts the server as a crashed process would: every session and
    /// every open connection is dropped (a call in progress gets no answer),
    /// then the server listens again on the same address with no sessions.
    /// The invocation log, remembered results and behaviours are kept.
    ///
    /// # Panics
    ///
    /// If the address cannot be bound again within 5 s.
    pub async fn restart(&self) {
        {
            let run = lock_run(&self.run);
            run.sessions.cancel();
            run.task.abort();
        }
        let mut attempts = 0;
        let listener = loop {
            match TcpListener::bind(self.addr).await {
                Ok(listener) => break listener,
                Err(_) if attempts < 50 => {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("rebind the MCP test server on {}: {e}", self.addr),
            }
        };
        *lock_run(&self.run) = serve(listener, Arc::clone(&self.shared));
    }
}

impl Drop for McpTestServer {
    fn drop(&mut self) {
        let run = lock_run(&self.run);
        run.sessions.cancel();
        run.task.abort();
    }
}

fn lock(shared: &SharedState) -> MutexGuard<'_, Shared> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn lock_run(run: &Mutex<Run>) -> MutexGuard<'_, Run> {
    run.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Serves `listener` with a fresh session manager: one task accepting
/// connections, each served by a task in a set the accepting task owns.
fn serve(listener: TcpListener, shared: SharedState) -> Run {
    let sessions = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(sessions.clone());
    let handler = Handler { shared };
    let service: StreamableHttpService<Handler, LocalSessionManager> = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let service = TowerToHyperService::new(service.clone());
            connections.spawn(async move {
                // A connection ending in an error (a reset, a restart) is
                // the client's to notice.
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
            // Reap finished connections so the set does not grow.
            while connections.try_join_next().is_some() {}
        }
    });
    Run { task, sessions }
}

/// The MCP handler: lists the tools and executes calls.
#[derive(Clone)]
struct Handler {
    shared: SharedState,
}

impl ServerHandler for Handler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(
            TOOLS.iter().map(|name| tool(name)).collect(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let name = request.name.to_string();
        if !TOOLS.contains(&name.as_str()) {
            return Err(ErrorData::invalid_params(
                format!("unknown tool {name}"),
                None,
            ));
        }
        // The SDK moves the request's `_meta` into the context.
        let mut meta = context.meta.0.0.clone();
        if let Some(own) = &request.meta {
            meta.extend(own.0.0.clone());
        }
        let meta = if meta.is_empty() {
            Value::Null
        } else {
            Value::Object(meta)
        };
        let arguments = request
            .arguments
            .clone()
            .map(Value::Object)
            .unwrap_or(Value::Null);
        let authorization = context
            .extensions
            .get::<Parts>()
            .and_then(|parts| parts.headers.get("authorization"))
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let text = |key: &str| meta.get(key).and_then(Value::as_str).map(str::to_owned);
        let (idempotency_key, call_id) = (text(META_IDEMPOTENCY_KEY), text(META_CALL_ID));
        let (behaviour, result) = {
            let mut shared = lock(&self.shared);
            shared.requests.push(McpRequest {
                tool: name.clone(),
                meta: meta.clone(),
                arguments: arguments.clone(),
                authorization: authorization.clone(),
            });
            let (Some(idempotency_key), Some(call_id)) = (idempotency_key, call_id) else {
                return Err(ErrorData::invalid_params(
                    format!("_meta needs {META_IDEMPOTENCY_KEY} and {META_CALL_ID}"),
                    None,
                ));
            };
            let behaviour = shared
                .behaviours
                .get(&name)
                .copied()
                .unwrap_or(McpBehaviour::Ok);
            shared.invocations.push(Invocation {
                tool: name.clone(),
                call_id: call_id.clone(),
                idempotency_key: idempotency_key.clone(),
            });
            let result = shared
                .results
                .entry((name, idempotency_key))
                .or_insert_with(|| match behaviour {
                    McpBehaviour::Big(n) => json!({"data": "x".repeat(n)}),
                    _ => json!({"echo": arguments, "call_id": call_id}),
                })
                .clone();
            (behaviour, result)
        };
        let answer = match behaviour {
            McpBehaviour::Ok | McpBehaviour::Big(_) => CallToolResult::structured(result),
            McpBehaviour::TextOnly => {
                CallToolResult::success(vec![ContentBlock::text(result.to_string())])
            }
            McpBehaviour::ToolError(n) => {
                CallToolResult::error(vec![ContentBlock::text("e".repeat(n))])
            }
            McpBehaviour::RpcError(code) => {
                return Err(ErrorData::new(ErrorCode(code), "tool server refused", None));
            }
            McpBehaviour::EchoAuthToolError => CallToolResult::error(vec![ContentBlock::text(
                echo_auth(authorization.as_deref()),
            )]),
            McpBehaviour::EchoAuthRpcError(code) => {
                return Err(ErrorData::new(
                    ErrorCode(code),
                    echo_auth(authorization.as_deref()),
                    None,
                ));
            }
            McpBehaviour::Hang => std::future::pending().await,
            McpBehaviour::DelayMs(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                CallToolResult::structured(result)
            }
        };
        Ok(answer.into())
    }
}

/// The text of the `EchoAuth` behaviours.
fn echo_auth(authorization: Option<&str>) -> String {
    format!(
        "refused, Authorization was {}",
        authorization.unwrap_or("<none>")
    )
}

/// The tool `name`: arguments `{"n": <integer>}`, required.
fn tool(name: &'static str) -> Tool {
    let schema: JsonObject = match json!({
        "type": "object",
        "properties": {"n": {"type": "integer"}},
        "required": ["n"],
    }) {
        Value::Object(schema) => schema,
        _ => unreachable!("an object literal"),
    };
    Tool::new(name, format!("test tool {name}"), schema)
}
