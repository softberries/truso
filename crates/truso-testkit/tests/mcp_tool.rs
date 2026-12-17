//! `McpTool` against the test MCP server, over real sockets; and the test
//! server itself, checked with a plain SDK client.
//!
//! These tests live here, not in `truso-effects`, for the reason given in
//! `tests/http_tool.rs`: `truso-effects` depending on `truso-testkit` would
//! make a dependency cycle.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, these tests go
//! through the proxy and fail.

use std::time::{Duration, Instant};

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, JsonObject, MetaObject, RequestMetaObject};
use rmcp::transport::StreamableHttpClientTransport;
use serde_json::{Value, json};
use truso_blob::MAX_BLOB_BYTES;
use truso_core::{AgentId, CallId};
use truso_effects::{
    McpError, McpOptions, McpServer, Semantics, Tool, ToolCall, ToolError, ToolRegistry,
};
use truso_testkit::{
    Invocation, META_AGENT_ID, META_CALL_ID, META_IDEMPOTENCY_KEY, McpBehaviour, McpTestServer,
};

fn call(call_id: &str, args: Value) -> ToolCall {
    ToolCall {
        call_id: CallId::from(call_id),
        agent_id: AgentId::from("agent-7"),
        args,
    }
}

/// The schema every tool of the test server has.
fn n_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"n": {"type": "integer"}},
        "required": ["n"],
    })
}

/// What the test server returns as the result of a call.
fn echo(call_id: &str, args: Value) -> Value {
    json!({"echo": args, "call_id": call_id})
}

async fn connect(server: &McpTestServer) -> McpServer {
    McpServer::connect(server.url(), McpOptions::default())
        .await
        .expect("connect to the test MCP server")
}

fn object(value: Value) -> JsonObject {
    match value {
        Value::Object(object) => object,
        other => panic!("{other} is not an object"),
    }
}

// The test server, checked with a plain SDK client.

#[tokio::test]
async fn lists_its_tools() {
    let server = McpTestServer::start().await;
    let client = ().serve(StreamableHttpClientTransport::from_uri(server.url())).await.unwrap();
    let tools = client.list_all_tools().await.unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
    assert_eq!(names, ["idem", "amo", "big"]);
    for tool in &tools {
        assert_eq!(Value::Object((*tool.input_schema).clone()), n_schema());
    }
}

#[tokio::test]
async fn records_an_invocation_with_its_meta() {
    let server = McpTestServer::start().await;
    let client = ().serve(StreamableHttpClientTransport::from_uri(server.url())).await.unwrap();
    let mut params = CallToolRequestParams::new("amo").with_arguments(object(json!({"n": 3})));
    params.meta = Some(RequestMetaObject(MetaObject(object(json!({
        META_IDEMPOTENCY_KEY: "k-1",
        META_CALL_ID: "c-1",
        META_AGENT_ID: "a-1",
    })))));
    let result = client.call_tool(params).await.unwrap();
    assert_eq!(
        result.structured_content,
        Some(echo("c-1", json!({"n": 3})))
    );
    assert_eq!(
        server.invocations(),
        [Invocation {
            tool: "amo".into(),
            call_id: "c-1".into(),
            idempotency_key: "k-1".into(),
        }]
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].meta[META_AGENT_ID], "a-1");

    // Without the ids in `_meta` a call is refused and not executed.
    let refused = client
        .call_tool(CallToolRequestParams::new("amo").with_arguments(object(json!({"n": 3}))))
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert_eq!(server.invocations().len(), 1);
}

// `McpServer` and `McpTool`.

#[tokio::test]
async fn connect_lists_tools_and_schemas() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    assert_eq!(mcp.tool_names(), ["idem", "amo", "big"]);
    assert_eq!(mcp.protocol_version().as_deref(), Some("2025-11-25"));
    let tool = mcp.tool("idem", Semantics::Idempotent).unwrap();
    assert_eq!(tool.name(), "idem");
    assert_eq!(tool.semantics(), Semantics::Idempotent);
    assert_eq!(tool.schema(), n_schema());
    assert_eq!(tool.timeout(), Duration::from_secs(30));
    // The fetched schema compiles: the tool registers.
    let mut registry = ToolRegistry::default();
    registry.register(std::sync::Arc::new(tool)).unwrap();
}

#[tokio::test]
async fn connect_to_nothing_is_an_error() {
    let opts = McpOptions {
        connect_timeout: Duration::from_secs(5),
        ..McpOptions::default()
    };
    let started = Instant::now();
    let err = McpServer::connect("http://127.0.0.1:1/mcp", opts)
        .await
        .unwrap_err();
    assert!(matches!(err, McpError::Connect(_)), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5), "{err}");
}

#[tokio::test]
async fn connect_that_hangs_times_out() {
    // A listener that accepts and never answers.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let _hold = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            sockets.push(socket);
        }
    });
    let opts = McpOptions {
        connect_timeout: Duration::from_millis(500),
        ..McpOptions::default()
    };
    let started = Instant::now();
    let err = McpServer::connect(url, opts).await.unwrap_err();
    assert!(matches!(err, McpError::Connect(_)), "{err}");
    assert!(started.elapsed() < Duration::from_secs(3), "{err}");
}

#[tokio::test]
async fn invalid_urls_are_refused_without_echoing_credentials() {
    for url in [
        "",
        "not a url",
        "ftp://127.0.0.1/mcp",
        "http://127.0.0.1/mcp?k=v",
    ] {
        let err = McpServer::connect(url, McpOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, McpError::InvalidUrl { .. }), "{url}: {err}");
    }
    let err = McpServer::connect("http://user:pw-secret@127.0.0.1/mcp", McpOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(err, McpError::InvalidUrl { .. }), "{err}");
    assert!(!format!("{err} {err:?}").contains("pw-secret"), "{err:?}");
}

#[tokio::test]
async fn unknown_tool_is_an_error() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let err = mcp.tool("nope", Semantics::AtMostOnce).unwrap_err();
    assert_eq!(err, McpError::UnknownTool("nope".into()));
}

#[tokio::test]
async fn queryable_is_refused() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let err = mcp.tool("idem", Semantics::Queryable).unwrap_err();
    assert_eq!(err, McpError::QueryableNotSupported("idem".into()));
}

#[tokio::test]
async fn call_returns_the_structured_result() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await;
    assert_eq!(result, Ok(echo("c-1", json!({"n": 1}))));
}

#[tokio::test]
async fn call_without_structured_content_returns_the_content() {
    let server = McpTestServer::start().await;
    server.respond("amo", McpBehaviour::TextOnly);
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await;
    let text = echo("c-1", json!({"n": 1})).to_string();
    assert_eq!(
        result,
        Ok(json!({"content": [{"type": "text", "text": text}]}))
    );
}

#[tokio::test]
async fn call_carries_idempotency_key_and_agent_id() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("idem", Semantics::Idempotent).unwrap();
    tool.call(&call("agent-7:44", json!({"n": 2})))
        .await
        .unwrap();
    assert_eq!(
        server.invocations(),
        [Invocation {
            tool: "idem".into(),
            call_id: "agent-7:44".into(),
            idempotency_key: "agent-7:44".into(),
        }]
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].meta[META_AGENT_ID], "agent-7");
    assert_eq!(requests[0].arguments, json!({"n": 2}));
}

#[tokio::test]
async fn tool_error_result_is_failed() {
    let server = McpTestServer::start().await;
    server.respond("amo", McpBehaviour::ToolError(5000));
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    let Err(ToolError::Failed(reason)) = tool.call(&call("c-1", json!({"n": 1}))).await else {
        panic!("not Failed");
    };
    assert!(reason.len() <= 2048, "{} bytes", reason.len());
    assert!(reason.starts_with("eee"), "{reason}");
    assert_eq!(server.invocations().len(), 1);
}

/// The JSON-RPC codes for a request the server could not read or route
/// (parse error, invalid request, unknown method, invalid params): the tool
/// did not run, the call is refused.
#[tokio::test]
async fn pre_execution_json_rpc_errors_are_failed() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    for code in [-32700, -32600, -32601, -32602] {
        server.respond("amo", McpBehaviour::RpcError(code));
        let result = tool.call(&call("c-1", json!({"n": 1}))).await;
        let Err(ToolError::Failed(reason)) = result else {
            panic!("{code}: not Failed: {result:?}");
        };
        assert_eq!(
            reason,
            format!("json-rpc error {code}: tool server refused")
        );
    }
}

/// Every other code may come from a call that ran: a server error raised
/// mid-execution, a gateway `5xx` with a JSON-RPC body (the SDK drops the
/// HTTP status), or `-32603`, which the SDK itself reports for an answer
/// lost with its session. Ambiguous, as an HTTP `5xx` is for `HttpTool`.
#[tokio::test]
async fn other_json_rpc_errors_are_ambiguous() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    for code in [-32000, -32603, 1] {
        server.respond("amo", McpBehaviour::RpcError(code));
        let result = tool.call(&call("c-1", json!({"n": 1}))).await;
        let Err(ToolError::Ambiguous(reason)) = result else {
            panic!("{code}: not Ambiguous: {result:?}");
        };
        assert_eq!(
            reason,
            format!("json-rpc error {code}: tool server refused")
        );
    }
}

#[tokio::test]
async fn arguments_that_are_not_an_object_fail_without_a_request() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    for args in [json!([1]), json!(1), json!(null), json!("n")] {
        let result = tool.call(&call("c-1", args.clone())).await;
        assert_eq!(
            result,
            Err(ToolError::Failed("mcp arguments must be an object".into())),
            "{args}"
        );
    }
    assert_eq!(server.requests(), []);
}

#[tokio::test]
async fn hanging_tool_is_ambiguous_after_the_timeout() {
    let server = McpTestServer::start().await;
    server.respond("amo", McpBehaviour::Hang);
    let opts = McpOptions {
        call_timeout: Duration::from_millis(500),
        ..McpOptions::default()
    };
    let mcp = McpServer::connect(server.url(), opts).await.unwrap();
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    assert_eq!(tool.timeout(), Duration::from_millis(500));
    let started = Instant::now();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await;
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(500) && elapsed < Duration::from_secs(3),
        "{elapsed:?}"
    );
    assert_eq!(server.invocations().len(), 1);
}

/// Review Focus 5: a session lost to a server restart. The call after the
/// restart must reach the server at most once, whatever the client does to
/// recover the session.
#[tokio::test]
async fn server_restart_then_call_succeeds_or_is_ambiguous_and_is_invoked_at_most_once() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    tool.call(&call("before", json!({"n": 0}))).await.unwrap();

    server.restart().await;
    let after = tool.call(&call("after", json!({"n": 1}))).await;
    println!("outcome of the call after the restart: {after:?}");
    assert!(
        matches!(after, Ok(_) | Err(ToolError::Ambiguous(_))),
        "{after:?}"
    );
    if let Ok(value) = &after {
        assert_eq!(value, &echo("after", json!({"n": 1})));
    }
    // Give a resend, if the client made one, time to arrive.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let runs = |id: &str| {
        server
            .invocations()
            .iter()
            .filter(|i| i.call_id == id)
            .count()
    };
    assert!(runs("after") <= 1, "{:?}", server.invocations());
    if after.is_ok() {
        assert_eq!(runs("after"), 1);
    }

    let second = tool.call(&call("second", json!({"n": 2}))).await;
    assert_eq!(second, Ok(echo("second", json!({"n": 2}))));
    assert_eq!(runs("second"), 1);
}

/// A call in progress when the server restarts: the server ran it, the
/// answer is lost with the connection. It must be ambiguous and never sent
/// again (the server would run it twice).
#[tokio::test]
async fn restart_during_a_call_is_ambiguous_and_the_call_is_not_resent() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    tool.call(&call("before", json!({"n": 0}))).await.unwrap();

    server.respond("amo", McpBehaviour::DelayMs(2_000));
    let in_flight = tokio::spawn(async move { tool.call(&call("lost", json!({"n": 1}))).await });
    let deadline = Instant::now() + Duration::from_secs(5);
    while !server.invocations().iter().any(|i| i.call_id == "lost") {
        assert!(
            Instant::now() < deadline,
            "the call never reached the server"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    server.restart().await;
    server.respond("amo", McpBehaviour::Ok);
    let result = in_flight.await.unwrap();
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    // Give a resend, if the client made one, time to arrive.
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    let runs = server
        .invocations()
        .iter()
        .filter(|i| i.call_id == "lost")
        .count();
    assert_eq!(runs, 1, "{:?}", server.invocations());

    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    let next = tool.call(&call("next", json!({"n": 2}))).await;
    assert_eq!(next, Ok(echo("next", json!({"n": 2}))));
}

#[tokio::test]
async fn bearer_token_is_sent_and_not_in_debug() {
    let token = "s3cret-token-value";
    let server = McpTestServer::start().await;
    let opts = McpOptions {
        bearer_token: Some(token.into()),
        ..McpOptions::default()
    };
    assert!(!format!("{opts:?}").contains(token), "{opts:?}");
    let mcp = McpServer::connect(server.url(), opts.clone())
        .await
        .unwrap();
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    assert!(!format!("{mcp:?} {tool:?}").contains(token));
    tool.call(&call("c-1", json!({"n": 1}))).await.unwrap();
    assert_eq!(
        server.requests()[0].authorization.as_deref(),
        Some(format!("Bearer {token}").as_str())
    );

    // Nor in a connection error.
    let err = McpServer::connect("http://127.0.0.1:1/mcp", opts)
        .await
        .unwrap_err();
    assert!(!format!("{err} {err:?}").contains(token), "{err:?}");
}

/// A server that echoes the `Authorization` header in an error: no
/// `ToolError` the call returns holds the token, whether the echo comes in
/// an `isError` result, a pre-execution JSON-RPC error or another one.
#[tokio::test]
async fn bearer_token_echoed_by_the_server_is_not_in_any_tool_error() {
    let token = "fake-mcp-token-9f3e";
    let server = McpTestServer::start().await;
    let opts = McpOptions {
        bearer_token: Some(token.into()),
        ..McpOptions::default()
    };
    let mcp = McpServer::connect(server.url(), opts).await.unwrap();
    let tool = mcp.tool("amo", Semantics::AtMostOnce).unwrap();
    for behaviour in [
        McpBehaviour::EchoAuthToolError,
        McpBehaviour::EchoAuthRpcError(-32602),
        McpBehaviour::EchoAuthRpcError(-32000),
    ] {
        server.respond("amo", behaviour);
        let error = tool.call(&call("c-1", json!({"n": 1}))).await.unwrap_err();
        // The server did echo it: the test would prove nothing otherwise.
        let last = server.requests().last().cloned().unwrap();
        assert_eq!(
            last.authorization.as_deref(),
            Some(format!("Bearer {token}").as_str())
        );
        let shown = format!("{error} {error:?}");
        assert!(!shown.contains(token), "{behaviour:?}: {shown}");
        assert!(shown.contains("[redacted]"), "{behaviour:?}: {shown}");
        match (behaviour, &error) {
            (McpBehaviour::EchoAuthToolError, ToolError::Failed(_))
            | (McpBehaviour::EchoAuthRpcError(-32602), ToolError::Failed(_))
            | (McpBehaviour::EchoAuthRpcError(-32000), ToolError::Ambiguous(_)) => {}
            _ => panic!("{behaviour:?}: unexpected {error:?}"),
        }
    }
}

#[tokio::test]
async fn tool_as_registers_under_another_name() {
    let server = McpTestServer::start().await;
    let mcp = connect(&server).await;
    let tool = mcp
        .tool_as("amo", "billing.charge", Semantics::AtMostOnce)
        .unwrap();
    assert_eq!(tool.name(), "billing.charge");
    assert_eq!(tool.schema(), n_schema());
    tool.call(&call("c-1", json!({"n": 1}))).await.unwrap();
    assert_eq!(server.invocations()[0].tool, "amo");
    assert_eq!(
        mcp.tool_as("nope", "x", Semantics::AtMostOnce).unwrap_err(),
        McpError::UnknownTool("nope".into())
    );
}

#[tokio::test]
#[ignore = "peaks near 965 MB RSS (debug build); runs nightly with --ignored"]
async fn result_over_the_blob_limit_is_failed_and_says_the_tool_ran() {
    let server = McpTestServer::start().await;
    // `{"data":"<n bytes>"}` is n + 11 bytes.
    server.respond("big", McpBehaviour::Big(MAX_BLOB_BYTES - 10));
    let mcp = connect(&server).await;
    let tool = mcp.tool("big", Semantics::AtMostOnce).unwrap();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await;
    let Err(ToolError::Failed(reason)) = result else {
        panic!("not Failed: {:?}", result.map(|_| "a value"));
    };
    assert!(reason.starts_with("response_too_large"), "{reason}");
    assert!(reason.ends_with("the tool ran"), "{reason}");
}

#[tokio::test]
async fn result_under_the_blob_limit_is_returned() {
    let server = McpTestServer::start().await;
    server.respond("big", McpBehaviour::Big(5 * 1024 * 1024));
    let mcp = connect(&server).await;
    let tool = mcp.tool("big", Semantics::AtMostOnce).unwrap();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await.unwrap();
    assert_eq!(result["data"].as_str().map(str::len), Some(5 * 1024 * 1024));
}

/// A message the SDK refuses to read (over twice `MAX_BLOB_BYTES`: here the
/// result and its text copy are each over 64 MiB) ends the response stream;
/// the SDK reports it as a closed transport, which cannot be told from a
/// dropped connection, so the call is ambiguous (it ran once).
#[tokio::test]
#[ignore = "peaks near 630 MB RSS (debug build); runs nightly with --ignored"]
async fn message_over_the_transport_limit_is_ambiguous() {
    let server = McpTestServer::start().await;
    server.respond("big", McpBehaviour::Big(MAX_BLOB_BYTES + 64 * 1024));
    let mcp = connect(&server).await;
    let tool = mcp.tool("big", Semantics::AtMostOnce).unwrap();
    let result = tool.call(&call("c-1", json!({"n": 1}))).await;
    assert!(
        matches!(result, Err(ToolError::Ambiguous(_))),
        "{:?}",
        result.map(|_| "a value")
    );
    assert_eq!(server.invocations().len(), 1);
}
