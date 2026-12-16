//! `HttpTool` against real sockets: the test tool server, and raw TCP
//! servers for answers the tool server does not give.
//!
//! These tests live here, not in `truso-effects`, because `truso-effects`
//! depending on `truso-testkit` (which depends on `truso-runtime`, which
//! depends on `truso-effects`) would make a dependency cycle.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, these tests go
//! through the proxy and fail.

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use truso_core::{AgentId, CallId};
use truso_effects::{
    HttpTool, MAX_RESPONSE_BYTES, RegistryError, Semantics, Tool, ToolCall, ToolError,
    ToolRegistry, ToolStatus,
};
use truso_testkit::{Behaviour, Invocation, ToolServer};

fn call(call_id: &str, args: Value) -> ToolCall {
    ToolCall {
        call_id: CallId::from(call_id),
        agent_id: AgentId::from("agent-7"),
        args,
    }
}

fn tool(url: impl Into<String>, semantics: Semantics) -> HttpTool {
    HttpTool::new("lookup", url, semantics, json!({})).unwrap()
}

/// A `lookup` tool on `server`, with the server's status URL.
fn served(server: &ToolServer) -> HttpTool {
    tool(server.url("lookup"), Semantics::Queryable).status_url(server.status_url("lookup"))
}

/// What the tool server remembers as the result of a call.
fn echo(call_id: &str, args: Value) -> Value {
    json!({"echo": args, "call_id": call_id})
}

/// Calls `tool` the way the executor does: under `tokio::time::timeout` of
/// the tool's own timeout, a timeout counting as ambiguous.
async fn run(tool: &HttpTool, call: &ToolCall) -> Result<Value, ToolError> {
    tokio::time::timeout(tool.timeout(), tool.call(call))
        .await
        .unwrap_or_else(|_| Err(ToolError::Ambiguous("executor timeout".into())))
}

/// Reads one request from `socket`: its head and the body its
/// `Content-Length` announces.
async fn read_request(socket: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = socket.read(&mut chunk).await.unwrap();
        assert!(n > 0, "connection closed mid-request");
        request.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&request).into_owned();
        if let Some(end) = text.find("\r\n\r\n") {
            let length = text[..end]
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(|v| v.trim().parse::<usize>().unwrap())
                })
                .unwrap_or(0);
            if request.len() >= end + 4 + length {
                break;
            }
        }
    }
    String::from_utf8(request).unwrap()
}

/// Accepts one connection on 127.0.0.1, reads one request, then writes
/// `reply` or, if there is none, closes the connection without answering.
/// Returns the base URL and a task yielding the request as received.
async fn raw_server(reply: Option<String>) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let request = read_request(&mut socket).await;
        if let Some(reply) = reply {
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
        request
    });
    (url, task)
}

/// Bytes a [`streaming_server`] tries to send as the body: far more than
/// the client reads, and than the socket buffers of both ends hold.
const STREAMED: usize = 64 * 1024 * 1024;

/// Accepts one connection on 127.0.0.1, reads one request, then answers
/// `status` with a body of [`STREAMED`] bytes of `a`, announced by
/// `Content-Length` if `with_length`, else delimited by closing the
/// connection. Returns the base URL and a task yielding how many body bytes
/// it wrote before the client stopped reading (an error from the socket) or
/// `None` if it wrote them all.
async fn streaming_server(status: &str, with_length: bool) -> (String, JoinHandle<Option<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let head = if with_length {
        format!("HTTP/1.1 {status}\r\nContent-Length: {STREAMED}\r\nConnection: close\r\n\r\n")
    } else {
        format!("HTTP/1.1 {status}\r\nConnection: close\r\n\r\n")
    };
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        read_request(&mut socket).await;
        socket.write_all(head.as_bytes()).await.unwrap();
        let chunk = vec![b'a'; 64 * 1024];
        let mut written = 0;
        let send = async {
            while written < STREAMED {
                if socket.write_all(&chunk).await.is_err() {
                    return Some(written);
                }
                written += chunk.len();
            }
            None
        };
        tokio::time::timeout(Duration::from_secs(30), send)
            .await
            .expect("the client neither read the body nor closed the connection")
    });
    (url, task)
}

/// A complete HTTP/1.1 response with `status` (code and reason) and `body`.
fn response(status: &str, body: &str) -> Option<String> {
    Some(format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ))
}

/// An address nothing listens on. Port 1 is below the range the OS hands
/// out, so no other test's server can take it; a port bound and released
/// here could be given to one.
fn refused_url() -> String {
    "http://127.0.0.1:1/tools/lookup".to_owned()
}

#[tokio::test]
async fn json_2xx_body_is_the_result() {
    let server = ToolServer::start().await;
    let args = json!({"q": "bob", "n": [1, 2]});
    let result = run(&served(&server), &call("c-1", args.clone())).await;
    assert_eq!(result, Ok(echo("c-1", args)));
    assert_eq!(server.invocations().len(), 1);
}

#[tokio::test]
async fn arguments_need_not_be_an_object() {
    let server = ToolServer::start().await;
    let result = run(&served(&server), &call("c-1", json!("bob"))).await;
    assert_eq!(result, Ok(echo("c-1", json!("bob"))));
}

#[tokio::test]
async fn empty_2xx_body_is_null() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::Status(204));
    let result = run(&served(&server), &call("c-1", json!({}))).await;
    assert_eq!(result, Ok(Value::Null));
    assert_eq!(server.invocations().len(), 1);
}

#[tokio::test]
async fn non_json_2xx_body_is_ambiguous() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::Status(200));
    let result = run(&served(&server), &call("c-1", json!({}))).await;
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    assert_eq!(server.invocations().len(), 1);
}

#[tokio::test]
async fn too_many_requests_is_not_executed() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::Status(429));
    let result = run(&served(&server), &call("c-1", json!({}))).await;
    assert!(
        matches!(result, Err(ToolError::NotExecuted(_))),
        "{result:?}"
    );
    assert_eq!(server.invocations(), Vec::new());
}

#[tokio::test]
async fn other_4xx_is_failed_with_the_status_and_body() {
    let server = ToolServer::start().await;
    let tool = served(&server);
    for code in [400, 404, 408, 425] {
        server.respond("lookup", Behaviour::Status(code));
        let result = run(&tool, &call(&format!("c-{code}"), json!({}))).await;
        assert_eq!(
            result,
            Err(ToolError::Failed(format!(
                "{code} tool server answered {code}"
            )))
        );
    }
    assert_eq!(server.invocations().len(), 4);
}

#[tokio::test]
async fn failed_text_is_the_first_kib_of_the_body() {
    let body = "é".repeat(1500);
    let (url, request) = raw_server(response("400 Bad Request", &body)).await;
    let result = run(&tool(url, Semantics::Idempotent), &call("c-1", json!({}))).await;
    request.await.unwrap();
    let Err(ToolError::Failed(reason)) = result else {
        panic!("{result:?}");
    };
    let text = reason.strip_prefix("400 ").unwrap();
    assert!(text.len() <= 1024, "{}", text.len());
    assert!(text.len() > 1020, "{}", text.len());
    assert!(text.ends_with('…'), "{text}");
    assert!(body.starts_with(text.trim_end_matches('…')));
}

#[tokio::test]
async fn redirect_is_not_followed() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::Status(307));
    let result = run(&served(&server), &call("c-1", json!({}))).await;
    assert_eq!(
        result,
        Err(ToolError::Failed("307 tool server answered 307".into()))
    );
    // A followed 307 would have posted the call again to its `Location`,
    // the same tool.
    assert_eq!(server.invocations().len(), 1);
}

#[tokio::test]
async fn server_error_is_ambiguous() {
    let server = ToolServer::start().await;
    let tool = served(&server);
    for code in [500, 503] {
        server.respond("lookup", Behaviour::Status(code));
        let result = run(&tool, &call(&format!("c-{code}"), json!({}))).await;
        assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    }
    assert_eq!(server.invocations().len(), 2);
}

#[tokio::test]
async fn headers_carry_the_call_id_as_idempotency_key() {
    let server = ToolServer::start().await;
    run(&served(&server), &call("agent-7:3", json!({})))
        .await
        .unwrap();
    assert_eq!(
        server.invocations(),
        vec![Invocation {
            tool: "lookup".into(),
            call_id: "agent-7:3".into(),
            idempotency_key: "agent-7:3".into(),
        }]
    );

    // The whole request, as it reaches the wire.
    let (url, request) = raw_server(response("200 OK", "")).await;
    let args = json!({"q": "bob"});
    let result = run(
        &tool(format!("{url}/tools/lookup"), Semantics::Idempotent),
        &call("agent-7:3", args.clone()),
    )
    .await;
    assert_eq!(result, Ok(Value::Null));
    let request = request.await.unwrap();
    let (head, body) = request.split_once("\r\n\r\n").unwrap();
    let mut lines = head.lines();
    assert_eq!(lines.next(), Some("POST /tools/lookup HTTP/1.1"));
    let headers: Vec<String> = lines.map(str::to_ascii_lowercase).collect();
    for expected in [
        "idempotency-key: agent-7:3",
        "truso-call-id: agent-7:3",
        "truso-agent-id: agent-7",
        "content-type: application/json",
    ] {
        assert!(headers.iter().any(|h| h == expected), "{expected}: {head}");
    }
    assert_eq!(serde_json::from_str::<Value>(body).unwrap(), args);
}

/// The three id headers of `call` as they reach the wire, and the call's
/// outcome, with a raw server answering `200` and an empty body.
async fn id_headers_on_the_wire(call: &ToolCall) -> (Vec<String>, Result<Value, ToolError>) {
    let (url, request) = raw_server(response("200 OK", "")).await;
    let result = run(&tool(url, Semantics::Idempotent), call).await;
    if result.is_err() {
        // Nothing may have reached the server, which would wait forever.
        request.abort();
        panic!("{result:?}");
    }
    let request = request.await.unwrap();
    let wanted = ["idempotency-key:", "truso-call-id:", "truso-agent-id:"];
    let headers = wanted
        .iter()
        .map(|name| {
            request
                .lines()
                .find_map(|l| {
                    l.to_ascii_lowercase()
                        .starts_with(name)
                        .then(|| l[name.len()..].trim().to_owned())
                })
                .unwrap_or_else(|| panic!("no {name} in {request}"))
        })
        .collect();
    (headers, result)
}

fn call_of(agent: &str, call_id: &str) -> ToolCall {
    ToolCall {
        call_id: CallId::from(call_id),
        agent_id: AgentId::from(agent),
        args: json!({}),
    }
}

#[tokio::test]
async fn ascii_ids_travel_unchanged() {
    let (headers, result) = id_headers_on_the_wire(&call_of("agent-1", "agent-1:44")).await;
    assert_eq!(result, Ok(Value::Null));
    assert_eq!(headers, ["agent-1:44", "agent-1:44", "agent-1"]);
    let (headers, _) = id_headers_on_the_wire(&call_of("A.b_c~9", "A.b_c~9:0")).await;
    assert_eq!(headers, ["A.b_c~9:0", "A.b_c~9:0", "A.b_c~9"]);
}

#[tokio::test]
async fn non_ascii_ids_travel_percent_encoded() {
    let call = call_of("zamówienie-7", "zamówienie-7:1");
    let (headers, result) = id_headers_on_the_wire(&call).await;
    assert_eq!(result, Ok(Value::Null));
    assert_eq!(
        headers,
        [
            "zam%C3%B3wienie-7:1",
            "zam%C3%B3wienie-7:1",
            "zam%C3%B3wienie-7"
        ]
    );

    let server = ToolServer::start().await;
    let result = run(&served(&server), &call).await;
    assert_eq!(result, Ok(echo("zamówienie-7:1", json!({}))));
    assert_eq!(
        server.invocations(),
        vec![Invocation {
            tool: "lookup".into(),
            call_id: "zamówienie-7:1".into(),
            idempotency_key: "zamówienie-7:1".into(),
        }]
    );
}

#[tokio::test]
async fn ids_with_percent_newline_and_space_round_trip() {
    let agent = "50% off\nnow";
    let id = "50% off\nnow:3";
    let call = call_of(agent, id);
    let (headers, result) = id_headers_on_the_wire(&call).await;
    assert_eq!(result, Ok(Value::Null));
    assert_eq!(
        headers,
        [
            "50%25%20off%0Anow:3",
            "50%25%20off%0Anow:3",
            "50%25%20off%0Anow"
        ]
    );

    let server = ToolServer::start().await;
    let result = run(&served(&server), &call).await;
    assert_eq!(result, Ok(echo(id, json!({}))));
    assert_eq!(server.invocations()[0].call_id, id);
    assert_eq!(server.invocations()[0].idempotency_key, id);
}

#[tokio::test]
async fn oversized_2xx_body_is_failed_and_not_read_whole() {
    for with_length in [true, false] {
        let (url, written) = streaming_server("200 OK", with_length).await;
        let result = run(&tool(url, Semantics::Idempotent), &call("c-1", json!({}))).await;
        assert_eq!(
            result,
            Err(ToolError::Failed(format!(
                "response_too_large: over {MAX_RESPONSE_BYTES} bytes; the tool ran"
            ))),
            "with_length {with_length}"
        );
        // The client stopped reading and closed the connection: the server
        // could not write the whole body.
        let written = written.await.unwrap();
        assert!(written.is_some_and(|w| w < STREAMED), "{written:?}");
    }
}

#[tokio::test]
async fn max_response_bytes_raises_the_cap() {
    let server = ToolServer::start().await;
    let big = 2 * MAX_RESPONSE_BYTES;
    server.respond("lookup", Behaviour::Big(big));
    // The default cap refuses the body (the string and its two quotes).
    let result = run(&served(&server), &call("c-1", json!({}))).await;
    assert_eq!(
        result,
        Err(ToolError::Failed(format!(
            "response_too_large: over {MAX_RESPONSE_BYTES} bytes; the tool ran"
        )))
    );
    // A cap of exactly the body's length reads it whole.
    let tool = served(&server).max_response_bytes(big + 2);
    let result = run(&tool, &call("c-2", json!({}))).await;
    let is_big = |v: &Value| {
        v.as_str()
            .is_some_and(|s| s.len() == big && s.bytes().all(|b| b == b'x'))
    };
    assert!(
        result.as_ref().is_ok_and(is_big),
        "{:?}",
        result.map(|v| v.as_str().map(str::len))
    );
    // One byte less is too little, and the message names the cap.
    let tool = served(&server).max_response_bytes(big + 1);
    let result = run(&tool, &call("c-3", json!({}))).await;
    assert_eq!(
        result,
        Err(ToolError::Failed(format!(
            "response_too_large: over {} bytes; the tool ran",
            big + 1
        )))
    );
    // The status answer of a call reads under the same cap.
    let status = tool.status(&call("c-2", json!({}))).await;
    assert!(matches!(status, ToolStatus::Unknown(_)), "{status:?}");
    let tool = served(&server).max_response_bytes(big + 64);
    let status = tool.status(&call("c-2", json!({}))).await;
    assert!(
        matches!(&status, ToolStatus::Done(Ok(v)) if is_big(v)),
        "status of c-2 is not done with the big result"
    );
}

#[tokio::test]
async fn oversized_error_body_keeps_the_first_kib() {
    for with_length in [true, false] {
        let (url, written) = streaming_server("400 Bad Request", with_length).await;
        let result = run(&tool(url, Semantics::Idempotent), &call("c-1", json!({}))).await;
        let Err(ToolError::Failed(reason)) = result else {
            panic!("{result:?}");
        };
        let text = reason.strip_prefix("400 ").unwrap();
        assert!(text.len() <= 1024, "{}", text.len());
        assert_eq!(text, format!("{}…", "a".repeat(1021)));
        let written = written.await.unwrap();
        assert!(written.is_some_and(|w| w < STREAMED), "{written:?}");
    }
}

#[tokio::test]
async fn oversized_status_body_is_unknown() {
    for with_length in [true, false] {
        let (url, written) = streaming_server("200 OK", with_length).await;
        let status = status_at(format!("{url}/status")).await;
        assert_eq!(
            status,
            ToolStatus::Unknown("status response too large".into()),
            "with_length {with_length}"
        );
        let written = written.await.unwrap();
        assert!(written.is_some_and(|w| w < STREAMED), "{written:?}");
    }
}

#[tokio::test]
async fn status_query_carries_the_call_id_exactly() {
    let server = ToolServer::start().await;
    let tool = served(&server);
    let id = "a&b c+d:é=1";
    let call = call_of("agent-7", id);
    assert_eq!(tool.status(&call).await, ToolStatus::NotDone);
    run(&tool, &call).await.unwrap();
    assert_eq!(server.invocations()[0].call_id, id);
    // The server finds the result under exactly the id it was called with.
    assert_eq!(
        tool.status(&call).await,
        ToolStatus::Done(Ok(echo(id, json!({}))))
    );
    let near = call_of("agent-7", "a&b c d:é=1");
    assert_eq!(tool.status(&near).await, ToolStatus::NotDone);
}

#[tokio::test]
async fn repeated_idempotency_key_returns_the_remembered_result() {
    let server = ToolServer::start().await;
    let tool = served(&server);
    let first = run(&tool, &call("c-1", json!({"n": 1}))).await;
    let again = run(&tool, &call("c-1", json!({"n": 2}))).await;
    assert_eq!(first, Ok(echo("c-1", json!({"n": 1}))));
    assert_eq!(again, first);
    let other = run(&tool, &call("c-2", json!({"n": 2}))).await;
    assert_eq!(other, Ok(echo("c-2", json!({"n": 2}))));
    let keys: Vec<String> = server
        .invocations()
        .into_iter()
        .map(|i| i.idempotency_key)
        .collect();
    assert_eq!(keys, ["c-1", "c-1", "c-2"]);
}

#[tokio::test]
async fn hanging_server_is_ambiguous_after_the_timeout() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::Hang);
    let tool = served(&server).timeout(Duration::from_millis(300));
    assert_eq!(Tool::timeout(&tool), Duration::from_millis(300));
    let started = Instant::now();
    // Called directly, the tool's own request timeout ends the call; under
    // the executor's timeout of the same length, either one does.
    let result = tool.call(&call("c-1", json!({}))).await;
    let elapsed = started.elapsed();
    assert_eq!(
        result,
        Err(ToolError::Ambiguous("timed out after 300ms".into()))
    );
    assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    let result = run(&tool, &call("c-2", json!({}))).await;
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    // A hanging tool executed the calls.
    assert_eq!(server.invocations().len(), 2);
}

#[tokio::test]
async fn delayed_answer_counts_only_within_the_timeout() {
    let server = ToolServer::start().await;
    server.respond("lookup", Behaviour::DelayMs(100));
    let tool = served(&server).timeout(Duration::from_secs(5));
    let result = run(&tool, &call("c-1", json!({}))).await;
    assert_eq!(result, Ok(echo("c-1", json!({}))));

    server.respond("lookup", Behaviour::DelayMs(2_000));
    let tool = tool.timeout(Duration::from_millis(200));
    let result = tool.call(&call("c-2", json!({}))).await;
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
    assert_eq!(server.invocations().len(), 2);
}

#[tokio::test]
async fn connection_closed_after_the_request_is_ambiguous() {
    let (url, request) = raw_server(None).await;
    let result = run(&tool(url, Semantics::Idempotent), &call("c-1", json!({}))).await;
    assert!(request.await.unwrap().starts_with("POST "));
    assert!(matches!(result, Err(ToolError::Ambiguous(_))), "{result:?}");
}

#[tokio::test]
async fn connection_refused_is_not_executed() {
    let url = refused_url();
    let result = run(&tool(url, Semantics::Idempotent), &call("c-1", json!({}))).await;
    assert!(
        matches!(result, Err(ToolError::NotExecuted(_))),
        "{result:?}"
    );
}

#[tokio::test]
async fn dns_failure_is_not_executed() {
    // `.invalid` never resolves (RFC 6761).
    let tool = tool("http://truso-tool.invalid/lookup", Semantics::Idempotent)
        .timeout(Duration::from_secs(20));
    let result = run(&tool, &call("c-1", json!({}))).await;
    assert!(
        matches!(result, Err(ToolError::NotExecuted(_))),
        "{result:?}"
    );
}

/// The status a `lookup` tool with status URL `url` reports for call `c-1`.
async fn status_at(url: String) -> ToolStatus {
    tool("http://127.0.0.1:9/unused", Semantics::Queryable)
        .status_url(url)
        .status(&call("c-1", json!({})))
        .await
}

/// The status reported for call `c-1` when the status endpoint answers
/// `reply`; also checks the request was `GET <path>?call_id=c-1`.
async fn status_answered(reply: Option<String>) -> ToolStatus {
    let (url, request) = raw_server(reply).await;
    let status = status_at(format!("{url}/status")).await;
    let request = request.await.unwrap();
    assert!(
        request.starts_with("GET /status?call_id=c-1 HTTP/1.1\r\n"),
        "{request}"
    );
    status
}

#[tokio::test]
async fn status_maps_done_failed_and_not_done() {
    let server = ToolServer::start().await;
    let tool = served(&server);
    assert_eq!(
        tool.status(&call("c-1", json!({}))).await,
        ToolStatus::NotDone
    );
    run(&tool, &call("c-1", json!({"n": 1}))).await.unwrap();
    assert_eq!(
        tool.status(&call("c-1", json!({}))).await,
        ToolStatus::Done(Ok(echo("c-1", json!({"n": 1}))))
    );

    let ok = |body: &str| response("200 OK", body);
    assert_eq!(
        status_answered(ok(r#"{"status":"done","result":[1]}"#)).await,
        ToolStatus::Done(Ok(json!([1])))
    );
    assert_eq!(
        status_answered(ok(r#"{"status":"done","result":null}"#)).await,
        ToolStatus::Done(Ok(Value::Null))
    );
    assert_eq!(
        status_answered(ok(r#"{"status":"failed","error":"card declined"}"#)).await,
        ToolStatus::Done(Err("card declined".into()))
    );
    assert_eq!(
        status_answered(ok(r#"{"status":"not_done"}"#)).await,
        ToolStatus::NotDone
    );

    // Anything else is unknown.
    for reply in [
        ok(r#"{"status":"done"}"#),
        ok(r#"{"status":"failed","error":7}"#),
        ok(r#"{"status":"pending"}"#),
        ok(r#"["done"]"#),
        ok("done"),
        ok(""),
        response("201 Created", r#"{"status":"not_done"}"#),
        response("404 Not Found", r#"{"status":"not_done"}"#),
        response("500 Internal Server Error", ""),
        None,
    ] {
        let status = status_answered(reply.clone()).await;
        assert!(
            matches!(status, ToolStatus::Unknown(_)),
            "{reply:?}: {status:?}"
        );
    }
    let status = status_at(refused_url()).await;
    assert!(matches!(status, ToolStatus::Unknown(_)), "{status:?}");
}

#[tokio::test]
async fn queryable_without_status_url_fails_validation() {
    let server = ToolServer::start().await;
    let bare = tool(server.url("lookup"), Semantics::Queryable);
    assert!(bare.validate().is_err());
    let mut registry = ToolRegistry::default();
    let err = registry.register(Arc::new(bare)).unwrap_err();
    assert!(
        matches!(&err, RegistryError::Invalid { tool, .. } if tool == "lookup"),
        "{err:?}"
    );
    assert!(!registry.contains("lookup"));

    // A status URL that is not an HTTP URL is refused too.
    let bad = tool(server.url("lookup"), Semantics::Queryable).status_url("not a url");
    assert!(bad.validate().is_err());

    // The other semantics need no status URL.
    for semantics in [Semantics::Idempotent, Semantics::AtMostOnce] {
        assert_eq!(tool(server.url("lookup"), semantics).validate(), Ok(()));
    }
    registry.register(Arc::new(served(&server))).unwrap();
    assert!(registry.contains("lookup"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invocations_are_exact_under_concurrent_calls() {
    let server = ToolServer::start().await;
    let tool = Arc::new(served(&server));
    let mut calls = tokio::task::JoinSet::new();
    for i in 0..64 {
        let tool = Arc::clone(&tool);
        calls.spawn(async move { run(&tool, &call(&format!("c-{i}"), json!(i))).await });
    }
    while let Some(result) = calls.join_next().await {
        result.unwrap().unwrap();
    }
    let mut ids: Vec<String> = server
        .invocations()
        .into_iter()
        .map(|i| i.call_id)
        .collect();
    ids.sort();
    let mut expected: Vec<String> = (0..64).map(|i| format!("c-{i}")).collect();
    expected.sort();
    assert_eq!(ids, expected);
}
