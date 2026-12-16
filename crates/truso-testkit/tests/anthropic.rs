//! `AnthropicProvider` against the scripted HTTP server: the request it
//! sends, how answers map to `LlmOutput` and `LlmError`, and that its API
//! key never shows in an error or a `Debug` output. No test calls the real
//! API.
//!
//! These tests live here, not in `truso-effects`, because `truso-effects`
//! depending on `truso-testkit` would make a dependency cycle.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, these tests go
//! through the proxy and fail.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use truso_blob::MAX_BLOB_BYTES;
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, ToolSpec, Usage};
use truso_effects::{AnthropicProvider, LlmError, LlmProvider, ProviderError};
use truso_testkit::{Reply, ScriptedServer};

/// A dummy key: no test reaches the real API.
const KEY: &str = "sk-ant-test-key-0123456789abcdef";

const MODEL: &str = "claude-opus-5-5";

fn provider(server: &ScriptedServer) -> AnthropicProvider {
    AnthropicProvider::new(KEY)
        .unwrap()
        .base_url(server.url())
        .unwrap()
}

/// A Messages API response holding `content` and `stop_reason`, answered by
/// `model`.
fn message(content: Value, stop_reason: &str, model: &str) -> Value {
    json!({
        "id": "msg_01",
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": null,
        "usage": {"input_tokens": 12, "output_tokens": 34}
    })
}

fn error_body(kind: &str, text: &str) -> Value {
    json!({
        "type": "error",
        "error": {"type": kind, "message": text},
        "request_id": "req_01"
    })
}

fn with_header(mut reply: Reply, name: &str, value: &str) -> Reply {
    reply.headers.push((name.to_owned(), value.to_owned()));
    reply
}

fn lookup_tool() -> ToolSpec {
    ToolSpec {
        name: "lookup".to_owned(),
        description: "Looks up an order.".to_owned(),
        input_schema: json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}},
            "required": ["id"]
        }),
    }
}

/// Answers one request with `reply` and returns the provider's result.
async fn answered(reply: Reply) -> Result<LlmOutput, LlmError> {
    let server = ScriptedServer::start().await;
    server.push(reply);
    provider(&server)
        .complete(&LlmRequest::prompt(MODEL, "Hi", 1024))
        .await
}

fn transient(result: Result<LlmOutput, LlmError>) -> (String, Option<Duration>) {
    match result {
        Err(LlmError::Transient {
            reason,
            retry_after,
        }) => (reason, retry_after),
        other => panic!("expected a transient error, got {other:?}"),
    }
}

fn permanent(result: Result<LlmOutput, LlmError>) -> String {
    match result {
        Err(LlmError::Permanent(reason)) => reason,
        other => panic!("expected a permanent error, got {other:?}"),
    }
}

#[tokio::test]
async fn request_carries_key_version_and_body() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        200,
        &message(json!([{"type": "text", "text": "ok"}]), "end_turn", MODEL),
    ));
    let mut params = serde_json::Map::new();
    params.insert("output_config".to_owned(), json!({"effort": "low"}));
    let req = LlmRequest {
        model: MODEL.to_owned(),
        system: Some("Be brief.".to_owned()),
        messages: vec![
            Message::user("Look up order 7."),
            Message {
                role: Role::Assistant,
                content: vec![
                    Block::Text {
                        text: "Looking.".to_owned(),
                    },
                    Block::ToolUse {
                        id: "toolu_01".to_owned(),
                        name: "lookup".to_owned(),
                        input: json!({"id": 7}),
                    },
                ],
            },
        ],
        tools: vec![lookup_tool()],
        max_tokens: 1024,
        params,
    };
    provider(&server).complete(&req).await.unwrap();

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let sent = &requests[0];
    assert_eq!(sent.method, "POST");
    assert_eq!(sent.path, "/v1/messages");
    assert_eq!(
        sent.header("authorization"),
        Some(&*format!("Bearer {KEY}"))
    );
    assert_eq!(sent.header("anthropic-version"), Some("2026-10-21"));
    assert_eq!(sent.header("content-type"), Some("application/json"));
    assert_eq!(sent.header("x-api-key"), None);
    assert_eq!(sent.header("anthropic-beta"), None);
    assert_eq!(
        sent.body,
        json!({
            "model": MODEL,
            "max_tokens": 1024,
            "system": "Be brief.",
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": "Look up order 7."}]},
                {"role": "assistant", "content": [
                    {"type": "text", "text": "Looking."},
                    {"type": "tool_use", "id": "toolu_01", "name": "lookup", "input": {"id": 7}}
                ]}
            ],
            "tools": [{
                "name": "lookup",
                "description": "Looks up an order.",
                "input_schema": {
                    "type": "object",
                    "properties": {"id": {"type": "integer"}},
                    "required": ["id"]
                }
            }],
            "output_config": {"effort": "low"}
        })
    );
}

#[tokio::test]
async fn system_and_tools_are_omitted_when_absent() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        200,
        &message(json!([{"type": "text", "text": "ok"}]), "end_turn", MODEL),
    ));
    provider(&server)
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap();
    assert_eq!(
        server.requests()[0].body,
        json!({
            "model": MODEL,
            "max_tokens": 16,
            "messages": [{"role": "user", "content": [{"type": "text", "text": "Hi"}]}]
        })
    );
}

#[tokio::test]
async fn base_url_path_is_kept() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &message(json!([]), "end_turn", MODEL)));
    AnthropicProvider::new(KEY)
        .unwrap()
        .base_url(format!("{}/proxy/", server.url()))
        .unwrap()
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap();
    assert_eq!(server.requests()[0].path, "/proxy/v1/messages");
}

#[tokio::test]
async fn text_response_maps_to_end_turn() {
    // The answering model differs from the requested one, as after a
    // fallback: the output names the one that answered.
    let output = answered(Reply::json(
        200,
        &message(
            json!([{"type": "text", "text": "Hello.", "citations": null}]),
            "end_turn",
            "claude-sonnet-5-5",
        ),
    ))
    .await
    .unwrap();
    assert_eq!(
        output,
        LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text {
                    text: "Hello.".to_owned()
                }],
            },
            stop: StopReason::EndTurn,
            usage: Usage {
                input_tokens: 12,
                output_tokens: 34
            },
            model: "claude-sonnet-5-5".to_owned(),
            latency_ms: 0,
        }
    );
}

#[tokio::test]
async fn tool_use_response_maps_to_tool_use_blocks() {
    let output = answered(Reply::json(
        200,
        &message(
            json!([
                {"type": "text", "text": "Checking."},
                {"type": "tool_use", "id": "toolu_02", "name": "lookup",
                 "input": {"id": 7}, "caller": {"type": "direct"}}
            ]),
            "tool_use",
            MODEL,
        ),
    ))
    .await
    .unwrap();
    assert_eq!(output.stop, StopReason::ToolUse);
    assert_eq!(
        output.message.content,
        vec![
            Block::Text {
                text: "Checking.".to_owned()
            },
            Block::ToolUse {
                id: "toolu_02".to_owned(),
                name: "lookup".to_owned(),
                input: json!({"id": 7}),
            },
        ]
    );
}

#[tokio::test]
async fn other_stop_reasons_map() {
    for (wire, stop) in [
        ("max_tokens", StopReason::MaxTokens),
        (
            "stop_sequence",
            StopReason::Other("stop_sequence".to_owned()),
        ),
        ("pause_turn", StopReason::Other("pause_turn".to_owned())),
        (
            "model_context_window_exceeded",
            StopReason::Other("model_context_window_exceeded".to_owned()),
        ),
    ] {
        let output = answered(Reply::json(200, &message(json!([]), wire, MODEL)))
            .await
            .unwrap();
        assert_eq!(output.stop, stop, "{wire}");
    }
}

#[tokio::test]
async fn unknown_block_round_trips_as_opaque() {
    let thinking = json!({
        "type": "thinking",
        "thinking": "The user greets me.",
        "signature": "EqQBCkYIBxgCKkB0c2lnbmF0dXJl"
    });
    let received = json!([thinking, {"type": "text", "text": "Hello."}]);
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        200,
        &message(received.clone(), "end_turn", MODEL),
    ));
    server.push(Reply::json(
        200,
        &message(json!([{"type": "text", "text": "Bye."}]), "end_turn", MODEL),
    ));
    let provider = provider(&server);

    let first = LlmRequest::prompt(MODEL, "Hi", 1024);
    let output = provider.complete(&first).await.unwrap();
    assert_eq!(
        output.message.content[0],
        Block::Opaque {
            provider: "anthropic".to_owned(),
            data: thinking.clone(),
        }
    );

    let mut next = first.clone();
    next.messages.push(output.message);
    next.messages.push(Message {
        role: Role::User,
        content: vec![Block::ToolResult {
            tool_use_id: "toolu_03".to_owned(),
            content: "done".to_owned(),
            is_error: false,
        }],
    });
    provider.complete(&next).await.unwrap();

    let sent = &server.requests()[1].body["messages"];
    // Equal as parsed JSON: the block goes back as it was received.
    assert_eq!(sent[1], json!({"role": "assistant", "content": received}));
    assert_eq!(sent[1]["content"][0], thinking);
    assert_eq!(
        sent[2],
        json!({"role": "user", "content": [{
            "type": "tool_result", "tool_use_id": "toolu_03",
            "content": "done", "is_error": false
        }]})
    );
}

#[tokio::test]
async fn opaque_block_of_another_provider_is_not_sent() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &message(json!([]), "end_turn", MODEL)));
    let mut req = LlmRequest::prompt(MODEL, "Hi", 1024);
    req.messages.push(Message {
        role: Role::Assistant,
        content: vec![
            Block::Opaque {
                provider: "openai".to_owned(),
                data: json!({"type": "reasoning", "summary": []}),
            },
            Block::Text {
                text: "Hello.".to_owned(),
            },
        ],
    });
    req.messages.push(Message::user("Again."));
    provider(&server).complete(&req).await.unwrap();
    assert_eq!(
        server.requests()[0].body["messages"][1],
        json!({"role": "assistant", "content": [{"type": "text", "text": "Hello."}]})
    );
}

#[tokio::test]
async fn refusal_is_a_successful_output() {
    let mut body = message(json!([]), "refusal", MODEL);
    body["stop_details"] = json!({
        "type": "refusal",
        "category": "cyber",
        "explanation": "Declined."
    });
    let output = answered(Reply::json(200, &body)).await.unwrap();
    assert_eq!(output.stop, StopReason::Refusal);
    assert!(output.message.content.is_empty());
    assert_eq!(output.message.role, Role::Assistant);
}

#[tokio::test]
async fn status_429_with_retry_after_is_transient_with_the_delay() {
    let reply = with_header(
        Reply::json(429, &error_body("rate_limit_error", "Slow down.")),
        "retry-after",
        "7",
    );
    let (reason, retry_after) = transient(answered(reply).await);
    assert_eq!(retry_after, Some(Duration::from_secs(7)));
    assert_eq!(reason, "429 rate_limit_error: Slow down.");
}

#[tokio::test]
async fn retry_after_that_is_not_numeric_is_ignored() {
    let reply = with_header(
        Reply::json(429, &error_body("rate_limit_error", "Slow down.")),
        "retry-after",
        "Wed, 21 Oct 2026 07:28:00 GMT",
    );
    let (_, retry_after) = transient(answered(reply).await);
    assert_eq!(retry_after, None);
}

#[tokio::test]
async fn status_529_is_transient() {
    let (reason, retry_after) = transient(
        answered(Reply::json(
            529,
            &error_body("overloaded_error", "Overloaded."),
        ))
        .await,
    );
    assert_eq!(retry_after, None);
    assert_eq!(reason, "529 overloaded_error: Overloaded.");
}

#[tokio::test]
async fn retryable_statuses_are_transient() {
    // The reference's retry rule: 408, 409, 429 and every status from 500.
    for status in [408, 409, 500, 502, 503, 504, 599] {
        let (reason, _) =
            transient(answered(Reply::json(status, &error_body("api_error", "x"))).await);
        assert!(
            reason.starts_with(&status.to_string()),
            "{status}: {reason}"
        );
    }
}

#[tokio::test]
async fn x_should_retry_header_overrides_the_status() {
    let reply = with_header(
        Reply::json(500, &error_body("api_error", "Do not retry.")),
        "x-should-retry",
        "false",
    );
    assert_eq!(
        permanent(answered(reply).await),
        "500 api_error: Do not retry."
    );
    let reply = with_header(
        Reply::json(400, &error_body("invalid_request_error", "Retry.")),
        "x-should-retry",
        "true",
    );
    transient(answered(reply).await);
}

#[tokio::test]
async fn status_400_is_permanent_with_type_and_message() {
    let reason = permanent(
        answered(Reply::json(
            400,
            &error_body("invalid_request_error", "max_tokens: must be at least 1"),
        ))
        .await,
    );
    assert_eq!(
        reason,
        "400 invalid_request_error: max_tokens: must be at least 1"
    );
    for status in [401, 402, 403, 404, 413] {
        permanent(answered(Reply::json(status, &error_body("x_error", "x"))).await);
    }
}

#[tokio::test]
async fn error_body_that_is_not_json_is_quoted() {
    let reply = Reply {
        status: 400,
        headers: Vec::new(),
        body: "bad gateway text".to_owned(),
        delay: Duration::ZERO,
    };
    assert_eq!(permanent(answered(reply).await), "400 bad gateway text");
}

#[tokio::test]
async fn error_reason_is_bounded_to_2048_bytes() {
    let long = "é".repeat(5000);
    let reason = permanent(
        answered(Reply::json(
            400,
            &error_body("invalid_request_error", &long),
        ))
        .await,
    );
    assert!(reason.len() <= 2048, "{} bytes", reason.len());
    assert!(reason.starts_with("400 invalid_request_error: éé"));
    assert!(reason.ends_with('…'));
}

#[tokio::test]
async fn error_reason_never_contains_the_key() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        401,
        &error_body(
            "authentication_error",
            &format!("invalid x-api-key: {KEY} (Bearer {KEY})"),
        ),
    ));
    let provider = provider(&server);
    let err = provider
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap_err();
    for text in [
        format!("{err}"),
        format!("{err:?}"),
        format!("{provider:?}"),
    ] {
        assert!(!text.contains(KEY), "key in {text}");
    }
    assert!(format!("{err}").contains("authentication_error"), "{err}");
}

#[tokio::test]
async fn key_is_absent_from_provider_and_setup_errors() {
    let provider = AnthropicProvider::new(KEY).unwrap().refusal_fallback();
    assert!(!format!("{provider:?}").contains(KEY));
    let err = AnthropicProvider::new("").unwrap_err();
    assert_eq!(err, ProviderError::MissingKey("ANTHROPIC_API_KEY"));
}

#[tokio::test]
async fn base_url_with_credentials_is_refused_without_echoing_them() {
    for url in [
        "http://user:s3cret-pass@127.0.0.1:8080",
        "https://s3cret-pass@api.example",
        "http://user:s3cret-pass@[::1",
    ] {
        let err = AnthropicProvider::new(KEY)
            .unwrap()
            .base_url(url)
            .unwrap_err();
        assert!(
            matches!(err, ProviderError::InvalidUrl { .. }),
            "{url}: {err}"
        );
        for text in [format!("{err}"), format!("{err:?}")] {
            assert!(!text.contains("s3cret-pass"), "credentials in {text}");
        }
    }
    for url in ["", "not a url", "ftp://api.example", "http://h/?q=1"] {
        let err = AnthropicProvider::new(KEY)
            .unwrap()
            .base_url(url)
            .unwrap_err();
        assert!(
            matches!(err, ProviderError::InvalidUrl { .. }),
            "{url}: {err}"
        );
    }
}

#[tokio::test]
async fn reserved_param_key_is_permanent_and_sends_nothing() {
    let server = ScriptedServer::start().await;
    let provider = provider(&server);
    for key in [
        "model",
        "max_tokens",
        "system",
        "messages",
        "tools",
        "stream",
    ] {
        let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
        req.params.insert(key.to_owned(), json!(true));
        let reason = permanent(provider.complete(&req).await);
        assert!(reason.contains(&format!("{key:?}")), "{key}: {reason}");
    }
    // `fallbacks` is the provider's own only with the refusal fallback on.
    let fallback = AnthropicProvider::new(KEY)
        .unwrap()
        .base_url(server.url())
        .unwrap()
        .refusal_fallback();
    let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
    req.params.insert("fallbacks".to_owned(), json!("default"));
    let reason = permanent(fallback.complete(&req).await);
    assert!(reason.contains("\"fallbacks\""), "{reason}");
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn timeout_is_transient() {
    let server = ScriptedServer::start().await;
    let mut reply = Reply::json(200, &message(json!([]), "end_turn", MODEL));
    reply.delay = Duration::from_secs(10);
    server.push(reply);
    let provider = provider(&server).timeout(Duration::from_millis(300));
    assert_eq!(LlmProvider::timeout(&provider), Duration::from_millis(300));
    let started = Instant::now();
    let (reason, retry_after) = transient(
        provider
            .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
            .await,
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(retry_after, None);
    assert!(reason.contains("timed out"), "{reason}");
}

#[tokio::test]
async fn timeout_defaults_to_llm_timeout() {
    let provider = AnthropicProvider::new(KEY).unwrap();
    assert_eq!(LlmProvider::timeout(&provider), truso_effects::LLM_TIMEOUT);
}

#[tokio::test]
async fn connection_refused_is_transient() {
    let provider = AnthropicProvider::new(KEY)
        .unwrap()
        .base_url("http://127.0.0.1:1")
        .unwrap();
    let (reason, retry_after) = transient(
        provider
            .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
            .await,
    );
    assert_eq!(retry_after, None);
    assert!(!reason.contains(KEY));
}

#[tokio::test]
async fn refusal_fallback_adds_header_and_field() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &message(json!([]), "end_turn", MODEL)));
    provider(&server)
        .refusal_fallback()
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap();
    let sent = &server.requests()[0];
    assert_eq!(
        sent.header("anthropic-beta"),
        Some("server-side-fallback-2026-07-01")
    );
    assert_eq!(sent.body["fallbacks"], json!("default"));
}

#[tokio::test]
async fn body_that_is_not_json_is_permanent() {
    let reply = Reply {
        status: 200,
        headers: vec![("content-type".to_owned(), "text/html".to_owned())],
        body: "<html>gateway</html>".to_owned(),
        delay: Duration::ZERO,
    };
    let reason = permanent(answered(reply).await);
    assert!(reason.starts_with("200 body is not JSON"), "{reason}");
    // JSON, but not a message.
    let reason = permanent(answered(Reply::json(200, &json!({"type": "message"}))).await);
    assert!(reason.starts_with("200 body is not a message"), "{reason}");
    let reason = permanent(
        answered(Reply::json(
            200,
            &message(json!([{"type": "text"}]), "end_turn", MODEL),
        ))
        .await,
    );
    assert!(reason.contains("without a string \"text\""), "{reason}");
}

#[tokio::test]
async fn body_over_max_blob_bytes_is_permanent() {
    let reply = Reply {
        status: 200,
        headers: vec![("content-type".to_owned(), "application/json".to_owned())],
        body: " ".repeat(MAX_BLOB_BYTES + 1),
        delay: Duration::ZERO,
    };
    let reason = permanent(answered(reply).await);
    assert!(reason.contains("too large"), "{reason}");
}

/// Known gap, pinned so it is visible: `text` blocks lose `citations` and
/// `tool_use` blocks lose `caller` and `toolset_name`, so an earlier
/// assistant turn is not sent back exactly as the API returned it (the
/// preserved-thinking prefix checks may answer 400 for that). See
/// "Anthropic: fields dropped on replay" in `docs/open-questions.md`.
#[tokio::test]
async fn text_citations_and_tool_use_caller_are_dropped_on_replay() {
    let received = json!([
        {"type": "text", "text": "Per the doc.", "citations": [{
            "type": "char_location", "cited_text": "x", "document_index": 0,
            "document_title": null, "start_char_index": 0, "end_char_index": 1
        }]},
        {"type": "tool_use", "id": "toolu_04", "name": "lookup", "input": {"id": 7},
         "caller": {"type": "direct"}, "toolset_name": "orders"}
    ]);
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &message(received, "tool_use", MODEL)));
    server.push(Reply::json(200, &message(json!([]), "end_turn", MODEL)));
    let provider = provider(&server);

    let first = LlmRequest::prompt(MODEL, "Hi", 1024);
    let output = provider.complete(&first).await.unwrap();
    assert_eq!(
        output.message.content,
        vec![
            Block::Text {
                text: "Per the doc.".to_owned()
            },
            Block::ToolUse {
                id: "toolu_04".to_owned(),
                name: "lookup".to_owned(),
                input: json!({"id": 7}),
            },
        ]
    );

    let mut next = first.clone();
    next.messages.push(output.message);
    next.messages.push(Message {
        role: Role::User,
        content: vec![Block::ToolResult {
            tool_use_id: "toolu_04".to_owned(),
            content: "found".to_owned(),
            is_error: false,
        }],
    });
    provider.complete(&next).await.unwrap();

    assert_eq!(
        server.requests()[1].body["messages"][1],
        json!({"role": "assistant", "content": [
            {"type": "text", "text": "Per the doc."},
            {"type": "tool_use", "id": "toolu_04", "name": "lookup", "input": {"id": 7}}
        ]})
    );
}
