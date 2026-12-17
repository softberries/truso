//! `OpenAiProvider` against the scripted HTTP server: the request it sends,
//! how answers map to `LlmOutput` and `LlmError`, and that its API key never
//! shows in an error or a `Debug` output. No test calls the real API.
//!
//! These tests live here, not in `truso-effects`, because `truso-effects`
//! depending on `truso-testkit` would make a dependency cycle.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, these tests go
//! through the proxy and fail.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use truso_core::{Block, LlmOutput, LlmRequest, Message, Role, StopReason, ToolSpec, Usage};
use truso_effects::{LlmError, LlmProvider, OpenAiProvider, ProviderError};
use truso_testkit::{Reply, ScriptedServer};

/// A dummy key: no test reaches the real API.
const KEY: &str = "sk-test-key-0123456789abcdef";

const MODEL: &str = "gpt-test";

fn provider(server: &ScriptedServer) -> OpenAiProvider {
    OpenAiProvider::new(format!("{}/v1", server.url()), Some(KEY.to_owned())).unwrap()
}

/// A chat completion whose only choice holds `message` and `finish_reason`.
fn completion(message: Value, finish_reason: &str) -> Value {
    json!({
        "id": "chatcmpl-01",
        "object": "chat.completion",
        "created": 1_765_000_000,
        "model": MODEL,
        "choices": [{
            "index": 0,
            "message": message,
            "logprobs": null,
            "finish_reason": finish_reason
        }],
        "usage": {"prompt_tokens": 12, "completion_tokens": 34, "total_tokens": 46}
    })
}

fn text_completion(text: &str) -> Value {
    completion(
        json!({"role": "assistant", "content": text, "refusal": null}),
        "stop",
    )
}

fn error_body(kind: &str, code: Option<&str>, text: &str) -> Value {
    json!({"error": {"message": text, "type": kind, "param": null, "code": code}})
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
async fn request_maps_system_messages_tools_and_tool_results() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    let mut params = serde_json::Map::new();
    params.insert("temperature".to_owned(), json!(0.2));
    let req = LlmRequest {
        model: MODEL.to_owned(),
        system: Some("Be brief.".to_owned()),
        messages: vec![
            Message::user("Look up orders 7 and 8."),
            Message {
                role: Role::Assistant,
                content: vec![
                    Block::Text {
                        text: "Looking.".to_owned(),
                    },
                    Block::ToolUse {
                        id: "call_1".to_owned(),
                        name: "lookup".to_owned(),
                        input: json!({"id": 7}),
                    },
                    Block::ToolUse {
                        id: "call_2".to_owned(),
                        name: "lookup".to_owned(),
                        input: json!({"id": 8}),
                    },
                ],
            },
            Message {
                role: Role::User,
                content: vec![
                    Block::ToolResult {
                        tool_use_id: "call_1".to_owned(),
                        content: "shipped".to_owned(),
                        is_error: false,
                    },
                    Block::ToolResult {
                        tool_use_id: "call_2".to_owned(),
                        content: "not found".to_owned(),
                        is_error: true,
                    },
                    Block::Text {
                        text: "Summarise.".to_owned(),
                    },
                ],
            },
            Message {
                role: Role::Assistant,
                content: vec![Block::ToolUse {
                    id: "call_3".to_owned(),
                    name: "lookup".to_owned(),
                    input: json!({"id": 9}),
                }],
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
    assert_eq!(sent.path, "/v1/chat/completions");
    assert_eq!(
        sent.header("authorization"),
        Some(&*format!("Bearer {KEY}"))
    );
    assert_eq!(sent.header("content-type"), Some("application/json"));
    assert_eq!(
        sent.body,
        json!({
            "model": MODEL,
            "max_completion_tokens": 1024,
            "messages": [
                {"role": "system", "content": "Be brief."},
                {"role": "user", "content": "Look up orders 7 and 8."},
                {"role": "assistant", "content": "Looking.", "tool_calls": [
                    {"id": "call_1", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\":7}"}},
                    {"id": "call_2", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\":8}"}}
                ]},
                {"role": "tool", "tool_call_id": "call_1", "content": "shipped"},
                {"role": "tool", "tool_call_id": "call_2", "content": "not found"},
                {"role": "user", "content": "Summarise."},
                {"role": "assistant", "content": null, "tool_calls": [
                    {"id": "call_3", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\":9}"}}
                ]}
            ],
            "tools": [{
                "type": "function",
                "function": {
                    "name": "lookup",
                    "description": "Looks up an order.",
                    "parameters": {
                        "type": "object",
                        "properties": {"id": {"type": "integer"}},
                        "required": ["id"]
                    }
                }
            }],
            "temperature": 0.2
        })
    );
}

#[tokio::test]
async fn tools_are_omitted_when_absent_and_text_blocks_are_joined() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    let req = LlmRequest {
        messages: vec![Message {
            role: Role::User,
            content: vec![
                Block::Text {
                    text: "One.".to_owned(),
                },
                Block::Text {
                    text: "Two.".to_owned(),
                },
            ],
        }],
        ..LlmRequest::prompt(MODEL, "", 16)
    };
    provider(&server).complete(&req).await.unwrap();
    assert_eq!(
        server.requests()[0].body,
        json!({
            "model": MODEL,
            "max_completion_tokens": 16,
            "messages": [{"role": "user", "content": "One.\nTwo."}]
        })
    );
}

#[tokio::test]
async fn max_tokens_field_can_be_renamed() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    let provider = provider(&server).max_tokens_field("max_tokens");
    provider
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap();
    let body = &server.requests()[0].body;
    assert_eq!(body["max_tokens"], json!(16));
    assert_eq!(body.get("max_completion_tokens"), None);
    // The field in use is reserved; the other one is an ordinary param.
    let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
    req.params.insert("max_tokens".to_owned(), json!(8));
    let reason = permanent(provider.complete(&req).await);
    assert!(reason.contains("\"max_tokens\""), "{reason}");
}

/// A max-tokens field that is empty or a key the provider sets itself
/// would send a body without the token count (or with an empty key): the
/// call is permanent, naming the field, and nothing is sent.
#[tokio::test]
async fn max_tokens_field_that_is_empty_or_reserved_is_permanent_and_sends_nothing() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    for field in ["", "model", "messages", "tools", "stream"] {
        let provider = provider(&server).max_tokens_field(field);
        let reason = permanent(
            provider
                .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
                .await,
        );
        assert!(
            reason.contains(&format!("{field:?}")),
            "{field:?}: {reason}"
        );
    }
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}

#[tokio::test]
async fn text_response_maps_to_end_turn() {
    let output = answered(Reply::json(200, &text_completion("Hello.")))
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
            model: MODEL.to_owned(),
            latency_ms: 0,
        }
    );
}

#[tokio::test]
async fn tool_calls_map_to_tool_use_blocks() {
    let output = answered(Reply::json(
        200,
        &completion(
            json!({
                "role": "assistant",
                "content": null,
                "refusal": null,
                "tool_calls": [
                    {"id": "call_1", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\": 7}"}},
                    {"id": "call_2", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\": 8}"}}
                ]
            }),
            "tool_calls",
        ),
    ))
    .await
    .unwrap();
    assert_eq!(output.stop, StopReason::ToolUse);
    assert_eq!(
        output.message.content,
        vec![
            Block::ToolUse {
                id: "call_1".to_owned(),
                name: "lookup".to_owned(),
                input: json!({"id": 7}),
            },
            Block::ToolUse {
                id: "call_2".to_owned(),
                name: "lookup".to_owned(),
                input: json!({"id": 8}),
            },
        ]
    );
}

#[tokio::test]
async fn empty_content_makes_no_text_block_and_stop_reasons_map() {
    for (wire, stop) in [
        ("stop", StopReason::EndTurn),
        ("length", StopReason::MaxTokens),
        (
            "function_call",
            StopReason::Other("function_call".to_owned()),
        ),
    ] {
        let output = answered(Reply::json(
            200,
            &completion(json!({"role": "assistant", "content": ""}), wire),
        ))
        .await
        .unwrap();
        assert_eq!(output.stop, stop, "{wire}");
        assert!(output.message.content.is_empty(), "{wire}");
    }
}

#[tokio::test]
async fn arguments_that_are_not_json_are_permanent() {
    let reason = permanent(
        answered(Reply::json(
            200,
            &completion(
                json!({"role": "assistant", "content": null, "tool_calls": [
                    {"id": "call_1", "type": "function",
                     "function": {"name": "lookup", "arguments": "{\"id\": 7"}}
                ]}),
                "tool_calls",
            ),
        ))
        .await,
    );
    assert!(reason.contains("\"lookup\""), "{reason}");
    assert!(reason.contains("not JSON"), "{reason}");
}

/// A compatible server may leave `finish_reason` out or send `null`: the
/// content arrived, so the call succeeds with [`StopReason::Other`]
/// `"unknown"`. A `finish_reason` of another JSON type stays permanent.
#[tokio::test]
async fn missing_or_null_finish_reason_is_other_unknown() {
    for finish_reason in [None, Some(Value::Null)] {
        let mut body = text_completion("Hello.");
        let choice = body["choices"][0].as_object_mut().unwrap();
        match &finish_reason {
            None => {
                choice.remove("finish_reason");
            }
            Some(value) => {
                choice.insert("finish_reason".to_owned(), value.clone());
            }
        }
        let output = answered(Reply::json(200, &body)).await.unwrap();
        assert_eq!(
            output.message.content,
            [Block::Text {
                text: "Hello.".into()
            }],
            "{finish_reason:?}"
        );
        assert_eq!(
            output.stop,
            StopReason::Other("unknown".into()),
            "{finish_reason:?}"
        );
    }
    let mut body = text_completion("Hello.");
    body["choices"][0]["finish_reason"] = json!(7);
    let reason = permanent(answered(Reply::json(200, &body)).await);
    assert!(reason.contains("finish_reason"), "{reason}");
}

#[tokio::test]
async fn empty_choices_is_permanent() {
    let mut body = text_completion("x");
    body["choices"] = json!([]);
    let reason = permanent(answered(Reply::json(200, &body)).await);
    assert!(reason.contains("no choices"), "{reason}");
    // A body that is not a chat completion at all.
    let reason = permanent(answered(Reply::json(200, &json!({"object": "list"}))).await);
    assert!(reason.starts_with("200 "), "{reason}");
}

#[tokio::test]
async fn content_filter_is_refusal() {
    let output = answered(Reply::json(
        200,
        &completion(
            json!({"role": "assistant", "content": null}),
            "content_filter",
        ),
    ))
    .await
    .unwrap();
    assert_eq!(output.stop, StopReason::Refusal);
    assert!(output.message.content.is_empty());
}

#[tokio::test]
async fn refusal_field_is_refusal_with_its_text() {
    let output = answered(Reply::json(
        200,
        &completion(
            json!({"role": "assistant", "content": null, "refusal": "I can't help with that."}),
            "stop",
        ),
    ))
    .await
    .unwrap();
    assert_eq!(output.stop, StopReason::Refusal);
    assert_eq!(
        output.message.content,
        vec![Block::Text {
            text: "I can't help with that.".to_owned()
        }]
    );
}

#[tokio::test]
async fn missing_usage_counts_zero() {
    let mut body = text_completion("ok");
    body.as_object_mut().unwrap().remove("usage");
    let output = answered(Reply::json(200, &body)).await.unwrap();
    assert_eq!(
        output.usage,
        Usage {
            input_tokens: 0,
            output_tokens: 0
        }
    );
}

#[tokio::test]
async fn no_key_sends_no_authorization_header() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    let provider = OpenAiProvider::new(server.url(), None).unwrap();
    provider
        .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
        .await
        .unwrap();
    let sent = &server.requests()[0];
    assert_eq!(sent.path, "/chat/completions");
    assert_eq!(sent.header("authorization"), None);
}

#[tokio::test]
async fn empty_key_is_refused() {
    let err = OpenAiProvider::new("http://127.0.0.1:1", Some(String::new())).unwrap_err();
    assert!(matches!(err, ProviderError::MissingKey(_)), "{err}");
}

#[tokio::test]
async fn status_429_with_retry_after_is_transient_with_the_delay() {
    let reply = with_header(
        Reply::json(
            429,
            &error_body("requests", Some("rate_limit_exceeded"), "Slow down."),
        ),
        "retry-after",
        "7",
    );
    let (reason, retry_after) = transient(answered(reply).await);
    assert_eq!(retry_after, Some(Duration::from_secs(7)));
    assert_eq!(reason, "429 requests: Slow down.");
}

#[tokio::test]
async fn status_429_for_quota_or_spend_limit_is_permanent() {
    // The reference: retrying billing, spend or quota errors does not help.
    for (kind, code) in [
        ("insufficient_quota", "insufficient_quota"),
        ("invalid_request_error", "credit_balance_exhausted"),
        ("invalid_request_error", "organization_spend_limit_exceeded"),
        ("invalid_request_error", "project_spend_limit_exceeded"),
        ("invalid_request_error", "api_key_spend_limit_exceeded"),
        ("invalid_request_error", "organization_usage_limit_exceeded"),
    ] {
        let reason =
            permanent(answered(Reply::json(429, &error_body(kind, Some(code), "No money."))).await);
        assert!(reason.starts_with("429 "), "{code}: {reason}");
    }
}

#[tokio::test]
async fn retryable_statuses_are_transient() {
    for status in [408, 500, 502, 503, 504, 599] {
        let (reason, _) =
            transient(answered(Reply::json(status, &error_body("server_error", None, "x"))).await);
        assert!(
            reason.starts_with(&status.to_string()),
            "{status}: {reason}"
        );
    }
}

#[tokio::test]
async fn status_400_is_permanent() {
    let reason = permanent(
        answered(Reply::json(
            400,
            &error_body("invalid_request_error", None, "Unknown parameter: 'x'."),
        ))
        .await,
    );
    assert_eq!(reason, "400 invalid_request_error: Unknown parameter: 'x'.");
    // `x-should-retry` is Anthropic's; this provider ignores it.
    let reply = with_header(
        Reply::json(400, &error_body("invalid_request_error", None, "x")),
        "x-should-retry",
        "true",
    );
    permanent(answered(reply).await);
    for status in [401, 403, 404, 409, 422] {
        permanent(answered(Reply::json(status, &error_body("x_error", None, "x"))).await);
    }
    // A compatible server's error without a type.
    let reason = permanent(
        answered(Reply::json(
            400,
            &json!({"error": {"message": "bad model"}}),
        ))
        .await,
    );
    assert_eq!(reason, "400 bad model");
}

#[tokio::test]
async fn error_reason_never_contains_the_key() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        401,
        &error_body(
            "invalid_request_error",
            Some("invalid_api_key"),
            &format!("Incorrect API key provided: {KEY} (Bearer {KEY})"),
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
    assert!(format!("{err}").contains("Incorrect API key"), "{err}");
}

#[tokio::test]
async fn base_url_with_credentials_is_refused_without_echoing_them() {
    for url in [
        "http://user:s3cret-pass@127.0.0.1:8080/v1",
        "https://s3cret-pass@api.example/v1",
        "http://user:s3cret-pass@[::1",
    ] {
        let err = OpenAiProvider::new(url, Some(KEY.to_owned())).unwrap_err();
        assert!(
            matches!(err, ProviderError::InvalidUrl { .. }),
            "{url}: {err}"
        );
        for text in [format!("{err}"), format!("{err:?}")] {
            assert!(!text.contains("s3cret-pass"), "credentials in {text}");
            assert!(!text.contains(KEY), "key in {text}");
        }
    }
    for url in ["", "not a url", "ftp://api.example", "http://h/v1?q=1"] {
        let err = OpenAiProvider::new(url, None).unwrap_err();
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
        "messages",
        "tools",
        "stream",
        "max_completion_tokens",
    ] {
        let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
        req.params.insert(key.to_owned(), json!(true));
        let reason = permanent(provider.complete(&req).await);
        assert!(reason.contains(&format!("{key:?}")), "{key}: {reason}");
    }
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn anthropic_opaque_block_is_not_sent() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(200, &text_completion("ok")));
    let thinking = Block::Opaque {
        provider: "anthropic".to_owned(),
        data: json!({"type": "thinking", "thinking": "Hmm.", "signature": "c2ln"}),
    };
    let mut req = LlmRequest::prompt(MODEL, "Hi", 1024);
    req.messages.push(Message {
        role: Role::Assistant,
        content: vec![
            thinking.clone(),
            Block::Text {
                text: "Hello.".to_owned(),
            },
        ],
    });
    // A message of opaque blocks only has nothing to send: it is skipped.
    req.messages.push(Message {
        role: Role::Assistant,
        content: vec![thinking.clone()],
    });
    req.messages.push(Message {
        role: Role::User,
        content: vec![thinking],
    });
    req.messages.push(Message::user("Again."));
    provider(&server).complete(&req).await.unwrap();
    assert_eq!(
        server.requests()[0].body["messages"],
        json!([
            {"role": "user", "content": "Hi"},
            {"role": "assistant", "content": "Hello."},
            {"role": "user", "content": "Again."}
        ])
    );
}

#[tokio::test]
async fn block_in_the_wrong_role_is_permanent_and_sends_nothing() {
    let server = ScriptedServer::start().await;
    let provider = provider(&server);
    let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
    req.messages.push(Message {
        role: Role::Assistant,
        content: vec![Block::ToolResult {
            tool_use_id: "call_1".to_owned(),
            content: "x".to_owned(),
            is_error: false,
        }],
    });
    permanent(provider.complete(&req).await);
    let mut req = LlmRequest::prompt(MODEL, "Hi", 16);
    req.messages[0].content.push(Block::ToolUse {
        id: "call_1".to_owned(),
        name: "lookup".to_owned(),
        input: json!({}),
    });
    permanent(provider.complete(&req).await);
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn timeout_is_transient() {
    let server = ScriptedServer::start().await;
    let mut reply = Reply::json(200, &text_completion("ok"));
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
async fn timeout_defaults_to_llm_timeout_and_debug_hides_the_key() {
    let provider = OpenAiProvider::new("https://api.example/v1", Some(KEY.to_owned())).unwrap();
    assert_eq!(LlmProvider::timeout(&provider), truso_effects::LLM_TIMEOUT);
    assert!(!format!("{provider:?}").contains(KEY));
}

#[tokio::test]
async fn connection_refused_is_transient() {
    let provider = OpenAiProvider::new("http://127.0.0.1:1/v1", Some(KEY.to_owned())).unwrap();
    let (reason, retry_after) = transient(
        provider
            .complete(&LlmRequest::prompt(MODEL, "Hi", 16))
            .await,
    );
    assert_eq!(retry_after, None);
    assert!(!reason.contains(KEY));
}
