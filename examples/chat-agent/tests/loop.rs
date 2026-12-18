//! The chat agent's tool-use loop on a real node, on the storage of
//! `TRUSO_TEST_STORAGE`, against each provider's wire format: a scripted
//! HTTP server stands in for the provider and a test tool server serves the
//! `lookup` tool. No test calls a real provider.
//!
//! With `HTTP_PROXY` set and no `NO_PROXY=127.0.0.1`, these tests go
//! through the proxy and fail.

use std::sync::Arc;
use std::time::Duration;

use chat_agent::{Answer, ChatAgent, Cmd, Failure, LOOKUP, http_tool};
use serde_json::{Value, json};
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::{Envelope, Kind, StopReason};
use truso_effects::{AnthropicProvider, LlmProvider, OpenAiProvider};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_storage::{Storage, partition_for};
use truso_testkit::{CommandClient, Invocation, RecordedRequest, Reply, ScriptedServer};
use truso_testkit::{StorageFixture, ToolServer};

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of the agent type in these tests.
const PARTITIONS: i32 = 2;
/// Upper bound on any wait for the node or the storage.
const T: Duration = Duration::from_secs(60);
/// The agent instance every test talks to.
const AGENT: &str = "chat-1";
/// A dummy key: no test reaches a real API.
const KEY: &str = "sk-test-key-0123456789abcdef";
const MODEL: &str = "claude-opus-5-5";
const ANSWER: &str = "Order 7 has shipped.";

/// A node running in a spawned task.
struct Running {
    stop: oneshot::Sender<()>,
    handle: JoinHandle<Result<(), RuntimeError>>,
}

/// Starts a node running the chat agent as agent type `name`, with `llm`
/// and the `lookup` tool served by `tools`. Its state store is a new
/// in-memory one, so a restarted node rebuilds the state from the journal.
fn start(name: &str, llm: Arc<dyn LlmProvider>, tools: &ToolServer) -> Running {
    start_with(name, llm, tools, false)
}

/// As [`start`], with the agent type encrypted if `encrypted`.
fn start_with(
    name: &str,
    llm: Arc<dyn LlmProvider>,
    tools: &ToolServer,
    encrypted: bool,
) -> Running {
    let storage = STORAGE.get().expect("the fixture is started").storage();
    let tool = http_tool(&tools.url(LOOKUP)).unwrap();
    let node = Node::builder()
        .storage(storage)
        .llm(llm)
        .tool(Arc::new(tool))
        .register::<ChatAgent>(
            AgentOptions::new(PARTITIONS)
                .name(name)
                .tools([LOOKUP])
                .encrypted(encrypted),
        )
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    Running { stop, handle }
}

async fn stop(node: Running) {
    node.stop.send(()).unwrap();
    timeout(T, node.handle)
        .await
        .expect("node did not stop")
        .unwrap()
        .unwrap();
}

/// Sets up a new agent type's storage; returns it, its name and a client.
async fn setup(prefix: &str) -> (Arc<dyn Storage>, String, CommandClient) {
    let f = fixture().await;
    let (storage, name) = (f.storage(), f.unique_name(prefix));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);
    (storage, name, client)
}

fn ask(text: &str) -> Cmd {
    Cmd::Ask { text: text.into() }
}

/// Every committed journal record of [`AGENT`], in seq order.
async fn journal(storage: &Arc<dyn Storage>, name: &str) -> Vec<Envelope> {
    let p = partition_for(AGENT, PARTITIONS);
    let records = timeout(T, storage.reader().read_partition(name, p, 0))
        .await
        .expect("journal read did not reach the end")
        .unwrap();
    records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == AGENT)
        .collect()
}

/// Waits for `n` answers and returns them.
async fn answers(client: &CommandClient, n: usize) -> Vec<Answer> {
    let outs = client.outputs::<Answer>(n, T).await;
    assert_eq!(outs.len(), n, "answers: {outs:?}");
    outs.into_iter().map(|(_, _, answer)| answer).collect()
}

/// What one tool-use loop left behind.
struct Loop {
    answer: Answer,
    journal: Vec<Envelope>,
    invocations: Vec<Invocation>,
    requests: Vec<RecordedRequest>,
}

/// The question every loop asks.
const QUESTION: &str = "Where is order 7?";

/// Runs one `Ask` through a node on `llm`, whose server `server` is
/// scripted with a tool call and then a final text, until the answer.
async fn run_loop(prefix: &str, llm: Arc<dyn LlmProvider>, server: &ScriptedServer) -> Loop {
    run_loop_with(prefix, llm, server, false).await
}

/// As [`run_loop`], with the agent type encrypted if `encrypted`.
async fn run_loop_with(
    prefix: &str,
    llm: Arc<dyn LlmProvider>,
    server: &ScriptedServer,
    encrypted: bool,
) -> Loop {
    let (storage, name, client) = setup(prefix).await;
    let tools = ToolServer::start().await;
    let node = start_with(&name, llm, &tools, encrypted);
    client.send_json(AGENT, &ask(QUESTION)).await;
    let answer = answers(&client, 1).await.remove(0);
    stop(node).await;
    Loop {
        answer,
        journal: journal(&storage, &name).await,
        invocations: tools.invocations(),
        requests: server.requests(),
    }
}

/// Checks what every loop must show: the answer, the effect records in
/// order, one tool invocation and two provider requests.
fn check_loop(run: &Loop) {
    assert_eq!(
        run.answer,
        Answer {
            answer: ANSWER.into(),
            stop: StopReason::EndTurn,
        }
    );
    let effects: Vec<Kind> = run
        .journal
        .iter()
        .map(Envelope::kind)
        .filter(|kind| {
            matches!(
                kind,
                Kind::LlmIntent
                    | Kind::LlmResult
                    | Kind::LlmFailed
                    | Kind::ToolIntent
                    | Kind::ToolResult
                    | Kind::ToolFailed
                    | Kind::ToolUnknown
                    | Kind::ToolRejected
            )
        })
        .collect();
    assert_eq!(
        effects,
        [
            Kind::LlmIntent,
            Kind::LlmResult,
            Kind::ToolIntent,
            Kind::ToolResult,
            Kind::LlmIntent,
            Kind::LlmResult,
        ]
    );
    assert_eq!(run.invocations.len(), 1, "{:?}", run.invocations);
    assert_eq!(run.invocations[0].tool, LOOKUP);
    assert_eq!(
        run.requests.len(),
        2,
        "provider requests: {:?}",
        run.requests
    );
}

/// Checks the text of the tool result sent to the model: the tool server's
/// result for the one invocation.
fn check_tool_result(content: &Value, invocation: &Invocation) {
    let text = content.as_str().expect("the tool result is text");
    let result: Value = serde_json::from_str(text).unwrap();
    assert_eq!(
        result,
        json!({"echo": {"id": 7}, "call_id": invocation.call_id})
    );
}

// ---- Anthropic ---------------------------------------------------------------

fn anthropic(server: &ScriptedServer) -> Arc<dyn LlmProvider> {
    Arc::new(
        AnthropicProvider::new(KEY)
            .unwrap()
            .base_url(server.url())
            .unwrap(),
    )
}

/// A Messages API response holding `content` and `stop_reason`.
fn message(content: Value, stop_reason: &str) -> Reply {
    Reply::json(
        200,
        &json!({
            "id": "msg_01",
            "type": "message",
            "role": "assistant",
            "model": MODEL,
            "content": content,
            "stop_reason": stop_reason,
            "stop_sequence": null,
            "usage": {"input_tokens": 12, "output_tokens": 34}
        }),
    )
}

/// Scripts `server` with a tool call and then the final [`ANSWER`].
fn script_anthropic_loop(server: &ScriptedServer) {
    server.push(message(
        json!([
            {"type": "text", "text": "Looking."},
            {"type": "tool_use", "id": "toolu_01", "name": LOOKUP, "input": {"id": 7}}
        ]),
        "tool_use",
    ));
    server.push(message(
        json!([{"type": "text", "text": ANSWER}]),
        "end_turn",
    ));
}

#[tokio::test]
async fn tool_use_loop_against_the_anthropic_wire_format() {
    let server = ScriptedServer::start().await;
    script_anthropic_loop(&server);
    let run = run_loop("chat-anthropic", anthropic(&server), &server).await;
    check_loop(&run);

    let first = &run.requests[0].body;
    assert_eq!(first["tools"][0]["name"], LOOKUP);
    assert_eq!(
        first["messages"],
        json!([{"role": "user", "content": [{"type": "text", "text": "Where is order 7?"}]}])
    );
    let messages = &run.requests[1].body["messages"];
    assert_eq!(messages.as_array().unwrap().len(), 3, "{messages}");
    assert_eq!(
        messages[1],
        json!({"role": "assistant", "content": [
            {"type": "text", "text": "Looking."},
            {"type": "tool_use", "id": "toolu_01", "name": LOOKUP, "input": {"id": 7}}
        ]})
    );
    assert_eq!(messages[2]["role"], "user");
    let results = messages[2]["content"].as_array().unwrap();
    assert_eq!(results.len(), 1, "{messages}");
    assert_eq!(results[0]["type"], "tool_result");
    assert_eq!(results[0]["tool_use_id"], "toolu_01");
    assert_eq!(results[0]["is_error"], false);
    check_tool_result(&results[0]["content"], &run.invocations[0]);
}

/// The same loop on an encrypted type: it runs as before, and no journal
/// record (its whole encoding) holds the question or the answer.
#[tokio::test]
async fn tool_use_loop_encrypted() {
    let server = ScriptedServer::start().await;
    script_anthropic_loop(&server);
    let run = run_loop_with("chat-encrypted", anthropic(&server), &server, true).await;
    check_loop(&run);
    assert_eq!(
        run.requests[0].body["messages"][0]["content"][0]["text"],
        QUESTION
    );
    for env in &run.journal {
        let bytes = env.encode_to_vec();
        for text in [QUESTION, ANSWER] {
            let found = bytes.windows(text.len()).any(|w| w == text.as_bytes());
            assert!(!found, "{text:?} in the journal: {env:?}");
        }
    }
    assert!(run.journal.iter().any(|env| env.encryption.is_some()));
}

#[tokio::test]
async fn opaque_blocks_survive_a_restart() {
    let (_storage, name, client) = setup("chat-opaque").await;
    let tools = ToolServer::start().await;
    let server = ScriptedServer::start().await;
    let thinking = json!({
        "type": "thinking",
        "thinking": "The user greets me.",
        "signature": "EqQBCkYIBxgCKkB0c2lnbmF0dXJl"
    });
    let first_reply = json!([thinking, {"type": "text", "text": "Hello."}]);
    server.push(message(first_reply.clone(), "end_turn"));
    server.push(message(
        json!([{"type": "text", "text": "Bye."}]),
        "end_turn",
    ));

    let node = start(&name, anthropic(&server), &tools);
    client.send_json(AGENT, &ask("Hi")).await;
    answers(&client, 1).await;
    stop(node).await;

    // A new node, with a new state store: the conversation comes back from
    // the journal only.
    let node = start(&name, anthropic(&server), &tools);
    client.send_json(AGENT, &ask("Bye")).await;
    let answers = answers(&client, 2).await;
    stop(node).await;

    assert_eq!(answers[1].answer, "Bye.");
    let requests = server.requests();
    assert_eq!(requests.len(), 2, "replay called the provider again");
    let messages = &requests[1].body["messages"];
    // Equal as parsed JSON: the block goes back as it was received.
    assert_eq!(
        messages[1],
        json!({"role": "assistant", "content": first_reply})
    );
    assert_eq!(messages[1]["content"][0], thinking);
    assert_eq!(
        messages[2],
        json!({"role": "user", "content": [{"type": "text", "text": "Bye"}]})
    );
    assert!(tools.invocations().is_empty());
}

// ---- OpenAI-compatible -------------------------------------------------------

/// A chat completion whose only choice holds `message` and `finish_reason`.
fn completion(message: Value, finish_reason: &str) -> Reply {
    Reply::json(
        200,
        &json!({
            "id": "chatcmpl-01",
            "object": "chat.completion",
            "created": 1_765_000_000,
            "model": "gpt-test",
            "choices": [{
                "index": 0,
                "message": message,
                "logprobs": null,
                "finish_reason": finish_reason
            }],
            "usage": {"prompt_tokens": 12, "completion_tokens": 34, "total_tokens": 46}
        }),
    )
}

#[tokio::test]
async fn tool_use_loop_against_the_openai_wire_format() {
    let server = ScriptedServer::start().await;
    server.push(completion(
        json!({
            "role": "assistant",
            "content": null,
            "refusal": null,
            "tool_calls": [{"id": "call_1", "type": "function",
                            "function": {"name": LOOKUP, "arguments": "{\"id\": 7}"}}]
        }),
        "tool_calls",
    ));
    server.push(completion(
        json!({"role": "assistant", "content": ANSWER, "refusal": null}),
        "stop",
    ));
    let llm = OpenAiProvider::new(format!("{}/v1", server.url()), Some(KEY.to_owned())).unwrap();
    let run = run_loop("chat-openai", Arc::new(llm), &server).await;
    check_loop(&run);

    assert_eq!(run.requests[0].path, "/v1/chat/completions");
    assert_eq!(run.requests[0].body["tools"][0]["function"]["name"], LOOKUP);
    let messages = &run.requests[1].body["messages"];
    assert_eq!(messages.as_array().unwrap().len(), 3, "{messages}");
    assert_eq!(
        messages[0],
        json!({"role": "user", "content": "Where is order 7?"})
    );
    assert_eq!(
        messages[1],
        json!({"role": "assistant", "content": null, "tool_calls": [
            {"id": "call_1", "type": "function",
             "function": {"name": LOOKUP, "arguments": "{\"id\":7}"}}
        ]})
    );
    assert_eq!(messages[2]["role"], "tool");
    assert_eq!(messages[2]["tool_call_id"], "call_1");
    check_tool_result(&messages[2]["content"], &run.invocations[0]);
}

// ---- The API key stays out of everything stored -----------------------------

/// Whether `haystack` holds [`KEY`].
fn holds_key(haystack: &[u8]) -> bool {
    haystack
        .windows(KEY.len())
        .any(|window| window == KEY.as_bytes())
}

/// Sends one `Ask` through a node on `llm`, whose server answers `401`
/// with an error body that echoes [`KEY`] (scripted by the caller), waits
/// for the [`Failure`] output, then checks that no journal record (its
/// whole encoding: payload, reason, headers), no output and no dead letter
/// of the agent type holds the key.
async fn key_stays_out_of_storage(
    prefix: &str,
    llm: Arc<dyn LlmProvider>,
    server: &ScriptedServer,
) {
    let (storage, name, client) = setup(prefix).await;
    let tools = ToolServer::start().await;
    let node = start(&name, llm, &tools);
    client.send_json(AGENT, &ask("Where is order 7?")).await;
    let outs = client.outputs::<Failure>(1, T).await;
    stop(node).await;
    assert_eq!(outs.len(), 1, "no Failure output: {outs:?}");
    let failure = &outs[0].2;
    // The server did echo the key: the test would prove nothing otherwise.
    let requests = server.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");

    let reader = storage.reader();
    let mut records = 0;
    let mut failed = 0;
    for p in 0..PARTITIONS {
        let journal = timeout(T, reader.read_partition(&name, p, 0))
            .await
            .expect("journal read did not reach the end")
            .unwrap();
        for (_, env) in journal {
            records += 1;
            if env.kind() == Kind::LlmFailed {
                failed += 1;
            }
            assert!(!holds_key(&env.encode_to_vec()), "journal record: {env:?}");
        }
        for out in reader.read_outputs(&name, p).await.unwrap() {
            assert!(!holds_key(&out.payload), "output: {out:?}");
            assert!(!holds_key(out.codec.as_bytes()), "output: {out:?}");
        }
    }
    assert_eq!(failed, 1, "one LlmFailed record");
    assert!(records > 0);
    for dead in reader.read_dead(&name).await.unwrap() {
        assert!(!holds_key(&dead.payload), "dead letter: {dead:?}");
        assert!(
            dead.key.as_deref().is_none_or(|key| !holds_key(key)),
            "dead letter: {dead:?}"
        );
        for (header, value) in &dead.headers {
            assert!(!holds_key(header.as_bytes()), "dead letter: {dead:?}");
            assert!(!holds_key(value), "dead letter: {dead:?}");
        }
    }
    assert!(!failure.reason.contains(KEY), "{failure:?}");
    assert!(failure.reason.contains("[redacted]"), "{failure:?}");
}

#[tokio::test]
async fn api_key_echoed_in_an_anthropic_error_is_not_stored() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        401,
        &json!({
            "type": "error",
            "error": {
                "type": "authentication_error",
                "message": format!("invalid x-api-key {KEY}")
            }
        }),
    ));
    key_stays_out_of_storage("chat-key-anthropic", anthropic(&server), &server).await;
}

#[tokio::test]
async fn api_key_echoed_in_an_openai_error_is_not_stored() {
    let server = ScriptedServer::start().await;
    server.push(Reply::json(
        401,
        &json!({
            "error": {
                "message": format!("Incorrect API key provided: {KEY}"),
                "type": "invalid_request_error",
                "param": null,
                "code": "invalid_api_key"
            }
        }),
    ));
    let llm = OpenAiProvider::new(format!("{}/v1", server.url()), Some(KEY.to_owned())).unwrap();
    key_stays_out_of_storage("chat-key-openai", Arc::new(llm), &server).await;
}
