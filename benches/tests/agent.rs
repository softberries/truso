//! The bench agent in memory, and on a real `bench-node` process on the
//! storage `TRUSO_TEST_STORAGE` selects (which needs Docker), with the stub
//! served in the test.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::json;
use tokio::net::TcpListener;
use truso_bench::agent::{BenchAgent, Cmd, FailedOutput, MODEL, Output, TOOL};
use truso_bench::stub::{self, Ledger};
use truso_core::{CallId, Kind, LlmRequest};
use truso_testkit::{AgentHarness, CommandClient, ProcessCluster, StorageFixture};

type Harness = AgentHarness<BenchAgent>;

fn step(marker: &str) -> Cmd {
    Cmd::Step {
        marker: marker.into(),
    }
}

fn ask(marker: &str) -> Cmd {
    Cmd::Ask {
        marker: marker.into(),
    }
}

fn flow(marker: &str) -> Cmd {
    Cmd::Flow {
        marker: marker.into(),
    }
}

fn output(marker: &str, value: i64) -> Output {
    Output {
        marker: marker.into(),
        value,
    }
}

/// The pending LLM call whose prompt is `bench <marker> <position>`.
fn llm_call(h: &Harness, marker: &str, position: u32) -> CallId {
    let prompt = format!("bench {marker} {position}");
    let pending = h.pending_llm();
    let (call, request) = pending
        .iter()
        .find(|(_, request)| request.messages[0].text() == prompt)
        .unwrap_or_else(|| panic!("no pending call {prompt:?}: {pending:?}"));
    assert_eq!(
        *request,
        LlmRequest::prompt(MODEL, prompt, request.max_tokens)
    );
    call.clone()
}

/// The pending tool call for `marker`.
fn tool_call(h: &Harness, marker: &str) -> CallId {
    let pending = h.pending_tools();
    let (call, request) = pending
        .iter()
        .find(|(_, request)| request.args == json!({ "marker": marker }))
        .unwrap_or_else(|| panic!("no pending tool call: {pending:?}"));
    assert_eq!(request.tool, TOOL);
    call.clone()
}

fn assert_idle(h: &Harness) {
    assert!(h.pending_llm().is_empty());
    assert!(h.pending_tools().is_empty());
    assert!(h.state().jobs.is_empty());
}

#[test]
fn a_step_counts_and_emits() {
    let mut h = Harness::new("a-1");
    h.send(step("m1")).send(step("m2"));
    assert_eq!(h.outputs::<Output>(), [output("m1", 1), output("m2", 2)]);
    assert_eq!(h.state().value, 2);
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn an_ask_emits_after_the_llm_answered() {
    let mut h = Harness::new("a-1");
    h.send(ask("m"));
    assert_eq!(h.pending_llm().len(), 1);
    assert!(h.outputs::<Output>().is_empty());
    let call = llm_call(&h, "m", 1);
    h.resolve_llm(&call, "ok m 1").resolve_llm(&call, "again");
    assert_eq!(h.outputs::<Output>(), [output("m", 1)]);
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn a_flow_calls_the_llm_the_tool_and_the_llm_again() {
    let mut h = Harness::new("a-1");
    h.send(flow("m"));
    assert!(h.pending_tools().is_empty());
    let call = llm_call(&h, "m", 1);
    h.resolve_llm(&call, "ok m 1");
    assert!(h.pending_llm().is_empty());
    assert_eq!(h.pending_tools().len(), 1);
    let call = tool_call(&h, "m");
    h.resolve_tool(&call, json!({"marker": "m", "charge": 1}));
    assert!(h.pending_tools().is_empty());
    assert!(h.outputs::<Output>().is_empty());
    let call = llm_call(&h, "m", 2);
    h.resolve_llm(&call, "ok m 2");
    assert_eq!(h.outputs::<Output>(), [output("m", 1)]);
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn interleaved_flows_each_keep_their_marker() {
    let mut h = Harness::new("a-1");
    h.send(flow("x")).send(flow("y"));
    let (x, y) = (llm_call(&h, "x", 1), llm_call(&h, "y", 1));
    h.resolve_llm(&y, "ok").resolve_llm(&x, "ok");
    let (x, y) = (tool_call(&h, "x"), tool_call(&h, "y"));
    h.resolve_tool(&x, json!({}));
    let x = llm_call(&h, "x", 2);
    h.resolve_tool(&y, json!({}));
    let y = llm_call(&h, "y", 2);
    h.resolve_llm(&y, "ok");
    h.send(step("z"));
    h.resolve_llm(&x, "ok");
    assert_eq!(
        h.outputs::<Output>(),
        [output("y", 1), output("z", 2), output("x", 3)]
    );
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn a_failed_call_ends_its_command_without_counting_it() {
    let mut h = Harness::new("a-1");
    h.send(ask("llm"));
    let call = llm_call(&h, "llm", 1);
    h.fail_llm(&call, "down").resolve_llm(&call, "late");

    h.send(flow("tool"));
    let call = llm_call(&h, "tool", 1);
    h.resolve_llm(&call, "ok");
    let call = tool_call(&h, "tool");
    h.fail_tool(&call, "down");

    h.send(flow("refused"));
    let call = llm_call(&h, "refused", 1);
    h.resolve_llm(&call, "ok");
    let call = tool_call(&h, "refused");
    h.reject_tool(&call, "unknown_tool");

    let failed = ["llm", "tool", "refused"].map(|marker| FailedOutput {
        marker: marker.into(),
    });
    assert_eq!(h.outputs::<FailedOutput>(), failed);
    assert_eq!(h.state().value, 0);
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn an_unknown_tool_outcome_fails_the_flow_and_a_late_result_is_ignored() {
    let mut h = Harness::new("a-1");
    h.send(flow("m"));
    let call = llm_call(&h, "m", 1);
    h.resolve_llm(&call, "ok");
    let call = tool_call(&h, "m");
    h.unknown_tool(&call, "owner_changed")
        .resolve_tool(&call, json!({}));
    assert_eq!(
        h.outputs::<FailedOutput>(),
        [FailedOutput { marker: "m".into() }]
    );
    assert_eq!(h.state().value, 0);
    assert_idle(&h);
    h.assert_replay_matches();
}

#[test]
fn a_marker_that_is_empty_or_holds_whitespace_is_rejected() {
    for marker in ["", "a b", " a", "a\n", "a\tb", "a\u{a0}b"] {
        for command in [step(marker), ask(marker), flow(marker)] {
            let mut h = Harness::new("a-1");
            h.send(command);
            let rejected = h.journal().iter().any(|e| e.kind() == Kind::InputRejected);
            assert!(rejected, "{marker:?}");
            assert!(h.outputs::<serde_json::Value>().is_empty(), "{marker:?}");
            assert_eq!(h.state().value, 0, "{marker:?}");
            assert_idle(&h);
            h.assert_replay_matches();
        }
    }
}

/// Upper bound on any wait for the node or the storage.
const T: Duration = Duration::from_secs(90);
const PARTITIONS: i32 = 2;

#[tokio::test(flavor = "multi_thread")]
async fn a_bench_node_runs_a_flow() {
    let fixture = StorageFixture::start().await;
    let (storage, name) = (fixture.storage(), fixture.unique_name("bench"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(storage, &name);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(stub::serve(listener, Duration::ZERO));

    // The cluster kills and reaps the node when dropped, also on a panic,
    // and then keeps its log.
    let binary = Path::new(env!("CARGO_BIN_EXE_bench-node"));
    let mut cluster = ProcessCluster::new(binary, &fixture);
    let state_dir = cluster.state_dir("a");
    let node = cluster.spawn(&[
        ("TRUSO_PARTITIONS", &PARTITIONS.to_string()),
        ("TRUSO_AGENT_NAME", &name),
        ("TRUSO_STORE", "redb"),
        ("TRUSO_STATE_DIR", state_dir.to_str().unwrap()),
        ("BENCH_STUB_URL", &base),
        ("NO_PROXY", "127.0.0.1,localhost"),
    ]);

    client.send_json("a-1", &flow("m1")).await;
    let outputs = client.outputs::<serde_json::Value>(1, T).await;
    assert_eq!(outputs.len(), 1, "no output:\n{}", cluster.log(&node));
    assert_eq!(outputs[0].2, json!({"marker": "m1", "value": 1}));

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let response = http.get(format!("{base}/ledger")).send().await.unwrap();
    let ledger: Ledger = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    let once = |key: &str| (key.to_owned(), 1);
    assert_eq!(
        ledger,
        Ledger {
            llm: BTreeMap::from([once("m1 1"), once("m1 2")]),
            tool_requests: BTreeMap::from([once("m1")]),
            tool_effects: BTreeMap::from([once("m1")]),
        }
    );

    cluster.terminate(&node);
    let status = cluster.wait_exit(node, T);
    assert!(status.success(), "{status}");
}
