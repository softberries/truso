//! Tests of the greeter: first in memory, without a node or storage, then
//! with the real `starter-node` process on real storage.

use std::path::Path;
use std::time::Duration;

use serde_json::json;
use starter::{Command, Failure, Greeter, Greeting};
use tokio::time::timeout;
use truso_testkit::{AgentHarness, CommandClient, JournalChecker, ProcessCluster, StorageFixture};

/// The command `{"greet": "<name>"}`.
fn greet(name: &str) -> Command {
    Command::Greet(name.to_owned())
}

fn greeting(name: &str, count: u64, text: &str) -> Greeting {
    Greeting {
        name: name.to_owned(),
        count,
        greeting: text.to_owned(),
    }
}

#[test]
fn greeting_counts_per_person() {
    let mut h = AgentHarness::<Greeter>::new("lobby");
    h.send(greet("ada")).send(greet("ada")).send(greet("bob"));

    // Nothing is called yet: the harness shows the calls the agent asked for.
    let calls = h.pending_llm();
    assert_eq!(calls.len(), 3);
    assert!(calls[0].1.messages[0].text().contains("ada"));
    assert!(calls[2].1.messages[0].text().contains("bob"));
    assert!(h.outputs::<Greeting>().is_empty());

    // The test plays the model.
    h.resolve_llm(&calls[0].0, "Hello, Ada!")
        .resolve_llm(&calls[1].0, "Ada, again!")
        .resolve_llm(&calls[2].0, "Hi, Bob!");
    assert_eq!(
        h.outputs::<Greeting>(),
        [
            greeting("ada", 1, "Hello, Ada!"),
            greeting("ada", 2, "Ada, again!"),
            greeting("bob", 1, "Hi, Bob!"),
        ]
    );
    assert!(h.state().pending.is_empty());
    h.assert_replay_matches();
}

#[test]
fn results_out_of_order_go_to_the_right_name() {
    let mut h = AgentHarness::<Greeter>::new("lobby");
    h.send(greet("ada")).send(greet("bob"));
    let calls = h.pending_llm();
    h.resolve_llm(&calls[1].0, "Hi, Bob!")
        .resolve_llm(&calls[0].0, "Hello, Ada!");
    assert_eq!(
        h.outputs::<Greeting>(),
        [
            greeting("bob", 1, "Hi, Bob!"),
            greeting("ada", 1, "Hello, Ada!"),
        ]
    );
    h.assert_replay_matches();
}

#[test]
fn failed_greeting_reports_an_error_and_is_not_counted() {
    let mut h = AgentHarness::<Greeter>::new("lobby");
    h.send(greet("ada"));
    let (failed, _) = h.pending_llm().remove(0);
    // A result that arrives after the failure changes nothing.
    h.fail_llm(&failed, "model is down")
        .resolve_llm(&failed, "too late");
    assert_eq!(
        h.outputs::<Failure>(),
        [Failure {
            name: "ada".to_owned(),
            error: "model is down".to_owned(),
        }]
    );
    assert!(h.state().greetings.is_empty());
    assert!(h.state().pending.is_empty());

    h.send(greet("ada"));
    let (call, _) = h.pending_llm().remove(0);
    h.resolve_llm(&call, "Hello, Ada!");
    let outputs = h.outputs::<serde_json::Value>();
    assert_eq!(
        outputs,
        [
            json!({"name": "ada", "error": "model is down"}),
            json!({"name": "ada", "count": 1, "greeting": "Hello, Ada!"}),
        ]
    );
    h.assert_replay_matches();
}

#[test]
fn commands_are_plain_json_and_an_empty_name_is_rejected() {
    let mut h = AgentHarness::<Greeter>::new("lobby");
    h.send_raw(br#"{"greet": "ada"}"#)
        .send_raw(br#"{"greet": " "}"#)
        .send_raw(br#"{"dance": "ada"}"#);
    assert_eq!(h.pending_llm().len(), 1);
    assert_eq!(h.state().pending.len(), 1);
    h.assert_replay_matches();
}

/// Upper bound on any wait for the node or the storage.
const T: Duration = Duration::from_secs(60);
const PARTITIONS: i32 = 2;
const AGENTS: usize = 5;

/// 20 commands: 5 agents greet Ada twice and Bob twice. The storage is the
/// one `TRUSO_TEST_STORAGE` names, `kafka` (the default) or `postgres`, in a
/// container; this needs Docker.
#[tokio::test]
async fn greeter_runs_on_real_storage() {
    let fixture = StorageFixture::start().await;
    let (storage, name) = (fixture.storage(), fixture.unique_name("greeter"));
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(storage.clone(), &name);

    let mut cluster = ProcessCluster::new(Path::new(env!("CARGO_BIN_EXE_starter-node")), &fixture);
    let node = cluster.spawn(&[
        ("TRUSO_AGENT_NAME", &name),
        ("TRUSO_PARTITIONS", &PARTITIONS.to_string()),
        ("TRUSO_STORE", "memory"),
        ("TRUSO_LLM", "fake"),
        ("TRUSO_LLM_MODEL", "fake"),
        ("TRUSO_FAKE_LLM_DELAY_MS", "20"),
    ]);

    let mut expected = Vec::new();
    for agent in (0..AGENTS).map(|i| format!("lobby-{i}")) {
        for count in 1..=2 {
            for person in ["ada", "bob"] {
                client.send_json(&agent, &greet(person)).await;
                let text = format!("echo: Write a one-line greeting for {person}.");
                expected.push((agent.clone(), greeting(person, count, &text)));
            }
        }
    }
    let arrived = client.outputs::<Greeting>(expected.len(), T).await;
    assert_eq!(arrived.len(), expected.len(), "{}", cluster.log(&node));
    cluster.terminate(&node);
    assert!(cluster.wait_exit(node, T).success());

    // Read everything again now that the node is gone: each output is there
    // once, and nothing else is.
    let mut outputs = Vec::new();
    for partition in 0..PARTITIONS {
        for output in storage
            .reader()
            .read_outputs(&name, partition)
            .await
            .unwrap()
        {
            let greeting: Greeting = serde_json::from_slice(&output.payload).unwrap();
            outputs.push((output.agent_id, greeting));
        }
    }
    let key = |(agent, g): &(String, Greeting)| (agent.clone(), g.name.clone(), g.count);
    outputs.sort_by_key(key);
    expected.sort_by_key(key);
    assert_eq!(outputs, expected);

    timeout(
        T,
        JournalChecker::check(storage.as_ref(), &name, PARTITIONS),
    )
    .await
    .expect("the check did not finish")
    .unwrap()
    .assert_clean();
}
