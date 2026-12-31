//! The node's limit on concurrent effects across a takeover, on the storage
//! of `TRUSO_TEST_STORAGE`: a node that recovers many pending LLM calls at
//! once runs at most that many of them at a time.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use echo_llm::EchoLlm;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::{LlmOutput, LlmRequest};
use truso_effects::{FakeLlm, LlmError, LlmProvider};
use truso_runtime::{AgentOptions, Node, RuntimeError};
use truso_testkit::{CommandClient, JournalChecker, StorageFixture};

/// Partition count of the agent type.
const PARTITIONS: i32 = 4;
/// Agents, each ordering one LLM call.
const AGENTS: u32 = 300;
/// The limit of the node that takes the calls over.
const LIMIT: usize = 8;
/// How long each call of the node taking over takes.
const ANSWER_AFTER: Duration = Duration::from_millis(50);
/// On Kafka, the group session timeout: the broker's minimum.
const LIVENESS_TIMEOUT: Duration = Duration::from_secs(6);
/// Upper bound on any wait for a node or the backend.
const T: Duration = Duration::from_secs(120);

/// An LLM that counts the calls made and in progress. A call stops being in
/// progress when it answers or is dropped.
#[derive(Default)]
struct CountingLlm {
    /// How long a call takes; `None` never answers.
    answer_after: Option<Duration>,
    calls: AtomicU32,
    running: Arc<AtomicU32>,
    most_running: AtomicU32,
}

/// Counts one call of a [`CountingLlm`] in progress until dropped.
struct RunningCall(Arc<AtomicU32>);

impl Drop for RunningCall {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl LlmProvider for CountingLlm {
    fn complete<'a>(
        &'a self,
        req: &'a LlmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_running.fetch_max(now, Ordering::SeqCst);
        let call = RunningCall(Arc::clone(&self.running));
        Box::pin(async move {
            let _call = call;
            match self.answer_after {
                Some(delay) => tokio::time::sleep(delay).await,
                None => std::future::pending().await,
            }
            FakeLlm::new().complete(req).await
        })
    }
}

/// Starts node `node_id` running [`EchoLlm`] as agent type `name`, with its
/// own storage instance and its state stores in `dir`.
fn start(
    fixture: &StorageFixture,
    name: &str,
    node_id: &str,
    dir: &Path,
    llm: Arc<CountingLlm>,
    limit: Option<NonZeroUsize>,
) -> (oneshot::Sender<()>, JoinHandle<Result<(), RuntimeError>>) {
    let node = Node::builder()
        .storage(fixture.storage_with_liveness_timeout(LIVENESS_TIMEOUT))
        .node_id(node_id)
        .state_dir(dir)
        .llm(llm)
        .max_concurrent_effects(limit)
        .register::<EchoLlm>(AgentOptions::new(PARTITIONS).name(name))
        .build()
        .unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::spawn(node.run(async move {
        let _ = stopped.await;
    }));
    (stop, handle)
}

#[tokio::test]
async fn a_takeover_with_many_pending_calls_stays_at_the_limit() {
    let fixture = StorageFixture::start().await;
    let storage = fixture.storage_with_liveness_timeout(LIVENESS_TIMEOUT);
    let name = fixture.unique_name("effect-limit");
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let client = CommandClient::new(Arc::clone(&storage), &name);

    // Node A starts every call and finishes none.
    let held = Arc::new(CountingLlm::default());
    let dir_a = tempfile::tempdir().unwrap();
    let (_stop_a, node_a) = start(&fixture, &name, "node-a", dir_a.path(), held.clone(), None);
    for i in 0..AGENTS {
        let ask = echo_llm::Cmd::Ask {
            text: format!("q{i}"),
        };
        client.send_json(&format!("chat-{i}"), &ask).await;
    }
    timeout(T, async {
        while held.calls.load(Ordering::SeqCst) < AGENTS {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("node A did not start every call");

    // A's run is dropped without its stop path, the closest to a kill within
    // one process: its calls are dropped unanswered. (Its storage clients are
    // dropped too, so a Kafka consumer may still leave the group.)
    node_a.abort();
    assert!(node_a.await.unwrap_err().is_cancelled());
    timeout(T, async {
        while held.running.load(Ordering::SeqCst) > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("calls of node A outlived it");

    // B starts from an empty state directory and finds every call pending.
    let answering = Arc::new(CountingLlm {
        answer_after: Some(ANSWER_AFTER),
        ..CountingLlm::default()
    });
    let dir_b = tempfile::tempdir().unwrap();
    let (stop_b, node_b) = start(
        &fixture,
        &name,
        "node-b",
        dir_b.path(),
        answering.clone(),
        NonZeroUsize::new(LIMIT),
    );
    let outs = client.outputs::<echo_llm::Output>(AGENTS as usize, T).await;
    assert_eq!(outs.len(), AGENTS as usize, "outputs missing");
    stop_b.send(()).unwrap();
    timeout(T, node_b)
        .await
        .expect("node B did not stop")
        .unwrap()
        .unwrap();

    let peak = answering.most_running.load(Ordering::SeqCst);
    eprintln!(
        "node B: {} calls, at most {peak} at once",
        answering.calls.load(Ordering::SeqCst)
    );
    assert!(
        (2..=LIMIT as u32).contains(&peak),
        "node B ran {peak} calls at once, the limit is {LIMIT}"
    );

    // Read to the end, with B stopped: one output per agent.
    let mut outputs: BTreeMap<String, usize> = BTreeMap::new();
    for p in 0..PARTITIONS {
        for output in storage.reader().read_outputs(&name, p).await.unwrap() {
            *outputs.entry(output.agent_id).or_default() += 1;
        }
    }
    assert_eq!(outputs.len(), AGENTS as usize, "agents without an output");
    assert!(outputs.values().all(|&n| n == 1), "{outputs:?}");
    JournalChecker::check(storage.as_ref(), &name, PARTITIONS)
        .await
        .unwrap()
        .assert_clean();
}
