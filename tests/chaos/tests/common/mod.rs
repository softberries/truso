//! Helpers shared by the chaos test files: the storage fixture, an output
//! counter, a reader of committed outputs, node log fields and checks that a
//! disk state store was used and trusted.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OnceCell, watch};
use tokio::task::JoinHandle;
use truso_storage::{OutputMessage, Storage};
use truso_testkit::{NodeHandle, ProcessCluster, StorageFixture};

/// Upper bound on any wait for a node or the broker.
pub const T: Duration = Duration::from_secs(180);

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// The storage fixture shared by the tests of one test file, chosen by
/// `TRUSO_TEST_STORAGE`. Its [`StorageFixture::node_env`] reaches every node
/// through [`ProcessCluster::new`].
pub async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Storage for one test's clients and readers (the nodes, separate
/// processes, have their own), and a name for each prefix in `prefixes`,
/// unique to this run, each set up with `partitions` partitions, so that
/// commands sent before a node starts do not set it up with a default layout.
pub async fn setup<const N: usize>(
    prefixes: [&str; N],
    partitions: i32,
) -> (Arc<dyn Storage>, [String; N]) {
    let f = fixture().await;
    let storage = f.storage();
    let names = prefixes.map(|p| f.unique_name(p));
    for name in &names {
        storage.ensure(name, partitions).await.unwrap();
    }
    (storage, names)
}

/// Follows an agent type's committed outputs in the background and
/// publishes how many it has read.
pub struct OutputCount {
    count: watch::Receiver<usize>,
    task: JoinHandle<()>,
}

impl OutputCount {
    /// Starts following the outputs of agent type `name` from the first.
    pub async fn follow(storage: &dyn Storage, name: &str) -> OutputCount {
        let mut source = storage.outputs(name).await.unwrap();
        let (tx, count) = watch::channel(0);
        let task = tokio::spawn(async move {
            loop {
                source.next().await.expect("read output");
                tx.send_modify(|n| *n += 1);
            }
        });
        OutputCount { count, task }
    }

    /// How many committed outputs have been read so far.
    pub fn get(&self) -> usize {
        *self.count.borrow()
    }

    /// Waits until at least `n` outputs are committed while `nodes` of
    /// `cluster`, which the test expects to keep running, do the work.
    ///
    /// # Panics
    ///
    /// As soon as one of `nodes` has exited, with its exit status and the
    /// end of its log; or if the outputs are not committed within `T`.
    pub async fn wait_for(
        &mut self,
        n: usize,
        what: &str,
        cluster: &mut ProcessCluster,
        nodes: &[&NodeHandle],
    ) {
        let deadline = tokio::time::Instant::now() + T;
        loop {
            let reached = tokio::time::timeout(EXIT_CHECK, self.count.wait_for(|c| *c >= n))
                .await
                .is_ok_and(|r| r.is_ok());
            if reached {
                return;
            }
            for node in nodes {
                let Some(status) = cluster.exit_status(node) else {
                    continue;
                };
                panic!(
                    "{what}: node {} exited ({status}) while {n} outputs were awaited \
                     (have {}); end of its log:\n{}",
                    node.id(),
                    self.get(),
                    tail(&cluster.log(node), LOG_TAIL)
                );
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: {n} outputs not committed within {T:?} (have {})",
                self.get()
            );
        }
    }
}

/// How often [`OutputCount::wait_for`] checks that the nodes still run.
const EXIT_CHECK: Duration = Duration::from_millis(200);
/// Lines of a node's log shown when it exited unexpectedly.
const LOG_TAIL: usize = 40;

/// The last `lines` lines of `text`.
fn tail(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

impl Drop for OutputCount {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Every committed output of agent type `name`, which has `partitions`
/// partitions, read to the end.
pub async fn all_outputs(storage: &dyn Storage, name: &str, partitions: i32) -> Vec<OutputMessage> {
    let reader = storage.reader();
    let mut all = Vec::new();
    for p in 0..partitions {
        all.extend(reader.read_outputs(name, p).await.unwrap());
    }
    all
}

/// The state store the nodes use: `TRUSO_STORE` if set, else `default`.
/// Nodes inherit `TRUSO_STORE` from the test unless it passes its own.
pub fn store(default: &str) -> String {
    std::env::var("TRUSO_STORE").unwrap_or_else(|_| default.to_owned())
}

/// With a disk store, checks that the nodes created a store per partition
/// of agent type `name` in `state_dir`, so a run that silently fell back to
/// memory does not pass. `store` is the kind the nodes were given.
pub fn assert_store_used(store: &str, state_dir: &str, name: &str) {
    if store != "memory" {
        let dir = Path::new(state_dir).join(name);
        let partitions = std::fs::read_dir(&dir)
            .unwrap_or_else(|e| panic!("no state directory {}: {e}", dir.display()))
            .count();
        assert!(partitions > 0, "{} holds no partition store", dir.display());
    }
}

/// The runtime's warning when it finds a store it cannot trust.
const STORE_WIPED: &str = "store wiped";

/// With a disk store, checks that no node of `cluster` wiped a store: each
/// restarted node trusted the store its previous run left, whatever point it
/// was killed at. Stores are written atomically and durably, so a wipe here
/// is a bug. Together with [`assert_store_used`], this shows the restarts
/// recovered from the store rather than from the whole journal. `store` is
/// the kind the nodes were given.
pub fn assert_store_trusted(store: &str, cluster: &ProcessCluster) {
    if store == "memory" {
        return;
    }
    let logs = std::fs::read_dir(cluster.log_dir()).expect("read node log directory");
    let mut read = 0;
    for entry in logs {
        let path = entry.expect("node log entry").path();
        let is_log = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("node-") && n.ends_with(".log"));
        if !is_log {
            continue;
        }
        let log = std::fs::read_to_string(&path).expect("read node log");
        read += 1;
        let wiped: Vec<&str> = log.lines().filter(|l| l.contains(STORE_WIPED)).collect();
        assert!(
            wiped.is_empty(),
            "{} wiped a store:\n{}",
            path.display(),
            wiped.join("\n")
        );
    }
    assert!(read > 0, "no node log in {}", cluster.log_dir().display());
}

/// Value of field `key` in a log line of the fmt subscriber (`key=value`,
/// quotes removed), if present.
pub fn field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    let start = line.find(&format!(" {key}="))? + key.len() + 2;
    let rest = &line[start..];
    let value = if let Some(list) = rest.strip_prefix('[') {
        &list[..list.find(']')?]
    } else {
        rest.split(' ').next()?
    };
    Some(value.trim_matches('"'))
}
