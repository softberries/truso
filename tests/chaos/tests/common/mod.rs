//! Helpers shared by the chaos test files: the Kafka fixture, an output
//! counter and readers of committed counter outputs.

use std::collections::BTreeMap;
use std::time::Duration;

use counter::Output;
use tokio::sync::{OnceCell, watch};
use tokio::task::JoinHandle;
use truso_journal::{JournalReader, KafkaConfig, OutputMessage, OutputTail};
use truso_testkit::KafkaFixture;

/// Upper bound on any wait for a node or the broker.
pub const T: Duration = Duration::from_secs(180);

static KAFKA: OnceCell<KafkaFixture> = OnceCell::const_new();

/// The Kafka container shared by the tests of one test file.
pub async fn kafka() -> &'static KafkaFixture {
    KAFKA.get_or_init(KafkaFixture::start).await
}

/// Follows an outputs topic in the background and publishes how many
/// committed outputs it has read.
pub struct OutputCount {
    count: watch::Receiver<usize>,
    task: JoinHandle<()>,
}

impl OutputCount {
    /// Starts following the outputs of agent type `name` from the beginning.
    pub async fn follow(cfg: &KafkaConfig, name: &str) -> OutputCount {
        let mut tail = OutputTail::new(cfg, name).await.unwrap();
        let (tx, count) = watch::channel(0);
        let task = tokio::spawn(async move {
            loop {
                tail.next().await.expect("read output");
                tx.send_modify(|n| *n += 1);
            }
        });
        OutputCount { count, task }
    }

    /// How many committed outputs have been read so far.
    pub fn get(&self) -> usize {
        *self.count.borrow()
    }

    /// Waits until at least `n` outputs are committed.
    ///
    /// # Panics
    ///
    /// If that does not happen within `T`.
    pub async fn wait_for(&mut self, n: usize, what: &str) {
        let reached = tokio::time::timeout(T, self.count.wait_for(|c| *c >= n))
            .await
            .is_ok_and(|r| r.is_ok());
        assert!(
            reached,
            "{what}: {n} outputs not committed within {T:?} (have {})",
            self.get()
        );
    }
}

impl Drop for OutputCount {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Every committed output of agent type `name`, whose topics have
/// `partitions` partitions, read to the end.
pub async fn all_outputs(cfg: &KafkaConfig, name: &str, partitions: i32) -> Vec<OutputMessage> {
    let mut all = Vec::new();
    for p in 0..partitions {
        all.extend(JournalReader::read_outputs(cfg, name, p).await.unwrap());
    }
    all
}

/// Each counter agent's last value (the output with the highest seq).
pub fn last_values(outs: &[OutputMessage]) -> BTreeMap<String, i64> {
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    for o in outs {
        let value = serde_json::from_slice::<Output>(&o.payload).unwrap().value;
        let e = last.entry(o.agent_id.clone()).or_insert((0, 0));
        if o.seq > e.0 {
            *e = (o.seq, value);
        }
    }
    last.into_iter().map(|(a, (_, v))| (a, v)).collect()
}
