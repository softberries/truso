//! A single-broker Apache Kafka container for integration tests.

use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde::de::DeserializeOwned;

use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use truso_journal::{CommandProducer, KafkaConfig, OutputTail};

/// Environment variable selecting the `apache/kafka` image tag.
const TAG_ENV: &str = "TRUSO_TEST_KAFKA_TAG";
/// Image tag used when `TRUSO_TEST_KAFKA_TAG` is unset: the newest supported Kafka.
const DEFAULT_TAG: &str = "4.4.0";

/// Counter making [`KafkaFixture::unique_name`] unique within the process.
static NEXT_NAME: AtomicU64 = AtomicU64::new(0);

/// A running single-broker KRaft Kafka (official `apache/kafka` image) that
/// accepts transactions.
///
/// Starting one is slow: share one per test binary (for example in a
/// `tokio::sync::OnceCell`) and isolate tests with [`KafkaFixture::unique_name`].
/// The container is removed when the fixture is dropped or, for a fixture held
/// in a `static`, shortly after the test process exits.
pub struct KafkaFixture {
    _container: ContainerAsync<Kafka>,
    bootstrap_servers: String,
    run_id: u128,
}

impl KafkaFixture {
    /// Starts the container (image tag from `TRUSO_TEST_KAFKA_TAG`, default
    /// `4.4.0`) and waits until the broker is up.
    ///
    /// # Panics
    ///
    /// If Docker is unavailable or the broker does not start.
    pub async fn start() -> KafkaFixture {
        let tag = std::env::var(TAG_ENV).unwrap_or_else(|_| DEFAULT_TAG.to_owned());
        let container = Kafka::default()
            .with_jvm_image()
            .with_tag(tag)
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .start()
            .await
            .expect("start Kafka container");
        let port = container
            .get_host_port_ipv4(KAFKA_PORT)
            .await
            .expect("Kafka host port");
        remove_after_exit(container.id());
        let run_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        KafkaFixture {
            _container: container,
            bootstrap_servers: format!("127.0.0.1:{port}"),
            run_id,
        }
    }

    /// Connection settings for the broker.
    pub fn config(&self) -> KafkaConfig {
        KafkaConfig {
            bootstrap_servers: self.bootstrap_servers.clone(),
            overrides: Vec::new(),
        }
    }

    /// A name no other call on this fixture returns, valid as an agent type
    /// name in topic names: `<prefix>-<run>-<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        let n = NEXT_NAME.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}-{:x}-{n}", self.run_id)
    }
}

/// Sends commands to an agent type and reads its committed outputs.
pub struct CommandClient {
    cfg: KafkaConfig,
    name: String,
    producer: CommandProducer,
}

impl CommandClient {
    /// A client for agent type `name`.
    ///
    /// # Panics
    ///
    /// If the producer cannot be created.
    pub fn new(cfg: KafkaConfig, name: &str) -> CommandClient {
        let producer = CommandProducer::new(&cfg, name).expect("create command producer");
        CommandClient {
            cfg,
            name: name.to_owned(),
            producer,
        }
    }

    /// Sends `command`, encoded as JSON, to `agent_id`.
    ///
    /// # Panics
    ///
    /// If the command cannot be encoded or sent.
    pub async fn send_json(&self, agent_id: &str, command: &impl Serialize) {
        let payload = serde_json::to_vec(command).expect("encode command");
        self.send_raw(agent_id, &payload).await;
    }

    /// Sends `payload` unchanged to `agent_id`, with default headers.
    ///
    /// # Panics
    ///
    /// If the command cannot be sent.
    pub async fn send_raw(&self, agent_id: &str, payload: &[u8]) {
        self.producer
            .send(agent_id, payload, &[])
            .await
            .expect("send command");
    }

    /// Reads committed outputs from the beginning of the outputs topic, decoded
    /// from JSON, as `(agent id, seq, output)` in the order read. Returns once
    /// `expected` outputs are read or `timeout` has elapsed, whichever comes
    /// first, so it may return fewer: the caller asserts the count.
    ///
    /// # Panics
    ///
    /// If the outputs topic does not exist, cannot be read, or holds an output
    /// that does not decode as `T`.
    pub async fn outputs<T: DeserializeOwned>(
        &self,
        expected: usize,
        timeout: Duration,
    ) -> Vec<(String, u64, T)> {
        let mut tail = OutputTail::new(&self.cfg, &self.name)
            .await
            .expect("open outputs tail");
        let deadline = tokio::time::Instant::now() + timeout;
        let mut outputs = Vec::new();
        while outputs.len() < expected {
            match tokio::time::timeout_at(deadline, tail.next()).await {
                Ok(m) => {
                    let m = m.expect("read output");
                    let value = serde_json::from_slice(&m.payload).expect("decode output");
                    outputs.push((m.agent_id, m.seq, value));
                }
                Err(_) => break,
            }
        }
        outputs
    }
}

/// Starts a detached watcher that removes the container once this process has
/// exited. A fixture kept in a `static` is never dropped, so without it the
/// container would outlive the test run. Best effort: needs `sh` and the
/// `docker` CLI; on failure the container is left running and a warning printed.
fn remove_after_exit(container_id: &str) {
    let script = format!(
        "trap '' INT TERM HUP; while kill -0 {pid} 2>/dev/null; do sleep 1; done; docker rm -f {container_id}",
        pid = std::process::id(),
    );
    let spawned = Command::new("sh")
        .args(["-c", &script])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    if let Err(e) = spawned {
        eprintln!("KafkaFixture: cannot watch container {container_id} for removal: {e}");
    }
}
