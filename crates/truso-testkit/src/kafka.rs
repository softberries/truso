//! A single-broker Kafka (or Redpanda) for integration tests.

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use testcontainers_modules::kafka::apache::{KAFKA_PORT, Kafka};
use testcontainers_modules::testcontainers::core::logs::LogFrame;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};
use truso_kafka::KafkaConfig;

/// Environment variable selecting the broker: `kafka` (default) or `redpanda`.
const BROKER_ENV: &str = "TRUSO_TEST_BROKER";
/// Environment variable selecting the `apache/kafka` image tag.
const TAG_ENV: &str = "TRUSO_TEST_KAFKA_TAG";
/// Image tag used when `TRUSO_TEST_KAFKA_TAG` is unset: the newest supported Kafka.
const DEFAULT_TAG: &str = "4.4.0";

/// How many times [`KafkaFixture::start`] tries to start the container before giving up.
const START_ATTEMPTS: u32 = 2;
/// Label put on every fixture container so a failed attempt can be found again.
const ATTEMPT_LABEL: &str = "truso.testkit.attempt";

/// Bootstrap address of the broker's internal listener, from inside its container.
const INTERNAL_BOOTSTRAP: &str = "localhost:9093";

/// The script testcontainers starts the broker with, inside its container.
const KAFKA_START_SCRIPT: &str = "/opt/kafka/testcontainers_start.sh";

/// Docker Compose file holding the `redpanda` service (profile `redpanda`).
/// Its image tag comes from `TRUSO_TEST_REDPANDA_TAG`, read by Compose.
const COMPOSE_FILE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../deploy/docker-compose.yml"
);
/// Container name of the Compose `redpanda` service.
const REDPANDA_CONTAINER: &str = "truso-redpanda";
/// Address the Compose `redpanda` service advertises, from the host and from
/// inside its container.
const REDPANDA_BOOTSTRAP: &str = "127.0.0.1:19092";

/// Redpanda's `topic_partitions_per_shard`, set by the fixture (default 1000).
const REDPANDA_PARTITIONS_PER_CORE: &str = "20000";

/// Counter making [`KafkaFixture::unique_name`] unique within the process.
static NEXT_NAME: AtomicU64 = AtomicU64::new(0);

/// A running single broker that accepts transactions: by default a KRaft
/// Kafka (official `apache/kafka` image), or Redpanda when
/// `TRUSO_TEST_BROKER=redpanda`.
///
/// Starting one is slow: share one per test binary (for example in a
/// `tokio::sync::OnceCell`) and isolate tests with [`KafkaFixture::unique_name`].
/// A Kafka container is removed when the fixture is dropped or, for a fixture
/// held in a `static`, shortly after the test process exits. Redpanda runs as
/// the `redpanda` service of `deploy/docker-compose.yml`, recreated by each
/// fixture and left running after the tests; stop it with
/// `docker compose -f deploy/docker-compose.yml --profile redpanda down`.
pub struct KafkaFixture {
    broker: Broker,
    bootstrap_servers: String,
    run_id: u128,
}

/// The broker behind a [`KafkaFixture`].
enum Broker {
    /// An `apache/kafka` container owned by this fixture.
    Kafka(Box<ContainerAsync<Kafka>>),
    /// The shared Compose `redpanda` service.
    Redpanda,
}

impl KafkaFixture {
    /// Starts the broker selected by `TRUSO_TEST_BROKER` and waits until it is
    /// up. Kafka: a container with image tag `TRUSO_TEST_KAFKA_TAG` (default
    /// `4.4.0`). Redpanda: the Compose `redpanda` service, image tag
    /// `TRUSO_TEST_REDPANDA_TAG` (default in the Compose file), recreated
    /// empty.
    ///
    /// # Panics
    ///
    /// If `TRUSO_TEST_BROKER` holds another value, Docker is unavailable or
    /// the broker does not start.
    pub async fn start() -> KafkaFixture {
        let run_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        let broker = std::env::var(BROKER_ENV).unwrap_or_else(|_| "kafka".to_owned());
        match broker.as_str() {
            "kafka" => {}
            "redpanda" => {
                start_redpanda();
                return KafkaFixture {
                    broker: Broker::Redpanda,
                    bootstrap_servers: REDPANDA_BOOTSTRAP.to_owned(),
                    run_id,
                };
            }
            other => panic!("{BROKER_ENV}={other}: expected `kafka` or `redpanda`"),
        }
        let tag = std::env::var(TAG_ENV).unwrap_or_else(|_| DEFAULT_TAG.to_owned());
        let mut last_failure = String::new();
        let mut started = None;
        for attempt in 1..=START_ATTEMPTS {
            match start_container(&tag).await {
                Ok(container) => {
                    started = Some(container);
                    break;
                }
                Err(failure) => {
                    eprintln!("kafka fixture start attempt {attempt} failed: {failure}");
                    last_failure = failure;
                }
            }
        }
        let container = started.unwrap_or_else(|| {
            panic!("start Kafka container failed after {START_ATTEMPTS} attempts: {last_failure}")
        });
        let port = container
            .get_host_port_ipv4(KAFKA_PORT)
            .await
            .expect("Kafka host port");
        remove_after_exit(container.id());
        KafkaFixture {
            broker: Broker::Kafka(Box::new(container)),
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

    /// Sets the configuration `key=value` on an existing `topic`, with the
    /// broker's own tool (`kafka-configs.sh`, or `rpk` on Redpanda), for
    /// settings the journal crate does not expose, such as
    /// `max.message.bytes`. Blocks until the tool exits.
    ///
    /// # Panics
    ///
    /// If `docker exec` cannot run or the tool fails.
    pub fn alter_topic_config(&self, topic: &str, key: &str, value: &str) {
        let setting = format!("{key}={value}");
        let mut cmd = Command::new("docker");
        cmd.arg("exec");
        match &self.broker {
            Broker::Kafka(container) => cmd.args([
                container.id(),
                "/opt/kafka/bin/kafka-configs.sh",
                "--bootstrap-server",
                INTERNAL_BOOTSTRAP,
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
                "--alter",
                "--add-config",
                &setting,
            ]),
            Broker::Redpanda => cmd.args([
                REDPANDA_CONTAINER,
                "rpk",
                "topic",
                "alter-config",
                topic,
                "--set",
                &setting,
                "-X",
                &format!("brokers={REDPANDA_BOOTSTRAP}"),
            ]),
        };
        let out = cmd.stdin(Stdio::null()).output().expect("run docker exec");
        assert!(
            out.status.success(),
            "alter topic config failed: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Deletes `topic` with the broker's own tool (`kafka-topics.sh`, or
    /// `rpk` on Redpanda), so that a test can take away a part of an agent
    /// type's layout. The broker may finish the deletion after this returns.
    /// Blocks until the tool exits.
    ///
    /// # Panics
    ///
    /// If `docker exec` cannot run or the tool fails.
    pub fn delete_topic(&self, topic: &str) {
        let mut cmd = Command::new("docker");
        cmd.arg("exec");
        match &self.broker {
            Broker::Kafka(container) => cmd.args([
                container.id(),
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                INTERNAL_BOOTSTRAP,
                "--delete",
                "--topic",
                topic,
            ]),
            Broker::Redpanda => cmd.args([
                REDPANDA_CONTAINER,
                "rpk",
                "topic",
                "delete",
                topic,
                "-X",
                &format!("brokers={REDPANDA_BOOTSTRAP}"),
            ]),
        };
        let out = cmd.stdin(Stdio::null()).output().expect("run docker exec");
        assert!(
            out.status.success(),
            "delete topic failed: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Freezes the broker's processes (`docker pause`): its connections stay
    /// open, but nothing it is sent is answered until [`KafkaFixture::unpause`].
    /// Every client of the broker is affected, so a test that pauses it needs
    /// a fixture of its own, in a test binary of its own.
    ///
    /// # Panics
    ///
    /// If `docker pause` cannot run or fails.
    pub fn pause(&self) {
        self.docker_on_broker("pause");
    }

    /// Resumes a broker frozen by [`KafkaFixture::pause`] (`docker unpause`).
    ///
    /// # Panics
    ///
    /// If `docker unpause` cannot run or fails.
    pub fn unpause(&self) {
        self.docker_on_broker("unpause");
    }

    /// Shuts the broker down (SIGTERM), as the first half of a restart, and
    /// waits until its process is gone: its connections are closed and new
    /// ones fail until the returned guard starts it again
    /// ([`StoppedBroker::start`]) or is dropped, so that a test that fails
    /// meanwhile does not leave it stopped. The container goes on (a
    /// restarted one gets another host port), and with it the broker's data
    /// and address. Every client of the broker is affected, so no other test
    /// may use it meanwhile. Blocks until the broker is gone.
    ///
    /// # Panics
    ///
    /// On Redpanda, if `docker exec` cannot run, or if the broker does not
    /// stop within 60 s.
    pub fn stop_broker(&self) -> StoppedBroker<'_> {
        // The container's own command waits for the broker and would end the
        // container with it: it is stopped first, for good.
        let stopped = self.exec_in_kafka(
            &[],
            "pkill -STOP -P 1 bash && pkill -TERM java || exit 1; \
             for _ in $(seq 600); do \
             pgrep --runstates D,R,S java > /dev/null || exit 0; sleep 0.1; done; exit 1",
        );
        if let Err(e) = stopped {
            panic!("{e}");
        }
        StoppedBroker {
            fixture: self,
            started: false,
        }
    }

    /// Starts the broker stopped by [`KafkaFixture::stop_broker`] again and
    /// waits until it answers; the error says what failed.
    fn start_broker(&self) -> Result<(), String> {
        self.exec_in_kafka(&["--detach"], KAFKA_START_SCRIPT)?;
        self.exec_in_kafka(
            &[],
            &format!(
                "for _ in $(seq 60); do /opt/kafka/bin/kafka-topics.sh \
                 --bootstrap-server {INTERNAL_BOOTSTRAP} --list > /dev/null 2>&1 && exit 0; \
                 sleep 0.5; done; exit 1"
            ),
        )
    }

    /// Runs `script` with `bash` in the Kafka container; the error says what
    /// failed.
    fn exec_in_kafka(&self, options: &[&str], script: &str) -> Result<(), String> {
        let Broker::Kafka(container) = &self.broker else {
            return Err(
                "the Redpanda service cannot be restarted: it keeps its data in memory".to_owned(),
            );
        };
        let out = Command::new("docker")
            .arg("exec")
            .args(options)
            .args([container.id(), "bash", "-c", script])
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("run docker exec: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "docker exec in the Kafka container failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ))
        }
    }

    /// Runs `docker <command> <broker container>`; panics on failure.
    fn docker_on_broker(&self, command: &str) {
        let container = match &self.broker {
            Broker::Kafka(container) => container.id(),
            Broker::Redpanda => REDPANDA_CONTAINER,
        };
        let out = Command::new("docker")
            .args([command, container])
            .stdin(Stdio::null())
            .output()
            .unwrap_or_else(|e| panic!("run docker {command}: {e}"));
        assert!(
            out.status.success(),
            "docker {command} {container} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// A name no other call on this fixture returns, valid as an agent type
    /// name in topic names: `<prefix>-<run>-<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        let n = NEXT_NAME.fetch_add(1, Ordering::Relaxed);
        format!("{prefix}-{:x}-{n}", self.run_id)
    }
}

/// (Re)creates the Compose `redpanda` service and waits until its health check
/// passes. Blocks until Compose exits.
///
/// Recreating gives each test binary an empty broker (the service keeps its
/// data on a tmpfs), as on Kafka. Then raises Redpanda's partition limit
/// (`topic_partitions_per_shard`). Test binaries on Redpanda must not run at the same time (`cargo test`
/// runs them one after another).
///
/// # Panics
///
/// If Compose cannot run or the service does not become healthy.
fn start_redpanda() {
    let out = Command::new("docker")
        .args([
            "compose",
            "-f",
            COMPOSE_FILE,
            "--profile",
            "redpanda",
            "up",
            "--detach",
            "--wait",
            "--force-recreate",
            "--quiet-pull",
            "redpanda",
        ])
        .stdin(Stdio::null())
        .output()
        .expect("run docker compose");
    if !out.status.success() {
        let logs = Command::new("docker")
            .args(["logs", REDPANDA_CONTAINER])
            .output()
            .map(|o| {
                format!(
                    "{}{}",
                    String::from_utf8_lossy(&o.stdout),
                    String::from_utf8_lossy(&o.stderr)
                )
            })
            .unwrap_or_default();
        panic!(
            "start Redpanda failed: {}{}\ndocker logs {REDPANDA_CONTAINER}:\n{logs}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Redpanda refuses topics past 1000 partitions per core; one chaos test
    // binary creates about twice that (Kafka has no such limit).
    let out = Command::new("docker")
        .args([
            "exec",
            REDPANDA_CONTAINER,
            "rpk",
            "cluster",
            "config",
            "set",
            "topic_partitions_per_shard",
            REDPANDA_PARTITIONS_PER_CORE,
            "-X",
            &format!("brokers={REDPANDA_BOOTSTRAP}"),
        ])
        .stdin(Stdio::null())
        .output()
        .expect("run docker exec");
    assert!(
        out.status.success(),
        "raise Redpanda partition limit failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Starts one Kafka container with image tag `tag` and waits until it is ready.
///
/// On failure the error text holds the testcontainers error and the
/// container's output. testcontainers does not return the container of a failed
/// start, so its output is captured while it streams (log consumer); a
/// container still present afterwards (for example after a startup timeout) is
/// found through [`ATTEMPT_LABEL`], its `docker logs` appended, and removed.
async fn start_container(tag: &str) -> Result<ContainerAsync<Kafka>, String> {
    let attempt_id = format!(
        "{}-{}",
        std::process::id(),
        NEXT_NAME.fetch_add(1, Ordering::Relaxed)
    );
    let streamed = Arc::new(Mutex::new(String::new()));
    let sink = Arc::clone(&streamed);
    let result = Kafka::default()
        .with_jvm_image()
        .with_tag(tag)
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_label(ATTEMPT_LABEL, attempt_id.as_str())
        .with_log_consumer(move |frame: &LogFrame| {
            let (stream, bytes) = match frame {
                LogFrame::StdOut(b) => ("stdout", b),
                LogFrame::StdErr(b) => ("stderr", b),
            };
            if let Ok(mut out) = sink.lock() {
                out.push_str(&format!("[{stream}] {}", String::from_utf8_lossy(bytes)));
            }
        })
        .start()
        .await;
    let error = match result {
        Ok(container) => return Ok(container),
        Err(e) => e,
    };
    // Let the log stream deliver what the container printed before it died.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut message = format!("image tag {tag}: {error:?}");
    let streamed = streamed.lock().map(|s| s.clone()).unwrap_or_default();
    if !streamed.is_empty() {
        message.push_str("\ncontainer output:\n");
        message.push_str(&streamed);
    }
    for (id, logs) in remove_attempt_containers(&attempt_id) {
        message.push_str(&format!(
            "\nleftover container {id} removed; docker logs:\n{logs}"
        ));
    }
    Err(message)
}

/// Removes containers labelled with `attempt_id` that a failed start left
/// behind, returning each id with its `docker logs` (stdout and stderr). Best
/// effort: needs the `docker` CLI; returns nothing if it is unavailable.
fn remove_attempt_containers(attempt_id: &str) -> Vec<(String, String)> {
    let filter = format!("label={ATTEMPT_LABEL}={attempt_id}");
    let Ok(listing) = Command::new("docker")
        .args(["ps", "-a", "-q", "--filter", &filter])
        .output()
    else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for id in String::from_utf8_lossy(&listing.stdout).split_whitespace() {
        let logs = Command::new("docker")
            .args(["logs", id])
            .output()
            .map(|o| {
                format!(
                    "{}{}",
                    String::from_utf8_lossy(&o.stdout),
                    String::from_utf8_lossy(&o.stderr)
                )
            })
            .unwrap_or_default();
        let _ = Command::new("docker").args(["rm", "-f", id]).output();
        removed.push((id.to_owned(), logs));
    }
    removed
}

/// Starts a detached watcher that removes the container once this process has
/// exited. A fixture kept in a `static` is never dropped, so without it the
/// container would outlive the test run. Best effort: needs `sh` and the
/// `docker` CLI; on failure the container is left running and a warning printed.
pub(crate) fn remove_after_exit(container_id: &str) {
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
        eprintln!("testkit: cannot watch container {container_id} for removal: {e}");
    }
}

/// A broker shut down by [`KafkaFixture::stop_broker`]; started again by
/// [`StoppedBroker::start`] or, failing that, when dropped.
#[must_use = "dropping the guard starts the broker at once"]
pub struct StoppedBroker<'a> {
    fixture: &'a KafkaFixture,
    started: bool,
}

impl StoppedBroker<'_> {
    /// Starts the broker again, on the same address and data, and waits
    /// until it answers. Blocks until then.
    ///
    /// # Panics
    ///
    /// If `docker exec` cannot run or the broker does not answer; the guard
    /// then tries again when it is dropped, as the panic unwinds.
    pub fn start(mut self) {
        if let Err(e) = self.fixture.start_broker() {
            panic!("{e}");
        }
        self.started = true;
    }
}

impl Drop for StoppedBroker<'_> {
    /// Starts the broker unless [`StoppedBroker::start`] succeeded. A failure
    /// is written to standard error, not raised: this runs while a failed
    /// test unwinds.
    fn drop(&mut self) {
        if !self.started
            && let Err(e) = self.fixture.start_broker()
        {
            let _ = writeln!(std::io::stderr().lock(), "{e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_failure_reports_container_logs() {
        let tag = "0.0.0-does-not-exist";
        let failure = start_container(tag)
            .await
            .map(|_| ())
            .expect_err("a non-existent image tag must not start");
        assert!(
            failure.contains(tag),
            "failure text lacks the tag: {failure}"
        );
    }
}
