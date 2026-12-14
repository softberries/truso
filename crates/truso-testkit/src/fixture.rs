//! The storage backend integration tests run on, chosen by `TRUSO_TEST_STORAGE`.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use truso_kafka::KafkaStorage;
use truso_storage::Storage;

use crate::KafkaFixture;

/// Environment variable selecting the backend tests run on.
const SELECTOR_ENV: &str = "TRUSO_TEST_STORAGE";
/// Environment variable selecting a node's storage backend.
const NODE_SELECTOR_ENV: &str = "TRUSO_STORAGE";
/// Environment variable holding a Kafka node's bootstrap servers.
const KAFKA_BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";

/// A storage backend tests can run on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    /// Kafka (or Redpanda, by `TRUSO_TEST_BROKER`), through `truso-kafka`.
    Kafka,
}

impl Backend {
    /// The backend's name, as `TRUSO_TEST_STORAGE` and `TRUSO_STORAGE` spell it.
    pub fn name(self) -> &'static str {
        match self {
            Backend::Kafka => "kafka",
        }
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The running backend behind a [`StorageFixture`].
enum Inner {
    Kafka(KafkaFixture),
}

/// The storage backend of a test binary, chosen by `TRUSO_TEST_STORAGE`.
///
/// Starting one is slow: share one per test binary (for example in a
/// `tokio::sync::OnceCell`) and isolate tests with
/// [`StorageFixture::unique_name`].
pub struct StorageFixture {
    inner: Inner,
}

impl StorageFixture {
    /// Starts the backend `TRUSO_TEST_STORAGE` selects: `kafka`, the default
    /// when it is unset, starts a [`KafkaFixture`].
    ///
    /// # Panics
    ///
    /// If `TRUSO_TEST_STORAGE` holds another value (the message names the
    /// accepted values), or the backend does not start.
    pub async fn start() -> StorageFixture {
        match select(std::env::var(SELECTOR_ENV).ok().as_deref()) {
            Backend::Kafka => StorageFixture {
                inner: Inner::Kafka(KafkaFixture::start().await),
            },
        }
    }

    /// The backend tests run on.
    pub fn backend(&self) -> Backend {
        match self.inner {
            Inner::Kafka(_) => Backend::Kafka,
        }
    }

    /// Storage on the backend, with its default settings.
    pub fn storage(&self) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => Arc::new(KafkaStorage::new(k.config())),
        }
    }

    /// Storage on the backend whose [`Storage::max_record_bytes`] is `bytes`.
    /// Kafka: the clients' `message.max.bytes`; the topics keep their limit.
    pub fn storage_with_record_limit(&self, bytes: usize) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => {
                let mut cfg = k.config();
                cfg.overrides
                    .push(("message.max.bytes".into(), bytes.to_string()));
                Arc::new(KafkaStorage::new(cfg))
            }
        }
    }

    /// Storage on the backend on which a node that stops calling
    /// [`truso_storage::CommandSource::next`] is taken for gone after
    /// `timeout`, so its partitions move sooner than by default. Kafka: the
    /// consumer group's `session.timeout.ms` (the broker's minimum is 6 s).
    pub fn storage_with_liveness_timeout(&self, timeout: Duration) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => {
                let mut cfg = k.config();
                cfg.overrides
                    .push(("session.timeout.ms".into(), timeout.as_millis().to_string()));
                Arc::new(KafkaStorage::new(cfg))
            }
        }
    }

    /// A name no other call on this fixture returns, valid as an agent type
    /// name: `<prefix>-<run>-<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        match &self.inner {
            Inner::Kafka(k) => k.unique_name(prefix),
        }
    }

    /// The environment a node process needs to reach this backend:
    /// `TRUSO_STORAGE` naming it, and its address (Kafka:
    /// `TRUSO_KAFKA_BOOTSTRAP`; client overrides are not passed on).
    pub fn node_env(&self) -> Vec<(String, String)> {
        match &self.inner {
            Inner::Kafka(k) => kafka_node_env(&k.config().bootstrap_servers),
        }
    }

    /// The Kafka fixture, for tests that need Kafka itself; `None` on another backend.
    pub fn kafka(&self) -> Option<&KafkaFixture> {
        match &self.inner {
            Inner::Kafka(k) => Some(k),
        }
    }
}

/// Whether a test that needs `backend` must return early: prints
/// `skipped on <backend>: <why>` and returns `true` if the fixture runs
/// another backend, else returns `false`.
pub fn skip_unless(fixture: &StorageFixture, backend: Backend, why: &str) -> bool {
    let running = fixture.backend();
    if running == backend {
        return false;
    }
    println!("skipped on {running}: {why}");
    true
}

/// The backend a value of `TRUSO_TEST_STORAGE` selects; `None` (unset) is Kafka.
///
/// # Panics
///
/// If the value names no backend; the message lists the accepted values.
fn select(value: Option<&str>) -> Backend {
    match value {
        None | Some("kafka") => Backend::Kafka,
        Some(other) => panic!("{SELECTOR_ENV}={other}: expected `kafka`"),
    }
}

/// The environment a node process needs to reach a Kafka at `bootstrap_servers`.
pub(crate) fn kafka_node_env(bootstrap_servers: &str) -> Vec<(String, String)> {
    vec![
        (
            NODE_SELECTOR_ENV.to_owned(),
            Backend::Kafka.name().to_owned(),
        ),
        (KAFKA_BOOTSTRAP_ENV.to_owned(), bootstrap_servers.to_owned()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unset_selector_is_kafka() {
        assert_eq!(select(None), Backend::Kafka);
        assert_eq!(select(Some("kafka")), Backend::Kafka);
    }

    #[test]
    #[should_panic(expected = "kafka")]
    fn unknown_selector_panics_with_the_accepted_values() {
        select(Some("mongodb"));
    }

    #[test]
    fn node_env_names_the_backend() {
        let env = kafka_node_env("127.0.0.1:9092");
        let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("TRUSO_STORAGE"), Some("kafka"));
        assert_eq!(get("TRUSO_KAFKA_BOOTSTRAP"), Some("127.0.0.1:9092"));
    }
}
