//! The storage backend integration tests run on, chosen by `TRUSO_TEST_STORAGE`.

use std::fmt;
use std::io::Write;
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
    /// Every backend, the default ([`Backend::Kafka`]) first.
    pub const ALL: [Backend; 1] = [Backend::Kafka];

    /// The backend's name, as `TRUSO_TEST_STORAGE` and `TRUSO_STORAGE` spell it.
    pub fn name(self) -> &'static str {
        match self {
            Backend::Kafka => "kafka",
        }
    }

    /// The backend named `name`, if any.
    pub fn from_name(name: &str) -> Option<Backend> {
        Backend::ALL.into_iter().find(|b| b.name() == name)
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

    /// A new storage instance on the backend, with its default settings.
    ///
    /// Every call builds a new instance with clients of its own (Kafka: its
    /// own producers, consumers and owner-map publisher), sharing nothing
    /// with instances returned before. Give each node of a test its own, as
    /// each node process of a real cluster has; clients and readers of one
    /// test may share one.
    pub fn storage(&self) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => Arc::new(KafkaStorage::new(k.config())),
        }
    }

    /// A new storage instance on the backend whose
    /// [`Storage::max_record_bytes`] is `bytes`; a new instance on every
    /// call, as [`StorageFixture::storage`]. Kafka: the clients'
    /// `message.max.bytes`; the topics keep their limit.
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

    /// A new storage instance on the backend on which a node that stops
    /// calling [`truso_storage::CommandSource::next`] is taken for gone after
    /// `timeout`, so its partitions move sooner than by default; a new
    /// instance on every call, as [`StorageFixture::storage`]. Kafka: the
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

/// Whether a test that needs `backend` must return early: writes
/// `skipped on <backend>: <why>` to standard error and returns `true` if the
/// fixture runs another backend, else returns `false`.
///
/// The line goes to the process's standard error, not through the test
/// harness's captured output, so a normal `cargo test` run shows it next to
/// the test's `ok`.
pub fn skip_unless(fixture: &StorageFixture, backend: Backend, why: &str) -> bool {
    let running = fixture.backend();
    if running == backend {
        return false;
    }
    // A failed write only loses the notice; the test is skipped either way.
    let _ = writeln!(std::io::stderr().lock(), "skipped on {running}: {why}");
    true
}

/// The backend a value of `TRUSO_TEST_STORAGE` selects; `None` (unset) is
/// the first of [`Backend::ALL`].
///
/// # Panics
///
/// If the value names no backend; the message lists the accepted values.
fn select(value: Option<&str>) -> Backend {
    let Some(value) = value else {
        return Backend::ALL[0];
    };
    Backend::from_name(value).unwrap_or_else(|| {
        let accepted: Vec<String> = Backend::ALL.iter().map(|b| format!("`{b}`")).collect();
        panic!(
            "{SELECTOR_ENV}={value}: expected one of {}",
            accepted.join(", ")
        )
    })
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
    #[should_panic(expected = "expected one of `kafka`")]
    fn unknown_selector_panics_with_the_accepted_values() {
        select(Some("mongodb"));
    }

    #[test]
    fn every_backend_is_selected_by_its_name() {
        for backend in Backend::ALL {
            assert_eq!(select(Some(backend.name())), backend);
            assert_eq!(Backend::from_name(backend.name()), Some(backend));
        }
        assert_eq!(Backend::from_name("postgres"), None);
    }

    #[test]
    fn node_env_names_the_backend() {
        let env = kafka_node_env("127.0.0.1:9092");
        let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("TRUSO_STORAGE"), Some("kafka"));
        assert_eq!(get("TRUSO_KAFKA_BOOTSTRAP"), Some("127.0.0.1:9092"));
    }
}
