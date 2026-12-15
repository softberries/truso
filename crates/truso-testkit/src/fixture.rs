//! The storage backend integration tests run on, chosen by `TRUSO_TEST_STORAGE`.

use std::fmt;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use truso_kafka::{KafkaConfig, KafkaStorage};
use truso_postgres::{PostgresConfig, PostgresStorage};
use truso_storage::Storage;

use crate::{KafkaFixture, PostgresFixture};

/// Environment variable selecting the backend tests run on.
const SELECTOR_ENV: &str = "TRUSO_TEST_STORAGE";
/// Environment variable selecting a node's storage backend.
const NODE_SELECTOR_ENV: &str = "TRUSO_STORAGE";
/// Environment variable holding a Kafka node's bootstrap servers.
const KAFKA_BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";
/// Environment variable holding a PostgreSQL node's database URL.
const POSTGRES_URL_ENV: &str = "TRUSO_POSTGRES_URL";
/// Connections of each PostgreSQL storage instance's pool
/// ([`PostgresConfig::max_connections`]). Every [`StorageFixture::storage`]
/// call makes a pool of its own against one server, and a test binary runs
/// its tests in parallel: with the default size, the pools together exceed
/// the server's `max_connections` (100). A storage instance runs one
/// statement at a time per task (membership heartbeat, command poll,
/// commit, sends), each short, so a few connections serve it; a statement
/// waits for a free one.
const POSTGRES_POOL_CONNECTIONS: u32 = 2;

/// A storage backend tests can run on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    /// Kafka (or Redpanda, by `TRUSO_TEST_BROKER`), through `truso-kafka`.
    Kafka,
    /// PostgreSQL (image tag by `TRUSO_TEST_POSTGRES_TAG`), through
    /// `truso-postgres`.
    Postgres,
}

impl Backend {
    /// Every backend, the default ([`Backend::Kafka`]) first.
    pub const ALL: [Backend; 2] = [Backend::Kafka, Backend::Postgres];

    /// The backend's name, as `TRUSO_TEST_STORAGE` and `TRUSO_STORAGE` spell it.
    pub fn name(self) -> &'static str {
        match self {
            Backend::Kafka => "kafka",
            Backend::Postgres => "postgres",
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
    /// Boxed: the container handle is far larger than the Kafka fixture.
    Postgres(Box<PostgresFixture>),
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
    /// Starts the backend `TRUSO_TEST_STORAGE` selects, and only that one:
    /// `kafka`, the default when it is unset, starts a [`KafkaFixture`];
    /// `postgres` a [`PostgresFixture`].
    ///
    /// # Panics
    ///
    /// If `TRUSO_TEST_STORAGE` holds another value (the message names the
    /// accepted values), or the backend does not start.
    pub async fn start() -> StorageFixture {
        let inner = match select(std::env::var(SELECTOR_ENV).ok().as_deref()) {
            Backend::Kafka => Inner::Kafka(KafkaFixture::start().await),
            Backend::Postgres => Inner::Postgres(Box::new(PostgresFixture::start().await)),
        };
        StorageFixture { inner }
    }

    /// The backend tests run on.
    pub fn backend(&self) -> Backend {
        match self.inner {
            Inner::Kafka(_) => Backend::Kafka,
            Inner::Postgres(_) => Backend::Postgres,
        }
    }

    /// A new storage instance on the backend, with its default settings.
    ///
    /// Every call builds a new instance with clients of its own (Kafka: its
    /// own producers, consumers and owner-map publisher; PostgreSQL: its own
    /// connection pool of 2 connections, so that the instances of a test
    /// binary stay under the server's `max_connections`, in the default
    /// schema `truso`), sharing nothing with instances returned before. Give each node of a test its own, as
    /// each node process of a real cluster has; clients and readers of one
    /// test may share one.
    ///
    /// PostgreSQL's pool connects on first use; an unreachable server fails
    /// that use, not this call.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime, on PostgreSQL.
    pub fn storage(&self) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => kafka_storage(k.config()),
            Inner::Postgres(p) => postgres_storage(p.config()),
        }
    }

    /// A new storage instance on the backend whose
    /// [`Storage::max_record_bytes`] is `bytes`; a new instance on every
    /// call, as [`StorageFixture::storage`]. Kafka: the clients'
    /// `message.max.bytes`; the topics keep their limit. PostgreSQL:
    /// [`PostgresConfig::max_record_bytes`].
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime, on PostgreSQL.
    pub fn storage_with_record_limit(&self, bytes: usize) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => {
                let mut cfg = k.config();
                cfg.overrides
                    .push(("message.max.bytes".into(), bytes.to_string()));
                kafka_storage(cfg)
            }
            Inner::Postgres(p) => {
                let mut cfg = p.config();
                cfg.max_record_bytes = bytes;
                postgres_storage(cfg)
            }
        }
    }

    /// A new storage instance on the backend on which a node that stops
    /// calling [`truso_storage::CommandSource::next`] is taken for gone after
    /// `timeout`, so its partitions move sooner than by default; a new
    /// instance on every call, as [`StorageFixture::storage`]. Kafka: the
    /// consumer group's `session.timeout.ms` (the broker's minimum is 6 s).
    /// PostgreSQL: [`PostgresConfig::liveness_timeout`], with the heartbeat
    /// interval at most a third of it, as [`PostgresConfig::from_env`] sets it.
    ///
    /// # Panics
    ///
    /// On PostgreSQL: outside a Tokio runtime, or if `timeout` is zero.
    pub fn storage_with_liveness_timeout(&self, timeout: Duration) -> Arc<dyn Storage> {
        match &self.inner {
            Inner::Kafka(k) => {
                let mut cfg = k.config();
                cfg.overrides
                    .push(("session.timeout.ms".into(), timeout.as_millis().to_string()));
                kafka_storage(cfg)
            }
            Inner::Postgres(p) => {
                let mut cfg = p.config();
                cfg.liveness_timeout = timeout;
                // As `PostgresConfig::from_env` derives it.
                cfg.heartbeat_interval = cfg.heartbeat_interval.min(timeout / 3);
                postgres_storage(cfg)
            }
        }
    }

    /// A name no other call on this fixture returns, valid as an agent type
    /// name: Kafka `<prefix>-<run>-<n>`, PostgreSQL `<prefix>_<run>_<n>`.
    pub fn unique_name(&self, prefix: &str) -> String {
        match &self.inner {
            Inner::Kafka(k) => k.unique_name(prefix),
            Inner::Postgres(p) => p.unique_name(prefix),
        }
    }

    /// The environment a node process needs to reach this backend:
    /// `TRUSO_STORAGE` naming it, and its address (Kafka:
    /// `TRUSO_KAFKA_BOOTSTRAP`, client overrides are not passed on;
    /// PostgreSQL: `TRUSO_POSTGRES_URL`, with the container's credentials,
    /// and the default schema). Do not print the PostgreSQL URL.
    pub fn node_env(&self) -> Vec<(String, String)> {
        match &self.inner {
            Inner::Kafka(k) => kafka_node_env(&k.config().bootstrap_servers),
            Inner::Postgres(p) => postgres_node_env(p.url()),
        }
    }

    /// The Kafka fixture, for tests that need Kafka itself; `None` on another backend.
    pub fn kafka(&self) -> Option<&KafkaFixture> {
        match &self.inner {
            Inner::Kafka(k) => Some(k),
            Inner::Postgres(_) => None,
        }
    }

    /// The PostgreSQL fixture, for tests that need PostgreSQL itself; `None`
    /// on another backend.
    pub fn postgres(&self) -> Option<&PostgresFixture> {
        match &self.inner {
            Inner::Postgres(p) => Some(p),
            Inner::Kafka(_) => None,
        }
    }
}

/// A new Kafka storage instance of `cfg`.
fn kafka_storage(cfg: KafkaConfig) -> Arc<dyn Storage> {
    Arc::new(KafkaStorage::new(cfg))
}

/// A new PostgreSQL storage instance of `cfg`, with a pool of its own of
/// [`POSTGRES_POOL_CONNECTIONS`] connections that connects on first use
/// ([`PostgresStorage::connect_lazy`]).
///
/// # Panics
///
/// If `cfg` is invalid (the message does not name the URL), or outside a
/// Tokio runtime.
fn postgres_storage(mut cfg: PostgresConfig) -> Arc<dyn Storage> {
    cfg.max_connections = POSTGRES_POOL_CONNECTIONS;
    Arc::new(
        PostgresStorage::connect_lazy(cfg)
            .unwrap_or_else(|e| panic!("PostgreSQL storage settings: {e}")),
    )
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
    node_env(Backend::Kafka, KAFKA_BOOTSTRAP_ENV, bootstrap_servers)
}

/// The environment a node process needs to reach a PostgreSQL at `url`, in
/// the default schema.
fn postgres_node_env(url: &str) -> Vec<(String, String)> {
    node_env(Backend::Postgres, POSTGRES_URL_ENV, url)
}

/// `TRUSO_STORAGE` naming `backend`, and the variable `address_env` holding `address`.
fn node_env(backend: Backend, address_env: &str, address: &str) -> Vec<(String, String)> {
    vec![
        (NODE_SELECTOR_ENV.to_owned(), backend.name().to_owned()),
        (address_env.to_owned(), address.to_owned()),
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
        let names: Vec<&str> = Backend::ALL.iter().map(|b| b.name()).collect();
        assert_eq!(names, ["kafka", "postgres"]);
        assert_eq!(
            select(Some("postgres")).name(),
            "postgres",
            "TRUSO_TEST_STORAGE=postgres selects PostgreSQL"
        );
        assert_eq!(Backend::from_name("mongodb"), None);
    }

    #[test]
    fn node_env_names_the_backend() {
        let env = kafka_node_env("127.0.0.1:9092");
        let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("TRUSO_STORAGE"), Some("kafka"));
        assert_eq!(get("TRUSO_KAFKA_BOOTSTRAP"), Some("127.0.0.1:9092"));
        assert_eq!(env.len(), 2);

        let env = postgres_node_env("postgres://u:p@127.0.0.1:5/db");
        let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("TRUSO_STORAGE"), Some("postgres"));
        assert_eq!(
            get("TRUSO_POSTGRES_URL"),
            Some("postgres://u:p@127.0.0.1:5/db")
        );
        assert_eq!(env.len(), 2);
    }
}
