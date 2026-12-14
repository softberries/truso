//! Selects a Truso storage backend by name: `kafka` (`truso-kafka`) or
//! `postgres` (`truso-postgres`).
//!
//! Binaries name this crate, not a backend: [`from_env`] reads the backend
//! from `TRUSO_STORAGE` (default `kafka`) and its settings from the
//! backend's own variables:
//!
//! - `kafka`: `TRUSO_KAFKA_BOOTSTRAP` (required) and
//!   `TRUSO_LIVENESS_TIMEOUT_MS` (the consumer group's `session.timeout.ms`).
//! - `postgres`: `TRUSO_POSTGRES_URL` (required), `TRUSO_POSTGRES_SCHEMA`
//!   (default `truso`) and `TRUSO_LIVENESS_TIMEOUT_MS`.
//!
//! No error names a database URL.

use std::sync::Arc;

use truso_kafka::{KafkaConfig, KafkaStorage};
use truso_postgres::{PostgresConfig, PostgresStorage};
use truso_storage::{Storage, StorageError};

/// The backend names, the default (`kafka`, used when `TRUSO_STORAGE` is
/// unset) first.
pub const BACKENDS: [&str; 2] = ["kafka", "postgres"];

/// Environment variable naming the backend.
const SELECTOR_ENV: &str = "TRUSO_STORAGE";

/// The storage `TRUSO_STORAGE` names (unset: `kafka`), configured from the
/// backend's own environment variables; see [`by_name`].
pub async fn from_env() -> Result<Arc<dyn Storage>, StorageError> {
    from_vars(env_var).await
}

/// The storage of backend `name`, configured by the backend's own
/// `from_env`: Kafka's connects nothing until used, PostgreSQL's opens a
/// connection now.
///
/// Fails with [`StorageError::Config`] if `name` is none of [`BACKENDS`]
/// (the message names the accepted values) or the backend's settings are
/// missing or invalid, and with the backend's error if it cannot connect.
pub async fn by_name(name: &str) -> Result<Arc<dyn Storage>, StorageError> {
    build(name, env_var).await
}

/// As [`from_env`], with every variable, `TRUSO_STORAGE` included, read
/// through `var` instead of the process environment: for a binary whose
/// command-line options stand in for some of them.
pub async fn from_vars(
    var: impl Fn(&str) -> Option<String>,
) -> Result<Arc<dyn Storage>, StorageError> {
    let name = var(SELECTOR_ENV);
    build(select(name.as_deref()), var).await
}

/// A variable of the process environment; unset or not Unicode is `None`.
fn env_var(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

/// The backend name a value of `TRUSO_STORAGE` selects: unset is the first
/// of [`BACKENDS`]; anything else is passed on as given, to be checked by
/// [`build`].
fn select(value: Option<&str>) -> &str {
    value.unwrap_or(BACKENDS[0])
}

/// The storage of backend `name`, configured through `var`.
async fn build(
    name: &str,
    var: impl Fn(&str) -> Option<String>,
) -> Result<Arc<dyn Storage>, StorageError> {
    match name {
        "kafka" => Ok(Arc::new(KafkaStorage::new(KafkaConfig::from_vars(var)?))),
        "postgres" => {
            let cfg = PostgresConfig::from_vars(var)?;
            Ok(Arc::new(PostgresStorage::connect(cfg).await?))
        }
        other => {
            let accepted: Vec<String> = BACKENDS.iter().map(|b| format!("`{b}`")).collect();
            Err(StorageError::Config(format!(
                "unknown storage backend `{other}` ({SELECTOR_ENV}): expected one of {}",
                accepted.join(", ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lookup of the given variables only.
    fn vars(set: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let set: Vec<(String, String)> = set
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |key| set.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
    }

    fn config_error(r: Result<Arc<dyn Storage>, StorageError>) -> String {
        match r {
            Err(StorageError::Config(msg)) => msg,
            Err(e) => panic!("expected a Config error, got {e:?}"),
            Ok(_) => panic!("expected a Config error, got a storage"),
        }
    }

    #[test]
    fn default_is_kafka() {
        assert_eq!(select(None), "kafka");
        assert_eq!(select(None), BACKENDS[0]);
        assert_eq!(select(Some("postgres")), "postgres");
    }

    #[tokio::test]
    async fn unknown_backend_is_a_config_error() {
        for name in ["mongodb", "", "Kafka"] {
            let msg = config_error(by_name(name).await);
            assert!(msg.contains(&format!("`{name}`")), "{msg}");
            assert!(msg.contains("`kafka`, `postgres`"), "{msg}");
        }
    }

    #[tokio::test]
    async fn every_backend_is_accepted_by_name() {
        // Unknown names are refused before any setting is read; a known one
        // gets as far as its own settings.
        let msg = config_error(from_vars(vars(&[("TRUSO_STORAGE", "kafka")])).await);
        assert!(msg.contains("TRUSO_KAFKA_BOOTSTRAP"), "{msg}");
        let msg = config_error(from_vars(vars(&[("TRUSO_STORAGE", "postgres")])).await);
        assert!(msg.contains("TRUSO_POSTGRES_URL"), "{msg}");
    }

    #[tokio::test]
    async fn unset_selector_is_kafka() {
        let msg = config_error(from_vars(vars(&[("TRUSO_POSTGRES_URL", "x")])).await);
        assert!(msg.contains("TRUSO_KAFKA_BOOTSTRAP"), "{msg}");
        let kafka = from_vars(vars(&[("TRUSO_KAFKA_BOOTSTRAP", "127.0.0.1:1")])).await;
        assert!(kafka.is_ok());
    }

    #[tokio::test]
    async fn zero_or_unparsable_liveness_timeout_is_a_config_error() {
        for backend in BACKENDS {
            for value in ["0", "ten", "-5"] {
                let r = from_vars(vars(&[
                    ("TRUSO_STORAGE", backend),
                    ("TRUSO_KAFKA_BOOTSTRAP", "127.0.0.1:1"),
                    ("TRUSO_POSTGRES_URL", "postgres://u:pw@127.0.0.1:1/db"),
                    ("TRUSO_LIVENESS_TIMEOUT_MS", value),
                ]))
                .await;
                let msg = config_error(r);
                assert!(!msg.contains("pw@"), "{msg}");
            }
        }
    }

    #[tokio::test]
    async fn a_bad_postgres_url_is_not_echoed() {
        let msg = config_error(
            from_vars(vars(&[
                ("TRUSO_STORAGE", "postgres"),
                (
                    "TRUSO_POSTGRES_URL",
                    "postgres://u:hunter2@db.example:port/x",
                ),
            ]))
            .await,
        );
        assert!(!msg.contains("hunter2"), "{msg}");
        assert!(!msg.contains("db.example"), "{msg}");
    }
}
