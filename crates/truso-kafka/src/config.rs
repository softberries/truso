//! Connection settings shared by every Kafka client.

use std::fmt;

use rdkafka::ClientConfig;
use truso_storage::StorageError;

/// Environment variable holding the Kafka bootstrap servers.
const BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";
/// Environment variable holding the liveness timeout, in milliseconds.
const LIVENESS_ENV: &str = "TRUSO_LIVENESS_TIMEOUT_MS";
/// The librdkafka property the liveness timeout sets.
const SESSION_TIMEOUT: &str = "session.timeout.ms";
/// The client's `message.max.bytes` if not overridden (librdkafka's default).
const DEFAULT_MESSAGE_MAX_BYTES: usize = 1_000_000;
/// What `Debug` prints in place of an override value.
const REDACTED: &str = "<redacted>";

/// How to reach the Kafka cluster.
///
/// Its `Debug` output names the override keys but never their values, which
/// may be secrets such as `sasl.password`.
#[derive(Clone, PartialEq, Eq)]
pub struct KafkaConfig {
    /// Comma-separated `host:port` list (`bootstrap.servers`).
    pub bootstrap_servers: String,
    /// Extra librdkafka properties (for example security settings). Settings
    /// the journal fixes for correctness are applied after these and win.
    pub overrides: Vec<(String, String)>,
}

impl KafkaConfig {
    /// Reads the bootstrap servers from `TRUSO_KAFKA_BOOTSTRAP` (required)
    /// and, if `TRUSO_LIVENESS_TIMEOUT_MS` is set, makes it the consumer
    /// group's `session.timeout.ms` (how long the broker waits for a
    /// heartbeat before it takes a member for gone; it must be positive).
    /// Overrides added to the result afterwards are applied later and win,
    /// a `session.timeout.ms` among them.
    pub fn from_env() -> Result<Self, StorageError> {
        Self::from_vars(|key| std::env::var(key).ok())
    }

    /// As [`KafkaConfig::from_env`], with the variables read through `var`
    /// instead of the process environment.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self, StorageError> {
        let bootstrap_servers = match var(BOOTSTRAP_ENV) {
            Some(v) if !v.trim().is_empty() => v,
            _ => return Err(StorageError::Config(format!("{BOOTSTRAP_ENV} is not set"))),
        };
        let mut overrides = Vec::new();
        if let Some(ms) = var(LIVENESS_ENV) {
            match ms.trim().parse::<u64>() {
                Ok(n) if n > 0 => overrides.push((SESSION_TIMEOUT.to_owned(), n.to_string())),
                _ => {
                    return Err(StorageError::Config(format!(
                        "{LIVENESS_ENV}={ms}: expected a positive number of milliseconds"
                    )));
                }
            }
        }
        Ok(KafkaConfig {
            bootstrap_servers,
            overrides,
        })
    }

    /// The largest record the clients send: the last `message.max.bytes`
    /// override, else librdkafka's default.
    pub(crate) fn max_record_bytes(&self) -> usize {
        self.overrides
            .iter()
            .rev()
            .find(|(k, _)| k == "message.max.bytes")
            .and_then(|(_, v)| v.trim().parse().ok())
            .unwrap_or(DEFAULT_MESSAGE_MAX_BYTES)
    }

    /// Base client configuration: bootstrap servers, then the overrides.
    pub(crate) fn client_config(&self) -> ClientConfig {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", &self.bootstrap_servers);
        for (k, v) in &self.overrides {
            c.set(k, v);
        }
        c
    }
}

impl fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let overrides: Vec<(&str, &str)> = self
            .overrides
            .iter()
            .map(|(k, _)| (k.as_str(), REDACTED))
            .collect();
        f.debug_struct("KafkaConfig")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("overrides", &overrides)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lookup of the given variables only.
    fn vars<'a>(set: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        |key| {
            set.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_owned())
        }
    }

    #[test]
    fn liveness_timeout_sets_the_session_timeout() {
        let cfg = KafkaConfig::from_vars(vars(&[
            ("TRUSO_KAFKA_BOOTSTRAP", "b:9092"),
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
        ]))
        .unwrap();
        assert_eq!(cfg.bootstrap_servers, "b:9092");
        assert_eq!(
            cfg.overrides,
            vec![("session.timeout.ms".to_owned(), "6000".to_owned())]
        );
        let cfg = KafkaConfig::from_vars(vars(&[("TRUSO_KAFKA_BOOTSTRAP", "b:9092")])).unwrap();
        assert!(cfg.overrides.is_empty());
    }

    #[test]
    fn a_later_override_of_the_session_timeout_wins() {
        let mut cfg = KafkaConfig::from_vars(vars(&[
            ("TRUSO_KAFKA_BOOTSTRAP", "b:9092"),
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
        ]))
        .unwrap();
        cfg.overrides
            .push(("session.timeout.ms".into(), "7000".into()));
        assert_eq!(cfg.client_config().get("session.timeout.ms"), Some("7000"));
    }

    #[test]
    fn zero_or_unparsable_liveness_timeout_is_a_config_error() {
        for value in ["0", "", "ten", "-1", "1.5"] {
            let r = KafkaConfig::from_vars(vars(&[
                ("TRUSO_KAFKA_BOOTSTRAP", "b:9092"),
                ("TRUSO_LIVENESS_TIMEOUT_MS", value),
            ]));
            assert!(matches!(r, Err(StorageError::Config(_))), "{value}: {r:?}");
        }
    }

    #[test]
    fn missing_bootstrap_is_a_config_error_naming_the_variable() {
        for set in [&[][..], &[("TRUSO_KAFKA_BOOTSTRAP", " ")][..]] {
            match KafkaConfig::from_vars(vars(set)) {
                Err(StorageError::Config(msg)) => {
                    assert!(msg.contains("TRUSO_KAFKA_BOOTSTRAP"), "{msg}")
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn debug_shows_override_keys_but_redacts_their_values() {
        let cfg = KafkaConfig {
            bootstrap_servers: "broker:9092".into(),
            overrides: vec![
                ("sasl.password".into(), "hunter2".into()),
                ("security.protocol".into(), "SASL_SSL".into()),
            ],
        };
        let out = format!("{cfg:?}");
        assert!(out.contains("broker:9092"), "{out}");
        assert!(out.contains("sasl.password"), "{out}");
        assert!(out.contains("security.protocol"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        assert!(!out.contains("SASL_SSL"), "{out}");
        assert_eq!(out.matches(REDACTED).count(), 2, "{out}");
        assert!(!format!("{cfg:#?}").contains("hunter2"));
    }
}
