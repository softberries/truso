//! Connection settings shared by every Kafka client.

use std::fmt;

use rdkafka::ClientConfig;
use truso_storage::StorageError;

/// Environment variable holding the Kafka bootstrap servers.
const BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";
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
    /// Reads the bootstrap servers from `TRUSO_KAFKA_BOOTSTRAP`, with no overrides.
    pub fn from_env() -> Result<Self, StorageError> {
        match std::env::var(BOOTSTRAP_ENV) {
            Ok(v) if !v.trim().is_empty() => Ok(KafkaConfig {
                bootstrap_servers: v,
                overrides: Vec::new(),
            }),
            _ => Err(StorageError::Config(format!("{BOOTSTRAP_ENV} is not set"))),
        }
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
