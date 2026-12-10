//! Connection settings shared by every Kafka client.

use rdkafka::ClientConfig;

use crate::JournalError;

/// Environment variable holding the Kafka bootstrap servers.
const BOOTSTRAP_ENV: &str = "TRUSO_KAFKA_BOOTSTRAP";

/// How to reach the Kafka cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaConfig {
    /// Comma-separated `host:port` list (`bootstrap.servers`).
    pub bootstrap_servers: String,
    /// Extra librdkafka properties (for example security settings). Settings
    /// the journal fixes for correctness are applied after these and win.
    pub overrides: Vec<(String, String)>,
}

impl KafkaConfig {
    /// Reads the bootstrap servers from `TRUSO_KAFKA_BOOTSTRAP`, with no overrides.
    pub fn from_env() -> Result<Self, JournalError> {
        match std::env::var(BOOTSTRAP_ENV) {
            Ok(v) if !v.trim().is_empty() => Ok(KafkaConfig {
                bootstrap_servers: v,
                overrides: Vec::new(),
            }),
            _ => Err(JournalError::Config(format!("{BOOTSTRAP_ENV} is not set"))),
        }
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
