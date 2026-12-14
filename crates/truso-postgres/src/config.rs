//! How to reach the database, and the limits the backend applies.

use std::fmt;
use std::time::Duration;

use truso_storage::StorageError;

use crate::{LIVENESS_TIMEOUT, MAX_RECORD_BYTES};

/// Environment variable holding the database URL.
const URL_ENV: &str = "TRUSO_POSTGRES_URL";
/// Environment variable holding the schema name.
const SCHEMA_ENV: &str = "TRUSO_POSTGRES_SCHEMA";
/// Environment variable holding the liveness timeout, in milliseconds.
const LIVENESS_ENV: &str = "TRUSO_LIVENESS_TIMEOUT_MS";
/// Schema used when none is configured.
const DEFAULT_SCHEMA: &str = "truso";
/// Connections in the pool when not configured.
const DEFAULT_MAX_CONNECTIONS: u32 = 16;
/// What `Debug` prints in place of the URL.
const REDACTED: &str = "<redacted>";

/// How to reach the PostgreSQL database, and the backend's limits.
///
/// Its `Debug` output never shows the URL, which may hold a password.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresConfig {
    /// Connection URL, `postgres://user:password@host:port/database?...`.
    pub url: String,
    /// Schema holding the tables; must match `[a-z_][a-z0-9_]*`, at most 63
    /// bytes. Default `truso`.
    pub schema: String,
    /// Most connections the pool opens. Default 16.
    pub max_connections: u32,
    /// Largest record (key, payload and headers together) stored. Default
    /// [`MAX_RECORD_BYTES`].
    pub max_record_bytes: usize,
    /// How long a member stays alive without a heartbeat, and how long a
    /// statement waits for a pooled connection. Default [`LIVENESS_TIMEOUT`].
    pub liveness_timeout: Duration,
}

impl PostgresConfig {
    /// A configuration of `url` with every other setting at its default.
    pub fn new(url: impl Into<String>) -> Self {
        PostgresConfig {
            url: url.into(),
            schema: DEFAULT_SCHEMA.to_owned(),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            max_record_bytes: MAX_RECORD_BYTES,
            liveness_timeout: LIVENESS_TIMEOUT,
        }
    }

    /// Reads `TRUSO_POSTGRES_URL` (required), `TRUSO_POSTGRES_SCHEMA`
    /// (default `truso`) and `TRUSO_LIVENESS_TIMEOUT_MS` (default
    /// [`LIVENESS_TIMEOUT`]); every other setting is at its default.
    pub fn from_env() -> Result<Self, StorageError> {
        let url = match std::env::var(URL_ENV) {
            Ok(v) if !v.trim().is_empty() => v,
            _ => return Err(StorageError::Config(format!("{URL_ENV} is not set"))),
        };
        let mut cfg = PostgresConfig::new(url);
        if let Ok(schema) = std::env::var(SCHEMA_ENV) {
            cfg.schema = schema;
        }
        if let Ok(ms) = std::env::var(LIVENESS_ENV) {
            let ms: u64 = ms.trim().parse().map_err(|_| {
                StorageError::Config(format!("{LIVENESS_ENV}={ms}: expected milliseconds"))
            })?;
            cfg.liveness_timeout = Duration::from_millis(ms);
        }
        Ok(cfg)
    }
}

impl fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("url", &REDACTED)
            .field("schema", &self.schema)
            .field("max_connections", &self.max_connections)
            .field("max_record_bytes", &self.max_record_bytes)
            .field("liveness_timeout", &self.liveness_timeout)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let cfg = PostgresConfig::new("postgres://h/db");
        assert_eq!(cfg.schema, "truso");
        assert_eq!(cfg.max_connections, 16);
        assert_eq!(cfg.max_record_bytes, 16 * 1024 * 1024);
        assert_eq!(cfg.liveness_timeout, Duration::from_secs(10));
    }

    #[test]
    fn debug_redacts_the_url() {
        let cfg = PostgresConfig::new("postgres://u:hunter2@db.example:5432/x");
        for out in [format!("{cfg:?}"), format!("{cfg:#?}")] {
            assert!(!out.contains("hunter2"), "{out}");
            assert!(!out.contains("db.example"), "{out}");
            assert!(out.contains(REDACTED), "{out}");
            assert!(out.contains("truso"), "{out}");
        }
    }
}
