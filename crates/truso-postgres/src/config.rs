//! How to reach the database, and the limits the backend applies.

use std::fmt;
use std::time::Duration;

use truso_storage::StorageError;

use crate::{
    HEARTBEAT_INTERVAL, LIVENESS_TIMEOUT, MAX_POLL_GAP, MAX_RECORD_BYTES, MIN_LIVENESS_TIMEOUT,
    POLL_INTERVAL,
};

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
    /// How long a member stays alive without a heartbeat, on the database
    /// clock, and how long a statement waits for a pooled connection.
    /// Default [`LIVENESS_TIMEOUT`]; must be at least
    /// [`MIN_LIVENESS_TIMEOUT`] and above
    /// [`PostgresConfig::heartbeat_interval`], and should be several times
    /// it.
    pub liveness_timeout: Duration,
    /// How often a command source's member heartbeats. Default
    /// [`HEARTBEAT_INTERVAL`] ([`PostgresConfig::from_env`]: at most a
    /// third of the liveness timeout); must be positive and below
    /// [`PostgresConfig::liveness_timeout`].
    pub heartbeat_interval: Duration,
    /// A command source whose `next` has not been called for this long
    /// leaves (its member row is deleted, its partitions are revoked) until
    /// `next` is called again. Default [`MAX_POLL_GAP`]; must be positive.
    pub max_poll_gap: Duration,
    /// How long a waiting command or output source sleeps between polls
    /// when no notification wakes it earlier. Default [`POLL_INTERVAL`];
    /// must be positive.
    pub poll_interval: Duration,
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
            heartbeat_interval: HEARTBEAT_INTERVAL,
            max_poll_gap: MAX_POLL_GAP,
            poll_interval: POLL_INTERVAL,
        }
    }

    /// Reads `TRUSO_POSTGRES_URL` (required), `TRUSO_POSTGRES_SCHEMA`
    /// (default `truso`) and `TRUSO_LIVENESS_TIMEOUT_MS` (default
    /// [`LIVENESS_TIMEOUT`], must be positive), and sets the heartbeat
    /// interval to the lower of [`HEARTBEAT_INTERVAL`] and a third of the
    /// liveness timeout; every other setting is at its default.
    pub fn from_env() -> Result<Self, StorageError> {
        Self::from_vars(|key| std::env::var(key).ok())
    }

    /// As [`PostgresConfig::from_env`], with the variables read through
    /// `var` instead of the process environment.
    pub fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self, StorageError> {
        let url = match var(URL_ENV) {
            Some(v) if !v.trim().is_empty() => v,
            _ => return Err(StorageError::Config(format!("{URL_ENV} is not set"))),
        };
        let mut cfg = PostgresConfig::new(url);
        if let Some(schema) = var(SCHEMA_ENV) {
            cfg.schema = schema;
        }
        if let Some(ms) = var(LIVENESS_ENV) {
            let ms: u64 = ms.trim().parse().map_err(|_| {
                StorageError::Config(format!("{LIVENESS_ENV}={ms}: expected milliseconds"))
            })?;
            cfg.liveness_timeout = Duration::from_millis(ms);
        }
        cfg.heartbeat_interval = HEARTBEAT_INTERVAL.min(cfg.liveness_timeout / 3);
        cfg.validate()?;
        Ok(cfg)
    }

    /// Checks the durations: each must be positive, the liveness timeout at
    /// least [`MIN_LIVENESS_TIMEOUT`], and the heartbeat interval below the
    /// liveness timeout. A zero liveness timeout would
    /// disable the pool's acquire timeout and declare every member dead at
    /// once; a heartbeat interval at or above it would let every member
    /// look dead to the others between two of its heartbeats, so that
    /// claims change hands back and forth.
    pub(crate) fn validate(&self) -> Result<(), StorageError> {
        for (name, value) in [
            ("liveness_timeout", self.liveness_timeout),
            ("heartbeat_interval", self.heartbeat_interval),
            ("max_poll_gap", self.max_poll_gap),
            ("poll_interval", self.poll_interval),
        ] {
            if value.is_zero() {
                return Err(StorageError::Config(format!("{name} must be positive")));
            }
        }
        if self.liveness_timeout < MIN_LIVENESS_TIMEOUT {
            return Err(StorageError::Config(format!(
                "liveness_timeout ({:?}) must be at least {MIN_LIVENESS_TIMEOUT:?}",
                self.liveness_timeout
            )));
        }
        if self.heartbeat_interval >= self.liveness_timeout {
            return Err(StorageError::Config(format!(
                "heartbeat_interval ({:?}) must be below liveness_timeout ({:?})",
                self.heartbeat_interval, self.liveness_timeout
            )));
        }
        Ok(())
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
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field("max_poll_gap", &self.max_poll_gap)
            .field("poll_interval", &self.poll_interval)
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
        assert_eq!(cfg.heartbeat_interval, Duration::from_secs(1));
        assert_eq!(cfg.max_poll_gap, Duration::from_secs(300));
        assert_eq!(cfg.poll_interval, Duration::from_millis(250));
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn zero_durations_are_config_errors() {
        let base = PostgresConfig::new("postgres://h/db");
        let zero = Duration::ZERO;
        for cfg in [
            PostgresConfig {
                liveness_timeout: zero,
                ..base.clone()
            },
            PostgresConfig {
                heartbeat_interval: zero,
                ..base.clone()
            },
            PostgresConfig {
                max_poll_gap: zero,
                ..base.clone()
            },
            PostgresConfig {
                poll_interval: zero,
                ..base.clone()
            },
        ] {
            assert!(
                matches!(cfg.validate(), Err(StorageError::Config(_))),
                "{cfg:?}"
            );
        }
    }

    /// A liveness timeout below [`MIN_LIVENESS_TIMEOUT`] is refused: the
    /// statement timeout, nine tenths of it, would round down to 0 ms
    /// (which disables it) at 1 ms. The floor itself is accepted.
    #[test]
    fn liveness_timeout_below_the_floor_is_a_config_error() {
        let base = PostgresConfig {
            heartbeat_interval: Duration::from_millis(10),
            ..PostgresConfig::new("postgres://h/db")
        };
        for ms in [1, 11, 99] {
            let cfg = PostgresConfig {
                liveness_timeout: Duration::from_millis(ms),
                heartbeat_interval: Duration::from_millis(ms) / 3,
                ..base.clone()
            };
            assert!(
                matches!(cfg.validate(), Err(StorageError::Config(_))),
                "{ms} ms"
            );
        }
        let cfg = PostgresConfig {
            liveness_timeout: MIN_LIVENESS_TIMEOUT,
            ..base
        };
        assert!(cfg.validate().is_ok());
    }

    /// A lookup of the given variables only.
    fn vars<'a>(set: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        |key| {
            set.iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_owned())
        }
    }

    #[test]
    fn from_vars_reads_url_schema_and_liveness_timeout() {
        let cfg = PostgresConfig::from_vars(vars(&[
            ("TRUSO_POSTGRES_URL", "postgres://h/db"),
            ("TRUSO_POSTGRES_SCHEMA", "other"),
            ("TRUSO_LIVENESS_TIMEOUT_MS", "2500"),
        ]))
        .unwrap();
        assert_eq!(cfg.url, "postgres://h/db");
        assert_eq!(cfg.schema, "other");
        assert_eq!(cfg.liveness_timeout, Duration::from_millis(2500));
        let cfg =
            PostgresConfig::from_vars(vars(&[("TRUSO_POSTGRES_URL", "postgres://h/db")])).unwrap();
        assert_eq!(cfg, PostgresConfig::new("postgres://h/db"));
    }

    #[test]
    fn zero_or_unparsable_liveness_timeout_is_a_config_error() {
        for value in ["0", "", "ten", "-1"] {
            let r = PostgresConfig::from_vars(vars(&[
                ("TRUSO_POSTGRES_URL", "postgres://u:hunter2@h/db"),
                ("TRUSO_LIVENESS_TIMEOUT_MS", value),
            ]));
            match r {
                Err(StorageError::Config(msg)) => assert!(!msg.contains("hunter2"), "{msg}"),
                other => panic!("{value}: {other:?}"),
            }
        }
    }

    #[test]
    fn from_vars_heartbeats_at_most_every_third_of_the_liveness_timeout() {
        for (ms, heartbeat) in [
            ("10000", Duration::from_secs(1)),
            ("3000", Duration::from_secs(1)),
            ("1000", Duration::from_nanos(333_333_333)),
            ("500", Duration::from_nanos(166_666_666)),
        ] {
            let cfg = PostgresConfig::from_vars(vars(&[
                ("TRUSO_POSTGRES_URL", "postgres://h/db"),
                ("TRUSO_LIVENESS_TIMEOUT_MS", ms),
            ]))
            .unwrap();
            assert_eq!(cfg.heartbeat_interval, heartbeat, "{ms}");
            assert!(cfg.validate().is_ok(), "{ms}");
        }
    }

    #[test]
    fn heartbeat_not_below_the_liveness_timeout_is_a_config_error() {
        let base = PostgresConfig::new("postgres://u:hunter2@h/db");
        for heartbeat in [Duration::from_secs(10), Duration::from_secs(11)] {
            let cfg = PostgresConfig {
                heartbeat_interval: heartbeat,
                ..base.clone()
            };
            match cfg.validate() {
                Err(StorageError::Config(msg)) => {
                    assert!(msg.contains("heartbeat_interval"), "{msg}");
                    assert!(!msg.contains("hunter2"), "{msg}");
                }
                other => panic!("{heartbeat:?}: {other:?}"),
            }
        }
    }

    #[test]
    fn missing_url_is_a_config_error_naming_the_variable() {
        match PostgresConfig::from_vars(vars(&[])) {
            Err(StorageError::Config(msg)) => assert!(msg.contains("TRUSO_POSTGRES_URL"), "{msg}"),
            other => panic!("{other:?}"),
        }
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
