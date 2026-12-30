//! The Kafka broker and PostgreSQL server the benchmarks run against: the
//! compose project `truso-bench`, described by `benches/compose.yml`.

use std::process::Command;

use anyhow::{Context, ensure};

const PROJECT: &str = "truso-bench";
const COMPOSE_FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/compose.yml");
const KAFKA_BOOTSTRAP: &str = "127.0.0.1:29092";
/// The credentials of the throwaway server in `compose.yml`.
const POSTGRES_URL: &str = "postgres://truso:truso-bench@127.0.0.1:25432/truso";

/// Where the servers are reached.
#[derive(Clone)]
pub struct Servers {
    /// Kafka bootstrap servers.
    pub kafka_bootstrap: String,
    /// PostgreSQL connection URL; holds the password, so it is not logged.
    pub postgres_url: String,
}

/// The given addresses, with those of the compose servers for what is absent.
pub fn from_args(kafka: Option<String>, postgres: Option<String>) -> Servers {
    Servers {
        kafka_bootstrap: kafka.unwrap_or_else(|| KAFKA_BOOTSTRAP.to_owned()),
        postgres_url: postgres.unwrap_or_else(|| POSTGRES_URL.to_owned()),
    }
}

/// Whether `servers` names the compose broker, whose container can then be
/// asked about it.
pub(crate) fn is_compose_kafka(servers: &Servers) -> bool {
    servers.kafka_bootstrap == KAFKA_BOOTSTRAP
}

/// Starts the compose servers and waits until they are healthy.
pub fn up() -> anyhow::Result<Servers> {
    compose(&["up", "-d", "--wait"])?;
    Ok(from_args(None, None))
}

/// The container of the compose broker; `None` if there is none or Docker
/// does not say.
pub fn kafka_container() -> Option<String> {
    let output = Command::new("docker")
        .args(["compose", "-p", PROJECT, "-f", COMPOSE_FILE])
        .args(["ps", "-q", "kafka"])
        .output()
        .ok()
        .filter(|output| output.status.success())?;
    let id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!id.is_empty()).then_some(id)
}

/// Removes the compose servers and their volumes.
pub fn down() -> anyhow::Result<()> {
    compose(&["down", "-v"])
}

fn compose(args: &[&str]) -> anyhow::Result<()> {
    let status = Command::new("docker")
        .args(["compose", "-p", PROJECT, "-f", COMPOSE_FILE])
        .args(args)
        .status()
        .context("cannot run docker")?;
    ensure!(
        status.success(),
        "docker compose {} failed: {status}",
        args.join(" ")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_the_compose_ports_and_credentials() {
        let s = from_args(None, None);
        assert_eq!(s.kafka_bootstrap, "127.0.0.1:29092");
        let compose = std::fs::read_to_string(COMPOSE_FILE).unwrap_or_default();
        assert!(compose.contains("127.0.0.1:29092:29092"));
        assert!(compose.contains("127.0.0.1:25432:5432"));
        for (key, value) in [
            ("POSTGRES_USER", "truso"),
            ("POSTGRES_PASSWORD", "truso-bench"),
            ("POSTGRES_DB", "truso"),
        ] {
            assert!(compose.contains(&format!("{key}: {value}")));
        }
        assert_eq!(
            s.postgres_url,
            "postgres://truso:truso-bench@127.0.0.1:25432/truso"
        );
    }

    #[test]
    fn given_addresses_replace_the_defaults() {
        let s = from_args(Some("k:1".into()), Some("postgres://h/db".into()));
        assert_eq!(s.kafka_bootstrap, "k:1");
        assert_eq!(s.postgres_url, "postgres://h/db");
    }
}
