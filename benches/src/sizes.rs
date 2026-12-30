//! How much room what a variant stored takes: on disk, in PostgreSQL, in
//! Kafka. A size that cannot be told is an error or `None`, never 0.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, anyhow, ensure};
use serde::Deserialize;
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection};

/// Where the broker of `benches/compose.yml` listens inside its container.
const BROKER_IN_CONTAINER: &str = "localhost:29092";

/// The sum of the lengths of the files under `path`, which may be in use: a
/// file that is gone by the time it is looked at does not count. Links are
/// not followed.
///
/// # Errors
///
/// If `path` or a directory below it cannot be read.
pub fn dir_bytes(path: &Path) -> anyhow::Result<u64> {
    let listing = || format!("cannot read {}", path.display());
    let mut bytes = 0;
    for entry in fs::read_dir(path).with_context(listing)? {
        let entry = entry.with_context(listing)?;
        let metadata = match entry.metadata() {
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            metadata => metadata.with_context(listing)?,
        };
        if metadata.is_dir() {
            bytes += dir_bytes(&entry.path())?;
        } else if metadata.is_file() {
            bytes += metadata.len();
        }
    }
    Ok(bytes)
}

/// Which tables [`postgres_bytes`] measures.
#[derive(Clone, Debug)]
pub enum PgScope {
    /// Every table of the schema.
    Schema(String),
    /// The one table.
    Table(String),
}

/// What the tables take on the server, with their indexes and oversized
/// values (`pg_total_relation_size`), dead rows included; the write-ahead log
/// is not part of it.
///
/// # Errors
///
/// If the server cannot be asked, or there is no such table, or the schema
/// holds none. No message holds the URL.
pub async fn postgres_bytes(url: &str, schema_or_table: PgScope) -> anyhow::Result<u64> {
    let (query, name) = match &schema_or_table {
        PgScope::Schema(name) => (
            "SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class \
             WHERE relnamespace = to_regnamespace($1) AND relkind IN ('r', 'm')",
            name,
        ),
        PgScope::Table(name) => ("SELECT pg_total_relation_size(to_regclass($1))", name),
    };
    // The parse error is not passed on: the URL is never echoed.
    let options: PgConnectOptions = url
        .parse()
        .map_err(|_| anyhow!("the database URL is not valid"))?;
    let mut connection = options
        .connect()
        .await
        .context("cannot connect to PostgreSQL")?;
    let bytes: Option<i64> = sqlx::query_scalar(query)
        .bind(name)
        .fetch_one(&mut connection)
        .await
        .context("cannot measure the tables")?;
    // The answer is there; how the connection ends does not matter.
    let _ = connection.close().await;
    let bytes = bytes.with_context(|| format!("there are no tables to measure in {name}"))?;
    u64::try_from(bytes).context("a negative size")
}

/// What the partitions of the topics starting with `topic_prefix` take on the
/// brokers, as `kafka-log-dirs.sh` in the Docker container `container` tells
/// it: the log segments, without their indexes. `None` if `container` is
/// empty, which is when none is known, or the broker has no such topic, which
/// is when it is not the one measured.
///
/// # Errors
///
/// If the script cannot be run or its output not read.
pub fn kafka_bytes(container: &str, topic_prefix: &str) -> anyhow::Result<Option<u64>> {
    if container.is_empty() {
        return Ok(None);
    }
    let output = Command::new("docker")
        .args(["exec", container, "/opt/kafka/bin/kafka-log-dirs.sh"])
        .args(["--bootstrap-server", BROKER_IN_CONTAINER, "--describe"])
        .stderr(Stdio::null())
        .output()
        .context("cannot run docker")?;
    ensure!(
        output.status.success(),
        "kafka-log-dirs.sh failed: {}",
        output.status
    );
    topic_bytes(&String::from_utf8_lossy(&output.stdout), topic_prefix)
}

#[derive(Deserialize)]
struct LogDirs {
    brokers: Vec<Broker>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Broker {
    log_dirs: Vec<LogDir>,
}

#[derive(Deserialize)]
struct LogDir {
    error: Option<String>,
    partitions: Vec<Partition>,
}

#[derive(Deserialize)]
struct Partition {
    /// `<topic>-<partition>`.
    partition: String,
    size: u64,
}

/// [`kafka_bytes`] of what the script printed: the JSON is the line that
/// starts with `{`, after some lines of text.
fn topic_bytes(output: &str, topic_prefix: &str) -> anyhow::Result<Option<u64>> {
    let json = output
        .lines()
        .find(|line| line.starts_with('{'))
        .context("kafka-log-dirs.sh printed no JSON")?;
    let dirs: LogDirs =
        serde_json::from_str(json).context("cannot read the output of kafka-log-dirs.sh")?;
    let dirs = dirs.brokers.iter().flat_map(|broker| &broker.log_dirs);
    let mut bytes = None;
    for dir in dirs {
        ensure!(dir.error.is_none(), "a log directory of the broker failed");
        for partition in &dir.partitions {
            if partition.partition.starts_with(topic_prefix) {
                *bytes.get_or_insert(0) += partition.size;
            }
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Captured from `apache/kafka:4.4.0` and cut down; a second log
    /// directory and broker added.
    const OUTPUT: &str = concat!(
        "Querying brokers for log directories information\n",
        "Received log directory information from brokers 1\n",
        r#"{"brokers":[{"broker":1,"logDirs":[{"partitions":["#,
        r#"{"partition":"__transaction_state-42","size":51848,"offsetLag":0,"isFuture":false},"#,
        r#"{"partition":"truso.bench-17_5.journal-4","size":272031,"offsetLag":0,"isFuture":false},"#,
        r#"{"partition":"truso.bench-17_50.journal-4","size":1000,"offsetLag":0,"isFuture":false},"#,
        r#"{"partition":"truso.bench-17_5.dead-5","size":0,"offsetLag":0,"isFuture":false}"#,
        r#"],"error":null,"logDir":"/tmp/kafka-logs"},"#,
        r#"{"partitions":[{"partition":"truso.bench-17_5.outputs-1","size":22,"offsetLag":0,"isFuture":false}],"#,
        r#""error":null,"logDir":"/tmp/more"}]},"#,
        r#"{"broker":2,"logDirs":[{"partitions":["#,
        r#"{"partition":"truso.bench-17_5.journal-0","size":300,"offsetLag":0,"isFuture":false}"#,
        r#"],"error":null,"logDir":"/tmp/kafka-logs"}]}],"version":1}"#,
        "\n",
    );

    #[test]
    fn the_partitions_of_one_agent_type_are_summed_over_all_log_directories() -> anyhow::Result<()>
    {
        let bytes = topic_bytes(OUTPUT, "truso.bench-17_5.")?;
        assert_eq!(bytes, Some(272_031 + 22 + 300));
        // Not 0: the broker does not hold the topic.
        assert_eq!(topic_bytes(OUTPUT, "truso.bench-18_0.")?, None);
        Ok(())
    }

    #[test]
    fn output_that_cannot_be_read_is_an_error() {
        let failed = OUTPUT.replacen("\"error\":null", "\"error\":\"KafkaStorageException\"", 1);
        for output in ["", "Querying brokers\n", "{\"brokers\":1}", &failed] {
            assert!(topic_bytes(output, "truso.").is_err(), "{output}");
        }
    }

    #[test]
    fn no_known_container_is_no_size() -> anyhow::Result<()> {
        assert_eq!(kafka_bytes("", "truso.")?, None);
        Ok(())
    }

    #[test]
    fn a_directory_is_as_large_as_the_files_below_it() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        assert_eq!(dir_bytes(tmp.path())?, 0);
        fs::write(tmp.path().join("a"), [0; 10])?;
        fs::create_dir_all(tmp.path().join("b/c"))?;
        fs::write(tmp.path().join("b/c/d"), [0; 200])?;
        std::os::unix::fs::symlink(tmp.path().join("b"), tmp.path().join("link"))?;
        assert_eq!(dir_bytes(tmp.path())?, 210);
        assert!(dir_bytes(&tmp.path().join("nothing")).is_err());
        Ok(())
    }
}
