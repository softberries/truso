//! How much room what a variant stored takes: on disk, in PostgreSQL, in
//! Kafka. A size that cannot be told is an error or `None`, never 0.

use std::fs::{self, DirEntry};
use std::io::{self, ErrorKind, Read};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail, ensure};
use serde::Deserialize;
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection};

/// Where the broker of `benches/compose.yml` listens inside its container.
const BROKER_IN_CONTAINER: &str = "localhost:29092";
/// How long `kafka-log-dirs.sh` may take.
const SCRIPT_TIMEOUT: Duration = Duration::from_secs(60);
/// How much of what a failed command wrote to stderr its error holds.
const STDERR_CHARS: usize = 300;

/// The sum of the lengths of the files under `path`, which may be in use: a
/// file or directory below it that is gone by the time it is looked at does
/// not count. Links are not followed.
///
/// # Errors
///
/// If `path` or a directory below it cannot be read.
pub fn dir_bytes(path: &Path) -> anyhow::Result<u64> {
    tree_bytes(path).with_context(|| format!("cannot read {}", path.display()))
}

fn tree_bytes(path: &Path) -> io::Result<u64> {
    let mut bytes = 0;
    for entry in fs::read_dir(path)? {
        bytes += unless_gone(entry_bytes(&entry?))?;
    }
    Ok(bytes)
}

fn entry_bytes(entry: &DirEntry) -> io::Result<u64> {
    let metadata = entry.metadata()?;
    if metadata.is_dir() {
        tree_bytes(&entry.path())
    } else if metadata.is_file() {
        Ok(metadata.len())
    } else {
        Ok(0)
    }
}

/// 0 for what is not there any more.
fn unless_gone(bytes: io::Result<u64>) -> io::Result<u64> {
    match bytes {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(0),
        bytes => bytes,
    }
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
/// holds none. No message holds the URL or any part of it: what the client
/// and the server say of a failure, which may, is not passed on.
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
        .map_err(|e| anyhow!("cannot connect to PostgreSQL: {}", kind(&e)))?;
    let bytes: Option<i64> = sqlx::query_scalar(query)
        .bind(name)
        .fetch_one(&mut connection)
        .await
        .map_err(|e| anyhow!("cannot measure the tables: {}", kind(&e)))?;
    // The answer is there; how the connection ends does not matter.
    let _ = connection.close().await;
    let bytes = bytes.with_context(|| format!("there are no tables to measure in {name}"))?;
    u64::try_from(bytes).context("a negative size")
}

/// What went wrong with PostgreSQL, in words that hold nothing of the URL.
pub(crate) fn kind(error: &sqlx::Error) -> String {
    match error {
        sqlx::Error::Database(refusal) => {
            let code = refusal.code().unwrap_or_default();
            format!("the server refused (SQLSTATE {code})")
        }
        sqlx::Error::Io(_) => "the connection failed".to_owned(),
        sqlx::Error::Tls(_) => "TLS failed".to_owned(),
        sqlx::Error::PoolTimedOut => "no connection of the pool was free in time".to_owned(),
        _ => "the client failed".to_owned(),
    }
}

/// What the partitions of the topics starting with `topic_prefix` take on the
/// brokers, as `kafka-log-dirs.sh` in the Docker container `container` tells
/// it: the log segments, without their indexes. `None` if `container` is
/// empty, which is when none is known, or the broker has no such topic, which
/// is when it is not the one measured.
///
/// # Errors
///
/// If the script cannot be run, fails or does not end within 60 s, or its
/// output cannot be read.
pub fn kafka_bytes(container: &str, topic_prefix: &str) -> anyhow::Result<Option<u64>> {
    if container.is_empty() {
        return Ok(None);
    }
    let mut command = Command::new("docker");
    command
        .args(["exec", container, "/opt/kafka/bin/kafka-log-dirs.sh"])
        .args(["--bootstrap-server", BROKER_IN_CONTAINER, "--describe"]);
    let output = stdout_within(command, SCRIPT_TIMEOUT).context("kafka-log-dirs.sh")?;
    topic_bytes(&String::from_utf8_lossy(&output), topic_prefix)
}

/// Reads `pipe` to its end on a thread of its own, so that the command never
/// waits for room in it.
fn drain(pipe: Option<impl Read + Send + 'static>) -> mpsc::Receiver<io::Result<Vec<u8>>> {
    let (done, read) = mpsc::channel();
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let ended = pipe.map_or(Ok(0), |mut pipe| pipe.read_to_end(&mut bytes));
        // Nobody listens any more if the command was given up.
        let _ = done.send(ended.map(|_| bytes));
    });
    read
}

/// What `command` writes to stdout. It is killed if it does not end `within`
/// that long; a failure holds the start of its stderr.
pub(crate) fn stdout_within(mut command: Command, within: Duration) -> anyhow::Result<Vec<u8>> {
    let deadline = Instant::now() + within;
    let left = || deadline.saturating_duration_since(Instant::now());
    let late = || format!("no answer within {within:?}");
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("cannot run the command")?;
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if !left().is_zero() => thread::sleep(Duration::from_millis(20)),
            ended => {
                // Both fail only if it has ended meanwhile.
                let _ = child.kill();
                let _ = child.wait();
                ended.context("cannot wait for the command")?;
                bail!(late());
            }
        }
    };
    // What it started may hold a pipe open after it: not waited for either.
    let stderr = stderr.recv_timeout(left()).with_context(late)??;
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr);
        let start: String = stderr.trim().chars().take(STDERR_CHARS).collect();
        bail!("failed ({status}): {start}");
    }
    Ok(stdout.recv_timeout(left()).with_context(late)??)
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
    use std::time::Instant;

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

    fn sh(script: &str) -> Command {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script]);
        command
    }

    #[test]
    fn a_command_that_does_not_answer_in_time_is_given_up() {
        // The second has a child of its own, which holds the pipes open.
        for script in ["exec sleep 30", "sleep 5 & wait"] {
            let started = Instant::now();
            let error = stdout_within(sh(script), Duration::from_millis(200)).unwrap_err();
            assert!(started.elapsed() < Duration::from_secs(4), "{script}");
            assert!(error.to_string().contains("no answer within"), "{error}");
        }
    }

    #[test]
    fn a_command_that_fails_is_told_with_the_start_of_its_stderr() -> anyhow::Result<()> {
        let script = "printf 'no such thing %0400d' 0 >&2; exit 3";
        let error = stdout_within(sh(script), Duration::from_secs(30)).unwrap_err();
        let error = error.to_string();
        assert!(error.contains("exit status: 3"), "{error}");
        assert!(error.contains("no such thing 000"), "{error}");
        let zeros = error.chars().filter(|c| *c == '0').count();
        assert!((280..300).contains(&zeros), "{zeros}: {error}");
        // More than a pipe holds is read while the command runs.
        let script = "head -c 1000000 /dev/zero";
        assert_eq!(
            stdout_within(sh(script), Duration::from_secs(30))?.len(),
            1_000_000
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_unreachable_database_is_told_without_its_url() {
        let url = "postgres://someone:hunter2@127.0.0.1:1/somewhere";
        let error = postgres_bytes(url, PgScope::Table("t".to_owned())).await;
        let error = format!("{:#}", error.unwrap_err());
        assert_eq!(error, "cannot connect to PostgreSQL: the connection failed");
    }

    #[test]
    fn no_known_container_is_no_size() -> anyhow::Result<()> {
        assert_eq!(kafka_bytes("", "truso.")?, None);
        Ok(())
    }

    /// An entry is listed, and its directory is removed before it is read.
    #[test]
    fn a_directory_that_vanishes_below_does_not_count() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        fs::create_dir(tmp.path().join("gone"))?;
        let entry = fs::read_dir(tmp.path())?.next().context("no entry")??;
        fs::remove_dir(entry.path())?;
        assert_eq!(unless_gone(entry_bytes(&entry))?, 0);
        // What `dir_bytes` meets when it goes between the two looks.
        assert_eq!(unless_gone(tree_bytes(&entry.path()))?, 0);
        let refused = Err(io::Error::from(ErrorKind::PermissionDenied));
        assert!(unless_gone(refused).is_err());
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
