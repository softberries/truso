//! What the benchmarks ran on, read from the machine and from the running
//! servers. What cannot be read is [`NOT_READ`], never a guess. Nothing here
//! names the machine or its user.

use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection};

use crate::result::MACHINE_FILE;
use crate::servers::{self, Servers};
use crate::sizes::stdout_within;

/// The value of a field that could not be read.
pub const NOT_READ: &str = "not read";
/// The PostgreSQL settings that are recorded.
const POSTGRES_SETTINGS: [&str; 5] = [
    "synchronous_commit",
    "fsync",
    "full_page_writes",
    "shared_buffers",
    "max_connections",
];
/// The Kafka broker settings that are recorded.
const KAFKA_SETTINGS: [&str; 4] = [
    "log.flush.interval.messages",
    "log.flush.interval.ms",
    "min.insync.replicas",
    "default.replication.factor",
];
/// How long a command may take.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
/// How long PostgreSQL may take to answer.
const POSTGRES_TIMEOUT: Duration = Duration::from_secs(10);

/// The machine, the build and the servers of a results directory.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Machine {
    /// CPU model.
    pub cpu: String,
    /// Logical cores; 0 if not read.
    pub cores: u32,
    /// Physical memory; 0 if not read.
    pub memory_bytes: u64,
    /// Operating system and kernel versions.
    pub os: String,
    /// Docker server version.
    pub docker: String,
    /// CPUs and memory Docker has, which on macOS are those of its VM.
    pub docker_vm: String,
    /// Version of `rustc` on the path.
    pub rustc: String,
    /// Commit of the checkout when the run began.
    pub commit: String,
    /// Whether tracked files were changed; true if it could not be told.
    pub dirty: bool,
    /// `release` or `debug`: the profile of the harness.
    pub build: String,
    /// Image of the compose broker.
    pub kafka_image: String,
    /// Version of the PostgreSQL server.
    pub postgres_version: String,
    /// Settings of the PostgreSQL server.
    pub postgres_settings: BTreeMap<String, String>,
    /// Settings of the Kafka broker.
    pub kafka_settings: BTreeMap<String, String>,
}

impl Default for Machine {
    /// Nothing read.
    fn default() -> Machine {
        let not_read = || NOT_READ.to_owned();
        let settings = |names: &[&str]| {
            names
                .iter()
                .map(|name| ((*name).to_owned(), not_read()))
                .collect()
        };
        Machine {
            cpu: not_read(),
            cores: 0,
            memory_bytes: 0,
            os: not_read(),
            docker: not_read(),
            docker_vm: not_read(),
            rustc: not_read(),
            commit: not_read(),
            dirty: true,
            build: not_read(),
            kafka_image: not_read(),
            postgres_version: not_read(),
            postgres_settings: settings(&POSTGRES_SETTINGS),
            kafka_settings: settings(&KAFKA_SETTINGS),
        }
    }
}

/// What `program` prints, trimmed; `None` if it fails or prints nothing.
fn printed(program: &str, args: &[&str]) -> Option<String> {
    let mut command = Command::new(program);
    command.args(args);
    let output = stdout_within(command, COMMAND_TIMEOUT).ok()?;
    let text = String::from_utf8_lossy(&output).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

/// The value of the line `name<separator>value` of the file `path`.
fn field(path: &str, name: &str, separator: char) -> Option<String> {
    let text = fs::read_to_string(path).ok()?;
    text.lines().find_map(|line| {
        let (key, value) = line.split_once(separator)?;
        (key.trim() == name).then(|| value.trim().trim_matches('"').to_owned())
    })
}

fn cpu() -> Option<String> {
    printed("sysctl", &["-n", "machdep.cpu.brand_string"])
        .or_else(|| field("/proc/cpuinfo", "model name", ':'))
}

fn memory_bytes() -> Option<u64> {
    let mac = printed("sysctl", &["-n", "hw.memsize"]).and_then(|n| n.parse().ok());
    mac.or_else(|| {
        let kib = field("/proc/meminfo", "MemTotal", ':')?;
        let kib: u64 = kib.split_whitespace().next()?.parse().ok()?;
        Some(kib * 1024)
    })
}

fn os() -> Option<String> {
    let release = printed("sw_vers", &["-productVersion"])
        .map(|version| format!("macOS {version}"))
        .or_else(|| field("/etc/os-release", "PRETTY_NAME", '='));
    // Not `-a`, which names the machine.
    let kernel = printed("uname", &["-sr"]);
    let both: Vec<String> = [release, kernel].into_iter().flatten().collect();
    (!both.is_empty()).then(|| both.join(", "))
}

/// The commit of the checkout and whether tracked files differ from it.
fn checkout() -> (Option<String>, bool) {
    let dir = env!("CARGO_MANIFEST_DIR");
    let commit = printed("git", &["-C", dir, "rev-parse", "HEAD"]);
    let mut status = Command::new("git");
    status.args(["-C", dir, "status", "--porcelain", "--untracked-files=no"]);
    let dirty = stdout_within(status, COMMAND_TIMEOUT).map_or(true, |out| !out.is_empty());
    (commit, dirty)
}

/// Fills in what the compose broker's container tells.
fn read_kafka(machine: &mut Machine) {
    let Some(container) = servers::kafka_container() else {
        return;
    };
    let image = ["inspect", "--format", "{{.Config.Image}}", &container];
    if let Some(image) = printed("docker", &image) {
        machine.kafka_image = image;
    }
    let describe = [
        "exec",
        &container,
        "/opt/kafka/bin/kafka-configs.sh",
        "--bootstrap-server",
        "localhost:29092",
        "--describe",
        "--all",
        "--entity-type",
        "brokers",
        "--entity-name",
        "1",
    ];
    let Some(configs) = printed("docker", &describe) else {
        return;
    };
    for (name, value) in &mut machine.kafka_settings {
        if let Some(read) = broker_setting(&configs, name) {
            *value = read;
        }
    }
}

/// The value of `name` in what `kafka-configs.sh --describe` printed:
/// `  name=value sensitive=false synonyms={...}`.
fn broker_setting(configs: &str, name: &str) -> Option<String> {
    configs.lines().find_map(|line| {
        let value = line.trim_start().strip_prefix(name)?.strip_prefix('=')?;
        value.split_whitespace().next().map(str::to_owned)
    })
}

/// Fills in what the PostgreSQL server tells; stops at the first failure.
async fn read_postgres(url: &str, machine: &mut Machine) -> Option<()> {
    let options: PgConnectOptions = url.parse().ok()?;
    let mut connection = options.connect().await.ok()?;
    let ask = "SELECT current_setting($1)";
    machine.postgres_version = sqlx::query_scalar(ask)
        .bind("server_version")
        .fetch_one(&mut connection)
        .await
        .ok()?;
    for (name, value) in &mut machine.postgres_settings {
        *value = sqlx::query_scalar(ask)
            .bind(name)
            .fetch_one(&mut connection)
            .await
            .ok()?;
    }
    connection.close().await.ok()
}

/// Reads the machine and the servers. It does not fail: what cannot be read
/// stays [`NOT_READ`]. The broker is asked only if `servers` names the
/// compose broker, whose container is the one that can be looked into.
pub async fn collect(servers: &Servers) -> Machine {
    let mut machine = Machine::default();
    let set = |field: &mut String, read: Option<String>| {
        if let Some(read) = read {
            *field = read;
        }
    };
    set(&mut machine.cpu, cpu());
    let cores = std::thread::available_parallelism().map(|n| n.get());
    machine.cores = u32::try_from(cores.unwrap_or_default()).unwrap_or_default();
    machine.memory_bytes = memory_bytes().unwrap_or_default();
    set(&mut machine.os, os());
    let version = ["version", "--format", "{{.Server.Version}}"];
    set(&mut machine.docker, printed("docker", &version));
    let info = ["info", "--format", "{{.NCPU}} {{.MemTotal}}"];
    let vm = printed("docker", &info).and_then(|info| {
        let (cpus, bytes) = info.split_once(' ')?;
        let gib = bytes.parse::<u64>().ok()? as f64 / f64::from(1 << 30);
        Some(format!("{cpus} CPUs, {gib:.1} GiB"))
    });
    set(&mut machine.docker_vm, vm);
    set(&mut machine.rustc, printed("rustc", &["--version"]));
    let (commit, dirty) = checkout();
    set(&mut machine.commit, commit);
    machine.dirty = dirty;
    let build = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    machine.build = build.to_owned();
    if servers::is_compose_kafka(servers) {
        read_kafka(&mut machine);
    }
    let postgres = read_postgres(&servers.postgres_url, &mut machine);
    // What was read until then stays.
    let _ = tokio::time::timeout(POSTGRES_TIMEOUT, postgres).await;
    machine
}

/// What `dir` says it was measured on; `None` if it does not.
///
/// # Errors
///
/// If the file is there and cannot be read.
pub fn load(dir: &Path) -> anyhow::Result<Option<Machine>> {
    let path = dir.join(MACHINE_FILE);
    let read = || format!("cannot read {}", path.display());
    match fs::read(&path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        json => serde_json::from_slice(&json.with_context(read)?)
            .map(Some)
            .with_context(read),
    }
}

/// Writes [`collect`] into `dir` (created if missing) unless it is described
/// already.
///
/// # Errors
///
/// If the file cannot be read or written, or what is there was written at
/// another commit, or with another state of the tree or build: one directory
/// holds the results of one of each.
pub async fn record(dir: &Path, servers: &Servers) -> anyhow::Result<()> {
    let earlier = load(dir)?;
    let now = collect(servers).await;
    if let Some(earlier) = earlier {
        ensure!(
            (&earlier.commit, earlier.dirty, &earlier.build)
                == (&now.commit, now.dirty, &now.build),
            "{} was started at another commit, state of the tree or build: use a new directory",
            dir.display()
        );
        return Ok(());
    }
    fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let path = dir.join(MACHINE_FILE);
    fs::write(&path, serde_json::to_vec_pretty(&now)?)
        .with_context(|| format!("cannot write {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_settings_are_read_from_the_description() {
        let configs = "All configs for broker 1 are:\n  \
             log.flush.interval.messages=9223372036854775807 sensitive=false synonyms={}\n  \
             log.flush.interval.ms=null sensitive=false synonyms={}\n";
        let read = |name| broker_setting(configs, name);
        assert_eq!(
            read("log.flush.interval.messages").as_deref(),
            Some("9223372036854775807")
        );
        assert_eq!(read("log.flush.interval.ms").as_deref(), Some("null"));
        assert_eq!(read("min.insync.replicas"), None);
        assert_eq!(read("log.flush.interval"), None);
    }
}
