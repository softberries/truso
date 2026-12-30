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
#[serde(default)]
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
    /// Whether tracked files were changed then; true if it could not be told.
    pub dirty: bool,
    /// Commit the harness, and with it the package's other binaries, was
    /// built from.
    pub built_commit: String,
    /// Whether tracked files were changed when it was built; true if it could
    /// not be told.
    pub built_dirty: bool,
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
    /// How busy the machine was around each scenario, in order.
    pub load: Vec<ScenarioLoad>,
}

/// The 1-minute load averages around a scenario; `None` if not read, or if
/// the scenario has not ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScenarioLoad {
    /// Scenario name.
    pub scenario: String,
    /// When it started.
    pub start: Option<f64>,
    /// When it ended.
    pub end: Option<f64>,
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
            built_commit: not_read(),
            built_dirty: true,
            build: not_read(),
            kafka_image: not_read(),
            postgres_version: not_read(),
            postgres_settings: settings(&POSTGRES_SETTINGS),
            kafka_settings: settings(&KAFKA_SETTINGS),
            load: Vec::new(),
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

/// The 1-minute load average of the machine.
fn load_average() -> Option<f64> {
    let linux = || fs::read_to_string("/proc/loadavg").ok();
    first_load(&printed("sysctl", &["-n", "vm.loadavg"]).or_else(linux)?)
}

/// The first number of `{ 1.05 2.00 3.00 }` (macOS, with the decimal comma of
/// some locales) or `1.05 2.00 3.00 1/234 5678` (Linux).
fn first_load(text: &str) -> Option<f64> {
    let first = text.split_whitespace().find(|word| *word != "{")?;
    first.replace(',', ".").parse().ok()
}

/// The commit of the checkout and whether tracked files differ from it.
fn checkout() -> (Option<String>, bool) {
    let dir = env!("CARGO_MANIFEST_DIR");
    let commit = printed("git", &["-C", dir, "rev-parse", "HEAD"]);
    let mut status = Command::new("git");
    // Without the lock it does not write the index, which the build script
    // watches.
    status.args(["--no-optional-locks", "-C", dir]);
    status.args(["status", "--porcelain", "--untracked-files=no"]);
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
    let built = Some(env!("BENCH_BUILD_COMMIT").to_owned());
    set(&mut machine.built_commit, built.filter(|c| !c.is_empty()));
    machine.built_dirty = env!("BENCH_BUILD_DIRTY") != "false";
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
            version(&earlier) == version(&now),
            "{} was started at another commit, state of the tree or build: use a new directory",
            dir.display()
        );
        return Ok(());
    }
    fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    save(dir, &now)
}

/// What the results of one directory have in common.
fn version(machine: &Machine) -> (&str, bool, &str, bool, &str) {
    let Machine {
        commit,
        dirty,
        built_commit,
        built_dirty,
        build,
        ..
    } = machine;
    (commit, *dirty, built_commit, *built_dirty, build)
}

/// Replaces the description in `dir`, all of it or nothing.
fn save(dir: &Path, machine: &Machine) -> anyhow::Result<()> {
    let path = dir.join(MACHINE_FILE);
    let partial = dir.join(format!("{MACHINE_FILE}.partial"));
    fs::write(&partial, serde_json::to_vec_pretty(machine)?)
        .and_then(|()| fs::rename(&partial, &path))
        .with_context(|| format!("cannot write {}", path.display()))
}

/// Enters the load average at the start of `scenario` into the description in
/// `dir`, which [`record`] wrote.
///
/// # Errors
///
/// If there is no description, or it cannot be read or written.
pub fn scenario_started(dir: &Path, scenario: &str) -> anyhow::Result<()> {
    let mut machine = load(dir)?.context("the machine is not described")?;
    machine.load.push(ScenarioLoad {
        scenario: scenario.to_owned(),
        start: load_average(),
        end: None,
    });
    save(dir, &machine)
}

/// Enters the load average at the end of `scenario`, the last one started.
///
/// # Errors
///
/// As [`scenario_started`].
pub fn scenario_ended(dir: &Path, scenario: &str) -> anyhow::Result<()> {
    let mut machine = load(dir)?.context("the machine is not described")?;
    let last = machine.load.iter_mut().rfind(|l| l.scenario == scenario);
    last.context("the scenario has not started")?.end = load_average();
    save(dir, &machine)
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

    #[test]
    fn the_load_average_is_read_from_either_system() {
        assert_eq!(first_load("{ 1.05 2.00 3.00 }"), Some(1.05));
        assert_eq!(first_load("{ 1,05 2,00 3,00 }"), Some(1.05));
        assert_eq!(first_load("0.42 0.10 0.05 1/234 5678\n"), Some(0.42));
        assert_eq!(first_load("nothing"), None);
        assert!(load_average().is_some_and(|load| load >= 0.0));
    }

    #[test]
    fn the_load_is_entered_at_the_start_and_the_end_of_each_scenario() -> anyhow::Result<()> {
        let tmp = tempfile::tempdir()?;
        let dir = tmp.path();
        assert!(scenario_started(dir, "step").is_err());
        save(dir, &Machine::default())?;
        scenario_started(dir, "step")?;
        let read = |dir| anyhow::Ok(load(dir)?.unwrap_or_default().load);
        assert_eq!(read(dir)?.len(), 1);
        assert!(read(dir)?[0].start.is_some() && read(dir)?[0].end.is_none());
        scenario_ended(dir, "step")?;
        scenario_started(dir, "agents")?;
        let loads = read(dir)?;
        assert!(loads[0].end.is_some());
        assert_eq!((loads.len(), loads[1].scenario.as_str()), (2, "agents"));
        assert!(scenario_ended(dir, "recovery").is_err());
        assert_eq!(fs::read_dir(dir)?.count(), 1);
        Ok(())
    }

    #[test]
    fn a_description_without_the_built_commit_says_it_was_not_read() -> anyhow::Result<()> {
        let old: Machine = serde_json::from_str(r#"{"commit":"0123","dirty":false}"#)?;
        assert_eq!((old.commit.as_str(), old.dirty), ("0123", false));
        assert_eq!(
            (old.built_commit.as_str(), old.built_dirty),
            (NOT_READ, true)
        );
        Ok(())
    }
}
