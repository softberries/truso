//! The child processes of a benchmark, and the set of them each variant
//! needs.
//!
//! No child outlives the harness. Dropping a [`Proc`] kills and reaps it,
//! also when the harness panics. A harness that ends without unwinding
//! (Ctrl-C, SIGTERM, SIGKILL, `std::process::exit`) closes the pipe each
//! child holds as its standard input, on which the `bench-*` binaries exit
//! ([`exit_with_parent`]).

use std::fs::{self, File};
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail, ensure};
use serde::Deserialize;
use sqlx::postgres::PgConnectOptions;
use sqlx::{ConnectOptions, Connection};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use truso_runtime::DEFAULT_MAX_CONCURRENT_EFFECTS;

use crate::result::Variant;
use crate::servers::Servers;
use crate::stub::Ledger;
use crate::target::{HttpTarget, Target, TrusoTarget};

/// Set for every child whose standard input is a pipe from the harness.
const PARENT_PIPE_ENV: &str = "BENCH_PARENT_PIPE";
/// How often a child's memory is sampled.
const SAMPLE_EVERY: Duration = Duration::from_millis(200);
/// How often a child is looked at while waiting for it.
const POLL: Duration = Duration::from_millis(5);
/// How long a child may take to listen.
const LISTEN_TIMEOUT: Duration = Duration::from_secs(30);
/// How long the node or service may take to be ready. After a kill, the
/// partitions change hands only once the storage takes the dead node for
/// gone (45 s by default on Kafka), and recovery follows.
const READY_TIMEOUT: Duration = Duration::from_secs(300);
/// How long one request of a [`Stack`] itself may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Partitions of the agent type.
pub(crate) const PARTITIONS: usize = 8;
/// The state store of a node; it is given a directory.
pub(crate) const STORE: &str = "redb";
/// Longest run id: `bench_<run_id>` must be a PostgreSQL identifier, of
/// which the server keeps 63 bytes.
const MAX_RUN_ID: usize = 63 - "bench_".len();

/// Makes this process exit once the harness that started it is gone. Does
/// nothing in a process not started by [`Proc::spawn`]. The `bench-*`
/// binaries call it first.
pub fn exit_with_parent() {
    if std::env::var_os(PARENT_PIPE_ENV).is_none() {
        return;
    }
    std::thread::spawn(|| {
        // Nothing is ever written to the pipe; it ends with the harness.
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(1);
    });
}

/// The binary `name` of this package, next to the running executable (of a
/// test, which cargo puts in `deps`: next to that directory).
///
/// # Errors
///
/// If there is none.
pub fn bin(name: &str) -> anyhow::Result<PathBuf> {
    let exe = std::env::current_exe().context("cannot tell where this executable is")?;
    let mut dir = exe.parent().context("this executable has no directory")?;
    if dir.ends_with("deps") {
        dir = dir.parent().unwrap_or(dir);
    }
    let path = dir.join(name);
    ensure!(
        path.is_file(),
        "{} is missing: build every binary of truso-bench",
        path.display()
    );
    Ok(path)
}

/// Resident memory of process `pid`.
fn rss(pid: u32) -> anyhow::Result<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .stderr(Stdio::null())
        .output()
        .context("cannot run ps")?;
    let kib = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>();
    match kib {
        Ok(kib) if kib > 0 => Ok(kib * 1024),
        _ => bail!("ps shows no memory of the process: it is gone"),
    }
}

/// A child and whether it was reaped. From then on its pid may be another
/// process's.
struct Held {
    child: Child,
    reaped: bool,
}

type Shared = Arc<Mutex<Held>>;

fn lock(held: &Mutex<Held>) -> MutexGuard<'_, Held> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Samples the memory of `held`, process `pid`, into `peak` in a thread that
/// ends once the child was reaped or the returned sender is dropped.
fn sample(pid: u32, held: Shared, peak: Arc<AtomicU64>) -> mpsc::Sender<()> {
    let (stop, stopped) = mpsc::channel();
    std::thread::spawn(move || {
        while !lock(&held).reaped {
            let bytes = rss(pid);
            // Reaped meanwhile: the sample may be of another process. The
            // lock is not held during `ps`, which would delay a kill.
            if lock(&held).reaped {
                break;
            }
            peak.fetch_max(bytes.unwrap_or_default(), Ordering::Relaxed);
            let waited = stopped.recv_timeout(SAMPLE_EVERY);
            if waited != Err(mpsc::RecvTimeoutError::Timeout) {
                break;
            }
        }
    });
    stop
}

/// A child process, killed and reaped when dropped.
pub struct Proc {
    pid: u32,
    held: Shared,
    log: PathBuf,
    peak: Arc<AtomicU64>,
    /// Dropped to stop the sampler.
    _sampler: mpsc::Sender<()>,
}

impl Proc {
    /// Starts `binary` with its stdout and stderr in the new file `log`.
    ///
    /// The child gets the harness's environment without the variables that
    /// start with `TRUSO_` or `BENCH_`, which would change what is measured;
    /// `NO_PROXY` for the loopback addresses; and `env`. Pass secrets in
    /// `env`: every user of the machine can read `args`.
    ///
    /// # Errors
    ///
    /// If `log` exists or cannot be created, or the process cannot be
    /// started. No error holds a value of `env` or `args`.
    pub fn spawn(
        binary: &Path,
        args: &[String],
        env: &[(String, String)],
        log: &Path,
    ) -> anyhow::Result<Proc> {
        let out = File::create_new(log)
            .with_context(|| format!("cannot create the log {}", log.display()))?;
        let mut command = Command::new(binary);
        for (name, _) in std::env::vars_os() {
            let own = name.to_string_lossy();
            if own.starts_with("TRUSO_") || own.starts_with("BENCH_") {
                command.env_remove(&name);
            }
        }
        let child = command
            .args(args)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .env(PARENT_PIPE_ENV, "1")
            .envs(env.iter().map(|(name, value)| (name, value)))
            .stdin(Stdio::piped())
            .stdout(out.try_clone().context("cannot share the log")?)
            .stderr(out)
            .spawn()
            .with_context(|| format!("cannot start {}", binary.display()))?;
        let (pid, peak) = (child.id(), Arc::default());
        let held = Arc::new(Mutex::new(Held {
            child,
            reaped: false,
        }));
        Ok(Proc {
            pid,
            log: log.to_owned(),
            _sampler: sample(pid, Arc::clone(&held), Arc::clone(&peak)),
            held,
            peak,
        })
    }

    /// The process id.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// How the process ended; `None` while it runs.
    ///
    /// # Errors
    ///
    /// If the process cannot be checked.
    pub fn exited(&self) -> anyhow::Result<Option<ExitStatus>> {
        let mut held = lock(&self.held);
        let status = held.child.try_wait().context("cannot check the process")?;
        held.reaped |= status.is_some();
        Ok(status)
    }

    /// The complete lines written so far.
    fn lines(&self) -> anyhow::Result<Vec<String>> {
        let bytes = fs::read(&self.log)
            .with_context(|| format!("cannot read the log {}", self.log.display()))?;
        let text = String::from_utf8_lossy(&bytes);
        Ok(text
            .split_inclusive('\n')
            .filter_map(|line| line.strip_suffix('\n'))
            .map(str::to_owned)
            .collect())
    }

    /// One look while waiting: what `found` makes of the lines so far.
    /// Fails if that is nothing and the process has ended.
    fn look<T>(&self, found: impl Fn(&[String]) -> Option<T>) -> anyhow::Result<Option<T>> {
        // Before the log is read, so that what a process wrote just before
        // it ended is not missed.
        let exited = self.exited()?;
        if let Some(found) = found(&self.lines()?) {
            return Ok(Some(found));
        }
        match exited {
            Some(status) => bail!(
                "the process ended ({status}); its log is {}",
                self.log.display()
            ),
            None => Ok(None),
        }
    }

    fn timed_out(&self, timeout: Duration) -> anyhow::Error {
        anyhow!("not within {timeout:?}; the log is {}", self.log.display())
    }

    /// Waits for a complete line holding `needle` in the log, which may be
    /// there already, and returns it. Blocks the thread.
    ///
    /// # Errors
    ///
    /// If the process ends without writing one, or after `timeout`. The
    /// message names the log and holds none of it.
    pub fn wait_line(&self, needle: &str, timeout: Duration) -> anyhow::Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(line) = self.look(|lines| line_with(lines, needle))? {
                return Ok(line);
            }
            if Instant::now() >= deadline {
                return Err(self.timed_out(timeout));
            }
            std::thread::sleep(POLL);
        }
    }

    /// Kills the process with SIGKILL and reaps it. Does nothing if it was
    /// reaped already.
    pub fn kill9(&mut self) {
        let mut held = lock(&self.held);
        // These fail only if the process ended, or was reaped, already.
        let _ = held.child.kill();
        let _ = held.child.wait();
        held.reaped = true;
    }

    /// Resident memory now, in bytes.
    ///
    /// # Errors
    ///
    /// If the process is gone or `ps` cannot be run.
    pub fn rss_bytes(&self) -> anyhow::Result<u64> {
        if let Some(status) = self.exited()? {
            bail!("the process ended ({status})");
        }
        rss(self.pid)
    }

    /// The largest of the memory samples taken every 200 ms, in bytes, also
    /// after the process ended; 0 before the first.
    pub fn peak_rss(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        self.kill9();
    }
}

fn line_with(lines: &[String], needle: &str) -> Option<String> {
    lines.iter().find(|line| line.contains(needle)).cloned()
}

/// What a [`Stack`] is started with.
#[derive(Clone, Debug)]
pub struct StackOpts {
    /// Names everything the run creates: 1 to 57 characters of `[a-z0-9_]`,
    /// never used before on the same servers.
    pub run_id: String,
    /// How long the stub takes for an LLM answer.
    pub llm_delay: Duration,
    /// Where the directory `<run_id>-<variant>` of the logs and, by default,
    /// the state is made. It is left behind.
    pub work_dir: PathBuf,
    /// State directory of a Truso node; `None`: a fresh one.
    pub state_dir: Option<PathBuf>,
    /// How long the storage waits for a silent Truso node before its
    /// partitions change hands; `None`: the backend's default.
    pub liveness_timeout: Option<Duration>,
    /// `--max-concurrent-effects` of a Truso node, at each of its starts
    /// ([`effect_limit`]); `None`: it is not passed.
    pub max_concurrent_effects: Option<usize>,
}

/// What `--max-concurrent-effects` of `bench-node` means for
/// [`NodeBuilder::max_concurrent_effects`](truso_runtime::NodeBuilder::max_concurrent_effects):
/// 0 is no limit, and without the option it is the runtime's default.
pub fn effect_limit(max_concurrent_effects: Option<usize>) -> Option<NonZeroUsize> {
    NonZeroUsize::new(max_concurrent_effects.unwrap_or(DEFAULT_MAX_CONCURRENT_EFFECTS))
}

/// One partition's recovery, as the node logged it.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct Recovered {
    /// The partition.
    pub partition: i32,
    /// How long its recovery took.
    pub took_ms: f64,
    /// Agents restored from snapshots.
    pub from_snapshots: u64,
    /// Journal records replayed.
    pub replayed: u64,
    /// When it was logged, which is when it ended: milliseconds since 1970
    /// on this machine's clock.
    #[serde(skip)]
    pub logged_unix_ms: f64,
}

/// The recovery a line of the node's JSON log reports, if it does.
fn recovered(line: &str) -> Option<Recovered> {
    #[derive(Deserialize)]
    struct Line {
        timestamp: String,
        fields: serde_json::Value,
    }
    let Line { timestamp, fields } = serde_json::from_str(line).ok()?;
    if fields["message"] != "partition recovered" {
        return None;
    }
    let logged = OffsetDateTime::parse(&timestamp, &Rfc3339).ok()?;
    Some(Recovered {
        logged_unix_ms: (logged.unix_timestamp_nanos() / 1000) as f64 / 1e3,
        ..serde_json::from_value(fields).ok()?
    })
}

/// The measured process: a Truso node or the baseline service.
enum Subject {
    Truso {
        target: Arc<TrusoTarget>,
        state_dir: PathBuf,
    },
    Http(Arc<HttpTarget>),
}

/// The agent type of a run.
fn agent_type(run_id: &str) -> String {
    format!("bench-{run_id}")
}

/// The PostgreSQL schema, or the table of the baseline, of a run.
fn relation(run_id: &str) -> String {
    format!("bench_{run_id}")
}

/// What runs for one variant: the stub, and the node or service that is
/// measured (the subject). Dropping it kills both; what they stored on the
/// servers and in the work directory stays.
pub struct Stack {
    variant: Variant,
    run_id: String,
    // Dropped in this order: the subject before the stub it calls.
    subject: Proc,
    stub: Stub,
    kind: Subject,
    launch: Launch,
    client: reqwest::Client,
}

struct Stub {
    _proc: Proc,
    address: String,
}

/// How the subject is started, each time.
struct Launch {
    binary: PathBuf,
    args: Vec<String>,
    env: Vec<(String, String)>,
    dir: PathBuf,
    starts: u32,
}

impl Launch {
    /// Starts the subject, with a log of its own.
    fn start(&mut self, state_dir: Option<&Path>) -> anyhow::Result<Proc> {
        self.starts += 1;
        let mut env = self.env.clone();
        if let Some(dir) = state_dir {
            let dir = dir.to_str().context("the state directory is not UTF-8")?;
            env.push(("TRUSO_STATE_DIR".to_owned(), dir.to_owned()));
        }
        let log = self.dir.join(format!("subject-{}.log", self.starts));
        Proc::spawn(&self.binary, &self.args, &env, &log)
    }
}

fn pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = |(name, value): &(&str, &str)| ((*name).to_owned(), (*value).to_owned());
    pairs.iter().map(owned).collect()
}

/// Waits until `found` finds something in the lines `proc` logged.
async fn wait_lines<T>(
    proc: &Proc,
    timeout: Duration,
    found: impl Fn(&[String]) -> Option<T>,
) -> anyhow::Result<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(found) = proc.look(&found)? {
            return Ok(found);
        }
        if Instant::now() >= deadline {
            return Err(proc.timed_out(timeout));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The address `proc` prints once it listens.
async fn listening(proc: &Proc) -> anyhow::Result<String> {
    wait_lines(proc, LISTEN_TIMEOUT, |lines| {
        let mut lines = lines.iter();
        lines.find_map(|line| line.strip_prefix("listening ").map(str::to_owned))
    })
    .await
}

/// Fails if `query`, which asks whether `name` is there, says so.
async fn ensure_absent(
    url: &str,
    query: &'static str,
    what: &str,
    name: &str,
) -> anyhow::Result<()> {
    // The parse error is not passed on: the URL is never echoed.
    let options: PgConnectOptions = url
        .parse()
        .map_err(|_| anyhow!("the database URL is not valid"))?;
    let mut connection = options
        .connect()
        .await
        .context("cannot connect to PostgreSQL")?;
    let exists: bool = sqlx::query_scalar(query)
        .bind(name)
        .fetch_one(&mut connection)
        .await
        .context("cannot look for an earlier run")?;
    // The answer is there; how the connection ends does not matter.
    let _ = connection.close().await;
    ensure!(!exists, "{what} {name} already exists: use a new run id");
    Ok(())
}

const SCHEMA_EXISTS: &str = "SELECT to_regnamespace($1) IS NOT NULL";
const TABLE_EXISTS: &str = "SELECT to_regclass($1) IS NOT NULL";

/// Makes the directory `dir` of a run in the work directory.
fn new_dir(work_dir: &Path, dir: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(work_dir)
        .with_context(|| format!("cannot create {}", work_dir.display()))?;
    match fs::create_dir(dir) {
        Err(e) if e.kind() == ErrorKind::AlreadyExists => {
            bail!("{} already exists: use a new run id", dir.display())
        }
        made => made.with_context(|| format!("cannot create {}", dir.display())),
    }
}

/// The storage settings of a Truso variant: for the node's environment and
/// for the harness's own storage handle.
fn storage_settings(variant: Variant, servers: &Servers, schema: &str) -> Vec<(String, String)> {
    if variant == Variant::TrusoKafka {
        pairs(&[
            ("TRUSO_STORAGE", "kafka"),
            ("TRUSO_KAFKA_BOOTSTRAP", &servers.kafka_bootstrap),
        ])
    } else {
        pairs(&[
            ("TRUSO_STORAGE", "postgres"),
            ("TRUSO_POSTGRES_URL", &servers.postgres_url),
            ("TRUSO_POSTGRES_SCHEMA", schema),
        ])
    }
}

/// Checks that agent type `name` is new and returns the target for it. The
/// harness's storage handle reads `settings`, not the environment.
async fn truso_target(name: &str, settings: &[(String, String)]) -> anyhow::Result<TrusoTarget> {
    let storage = truso_backends::from_vars(|key| {
        let mut settings = settings.iter();
        settings
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
    })
    .await
    .context("cannot open the storage")?;
    let found = storage
        .find_partitions(name)
        .await
        .context("cannot look for an earlier run")?;
    ensure!(
        found.is_none(),
        "agent type {name} already exists: use a new run id"
    );
    TrusoTarget::new(storage, name)
}

impl Stack {
    /// Starts the stub, then the node or service of `variant`, and waits
    /// until it is ready: a node once it has recovered all 8 partitions, a
    /// service once it answers.
    ///
    /// The agent type is `bench-<run_id>`, the PostgreSQL schema, or the
    /// table of the baseline, `bench_<run_id>`.
    ///
    /// # Errors
    ///
    /// If one of those names or the run's directory exists already, or a
    /// process does not start, ends, or is not ready in time. The message
    /// (`{:#}`) names the variant and what was being done.
    pub async fn start(
        variant: Variant,
        servers: &Servers,
        opts: &StackOpts,
    ) -> anyhow::Result<Stack> {
        let doing = |what: &str| format!("{}: {what}", variant.name());
        let new_names = || doing("checking that the names are new");
        ensure!(
            (1..=MAX_RUN_ID).contains(&opts.run_id.len())
                && opts
                    .run_id
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
            "{}: the run id must be 1 to {MAX_RUN_ID} characters of [a-z0-9_]",
            new_names()
        );
        let relation = relation(&opts.run_id);
        let dir = opts
            .work_dir
            .join(format!("{}-{}", opts.run_id, variant.name()));

        // The names before any process: the subject creates what is missing
        // and would silently go on with what an earlier run left.
        let mut env = Vec::new();
        let kind = match variant {
            Variant::TrusoKafka | Variant::TrusoPostgres => {
                if variant == Variant::TrusoPostgres {
                    let url = &servers.postgres_url;
                    ensure_absent(url, SCHEMA_EXISTS, "schema", &relation)
                        .await
                        .with_context(new_names)?;
                }
                let name = agent_type(&opts.run_id);
                env = storage_settings(variant, servers, &relation);
                let target = truso_target(&name, &env).await.with_context(new_names)?;
                env.extend(pairs(&[
                    ("TRUSO_AGENT_NAME", &name),
                    ("TRUSO_PARTITIONS", &PARTITIONS.to_string()),
                    ("TRUSO_STORE", STORE),
                    // The recoveries are logged at this level.
                    ("RUST_LOG", "info"),
                ]));
                if let Some(timeout) = opts.liveness_timeout {
                    let ms = timeout.as_millis().to_string();
                    env.extend(pairs(&[("TRUSO_LIVENESS_TIMEOUT_MS", &ms)]));
                }
                let state_dir = opts.state_dir.clone();
                Subject::Truso {
                    target: Arc::new(target),
                    state_dir: state_dir.unwrap_or_else(|| dir.join("state")),
                }
            }
            Variant::Naive => {
                let url = &servers.postgres_url;
                ensure_absent(url, TABLE_EXISTS, "table", &relation)
                    .await
                    .with_context(new_names)?;
                env = pairs(&[("BENCH_POSTGRES_URL", url)]);
                Subject::Http(Arc::new(HttpTarget::new(String::new())?))
            }
            Variant::Floor => Subject::Http(Arc::new(HttpTarget::new(String::new())?)),
        };

        // Last of the names, so that a failed check leaves nothing behind.
        new_dir(&opts.work_dir, &dir).with_context(new_names)?;

        let starting_stub = || doing("starting the stub");
        let delay = opts.llm_delay.as_millis().to_string();
        let args = ["--listen", "127.0.0.1:0", "--llm-delay-ms", &delay].map(str::to_owned);
        let binary = bin("bench-stub").with_context(starting_stub)?;
        let proc =
            Proc::spawn(&binary, &args, &[], &dir.join("stub.log")).with_context(starting_stub)?;
        let address = listening(&proc).await.with_context(starting_stub)?;
        let stub = Stub {
            _proc: proc,
            address,
        };

        let stub_url = format!("http://{}", stub.address);
        let (binary, args) = match variant {
            Variant::TrusoKafka | Variant::TrusoPostgres => {
                env.extend(pairs(&[("BENCH_STUB_URL", &stub_url)]));
                let limit = opts.max_concurrent_effects.map(|n| n.to_string());
                let args = limit.map(|n| ["--max-concurrent-effects".to_owned(), n]);
                ("bench-node", args.into_iter().flatten().collect())
            }
            Variant::Naive | Variant::Floor => {
                let mut args = vec!["--listen", "127.0.0.1:0", "--stub-url", &stub_url];
                if variant == Variant::Naive {
                    args.extend(["--state", "postgres", "--table", &relation]);
                } else {
                    args.extend(["--state", "memory"]);
                }
                ("bench-naive", args.into_iter().map(str::to_owned).collect())
            }
        };
        let starting = || doing("starting the node or service");
        let mut launch = Launch {
            binary: bin(binary).with_context(starting)?,
            args,
            env,
            dir,
            starts: 0,
        };
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("cannot build the HTTP client")?;
        let stack = Stack {
            variant,
            run_id: opts.run_id.clone(),
            subject: launch.start(kind.state_dir()).with_context(starting)?,
            stub,
            kind,
            launch,
            client,
        };
        stack.find_subject().await.with_context(starting)?;
        stack.wait_ready().await?;
        Ok(stack)
    }

    /// Points the target at the address a service listens on.
    async fn find_subject(&self) -> anyhow::Result<()> {
        if let Subject::Http(target) = &self.kind {
            target.set_address(listening(&self.subject).await?);
        }
        Ok(())
    }

    /// Waits until the subject is ready, as [`Stack::start`] does. For
    /// after [`Stack::restart_subject`].
    ///
    /// # Errors
    ///
    /// If the subject ends or is not ready in time. The message (`{:#}`)
    /// names the variant.
    pub async fn wait_ready(&self) -> anyhow::Result<()> {
        let ready = match &self.kind {
            Subject::Truso { .. } => {
                wait_lines(&self.subject, READY_TIMEOUT, |lines| {
                    let recovered = lines.iter().filter_map(|line| recovered(line));
                    let mut partitions: Vec<i32> = recovered.map(|r| r.partition).collect();
                    partitions.sort_unstable();
                    partitions.dedup();
                    (partitions.len() == PARTITIONS).then_some(())
                })
                .await
            }
            Subject::Http(_) => self.wait_healthy().await,
        };
        ready.with_context(|| {
            format!(
                "{}: waiting until the node or service is ready",
                self.variant.name()
            )
        })
    }

    async fn wait_healthy(&self) -> anyhow::Result<()> {
        let address = listening(&self.subject).await?;
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let request = self.client.get(format!("http://{address}/healthz"));
            // The connection is accepted before the state is open, and then
            // breaks if the process ends.
            if request.send().await.is_ok_and(|r| r.status().is_success()) {
                return Ok(());
            }
            self.subject.look(|_| None::<()>)?;
            if Instant::now() >= deadline {
                return Err(self.subject.timed_out(READY_TIMEOUT));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// The target that sends to the subject. Every call returns the same
    /// one, and it goes on working after [`Stack::restart_subject`].
    ///
    /// # Errors
    ///
    /// Never at present.
    pub fn target(&self) -> anyhow::Result<Arc<dyn Target>> {
        Ok(match &self.kind {
            Subject::Truso { target, .. } => Arc::clone(target) as Arc<dyn Target>,
            Subject::Http(target) => Arc::clone(target) as Arc<dyn Target>,
        })
    }

    /// Kills the node or service with SIGKILL and reaps it. The stub, and
    /// with it the ledger, stays.
    pub fn kill_subject(&mut self) {
        self.subject.kill9();
    }

    /// Starts the node or service again on what it stored, killing it first
    /// if it still runs. A node gets `state_dir`, or with `None` the
    /// directory it had; a service has none and ignores it.
    ///
    /// Returns once a node was started, or a service listens: see
    /// [`Stack::wait_ready`].
    ///
    /// # Errors
    ///
    /// If the process does not start. The message (`{:#}`) names the variant.
    pub async fn restart_subject(&mut self, state_dir: Option<PathBuf>) -> anyhow::Result<()> {
        self.subject.kill9();
        if let (Some(new), Subject::Truso { state_dir, .. }) = (state_dir, &mut self.kind) {
            *state_dir = new;
        }
        let restarting = || {
            let variant = self.variant.name();
            format!("{variant}: restarting the node or service")
        };
        self.subject = self
            .launch
            .start(self.kind.state_dir())
            .with_context(restarting)?;
        self.find_subject().await.with_context(restarting)
    }

    /// What it runs.
    pub fn variant(&self) -> Variant {
        self.variant
    }

    /// The agent type of a Truso node.
    pub fn agent_type(&self) -> String {
        agent_type(&self.run_id)
    }

    /// The PostgreSQL schema of a Truso node, or the table of the baseline.
    pub fn relation(&self) -> String {
        relation(&self.run_id)
    }

    /// The state directory of a Truso node; `None` for a baseline.
    pub fn state_dir(&self) -> Option<&Path> {
        self.kind.state_dir()
    }

    /// The node or service.
    pub fn subject(&self) -> &Proc {
        &self.subject
    }

    /// What reached the stub so far.
    ///
    /// # Errors
    ///
    /// If the stub does not answer.
    pub async fn ledger(&self) -> anyhow::Result<Ledger> {
        let read = async {
            let request = self
                .client
                .get(format!("http://{}/ledger", self.stub.address));
            let response = request.send().await?.error_for_status()?;
            anyhow::Ok(serde_json::from_slice(&response.bytes().await?)?)
        };
        read.await
            .with_context(|| format!("{}: reading the stub's ledger", self.variant.name()))
    }

    /// The recoveries the node logged since its last start, in order; none
    /// for a baseline.
    pub fn recovered_lines(&self) -> Vec<Recovered> {
        let lines = self.subject.lines().unwrap_or_default();
        lines.iter().filter_map(|line| recovered(line)).collect()
    }
}

impl Subject {
    fn state_dir(&self) -> Option<&Path> {
        match self {
            Subject::Truso { state_dir, .. } => Some(state_dir),
            Subject::Http(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sampler_ends_once_an_exit_was_seen() {
        let log = std::env::temp_dir().join(format!("truso-bench-procs-{}", std::process::id()));
        let proc = Proc::spawn(Path::new("/usr/bin/true"), &[], &[], &log);
        let proc = proc.unwrap_or_else(|e| panic!("{e:#}"));
        let _ = fs::remove_file(&log);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !matches!(proc.exited(), Ok(Some(_))) {
            assert!(Instant::now() < deadline, "still running");
            std::thread::sleep(POLL);
        }
        // The sampler's thread holds the other reference.
        while Arc::strong_count(&proc.held) > 1 {
            assert!(Instant::now() < deadline, "still sampling");
            std::thread::sleep(POLL);
        }
    }

    #[test]
    fn a_recovery_is_read_from_the_json_log() {
        let line = r#"{"timestamp":"2026-12-30T10:00:00.250000Z","level":"INFO","fields":{"message":"partition recovered","node_id":"n","agent_type":"t","partition":3,"resident":1,"replayed":7,"from_snapshots":2,"took_ms":15},"target":"truso_runtime::partition"}"#;
        assert_eq!(
            recovered(line),
            Some(Recovered {
                partition: 3,
                took_ms: 15.0,
                from_snapshots: 2,
                replayed: 7,
                logged_unix_ms: 1_798_624_800_250.0,
            })
        );
        for other in [
            "listening 127.0.0.1:1",
            r#"{"timestamp":"2026-12-30T10:00:00Z","fields":{"message":"store wiped","partition":3}}"#,
            &line[..line.len() - 20],
        ] {
            assert_eq!(recovered(other), None);
        }
    }
}
