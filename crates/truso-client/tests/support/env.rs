//! A real gateway and node from the `truso-sdk-env` binary
//! (`crates/truso-sdk-env`), which needs Docker; `TRUSO_TEST_STORAGE` selects
//! the storage backend. The binary is the one `TRUSO_SDK_ENV` names, or else
//! it is built once.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Mutex, OnceCell, oneshot};
use tokio::time::timeout;
use truso_testkit::free_address;

/// The environment gives a start or a stop of the node or the gateway 150 s.
const COMMAND: Duration = Duration::from_secs(200);
/// The first run pulls and starts a container.
const READY: Duration = Duration::from_secs(300);
/// Building the binary from nothing.
const BUILD: Duration = Duration::from_secs(1200);
/// Stopping the node and the gateway and removing the container.
const EXIT: Duration = Duration::from_secs(60);

/// The ready line.
#[derive(Clone, Default, Deserialize)]
pub struct Info {
    pub base_url: String,
    pub types: Types,
    pub tokens: Tokens,
}

/// The names of the agent types.
#[derive(Clone, Default, Deserialize)]
pub struct Types {
    pub counter: String,
    pub sealed: String,
    pub clerk: String,
    /// Served, run by no node.
    pub idle: String,
}

/// Bearer tokens by what they may do.
#[derive(Clone, Default, Deserialize)]
pub struct Tokens {
    pub all: String,
    pub sender: String,
    pub reader: String,
    pub elsewhere: String,
}

/// A running environment, ended when dropped.
pub struct Env {
    pub info: Info,
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: Lines<BufReader<ChildStdout>>,
    /// Its stderr.
    log: PathBuf,
    /// After a command that failed, the answer that was due may still come,
    /// and would be read as that of the next one.
    broken: bool,
}

/// The one environment of the tests that do not stop any of it. It runs until
/// the test process ends: the end of its stdin then ends it. One that does not
/// start is not started again: each start can take minutes to fail.
pub async fn shared() -> &'static Info {
    static SHARED: OnceCell<Option<Info>> = OnceCell::const_new();
    let start = || async {
        let (started, info) = oneshot::channel();
        // A runtime of its own: the one of a test ends with the test.
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(async move {
                let env = Env::start(&[]).await;
                if started.send(env.info.clone()).is_ok() {
                    std::future::pending::<()>().await;
                }
            });
        });
        info.await.ok()
    };
    let started = SHARED.get_or_init(start).await.as_ref();
    started.expect("the environment did not start: see the panic of its thread")
}

/// The binary to run.
async fn binary() -> &'static Path {
    static BINARY: OnceCell<PathBuf> = OnceCell::const_new();
    let find = || async {
        if let Some(named) = std::env::var_os("TRUSO_SDK_ENV") {
            let named = PathBuf::from(named);
            assert!(named.is_file(), "TRUSO_SDK_ENV names no file: {named:?}");
            return named;
        }
        let build = Command::new(env!("CARGO"))
            .args(["build", "-p", "truso-sdk-env", "--message-format=json"])
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .output();
        let built = timeout(BUILD, build).await;
        let built = built.expect("not built in time").expect("cargo");
        assert!(built.status.success(), "truso-sdk-env does not build");
        let messages = String::from_utf8(built.stdout).expect("UTF-8");
        messages
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|message| message["target"]["name"] == "truso-sdk-env")
            .find_map(|message| message["executable"].as_str().map(PathBuf::from))
            .expect("cargo named no executable")
    };
    BINARY.get_or_init(find).await
}

impl Env {
    /// Starts one with `args` after its address, and reads its ready line.
    pub async fn start(args: &[&str]) -> Env {
        static STARTED: AtomicUsize = AtomicUsize::new(0);
        // From the probe of the port to the spawn: the child of another start
        // could inherit the probing socket, and hold the port.
        static SPAWNING: Mutex<()> = Mutex::const_new(());
        let binary = binary().await;
        let spawning = SPAWNING.lock().await;
        let address = free_address();
        let log = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "sdk-env-{}-{}.log",
            std::process::id(),
            STARTED.fetch_add(1, Ordering::Relaxed),
        ));
        let mut child = Command::new(binary)
            .args(["--listen", &address.to_string()])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(File::create(&log).expect("a log file"))
            .kill_on_drop(true)
            .spawn()
            .expect("truso-sdk-env does not start");
        drop(spawning);
        let mut env = Env {
            // Until the ready line is read: dropped before that, it is ended.
            info: Info::default(),
            stdin: child.stdin.take(),
            stdout: BufReader::new(child.stdout.take().expect("stdout")).lines(),
            child,
            log,
            broken: false,
        };
        env.info = env.line(READY).await;
        env
    }

    /// The next line of stdout, read as `T`.
    async fn line<T: DeserializeOwned>(&mut self, within: Duration) -> T {
        let read = timeout(within, self.stdout.next_line()).await;
        match read {
            Ok(Ok(Some(line))) => serde_json::from_str(&line).expect("a line of stdout"),
            _ => {
                let log = fs::read(&self.log).unwrap_or_default();
                let tail = &log[log.len().saturating_sub(4_000)..];
                panic!(
                    "truso-sdk-env gave no answer; its stderr ends:\n{}",
                    String::from_utf8_lossy(tail)
                );
            }
        }
    }

    async fn tell(&mut self, command: &str, expected: &str) {
        assert!(!self.broken, "an earlier command failed");
        self.broken = true;
        let stdin = self.stdin.as_mut().expect("stdin");
        let line = format!("{command}\n");
        stdin.write_all(line.as_bytes()).await.expect("stdin");
        stdin.flush().await.expect("stdin");
        let answer: Value = self.line(COMMAND).await;
        assert_eq!(answer["event"], expected, "{command}: {answer}");
        self.broken = false;
    }

    pub async fn stop_gateway(&mut self) {
        self.tell("stop-gateway", "gateway-stopped").await;
    }

    pub async fn start_gateway(&mut self) {
        self.tell("start-gateway", "ready").await;
    }

    pub async fn stop_node(&mut self) {
        self.tell("stop-node", "node-stopped").await;
    }

    pub async fn start_node(&mut self) {
        self.tell("start-node", "node-started").await;
    }
}

impl Drop for Env {
    /// Lets it end by itself, so that it removes its container;
    /// `kill_on_drop` is for one that does not.
    fn drop(&mut self) {
        self.stdin = None;
        // While it starts it does not read stdin.
        if let Some(pid) = self.child.id() {
            let _ = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status();
        }
        let deadline = std::time::Instant::now() + EXIT;
        while matches!(self.child.try_wait(), Ok(None)) && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}
