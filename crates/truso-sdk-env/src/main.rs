//! A storage backend, a node and the HTTP gateway for the client SDKs' tests,
//! driven over stdin and stdout so that a test in any language can use it.
//!
//! The backend is the one `TRUSO_TEST_STORAGE` selects, in a container of its
//! own. Once the gateway is ready, one line of JSON on stdout names it, the
//! agent types and the tokens. Each line of stdin is then a command
//! (`stop-gateway`, `start-gateway`, `stop-node`, `start-node`), answered by
//! one line of JSON. The end of stdin, or SIGTERM, ends the process. Logs go to
//! stderr.

use std::future::Future;
use std::io::{self, BufRead, Write};
use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use clap::Parser;
use counter::Counter;
use serde_json::{Value, json};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use truso_gateway::{GatewayConfig, Tokens, new_token, serve};
use truso_runtime::{AgentOptions, Node};
use truso_sdk_env::agents::Clerk;
use truso_testkit::StorageFixture;

/// Partition count of every agent type.
const PARTITIONS: i32 = 4;
/// Upper bound on a start or a stop of the node or the gateway.
const T: Duration = Duration::from_secs(150);

/// A storage backend, a node and a gateway for the client SDKs' tests.
#[derive(Parser)]
struct Args {
    /// The gateway's address, a loopback one: the ready line gives away tokens
    /// that may do everything.
    #[arg(long, default_value = "127.0.0.1:18080")]
    listen: SocketAddr,
    /// Most records a follower of the gateway keeps.
    #[arg(long)]
    window_records: Option<usize>,
    /// Longest a follower of the gateway keeps a record, in milliseconds.
    #[arg(long)]
    window_age_ms: Option<u64>,
}

/// The names of the four agent types.
struct Types {
    counter: String,
    sealed: String,
    clerk: String,
    /// Served, run by no node.
    idle: String,
}

/// The node or the gateway, running on a task of its own.
struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<()>>,
}

impl Running {
    /// Spawns what `run` makes of the future that tells it to stop.
    fn spawn<F>(run: impl FnOnce(Shutdown) -> F) -> Running
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run(Shutdown(stopped)));
        Running { stop, task }
    }

    /// Tells it to stop and waits until it has.
    async fn stop(self) -> Result<()> {
        let _ = self.stop.send(());
        timeout(T, self.task).await.context("did not stop")??
    }
}

/// Tells a [`Running`] task to stop.
struct Shutdown(oneshot::Receiver<()>);

impl Shutdown {
    async fn wait(self) {
        let _ = self.0.await;
    }
}

/// Why `running` ended on its own; pends while it runs or is stopped.
async fn failed(running: &mut Option<Running>) -> anyhow::Error {
    let Some(running) = running else {
        return std::future::pending().await;
    };
    match (&mut running.task).await {
        Ok(Ok(())) => anyhow!("ended on its own"),
        Ok(Err(e)) => e,
        Err(e) => e.into(),
    }
}

/// The backend and what runs on it.
struct Env {
    fixture: StorageFixture,
    types: Types,
    /// The gateway's settings, the same on every start.
    config: GatewayConfig,
    node: Option<Running>,
    gateway: Option<Running>,
}

impl Env {
    fn start_node(&mut self) -> Result<()> {
        if self.node.is_some() {
            return Ok(());
        }
        let types = &self.types;
        let opts = |name: &str| AgentOptions::new(PARTITIONS).name(name);
        let node = Node::builder()
            .storage(self.fixture.storage())
            .node_id("sdk-env-node")
            .register::<Counter>(opts(&types.counter))
            .register::<Counter>(opts(&types.sealed).encrypted(true))
            .register::<Clerk>(opts(&types.clerk))
            .build()?;
        self.node = Some(Running::spawn(|shutdown| async move {
            node.run(shutdown.wait()).await.context("the node failed")
        }));
        Ok(())
    }

    /// Starts the gateway, unless it runs, and waits until it is ready.
    async fn start_gateway(&mut self) -> Result<()> {
        let listen = self.config.listen;
        if self.gateway.is_none() {
            // Another process on the address would answer for this gateway.
            TcpListener::bind(listen).with_context(|| format!("cannot listen on {listen}"))?;
            let (storage, config) = (self.fixture.storage(), self.config.clone());
            self.gateway = Some(Running::spawn(|shutdown| async move {
                let served = serve(storage, config, shutdown.wait()).await;
                served.context("the gateway failed")
            }));
        }
        let client = reqwest::Client::builder().no_proxy().build()?;
        let url = format!("http://{listen}/readyz");
        let ready = async {
            loop {
                // Fails until it listens.
                let asked = client.get(&url).send().await;
                if asked.is_ok_and(|r| r.status().as_u16() == 200) {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            e = failed(&mut self.gateway) => Err(e),
            ready = timeout(T, ready) => ready.context("the gateway is not ready"),
        }
    }

    /// Does what the stdin line `command` says; returns the line that answers.
    async fn obey(&mut self, command: &str) -> Result<Value> {
        let event = match command {
            "stop-gateway" => {
                if let Some(gateway) = self.gateway.take() {
                    gateway.stop().await?;
                }
                "gateway-stopped"
            }
            "start-gateway" => {
                self.start_gateway().await?;
                "ready"
            }
            "stop-node" => {
                if let Some(node) = self.node.take() {
                    node.stop().await?;
                }
                "node-stopped"
            }
            "start-node" => {
                self.start_node()?;
                "node-started"
            }
            _ => return Ok(json!({"event": "error", "message": "unknown command"})),
        };
        Ok(json!({ "event": event }))
    }

    /// Stops the gateway and the node.
    async fn stop(mut self) -> Result<()> {
        for running in [self.gateway.take(), self.node.take()]
            .into_iter()
            .flatten()
        {
            running.stop().await?;
        }
        Ok(())
    }
}

/// The tokens of the ready line, and the gateway's tokens file for them.
/// `unserved` is the type of the token `elsewhere`.
fn tokens(unserved: &str) -> Result<(Value, Tokens)> {
    let every: &[&str] = &["send", "read", "reply", "erase", "admin"];
    let entries = [
        ("all", every, "*"),
        ("sender", &["send"], "*"),
        ("reader", &["read"], "*"),
        ("elsewhere", every, unserved),
    ];
    let mut secrets = serde_json::Map::new();
    let mut file = String::new();
    for (name, roles, agent_type) in entries {
        let (secret, sha256) = new_token();
        file += &format!(
            "[[token]]\nname = {name:?}\nsha256 = \"{sha256}\"\nroles = {roles:?}\ntypes = [{agent_type:?}]\n"
        );
        secrets.insert(name.to_owned(), secret.into());
    }
    Ok((secrets.into(), Tokens::from_toml(&file)?))
}

/// Starts the backend, the node and the gateway; returns them and the ready
/// line.
async fn start(args: Args) -> Result<(Env, Value)> {
    let fixture = StorageFixture::start().await;
    let types = Types {
        counter: fixture.unique_name("counter"),
        sealed: fixture.unique_name("sealed"),
        clerk: fixture.unique_name("clerk"),
        idle: fixture.unique_name("idle"),
    };
    let served = [&types.counter, &types.sealed, &types.clerk, &types.idle];
    let storage = fixture.storage();
    for name in served {
        storage.ensure(name, PARTITIONS).await?;
    }
    let (secrets, tokens) = tokens(&fixture.unique_name("elsewhere"))?;
    let defaults = GatewayConfig::default();
    let config = GatewayConfig {
        listen: args.listen,
        types: served.into_iter().cloned().collect(),
        tokens: Some(tokens),
        window_records: args.window_records.unwrap_or(defaults.window_records),
        window_age: args
            .window_age_ms
            .map_or(defaults.window_age, Duration::from_millis),
        ..defaults
    };
    let ready = json!({
        "event": "ready",
        "base_url": format!("http://{}", args.listen),
        "types": {
            "counter": types.counter,
            "sealed": types.sealed,
            "clerk": types.clerk,
            "idle": types.idle,
        },
        "tokens": secrets,
    });
    let mut env = Env {
        fixture,
        types,
        config,
        node: None,
        gateway: None,
    };
    env.start_node()?;
    env.start_gateway().await?;
    Ok((env, ready))
}

/// The lines of stdin, read on a thread of its own: a read of stdin cannot be
/// cancelled, and the runtime would wait for one of its own at exit.
fn stdin_lines() -> mpsc::UnboundedReceiver<io::Result<String>> {
    let (lines, read) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let failed = line.is_err();
            if lines.send(line).is_err() || failed {
                break;
            }
        }
    });
    read
}

/// Writes one line of JSON on stdout.
fn say(line: &Value) -> io::Result<()> {
    writeln!(io::stdout().lock(), "{line}")
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.listen.port() != 0, "--listen needs a port");
    ensure!(
        args.listen.ip().is_loopback(),
        "--listen takes a loopback address only, not {}",
        args.listen.ip()
    );
    let filter =
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .init();
    let mut term = signal(SignalKind::terminate())?;
    let mut lines = stdin_lines();
    let (mut env, ready) = tokio::select! {
        _ = term.recv() => return Ok(()),
        started = start(args) => started?,
    };
    say(&ready)?;
    loop {
        tokio::select! {
            _ = term.recv() => break,
            line = lines.recv() => {
                let Some(line) = line else { break };
                say(&env.obey(line?.trim()).await?)?;
            }
            e = failed(&mut env.node) => return Err(e),
            e = failed(&mut env.gateway) => return Err(e),
        }
    }
    env.stop().await
}
