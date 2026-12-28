//! A gateway and a node on the storage of `TRUSO_TEST_STORAGE`, for the
//! route tests.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use counter::Counter;
use reqwest::{Client, Method, RequestBuilder};
use serde_json::Value;
use tokio::sync::{OnceCell, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use truso_core::Envelope;
use truso_gateway::{GatewayConfig, Tokens, new_token, serve};
use truso_runtime::{AgentOptions, Node};
use truso_sdk_env::agents::{self, Clerk, SummaryOnce, Talker};
use truso_storage::partition_for;
use truso_testkit::StorageFixture;

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();

/// The storage fixture of the test process, started on first use.
pub async fn fixture() -> &'static StorageFixture {
    STORAGE.get_or_init(StorageFixture::start).await
}

/// Partition count of every agent type in these tests.
pub const PARTITIONS: i32 = 4;
/// Upper bound on any wait for the node, the backend or the gateway.
pub const T: Duration = Duration::from_secs(150);

/// Every role of a tokens file.
pub const ALL_ROLES: &[&str] = &["send", "read", "reply", "erase", "admin"];

/// What runs an agent type.
#[derive(Clone, Copy, PartialEq)]
pub enum Runs {
    /// The counter example.
    Counter,
    /// The counter example, encrypted.
    EncryptedCounter,
    /// [`Clerk`], which opens human waits.
    Clerk,
    /// [`Talker`], whose conversation gets a context view.
    Talker,
    /// No node: its commands stay unprocessed.
    Nothing,
}

/// An entry of the gateway's tokens file.
pub struct Token<'a> {
    pub name: &'a str,
    pub roles: &'a [&'a str],
    pub types: &'a [&'a str],
}

/// What the gateway answered.
#[derive(Debug)]
pub struct Answer {
    pub status: u16,
    pub body: Value,
}

/// A running gateway, and a node running its agent types.
pub struct Gw {
    base: String,
    client: Client,
    /// Token by entry name.
    tokens: HashMap<String, String>,
    stop: Vec<oneshot::Sender<()>>,
    gateway: JoinHandle<()>,
    node: Option<JoinHandle<()>>,
}

/// An address free now, outside the range outgoing connections are given
/// ports from: the parallel tests open many before the gateway binds.
fn free_address() -> SocketAddr {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = (std::process::id() % 20_000) as u16;
    for _ in 0..20_000 {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = 10_000 + (first + n % 20_000) % 20_000;
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        if TcpListener::bind(address).is_ok() {
            return address;
        }
    }
    panic!("no free port");
}

impl Gw {
    /// Sets up `types` (names from [`StorageFixture::unique_name`]), runs a
    /// node for them and a gateway that serves them to `tokens`, and waits
    /// until the gateway is ready.
    pub async fn start(f: &StorageFixture, types: &[(&str, Runs)], tokens: &[Token<'_>]) -> Gw {
        Gw::start_with(f, types, tokens, GatewayConfig::default()).await
    }

    /// As [`Gw::start`], with the settings of `config` but its address, types
    /// and tokens.
    pub async fn start_with(
        f: &StorageFixture,
        types: &[(&str, Runs)],
        tokens: &[Token<'_>],
        config: GatewayConfig,
    ) -> Gw {
        let storage = f.storage();
        for (name, _) in types {
            storage.ensure(name, PARTITIONS).await.unwrap();
        }
        let mut stops = Vec::new();
        let node = types.iter().any(|(_, runs)| *runs != Runs::Nothing);
        let node = node.then(|| {
            let mut builder = Node::builder()
                .storage(f.storage())
                .node_id("gateway-node")
                .llm(Arc::new(SummaryOnce::default()));
            for (name, runs) in types {
                let opts = AgentOptions::new(PARTITIONS).name(*name);
                builder = match runs {
                    Runs::Counter => builder.register::<Counter>(opts),
                    Runs::EncryptedCounter => builder.register::<Counter>(opts.encrypted(true)),
                    Runs::Clerk => builder.register::<Clerk>(opts),
                    Runs::Talker => builder.register::<Talker>(opts.conversation(agents::policy())),
                    Runs::Nothing => builder,
                };
            }
            let node = builder.build().unwrap();
            let (stop, stopped) = oneshot::channel::<()>();
            stops.push(stop);
            tokio::spawn(async move {
                let ran = node.run(async {
                    let _ = stopped.await;
                });
                ran.await.expect("the node failed");
            })
        });

        let mut file = String::new();
        let mut by_name = HashMap::new();
        for token in tokens {
            let (secret, sha256) = new_token();
            file += &format!(
                "[[token]]\nname = {:?}\nsha256 = \"{sha256}\"\nroles = {:?}\ntypes = {:?}\n",
                token.name, token.roles, token.types
            );
            by_name.insert(token.name.to_owned(), secret);
        }
        let listen = free_address();
        let config = GatewayConfig {
            listen,
            types: types.iter().map(|(name, _)| (*name).to_owned()).collect(),
            tokens: Some(Tokens::from_toml(&file).unwrap()),
            ..config
        };
        let (stop, stopped) = oneshot::channel::<()>();
        stops.push(stop);
        let gateway = tokio::spawn(async move {
            let served = serve(storage, config, async {
                let _ = stopped.await;
            });
            served.await.expect("the gateway failed");
        });
        let gw = Gw {
            base: format!("http://{listen}"),
            client: Client::builder().no_proxy().build().unwrap(),
            tokens: by_name,
            stop: stops,
            gateway,
            node,
        };
        let ready = async {
            loop {
                assert!(!gw.gateway.is_finished(), "the gateway stopped");
                // Fails until it listens.
                let asked = gw.client.get(format!("{}/readyz", gw.base)).send().await;
                if asked.is_ok_and(|r| r.status().as_u16() == 200) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        timeout(T, ready).await.expect("the gateway is not ready");
        gw
    }

    /// `POST path` with the token of entry `token` (none if there is no such
    /// entry), `headers` and `body`.
    pub async fn post(
        &self,
        path: &str,
        token: &str,
        headers: &[(&str, &[u8])],
        body: impl Into<Vec<u8>>,
    ) -> Answer {
        self.ask(Method::POST, path, token, headers, body.into())
            .await
    }

    /// `GET path`, otherwise as [`Gw::post`].
    pub async fn get(&self, path: &str, token: &str, headers: &[(&str, &[u8])]) -> Answer {
        self.ask(Method::GET, path, token, headers, Vec::new())
            .await
    }

    /// A request with the token of entry `token`, not sent yet.
    pub fn request(&self, method: Method, path: &str, token: &str) -> RequestBuilder {
        let request = self.client.request(method, format!("{}{path}", self.base));
        match self.tokens.get(token) {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }

    async fn ask(
        &self,
        method: Method,
        path: &str,
        token: &str,
        headers: &[(&str, &[u8])],
        body: Vec<u8>,
    ) -> Answer {
        let mut request = self.request(method, path, token);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let asked = async {
            let response = request.body(body).send().await.expect("no answer");
            let status = response.status().as_u16();
            let body = response.bytes().await.expect("no body");
            let body = serde_json::from_slice(&body);
            Answer {
                status,
                body: body.unwrap_or_else(|_| panic!("{status}: the body is not JSON")),
            }
        };
        timeout(T, asked).await.expect("no answer in time")
    }

    /// Stops the gateway and the node; both must end without a failure.
    pub async fn stop(self) {
        for stop in self.stop {
            let _ = stop.send(());
        }
        for task in [Some(self.gateway), self.node].into_iter().flatten() {
            timeout(T, task).await.expect("did not stop").unwrap();
        }
    }
}

/// The committed journal records of `agent`, in sequence order.
pub async fn journal(f: &StorageFixture, name: &str, agent: &str) -> Vec<Envelope> {
    let p = partition_for(agent, PARTITIONS);
    let reader = f.storage().reader();
    let read = timeout(T, reader.read_partition(name, p, 0)).await;
    let mut records: Vec<Envelope> = read.unwrap().unwrap().into_iter().map(|r| r.1).collect();
    records.retain(|env| env.agent_id == agent);
    records.sort_by_key(|env| env.seq);
    records
}
