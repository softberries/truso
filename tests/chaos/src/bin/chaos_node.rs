//! A Truso node for the chaos tests: runs the counter and echo-LLM agents,
//! with a fake LLM and the runtime's fail points compiled in, the tool
//! agent with three HTTP tools if given a tool URL, and the digest agent if
//! given its name, until Ctrl-C or SIGTERM.
//!
//! `TRUSO_STORAGE` chooses the storage backend (`kafka`, the default, or
//! `postgres`), configured from the backend's own variables, as
//! `truso_backends::from_env` reads them (`TRUSO_KAFKA_BOOTSTRAP`;
//! `TRUSO_POSTGRES_URL`, `TRUSO_POSTGRES_SCHEMA`). Reads the partition count
//! from `TRUSO_PARTITIONS` (required) and the agent type names from
//! `TRUSO_COUNTER_NAME` and `TRUSO_ECHO_LLM_NAME` (default `counter` and
//! `echo-llm`).
//! `TRUSO_FAILPOINT=<name>:<n>` aborts the process on the n-th hit of fail
//! point `<name>`; `<name>:<n>:hold` blocks there instead until the file
//! named by `TRUSO_FAILPOINT_RELEASE` exists.
//!
//! `TRUSO_STORE` (`memory`, `redb`, or `rocksdb` if built with that feature)
//! and `TRUSO_STATE_DIR` choose the local state store; each node needs a
//! directory of its own. Without `TRUSO_STORE` the library default applies:
//! redb with a state directory, memory without. `TRUSO_BATCH=<max_commands>:<max_wait_ms>`
//! sets the batching of both agent types (default `64:5`; `1:0` turns it off).
//! `TRUSO_SNAPSHOTS=<every>:<max_lag>` sets the snapshot policy of every
//! agent type (default the library's, `100:10000`). `TRUSO_MAX_RESIDENT=<n>`
//! and `TRUSO_IDLE_AFTER_MS=<ms>` set the passivation policy of every agent
//! type: at most `<n>` agents in memory per partition (default no limit), and
//! an agent not used for `<ms>` leaves memory (default the library's, 5
//! minutes).
//!
//! `TRUSO_LIVENESS_TIMEOUT_MS` sets how long a node that stopped
//! heartbeating keeps its partitions: on Kafka the consumer group session
//! timeout (librdkafka's default is 45 s), on PostgreSQL the member liveness
//! timeout (default 10 s). A node killed with SIGKILL holds its partitions
//! until it expires; the chaos tests shorten it so that each restart is
//! quick. On Kafka the node also heartbeats every sixth of it (at least
//! every 100 ms); librdkafka applies both to every client and warns that
//! producers ignore them.
//!
//! `TRUSO_TOOL_URL` (a base URL) also registers the HTTP tools `idem`
//! (idempotent), `amo` (at most once) and `query` (queryable), which post to
//! `<url>/<name>` (`query` asks its status at `<url>/query/status`), each
//! with the timeout `TRUSO_TOOL_TIMEOUT_MS` (default 2 000), and the tool
//! agent, allowed all three, under the name `TRUSO_TOOL_AGENT_NAME` (default
//! `tool-agent`).
//!
//! `TRUSO_TOOL_MAX_RESPONSE_BYTES` raises those tools' response limit
//! (`truso_effects::MAX_RESPONSE_BYTES` unless set). `TRUSO_MCP_URL` (an
//! MCP endpoint) also registers that server's tool `amo` as `mcp-amo`, at
//! most once, with the same timeout, and allows it to the tool agent.
//!
//! `TRUSO_LLM_URL` replaces the fake LLM with an `AnthropicProvider`
//! pointed at that base URL (a test's fake of the Messages API).
//! `TRUSO_BLOB_DIR` gives the node a local blob store in that directory,
//! which every node of a test must share (decision 038).
//!
//! `TRUSO_DIGEST_AGENT_NAME` registers the [`digest`] agent under that name,
//! allowed the tool `idem`. Its commands, as JSON:
//! `{"Tool": {"n": <n>, "tool": "<name>"}}` calls the tool with `{"n": <n>}`
//! and `{"Llm": {"n": <n>, "prompt": "<text>"}}` asks the LLM `<text>`;
//! each payload received (the tool's result, the text of a JSON string
//! result as its UTF-8 bytes, or the text of the LLM's answer) is emitted
//! as `{"n", "len", "sha256", "running"}`, where `running` is the agent's
//! running digest after it (see [`digest::chain`]); a call that ends
//! without a payload is emitted as `{"n", "error"}`. The event that records
//! a payload holds the payload itself, so that a node rebuilding the agent
//! from the journal reads it back (from the blob store, when it is over the
//! threshold) and recomputes the digest from it.
//!
//! `TRUSO_ENCRYPTED=true` (or `--encrypted`) registers the digest agent
//! type encrypted: its journal, results and dead letters are sealed under
//! per-agent keys, and it accepts erase commands.
//!
//! `TRUSO_VERSIONED_AGENT_NAME` registers the [`versioned`] agent under that
//! name, at the schema version `TRUSO_VERSIONED_SCHEMA` gives (`1` or `2`;
//! required with the name, anything else is a startup error). The two
//! versions share one agent type: V1 keeps `{"value", "answers"}` and records
//! `{"Added": {"amount"}}`; V2 keeps `{"total", "answers"}`, records
//! `{"Added": {"amount", "source"}}`, upcasts V1 events (`source` is
//! `"legacy"`) and migrates V1 state. Its commands, as JSON:
//! `{"Add": {"amount": <n>}}` adds `<n>` and `{"Ask": {"text": "<text>"}}`
//! asks the LLM `<text>` and keeps its answer; `"Report"` records nothing.
//! Each command and each answer emits `{"total", "answers"}`, the state
//! after it.
//!
//! `TRUSO_TALKER_AGENT_NAME` registers the [`talker`] agent under that name,
//! with a conversation policy that compacts past 4 turns, keeping 2, by a
//! rolling summary on the model `sum` ([`talker::policy`]). The agent
//! records no events of its own: its conversation is journaled by the
//! runtime, so that a node without conversation support that runs another
//! agent type under its name fails on the first conversation record. Its
//! command, as JSON: `{"Say": {"text": "<t>"}}` appends `<t>` as a user turn
//! and makes a conversation call, rejected with `busy` while one is
//! outstanding; each reply is appended and emitted as
//! `{"said": "<t>", "reply": "<text>"}`, `<t>` being the last user turn.
//! The fake LLM answers the summary calls too. `TRUSO_SUMMARY_GATE` names
//! a file: while it exists, the fake LLM holds every call to model `sum`
//! (it checks every 10 ms), so a test can keep the summary calls a node
//! sends in flight, and with them the compactions they belong to. A
//! regeneration's summary calls (the talker accepts the runtime's
//! `regenerate` control command) go to the same model and are held too,
//! and with them the regeneration effect.
//!
//! `TRUSO_WAITER_AGENT_NAME` registers the [`waiter`] agent under that name.
//! Its command, as JSON:
//! `{"Arm": {"timers": <n>, "delay_ms": <d>, "timeout_ms": <t>}}` schedules
//! `<n>` timers, the i-th due `i * <d>` ms after the command, and opens one
//! wait that times out after `<t>` ms. Each firing, accepted reply and
//! timeout emits `{"what": "fired" | "answered" | "timed_out", "id"}`, `id`
//! being the timer's or the wait's.
//!
//! `TRUSO_CALLER_AGENT_NAME` and `TRUSO_CALLEE_AGENT_NAME` register the
//! [`pair`] agents under those names. The caller's command, as JSON:
//! `{"Round": {"n": <n>, "to": "<type>/<id>", "timeout_ms": <t>}}` sends
//! `<n>` messages and one ask that times out after `<t>` ms to the agent
//! `<id>` of type `<type>`, a callee, numbered on from its last round; each
//! reply and each timeout emits
//! `{"end": "answered" | "rejected" | "timed_out", "ask", "number"}`,
//! `number` being the one an answer holds. The callee takes messages only:
//! it emits `{"from": {"type", "id"}, "number", "ask"}` for each, answers
//! every second ask and leaves the others to time out.
//!
//! `TRUSO_TRANSACTION_TIMEOUT_MS` sets, on Kafka only, the producers'
//! transaction timeout (librdkafka's default is 60 s): how long the broker
//! lets a transaction stay open before it aborts it, which by itself fences
//! a stalled writer. On another backend the node refuses it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use counter::Counter;
use echo_llm::EchoLlm;
use tool_agent::{TOOLS, ToolAgent, http_tools};
use tracing_subscriber::EnvFilter;
use truso_blob::ObjectBlobStore;
use truso_effects::{AnthropicProvider, FakeLlm, McpOptions, McpServer, Semantics};
use truso_kafka::{KafkaConfig, KafkaStorage};
use truso_runtime::{AgentOptions, BatchOptions, Node, Passivation, SnapshotPolicy, StoreKind};
use truso_storage::Storage;

#[path = "../pair.rs"]
mod pair;
#[path = "../waiter.rs"]
mod waiter;

/// The Kafka backend's name in `TRUSO_STORAGE`, and the default.
const KAFKA: &str = truso_backends::BACKENDS[0];
/// The MCP server's tool registered with `TRUSO_MCP_URL`.
const MCP_TOOL: &str = "amo";
/// The name `MCP_TOOL` is registered as.
const MCP_TOOL_AS: &str = "mcp-amo";
/// The tool the digest agent may call.
const DIGEST_TOOL: &str = "idem";
/// The API key sent to the fake LLM of `TRUSO_LLM_URL`; not a real key.
const FAKE_API_KEY: &str = "chaos-test-key";

/// Runs the counter and echo-LLM agents until Ctrl-C or SIGTERM.
#[derive(Parser)]
struct Args {
    /// Storage backend: `kafka` (the default) or `postgres`.
    #[arg(long, env = "TRUSO_STORAGE", default_value = KAFKA)]
    storage: String,
    /// Partition count of both agent types' topics.
    #[arg(long, env = "TRUSO_PARTITIONS")]
    partitions: i32,
    /// Agent type name of the counter agent.
    #[arg(long, env = "TRUSO_COUNTER_NAME", default_value = "counter")]
    counter_name: String,
    /// Agent type name of the echo-LLM agent.
    #[arg(long, env = "TRUSO_ECHO_LLM_NAME", default_value = "echo-llm")]
    echo_llm_name: String,
    /// Liveness timeout in milliseconds (Kafka: the group session timeout);
    /// the backend's default if unset. Read by the backend's configuration
    /// too.
    #[arg(long, env = "TRUSO_LIVENESS_TIMEOUT_MS")]
    liveness_timeout_ms: Option<u32>,
    /// Kafka only: transaction timeout in milliseconds; librdkafka's default
    /// if unset.
    #[arg(long, env = "TRUSO_TRANSACTION_TIMEOUT_MS")]
    transaction_timeout_ms: Option<u32>,
    /// Local state store: `memory`, `redb`, or `rocksdb` if built with that
    /// feature; the library default if unset (redb with a state directory,
    /// else memory).
    #[arg(long, env = "TRUSO_STORE")]
    store: Option<StoreKind>,
    /// Directory of the local state stores; required unless the store is `memory`.
    #[arg(long, env = "TRUSO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Commands per transaction, `<max_commands>:<max_wait_ms>`; the
    /// library default `64:5` if unset, `1:0` for one command per transaction.
    #[arg(long, env = "TRUSO_BATCH")]
    batch: Option<BatchOptions>,
    /// Snapshot policy of every agent type, `<every>:<max_lag>`; the library
    /// default (`100:10000`) if unset.
    #[arg(long, env = "TRUSO_SNAPSHOTS", value_parser = snapshot_policy)]
    snapshots: Option<SnapshotPolicy>,
    /// Most agents of each type held in memory per partition; no limit if
    /// unset.
    #[arg(long, env = "TRUSO_MAX_RESIDENT")]
    max_resident: Option<usize>,
    /// Milliseconds without use after which an agent leaves memory; the
    /// library default (5 minutes) if unset.
    #[arg(long, env = "TRUSO_IDLE_AFTER_MS")]
    idle_after_ms: Option<u64>,
    /// Base URL of the HTTP tools; without one, no tool and no tool agent.
    #[arg(long, env = "TRUSO_TOOL_URL")]
    tool_url: Option<String>,
    /// Timeout of every tool call, in milliseconds.
    #[arg(long, env = "TRUSO_TOOL_TIMEOUT_MS", default_value_t = 2_000)]
    tool_timeout_ms: u64,
    /// Agent type name of the tool agent.
    #[arg(long, env = "TRUSO_TOOL_AGENT_NAME", default_value = "tool-agent")]
    tool_agent_name: String,
    /// Response limit of the HTTP tools, in bytes; the tools' default if
    /// unset.
    #[arg(long, env = "TRUSO_TOOL_MAX_RESPONSE_BYTES")]
    tool_max_response_bytes: Option<usize>,
    /// MCP endpoint whose tool `amo` is registered as `mcp-amo`.
    #[arg(long, env = "TRUSO_MCP_URL")]
    mcp_url: Option<String>,
    /// Base URL of an Anthropic Messages API fake; the fake LLM if unset.
    #[arg(long, env = "TRUSO_LLM_URL")]
    llm_url: Option<String>,
    /// A file whose existence holds the fake LLM's summary calls.
    #[arg(long, env = "TRUSO_SUMMARY_GATE")]
    summary_gate: Option<PathBuf>,
    /// Directory of a local blob store shared by every node; none if unset.
    #[arg(long, env = "TRUSO_BLOB_DIR")]
    blob_dir: Option<PathBuf>,
    /// Agent type name of the digest agent; not registered if unset.
    #[arg(long, env = "TRUSO_DIGEST_AGENT_NAME")]
    digest_agent_name: Option<String>,
    /// Registers the digest agent type encrypted, under per-agent keys.
    #[arg(long, env = "TRUSO_ENCRYPTED")]
    encrypted: bool,
    /// Agent type name of the versioned agent; not registered if unset.
    #[arg(long, env = "TRUSO_VERSIONED_AGENT_NAME")]
    versioned_agent_name: Option<String>,
    /// Schema version of the versioned agent, `1` or `2`; required with its
    /// name.
    #[arg(long, env = "TRUSO_VERSIONED_SCHEMA")]
    versioned_schema: Option<u32>,
    /// Agent type name of the talker agent; not registered if unset.
    #[arg(long, env = "TRUSO_TALKER_AGENT_NAME")]
    talker_agent_name: Option<String>,
    /// Agent type name of the waiter agent; not registered if unset.
    #[arg(long, env = "TRUSO_WAITER_AGENT_NAME")]
    waiter_agent_name: Option<String>,
    /// Agent type name of the caller agent; not registered if unset.
    #[arg(long, env = "TRUSO_CALLER_AGENT_NAME")]
    caller_agent_name: Option<String>,
    /// Agent type name of the callee agent; not registered if unset.
    #[arg(long, env = "TRUSO_CALLEE_AGENT_NAME")]
    callee_agent_name: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        // Logs go to files that tests read: no colour codes between fields.
        .with_ansi(false)
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    if let Some(store) = args.store
        && store != StoreKind::Memory
        && args.state_dir.is_none()
    {
        anyhow::bail!("TRUSO_STATE_DIR is required for the {store:?} store");
    }
    let storage = storage(&args).await?;
    let batch = args.batch.unwrap_or_default();
    let snapshots = Some(args.snapshots.unwrap_or_default());
    // The library's default if neither argument is given.
    let passivation = Passivation {
        idle_after: args
            .idle_after_ms
            .map(Duration::from_millis)
            .or(Passivation::default().idle_after),
        max_resident: args.max_resident,
        max_bytes: None,
    };
    let mut builder = Node::builder().storage(storage);
    builder = match &args.llm_url {
        Some(url) => builder.llm(Arc::new(
            AnthropicProvider::new(FAKE_API_KEY)?.base_url(url)?,
        )),
        None => match &args.summary_gate {
            Some(gate) => builder.llm(Arc::new(talker::GatedLlm::new(gate.clone()))),
            None => builder.llm(Arc::new(FakeLlm::new())),
        },
    };
    if let Some(dir) = &args.blob_dir {
        builder = builder.blob_store(Arc::new(ObjectBlobStore::local(dir)?));
    }
    builder = builder
        .register::<Counter>(
            AgentOptions::new(args.partitions)
                .name(args.counter_name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation),
        )
        .register::<EchoLlm>(
            AgentOptions::new(args.partitions)
                .name(args.echo_llm_name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation),
        );
    let tool_timeout = Duration::from_millis(args.tool_timeout_ms);
    if let Some(url) = &args.tool_url {
        for tool in http_tools(url, tool_timeout)? {
            let tool = match args.tool_max_response_bytes {
                Some(n) => tool.max_response_bytes(n),
                None => tool,
            };
            builder = builder.tool(Arc::new(tool));
        }
        let mut allowed: Vec<&str> = TOOLS.map(|(name, _)| name).to_vec();
        if args.mcp_url.is_some() {
            allowed.push(MCP_TOOL_AS);
        }
        builder = builder.register::<ToolAgent>(
            AgentOptions::new(args.partitions)
                .name(args.tool_agent_name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation)
                .tools(allowed),
        );
    }
    if let Some(url) = &args.mcp_url {
        let opts = McpOptions {
            call_timeout: tool_timeout,
            ..McpOptions::default()
        };
        let server = McpServer::connect(url, opts).await?;
        let tool = server.tool_as(MCP_TOOL, MCP_TOOL_AS, Semantics::AtMostOnce)?;
        builder = builder.tool(Arc::new(tool));
    }
    if let Some(name) = args.digest_agent_name {
        builder = builder.register::<digest::DigestAgent>(
            AgentOptions::new(args.partitions)
                .name(name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation)
                .tools([DIGEST_TOOL])
                .encrypted(args.encrypted),
        );
    }
    if let Some(name) = args.versioned_agent_name {
        let options = AgentOptions::new(args.partitions)
            .name(name)
            .batch(batch)
            .snapshots(snapshots)
            .passivation(passivation);
        builder = match args.versioned_schema {
            Some(1) => builder.register::<versioned::VersionedV1>(options),
            Some(2) => builder.register::<versioned::VersionedV2>(options),
            other => anyhow::bail!("TRUSO_VERSIONED_SCHEMA must be 1 or 2, not {other:?}"),
        };
    }
    if let Some(name) = args.talker_agent_name {
        builder = builder.register::<talker::Talker>(
            AgentOptions::new(args.partitions)
                .name(name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation)
                .conversation(talker::policy()),
        );
    }
    if let Some(name) = args.waiter_agent_name {
        builder = builder.register::<waiter::Waiter>(
            AgentOptions::new(args.partitions)
                .name(name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation),
        );
    }
    if let Some(name) = args.caller_agent_name {
        builder = builder.register::<pair::Caller>(
            AgentOptions::new(args.partitions)
                .name(name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation),
        );
    }
    if let Some(name) = args.callee_agent_name {
        builder = builder.register::<pair::Callee>(
            AgentOptions::new(args.partitions)
                .name(name)
                .batch(batch)
                .snapshots(snapshots)
                .passivation(passivation),
        );
    }
    if let Some(store) = args.store {
        builder = builder.store(store);
    }
    if let Some(dir) = args.state_dir {
        builder = builder.state_dir(dir);
    }
    let node = builder.build()?;
    node.run(truso_runtime::stop_signal())
        .await
        .context("node failed")?;
    Ok(())
}

/// Parses a snapshot policy, `<every>:<max_lag>`, for example `5:40`. The
/// node refuses `every` = 0 when it is built.
fn snapshot_policy(s: &str) -> Result<SnapshotPolicy, String> {
    let expected = || format!("snapshots {s:?}: expected <every>:<max_lag>, e.g. 5:40");
    let (every, max_lag) = s.split_once(':').ok_or_else(expected)?;
    Ok(SnapshotPolicy {
        every: every.trim().parse().map_err(|_| expected())?,
        max_lag: max_lag.trim().parse().map_err(|_| expected())?,
    })
}

/// The storage `TRUSO_STORAGE` selects, with the timeouts `args` set.
///
/// Kafka is built here rather than by `truso_backends`, which knows no
/// heartbeat interval or transaction timeout: with the liveness timeout as
/// the session timeout, heartbeats every sixth of it, as before the
/// backends were pluggable.
async fn storage(args: &Args) -> anyhow::Result<Arc<dyn Storage>> {
    if args.storage != KAFKA {
        if args.transaction_timeout_ms.is_some() {
            anyhow::bail!(
                "TRUSO_TRANSACTION_TIMEOUT_MS is for Kafka only, not `{}`",
                args.storage
            );
        }
        return Ok(truso_backends::by_name(&args.storage).await?);
    }
    // Reads TRUSO_LIVENESS_TIMEOUT_MS as the session timeout.
    let mut kafka = KafkaConfig::from_env()?;
    if let Some(ms) = args.liveness_timeout_ms {
        // Heartbeats well inside the session, as librdkafka recommends (at most a third).
        let heartbeat = (ms / 6).max(100);
        kafka
            .overrides
            .push(("heartbeat.interval.ms".to_owned(), heartbeat.to_string()));
    }
    if let Some(ms) = args.transaction_timeout_ms {
        kafka
            .overrides
            .push(("transaction.timeout.ms".to_owned(), ms.to_string()));
    }
    Ok(Arc::new(KafkaStorage::new(kafka)))
}

/// An agent that asks a tool or the LLM for a payload on each command and
/// keeps a running digest of every payload it received.
mod digest {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};
    use truso_blob::BlobRef;
    use truso_core::{Agent, Ctx, Decision, Input, LlmFailure, LlmRequest, ToolOutcome};

    /// The model the agent names; the fake LLM ignores it.
    const MODEL: &str = "claude-opus-5-5";
    /// Most tokens the agent asks for; the fake LLM ignores it.
    const MAX_TOKENS: u32 = 1024;

    /// The digest agent.
    pub struct DigestAgent;

    /// Digest-agent state.
    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
    pub struct State {
        /// The running digest: [`chain`] over the SHA-256 of every payload
        /// received, oldest first; empty before the first.
        pub running: String,
        /// The command number of every call not answered yet, by call id.
        pub pending: BTreeMap<String, u64>,
    }

    /// Commands the agent accepts.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum Cmd {
        /// Calls `tool` with `{"n": n}`.
        Tool {
            /// The command number, echoed in the output.
            n: u64,
            /// Name of the tool to call.
            tool: String,
        },
        /// Asks the LLM `prompt`.
        Llm {
            /// The command number, echoed in the output.
            n: u64,
            /// The text of the user message.
            prompt: String,
        },
    }

    /// Events the agent records.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum Event {
        /// A call was made for command `n`.
        Called {
            /// Id of the call.
            call_id: String,
            /// The command number.
            n: u64,
        },
        /// The call's payload arrived.
        Digested {
            /// Id of the call.
            call_id: String,
            /// The payload, whose SHA-256 `apply` adds to the running digest.
            payload: String,
        },
        /// The call ended without a payload.
        Failed {
            /// Id of the call.
            call_id: String,
        },
    }

    /// The SHA-256 of `bytes`, 64 lowercase hex characters.
    pub fn sha256(bytes: &[u8]) -> String {
        BlobRef::of(bytes, "").hex()
    }

    /// The running digest after `running` takes in a payload whose SHA-256
    /// is `sha256`: the SHA-256 of the two hex strings concatenated.
    pub fn chain(running: &str, sha256: &str) -> String {
        self::sha256(format!("{running}{sha256}").as_bytes())
    }

    impl DigestAgent {
        /// Emits and records the payload of call `call_id`, or rejects the
        /// input if the call is not pending.
        fn digest(
            state: &State,
            call_id: String,
            payload: String,
            ctx: &mut Ctx,
        ) -> Decision<Event> {
            let Some(&n) = state.pending.get(&call_id) else {
                return Decision::Reject(format!("no pending call {call_id}"));
            };
            let sha256 = sha256(payload.as_bytes());
            ctx.emit(&json!({
                "n": n,
                "len": payload.len(),
                "sha256": sha256,
                "running": chain(&state.running, &sha256),
            }));
            Decision::Accept(vec![Event::Digested { call_id, payload }])
        }

        /// Emits and records that call `call_id` ended without a payload.
        fn fail(state: &State, call_id: String, error: &str, ctx: &mut Ctx) -> Decision<Event> {
            let Some(&n) = state.pending.get(&call_id) else {
                return Decision::Reject(format!("no pending call {call_id}"));
            };
            ctx.emit(&json!({"n": n, "error": error}));
            Decision::Accept(vec![Event::Failed { call_id }])
        }
    }

    impl Agent for DigestAgent {
        const TYPE: &'static str = "digest-agent";
        type State = State;
        type Command = Cmd;
        type Event = Event;

        fn handle(state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
            match input {
                Input::Command(Cmd::Tool { n, tool }) => {
                    let call_id = ctx.call_tool(&tool, &json!({ "n": n })).to_string();
                    Decision::Accept(vec![Event::Called { call_id, n }])
                }
                Input::Command(Cmd::Llm { n, prompt }) => {
                    let call_id = ctx
                        .call_llm(LlmRequest::prompt(MODEL, prompt, MAX_TOKENS))
                        .to_string();
                    Decision::Accept(vec![Event::Called { call_id, n }])
                }
                Input::LlmResult(result) => {
                    let text = result.text();
                    Self::digest(state, result.call_id.to_string(), text, ctx)
                }
                Input::ToolResult(result) => {
                    let call_id = result.call_id.to_string();
                    match result.outcome {
                        ToolOutcome::Ok(Value::String(text)) => {
                            Self::digest(state, call_id, text, ctx)
                        }
                        ToolOutcome::Ok(value) => {
                            Self::digest(state, call_id, value.to_string(), ctx)
                        }
                        other => Self::fail(state, call_id, &format!("{other:?}"), ctx),
                    }
                }
                _ => Decision::Reject("unsupported input".to_owned()),
            }
        }

        fn on_llm_failed(state: &State, failure: LlmFailure, ctx: &mut Ctx) -> Decision<Event> {
            Self::fail(state, failure.call_id.to_string(), &failure.reason, ctx)
        }

        fn apply(state: &mut State, event: &Event) {
            match event {
                Event::Called { call_id, n } => {
                    state.pending.insert(call_id.clone(), *n);
                }
                Event::Digested { call_id, payload } => {
                    state.pending.remove(call_id);
                    state.running = chain(&state.running, &sha256(payload.as_bytes()));
                }
                Event::Failed { call_id } => {
                    state.pending.remove(call_id);
                }
            }
        }
    }
}

/// One agent type at two schema versions, for the schema evolution tests:
/// a node runs [`VersionedV1`] or [`VersionedV2`] and the journal and
/// snapshots it leaves are read by the other.
mod versioned {
    use serde::{Deserialize, Serialize};
    use serde_json::{Value, json};
    use truso_core::{Agent, Ctx, Decision, Input, LlmRequest, SchemaError};

    /// The model the agent names; the fake LLM ignores it.
    const MODEL: &str = "claude-opus-5-5";
    /// Most tokens the agent asks for; the fake LLM ignores it.
    const MAX_TOKENS: u32 = 1024;

    /// Commands both versions accept.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum Cmd {
        /// Adds `amount` to the total.
        Add {
            /// What to add.
            amount: i64,
        },
        /// Asks the LLM `text` and keeps its answer.
        Ask {
            /// The text of the user message.
            text: String,
        },
        /// Emits the state, records nothing.
        Report,
    }

    /// What every command and answer emits: the state after it, whatever
    /// the version.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub struct Reported {
        /// The total.
        pub total: i64,
        /// The LLM's answers, oldest first.
        pub answers: Vec<String>,
    }

    /// State of [`VersionedV1`].
    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
    pub struct StateV1 {
        /// The total.
        pub value: i64,
        /// The LLM's answers, oldest first.
        pub answers: Vec<String>,
    }

    /// Events of [`VersionedV1`].
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum EventV1 {
        /// An amount was added.
        Added {
            /// What was added.
            amount: i64,
        },
        /// The LLM answered.
        Answered {
            /// The answer text.
            text: String,
        },
    }

    /// State of [`VersionedV2`].
    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
    pub struct StateV2 {
        /// The total.
        pub total: i64,
        /// The LLM's answers, oldest first.
        pub answers: Vec<String>,
    }

    /// Events of [`VersionedV2`].
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum EventV2 {
        /// An amount was added.
        Added {
            /// What was added.
            amount: i64,
            /// Where the amount came from: `legacy` for a V1 event.
            source: String,
        },
        /// The LLM answered.
        Answered {
            /// The answer text.
            text: String,
        },
    }

    /// The agent at schema version 1.
    pub struct VersionedV1;

    /// The agent at schema version 2, with both schema hooks.
    pub struct VersionedV2;

    /// The state after `input` if it is accepted, emitted, for a command
    /// or an answer; `None` for any other input.
    fn report(total: i64, answers: &[String], input: &Input<Cmd>) -> Option<Reported> {
        let mut answers = answers.to_vec();
        let total = match input {
            Input::Command(Cmd::Add { amount }) => total + amount,
            Input::Command(Cmd::Report) => total,
            Input::LlmResult(result) => {
                answers.push(result.text());
                total
            }
            _ => return None,
        };
        Some(Reported { total, answers })
    }

    impl Agent for VersionedV1 {
        const TYPE: &'static str = "versioned";
        const SCHEMA_VERSION: u32 = 1;
        type State = StateV1;
        type Command = Cmd;
        type Event = EventV1;

        fn handle(state: &StateV1, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<EventV1> {
            if let Some(reported) = report(state.value, &state.answers, &input) {
                ctx.emit(&reported);
            }
            match input {
                Input::Command(Cmd::Add { amount }) => {
                    Decision::Accept(vec![EventV1::Added { amount }])
                }
                Input::Command(Cmd::Ask { text }) => {
                    ctx.call_llm(LlmRequest::prompt(MODEL, text, MAX_TOKENS));
                    Decision::Accept(vec![])
                }
                Input::Command(Cmd::Report) => Decision::Accept(vec![]),
                Input::LlmResult(result) => Decision::Accept(vec![EventV1::Answered {
                    text: result.text(),
                }]),
                _ => Decision::Reject("unsupported input".to_owned()),
            }
        }

        fn apply(state: &mut StateV1, event: &EventV1) {
            match event {
                EventV1::Added { amount } => state.value += amount,
                EventV1::Answered { text } => state.answers.push(text.clone()),
            }
        }
    }

    impl Agent for VersionedV2 {
        const TYPE: &'static str = "versioned";
        const SCHEMA_VERSION: u32 = 2;
        type State = StateV2;
        type Command = Cmd;
        type Event = EventV2;

        fn handle(state: &StateV2, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<EventV2> {
            if let Some(reported) = report(state.total, &state.answers, &input) {
                ctx.emit(&reported);
            }
            match input {
                Input::Command(Cmd::Add { amount }) => Decision::Accept(vec![EventV2::Added {
                    amount,
                    source: "live".to_owned(),
                }]),
                Input::Command(Cmd::Ask { text }) => {
                    ctx.call_llm(LlmRequest::prompt(MODEL, text, MAX_TOKENS));
                    Decision::Accept(vec![])
                }
                Input::Command(Cmd::Report) => Decision::Accept(vec![]),
                Input::LlmResult(result) => Decision::Accept(vec![EventV2::Answered {
                    text: result.text(),
                }]),
                _ => Decision::Reject("unsupported input".to_owned()),
            }
        }

        fn apply(state: &mut StateV2, event: &EventV2) {
            match event {
                EventV2::Added { amount, .. } => state.total += amount,
                EventV2::Answered { text } => state.answers.push(text.clone()),
            }
        }

        fn upcast_event(_from: u32, mut event: Value) -> Result<Value, SchemaError> {
            if let Some(added) = event.get_mut("Added") {
                added
                    .as_object_mut()
                    .ok_or(SchemaError::new("an Added event that is not an object"))?
                    .insert("source".to_owned(), json!("legacy"));
            }
            Ok(event)
        }

        fn migrate_state(_from: u32, mut state: Value) -> Result<Option<Value>, SchemaError> {
            let Some(object) = state.as_object_mut() else {
                return Ok(None);
            };
            let Some(value) = object.remove("value") else {
                return Ok(None);
            };
            object.insert("total".to_owned(), value);
            Ok(Some(state))
        }
    }
}

/// An agent that keeps its conversation in the runtime and records no
/// events of its own, for the conversation chaos tests.
mod talker {
    use std::future::Future;
    use std::path::PathBuf;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;

    use serde::{Deserialize, Serialize};
    use truso_core::{
        Agent, ConversationPolicy, ConverseRequest, Ctx, Decision, Input, LlmOutput, LlmRequest,
        Message, Role, RollingSummariser,
    };
    use truso_effects::{FakeLlm, LlmError, LlmProvider};

    /// The model of the conversation calls; the fake LLM ignores it.
    const MODEL: &str = "claude-opus-5-5";
    /// The model of the summary calls; the fake LLM ignores it.
    const SUMMARY_MODEL: &str = "sum";
    /// Most tokens a conversation call asks for.
    const MAX_TOKENS: u32 = 64;
    /// Most tokens a summary call asks for.
    const SUMMARY_MAX_TOKENS: u32 = 256;
    /// How often a held summary call looks at its gate.
    const GATE_POLL: Duration = Duration::from_millis(10);

    /// The fake LLM, holding every call to the summary model while the
    /// gate file exists.
    pub struct GatedLlm {
        inner: FakeLlm,
        gate: PathBuf,
    }

    impl GatedLlm {
        /// A fake LLM whose summary calls wait while `gate` exists.
        pub fn new(gate: PathBuf) -> Self {
            GatedLlm {
                inner: FakeLlm::new(),
                gate,
            }
        }
    }

    impl LlmProvider for GatedLlm {
        fn complete<'a>(
            &'a self,
            req: &'a LlmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
            Box::pin(async move {
                if req.model == SUMMARY_MODEL {
                    while self.gate.exists() {
                        tokio::time::sleep(GATE_POLL).await;
                    }
                }
                self.inner.complete(req).await
            })
        }
    }

    /// The talker agent.
    pub struct Talker;

    /// Talker state: none, its conversation is in the agent's cell.
    #[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq, Eq)]
    pub struct State {}

    /// Commands the agent accepts.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum Cmd {
        /// Appends `text` as a user turn and makes a conversation call.
        Say {
            /// The text of the user turn.
            text: String,
        },
    }

    /// The agent records no events.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub enum Event {}

    /// What each reply emits.
    #[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
    pub struct Said {
        /// The last user turn: the text of the `Say` answered.
        pub said: String,
        /// The text of the reply.
        pub reply: String,
    }

    /// Compacts when a call would send more than 4 turns, keeping the
    /// latest 2, with a rolling summary on model `sum`.
    pub fn policy() -> ConversationPolicy {
        ConversationPolicy {
            max_input_tokens: None,
            max_turns: Some(4),
            keep_recent: 2,
            summariser: Arc::new(RollingSummariser {
                model: SUMMARY_MODEL.to_owned(),
                max_tokens: SUMMARY_MAX_TOKENS,
            }),
            others: Vec::new(),
        }
    }

    /// The request of every conversation call.
    fn request() -> ConverseRequest {
        ConverseRequest {
            model: MODEL.to_owned(),
            system: Some("Be brief.".to_owned()),
            tools: vec![],
            max_tokens: MAX_TOKENS,
            params: serde_json::Map::new(),
        }
    }

    impl Agent for Talker {
        const TYPE: &'static str = "talker";
        type State = State;
        type Command = Cmd;
        type Event = Event;

        fn handle(_state: &State, input: Input<Cmd>, ctx: &mut Ctx) -> Decision<Event> {
            match input {
                Input::Command(Cmd::Say { text }) => {
                    if ctx.conversation_busy() {
                        return Decision::Reject("busy".to_owned());
                    }
                    ctx.append(Message::user(text));
                    ctx.converse(request());
                    Decision::Accept(vec![])
                }
                Input::LlmResult(result) => {
                    let said = ctx
                        .conversation()
                        .iter()
                        .rev()
                        .find(|m| m.role == Role::User)
                        .map(Message::text)
                        .unwrap_or_default();
                    let reply = result.text();
                    ctx.append(result.output.message);
                    ctx.emit(&Said { said, reply });
                    Decision::Accept(vec![])
                }
                _ => Decision::Reject("unsupported input".to_owned()),
            }
        }

        fn apply(_state: &mut State, event: &Event) {
            match *event {}
        }
    }
}
