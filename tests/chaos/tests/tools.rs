//! The M2a done-when test: node processes crash, or stall, around tool
//! execution, and no tool that is not idempotent runs twice.
//!
//! The test process runs a [`ToolServer`] and an [`McpTestServer`], which
//! log every call they execute; the nodes call them through the four tools
//! of the tool agent: the HTTP tools `idem` (idempotent), `amo` (at most
//! once) and `query` (queryable), and `mcp-amo`, the MCP server's `amo` (at
//! most once). Each scenario checks the committed history (C1, C2, C3, C4,
//! C6) and both servers' logs against it (C5).
//!
//! No random choices: every scenario is fixed, so there is no seed.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use tokio::sync::Mutex;
use tool_agent::{Cmd, Event, Outcome};
use truso_core::{Envelope, Kind, ToolRequest};
use truso_storage::Storage;
use truso_testkit::{
    Behaviour, CommandClient, Invocation, JournalChecker, McpTestServer, NodeHandle,
    ProcessCluster, ToolServer,
};

mod common;

/// Partitions of every agent type's topics.
const PARTITIONS: i32 = 4;
/// Agents the done-when test's commands go to.
const AGENTS: u64 = 5;
/// `Run` commands of each done-when scenario, one tool call each.
const RUNS: u64 = 20;
/// The hit of the fail point that aborts the first node: past the first
/// few calls and transactions, well before the last.
const FAIL_AT: u32 = 7;
/// Pause between two `Run` commands, so that each is committed in a
/// transaction of its own and the fail points count calls and
/// transactions across the whole stream.
const SEND_GAP: Duration = Duration::from_millis(50);
/// How often the journal or a node's log is read while waiting.
const POLL: Duration = Duration::from_millis(250);
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// `SIGABRT`, what `std::process::abort` raises at a fail point.
const SIGABRT: i32 = 6;
/// The tools, by name, as the chaos node registers them.
const TOOLS: [&str; 4] = ["idem", "amo", "query", MCP_AMO];
/// The MCP tool, as the chaos node registers the MCP server's `amo`.
const MCP_AMO: &str = "mcp-amo";
/// What the chaos node prefixes an MCP server's tool names with.
const MCP_PREFIX: &str = "mcp-";
/// The only idempotent tool, for C5.
const IDEMPOTENT: &str = "idem";
/// The fail points of the done-when test.
const FAIL_POINTS: [&str; 5] = [
    "before_txn_begin",
    "after_send_before_commit",
    "after_commit_before_apply",
    "before_tool_call",
    "after_tool_call_before_outcome_send",
];
/// The cells of the done-when matrix (docs/notes/m2a.md) where the call
/// the fail point catches cannot have completed under node A, so the new
/// owner must take a recovery path: (tool, fail point, the record that path
/// journals). `amo` and `mcp-amo`: at `before_tool_call` the 7th call is
/// caught before it is made; at `after_tool_call_before_outcome_send` after
/// it ran but before its outcome is sent. Each is found pending by B and
/// resolved `ToolUnknown`. `query` at `before_tool_call` was never made: B finds it
/// not done and orders a `ToolRetry`. These fail points count calls. The
/// `after_commit_before_apply` cells are not asserted: that point counts
/// transactions, and whether the 7th is a command's or an outcome's
/// depends on timing.
const RECOVERY_PATHS: [(&str, &str, Kind); 5] = [
    ("amo", "before_tool_call", Kind::ToolUnknown),
    (
        "amo",
        "after_tool_call_before_outcome_send",
        Kind::ToolUnknown,
    ),
    (MCP_AMO, "before_tool_call", Kind::ToolUnknown),
    (
        MCP_AMO,
        "after_tool_call_before_outcome_send",
        Kind::ToolUnknown,
    ),
    ("query", "before_tool_call", Kind::ToolRetry),
];
/// The reason of the `ToolUnknown` a new owner journals for an at-most-once
/// call it found pending.
const OWNER_CHANGED: &str = "owner_changed";
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = "partition recovered";
/// What the fail point prints when it starts holding.
const HOLD_LINE: &str = "failpoint-hold before_tool_call";
/// Message of the executor's line for a `Queryable` call not started
/// because its start window has closed.
const WINDOW_CLOSED: &str = "start window closed; the call is not started";
/// Timeout of the tools in the hanging-call scenario: longer than the
/// call's 8 s answer plus the takeover, so the answer, not the timeout,
/// ends the call once the node resumes.
const LONG_TOOL_TIMEOUT_MS: &str = "30000";
/// How long the tool server takes to answer in the hanging-call scenario.
const HANG_MS: u64 = 8_000;

/// Held by each test for its whole run: the tests time node work on a shared
/// broker, so they run one at a time even without `--test-threads=1`.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// One scenario: its agent types' names, its tool servers and its nodes.
struct Scenario {
    /// Storage for the test's clients and readers.
    storage: Arc<dyn Storage>,
    counter: String,
    echo: String,
    /// The tool agent's type name.
    tools: String,
    /// The state store the nodes are given: `TRUSO_STORE` if set, else memory.
    store: String,
    server: ToolServer,
    /// The tools' base URL, `<server>/tools`.
    tool_url: String,
    /// The MCP server of `mcp-amo`.
    mcp: McpTestServer,
    /// Its endpoint.
    mcp_url: String,
    cluster: ProcessCluster,
    /// The file whose creation ends a fail point's hold.
    release: String,
}

impl Scenario {
    /// Sets up the three agent types' storage (so commands sent before a
    /// node starts do not set it up with a default layout) and starts a
    /// tool server and an MCP server.
    async fn new(prefix: &str) -> Scenario {
        let (storage, [counter, echo, tools]) = setup(
            [
                &format!("{prefix}-counter"),
                &format!("{prefix}-echo"),
                prefix,
            ],
            PARTITIONS,
        )
        .await;
        let server = ToolServer::start().await;
        let tool_url = server.url("").trim_end_matches('/').to_owned();
        let mcp = McpTestServer::start().await;
        let mcp_url = mcp.url();
        let cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
        let release = cluster.log_dir().join("release");
        let release = release.to_str().expect("UTF-8 log dir").to_owned();
        Scenario {
            storage,
            counter,
            echo,
            tools,
            store: store("memory"),
            server,
            tool_url,
            mcp,
            mcp_url,
            cluster,
            release,
        }
    }

    /// The state directory of logical node `label`.
    fn state_dir(&self, label: &str) -> String {
        let dir = self.cluster.state_dir(label);
        dir.to_str().expect("UTF-8 state dir").to_owned()
    }

    /// Starts a node with the state directory of logical node `label` and
    /// `extra` added to its environment.
    fn spawn(&mut self, label: &str, extra: &[(&str, &str)]) -> NodeHandle {
        let state_dir = self.state_dir(label);
        let partitions = PARTITIONS.to_string();
        let mut env = vec![
            // Passed explicitly: with a state directory and no store named,
            // a node would use the library default (redb).
            ("TRUSO_STORE", self.store.as_str()),
            // Used only if the store is a disk store.
            ("TRUSO_STATE_DIR", state_dir.as_str()),
            ("TRUSO_PARTITIONS", partitions.as_str()),
            // A killed or stopped node holds its partitions until its
            // liveness timeout (Kafka: group session) expires; 6 s is the
            // broker's default minimum.
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", self.counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", self.echo.as_str()),
            ("TRUSO_TOOL_AGENT_NAME", self.tools.as_str()),
            ("TRUSO_TOOL_URL", self.tool_url.as_str()),
            ("TRUSO_MCP_URL", self.mcp_url.as_str()),
        ];
        env.extend_from_slice(extra);
        self.cluster.spawn(&env)
    }

    /// Waits until `node`, the only node, has opened every partition of
    /// the tool agent, so that commands sent from now on are handled as
    /// they arrive rather than as one backlog in a few transactions.
    async fn wait_ready(&self, node: &NodeHandle) {
        let tools = self.tools.as_str();
        wait_log(
            &self.cluster,
            node,
            "every tool agent partition open",
            |log| {
                let open: BTreeSet<&str> = log
                    .lines()
                    .filter(|l| l.contains(RECOVERED) && field(l, "agent_type") == Some(tools))
                    .filter_map(|l| field(l, "partition"))
                    .collect();
                open.len() == PARTITIONS as usize
            },
        )
        .await;
    }

    /// Sends `Run { tool, n }` to `agent`.
    async fn run(&self, client: &CommandClient, agent: &str, tool: &str, n: u64) {
        let cmd = Cmd::Run {
            tool: tool.to_owned(),
            n,
        };
        client.send_json(agent, &cmd).await;
    }

    /// Every committed journal record of the tool agent.
    async fn journal(&self) -> Vec<Envelope> {
        let reader = self.storage.reader();
        let mut journal = Vec::new();
        for p in 0..PARTITIONS {
            let records = reader.read_partition(&self.tools, p, 0).await.unwrap();
            journal.extend(records.into_iter().map(|(_, env)| env));
        }
        journal
    }

    /// Waits until the tool agent's journal satisfies `done`, and returns it.
    ///
    /// # Panics
    ///
    /// If it does not within `T`.
    async fn wait_journal(&self, what: &str, done: impl Fn(&[Envelope]) -> bool) -> Vec<Envelope> {
        let deadline = Instant::now() + T;
        loop {
            let journal = self.journal().await;
            if done(&journal) {
                return journal;
            }
            assert!(
                Instant::now() < deadline,
                "{what}: not in the journal within {T:?}; tool calls: {:#?}",
                calls(&journal)
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// Every call the tool server and the MCP server executed: the HTTP
    /// tools' first, then the MCP server's, each named as the node
    /// registers it (`mcp-<name>`).
    fn invocations(&self) -> Vec<Invocation> {
        let mut invocations = self.server.invocations();
        invocations.extend(self.mcp.invocations().into_iter().map(|inv| Invocation {
            tool: format!("{MCP_PREFIX}{}", inv.tool),
            ..inv
        }));
        invocations
    }

    /// Checks the tool agent's committed history (C1, C2, C3, C4, C6) and
    /// both servers' logs against it (C5); panics on any violation.
    async fn assert_clean(&self) {
        let mut report = JournalChecker::check(self.storage.as_ref(), &self.tools, PARTITIONS)
            .await
            .unwrap();
        // The log first: an invocation's intent, and the invocation of a
        // recorded result, are always committed before it is read.
        let invocations = self.invocations();
        let journal = self.journal().await;
        let idempotent = BTreeSet::from([IDEMPOTENT.to_owned()]);
        report.violations.extend(JournalChecker::check_tools(
            &journal,
            &invocations,
            &idempotent,
        ));
        report.assert_clean();
    }

    /// The outcomes the tool agent emitted for `agent`, in seq order.
    async fn outcomes(&self, agent: &str) -> Vec<Outcome> {
        let mut outs: Vec<_> = all_outputs(self.storage.as_ref(), &self.tools, PARTITIONS)
            .await
            .into_iter()
            .filter(|o| o.agent_id == agent)
            .collect();
        outs.sort_by_key(|o| o.seq);
        outs.iter()
            .map(|o| match serde_json::from_slice(&o.payload) {
                Ok(Event::Resolved { outcome, .. }) => outcome,
                other => panic!("output of {agent} is not a resolution: {other:?}"),
            })
            .collect()
    }

    /// Creates the release file, ending a fail point's hold.
    fn release(&self) {
        std::fs::write(&self.release, b"").expect("create release file");
    }
}

/// Waits up to `T` until `node`'s log satisfies `found`, and returns the log.
///
/// # Panics
///
/// If it does not within `T`.
async fn wait_log(
    cluster: &ProcessCluster,
    node: &NodeHandle,
    what: &str,
    found: impl Fn(&str) -> bool,
) -> String {
    let deadline = Instant::now() + T;
    loop {
        let log = cluster.log(node);
        if found(&log) {
            return log;
        }
        assert!(
            Instant::now() < deadline,
            "node {} did not log {what} within {T:?}:\n{log}",
            node.id()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// What the journal holds for one tool call.
#[derive(Debug, Default)]
struct Call {
    /// The tool its intent names.
    tool: String,
    /// The kinds of its records after the intent, in journal order.
    kinds: Vec<Kind>,
}

impl Call {
    /// Its terminal record's kind: `ToolResult`, `ToolFailed`, `ToolUnknown`
    /// or `ToolRejected`, if it has one.
    fn terminal(&self) -> Option<Kind> {
        self.kinds.iter().copied().find(|k| {
            matches!(
                k,
                Kind::ToolResult | Kind::ToolFailed | Kind::ToolUnknown | Kind::ToolRejected
            )
        })
    }

    /// How many records of `kind` it has.
    fn count(&self, kind: Kind) -> usize {
        self.kinds.iter().filter(|k| **k == kind).count()
    }
}

/// The tool calls of `journal`, by call id. Records of a call id with no
/// intent are left out (C4 reports them).
fn calls(journal: &[Envelope]) -> BTreeMap<String, Call> {
    let mut calls: BTreeMap<String, Call> = BTreeMap::new();
    for env in journal {
        let Some(call_id) = env.call_id.clone() else {
            continue;
        };
        if env.kind() == Kind::ToolIntent {
            let request: ToolRequest =
                serde_json::from_slice(&env.payload).expect("tool intent payload");
            calls.entry(call_id).or_default().tool = request.tool;
        } else if let Some(call) = calls.get_mut(&call_id) {
            call.kinds.push(env.kind());
        }
    }
    calls
}

/// The reasons of the `ToolUnknown` records of `journal`.
fn unknown_reasons(journal: &[Envelope]) -> Vec<Option<String>> {
    journal
        .iter()
        .filter(|e| e.kind() == Kind::ToolUnknown)
        .map(|e| e.reason.clone())
        .collect()
}

/// Whether a journal holds a record of `kind`.
fn has(kind: Kind) -> impl Fn(&[Envelope]) -> bool {
    move |journal| journal.iter().any(|e| e.kind() == kind)
}

/// Invocations per call id.
fn invocations_per_call(invocations: &[Invocation]) -> BTreeMap<&str, usize> {
    let mut per_call = BTreeMap::new();
    for inv in invocations {
        *per_call.entry(inv.call_id.as_str()).or_default() += 1;
    }
    per_call
}

/// One done-when scenario: a node calling `tool` aborts at the
/// [`FAIL_AT`]-th hit of `fail_point` while it handles [`RUNS`] calls of it;
/// a second node finishes the work.
async fn crash_around(tool: &str, fail_point: &str) {
    let started = Instant::now();
    let mut s = Scenario::new(&format!("tools-{tool}")).await;
    let client = CommandClient::new(Arc::clone(&s.storage), &s.tools);
    let spec = format!("{fail_point}:{FAIL_AT}");

    // 1. Node A runs until the fail point aborts it.
    let a = s.spawn("node", &[("TRUSO_FAILPOINT", &spec)]);
    s.wait_ready(&a).await;
    for n in 0..RUNS {
        s.run(&client, &format!("agent-{}", n % AGENTS), tool, n)
            .await;
        tokio::time::sleep(SEND_GAP).await;
    }
    let log_file = s.cluster.log_dir().join(format!("node-{}.log", a.id()));
    let status = s.cluster.wait_exit(a, T);
    let log = std::fs::read_to_string(&log_file).expect("read node log");
    assert_eq!(
        status.signal(),
        Some(SIGABRT),
        "{tool} at {spec}: node did not abort: {status:?}\n{log}"
    );
    let at_abort = s.invocations().len();

    // 2. Node B, with the same state directory, resolves every call.
    let _b = s.spawn("node", &[]);
    let journal = s
        .wait_journal(&format!("{tool} at {spec}: every call resolved"), |j| {
            let calls = calls(j);
            calls.len() == RUNS as usize && calls.values().all(|c| c.terminal().is_some())
        })
        .await;

    // 3. The history is clean and the tool ran as its semantics allow.
    s.assert_clean().await;
    let calls = calls(&journal);
    assert!(
        calls.values().all(|c| c.tool == tool),
        "{tool} at {spec}: {calls:#?}"
    );
    let invocations = s.invocations();
    let per_call = invocations_per_call(&invocations);
    let allowed: &[Kind] = match tool {
        "idem" | "query" => &[Kind::ToolResult],
        "amo" | MCP_AMO => &[Kind::ToolResult, Kind::ToolUnknown],
        _ => unreachable!("one of TOOLS"),
    };
    for (call_id, call) in &calls {
        let terminal = call.terminal().expect("waited for above");
        assert!(
            allowed.contains(&terminal),
            "{tool} at {spec}: call {call_id} ended in {terminal:?}: {calls:#?}"
        );
    }
    let total = |kind| calls.values().map(|c| c.count(kind)).sum::<usize>();
    for (_, _, kind) in RECOVERY_PATHS
        .iter()
        .filter(|(t, point, _)| *t == tool && *point == fail_point)
    {
        assert!(
            total(*kind) >= 1,
            "{tool} at {spec}: no {kind:?}, so no recovery path was exercised: {calls:#?}"
        );
    }
    if tool == "query" {
        let expected: BTreeMap<&str, usize> = calls.keys().map(|c| (c.as_str(), 1)).collect();
        assert_eq!(
            per_call, expected,
            "{tool} at {spec}: invocations per call differ from one each"
        );
    }
    assert_store_used(&s.store, &s.state_dir("node"), &s.tools);
    assert_store_trusted(&s.store, &s.cluster);

    let mut terminals: BTreeMap<String, usize> = BTreeMap::new();
    for call in calls.values() {
        *terminals
            .entry(format!("{:?}", call.terminal().expect("resolved")))
            .or_default() += 1;
    }
    let repeated = per_call.values().filter(|n| **n > 1).count();
    eprintln!(
        "tools: {tool} at {spec}: terminal {terminals:?}, LateResult {}, ToolRetry {}, \
         DuplicateResultIgnored {}; invocations {} ({at_abort} before the abort, \
         {repeated} calls invoked more than once, at most {}); {:.1} s",
        total(Kind::LateResult),
        total(Kind::ToolRetry),
        total(Kind::DuplicateResultIgnored),
        invocations.len(),
        per_call.values().max().unwrap_or(&0),
        started.elapsed().as_secs_f64()
    );
}

/// The M2a done-when test.
#[tokio::test(flavor = "multi_thread")]
async fn no_non_idempotent_tool_runs_twice() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    for tool in TOOLS {
        for fail_point in FAIL_POINTS {
            crash_around(tool, fail_point).await;
        }
    }
    eprintln!(
        "no_non_idempotent_tool_runs_twice: {} scenarios, {:.1} s",
        TOOLS.len() * FAIL_POINTS.len(),
        started.elapsed().as_secs_f64()
    );
}

/// Node A holds before calling an at-most-once tool and is stopped; node B
/// takes the partition over and resolves the call as unknown without
/// calling the tool. A resumes, calls the tool once, and its result arrives
/// as the call's late result.
#[tokio::test(flavor = "multi_thread")]
async fn paused_owner_runs_an_at_most_once_tool_late() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("tools-late").await;
    let client = CommandClient::new(Arc::clone(&s.storage), &s.tools);
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.tools).await;
    let release = s.release.clone();
    let a = s.spawn(
        "a",
        &[
            ("TRUSO_FAILPOINT", "before_tool_call:1:hold"),
            ("TRUSO_FAILPOINT_RELEASE", &release),
        ],
    );
    s.wait_ready(&a).await;
    s.run(&client, "late-1", "amo", 1).await;
    wait_log(&s.cluster, &a, HOLD_LINE, |log| log.contains(HOLD_LINE)).await;
    // Stopped, so its liveness timeout expires and B gets every partition.
    s.cluster.pause(&a);
    let b = s.spawn("b", &[]);
    outputs
        .wait_for(1, "the unknown outcome", &mut s.cluster, &[&b])
        .await;
    assert!(
        s.server.invocations().is_empty(),
        "the tool ran before A resumed"
    );

    s.release();
    s.cluster.resume(&a);
    outputs
        .wait_for(2, "the late result", &mut s.cluster, &[&b])
        .await;
    assert_eq!(s.server.invocations().len(), 1, "invocations");
    assert_eq!(
        s.outcomes("late-1").await,
        [Outcome::Unknown, Outcome::LateOk]
    );
    // B resolved it as a call found pending at takeover.
    assert_eq!(
        unknown_reasons(&s.journal().await),
        [Some(OWNER_CHANGED.to_owned())]
    );
    s.assert_clean().await;
    let a_running = s.cluster.is_running(&a);
    eprintln!(
        "paused_owner_runs_an_at_most_once_tool_late: node A running at the end: {a_running}; \
         {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// Node A holds before calling a queryable tool and is stopped; node B takes
/// the partition over, finds the call not done after its wait, orders it to
/// run again and runs it. A resumes past its start window and does not call
/// the tool.
#[tokio::test(flavor = "multi_thread")]
async fn paused_owner_does_not_start_a_queryable_tool_past_its_window() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("tools-window").await;
    let client = CommandClient::new(Arc::clone(&s.storage), &s.tools);
    let release = s.release.clone();
    let a = s.spawn(
        "a",
        &[
            ("TRUSO_FAILPOINT", "before_tool_call:1:hold"),
            ("TRUSO_FAILPOINT_RELEASE", &release),
        ],
    );
    s.wait_ready(&a).await;
    s.run(&client, "window-1", "query", 1).await;
    wait_log(&s.cluster, &a, HOLD_LINE, |log| log.contains(HOLD_LINE)).await;
    s.cluster.pause(&a);
    let _b = s.spawn("b", &[]);
    s.wait_journal("B's retry order", has(Kind::ToolRetry))
        .await;

    s.release();
    s.cluster.resume(&a);
    let journal = s.wait_journal("B's result", has(Kind::ToolResult)).await;
    wait_log(&s.cluster, &a, WINDOW_CLOSED, |log| {
        log.contains(WINDOW_CLOSED)
    })
    .await;
    // Past the window check A only asks the status (its task may also be
    // cancelled when it learns that it lost the partition): it never calls
    // the tool from here on, so the count below is final.
    let invocations = s.server.invocations();
    assert_eq!(invocations.len(), 1, "invocations: {invocations:?}");
    let calls = calls(&journal);
    assert_eq!(calls.len(), 1, "{calls:#?}");
    assert!(
        calls
            .values()
            .all(|c| c.terminal() == Some(Kind::ToolResult))
    );
    // B ordered exactly one run again; anything A sent later is a duplicate.
    let retries: usize = calls.values().map(|c| c.count(Kind::ToolRetry)).sum();
    assert_eq!(retries, 1, "ToolRetry records: {calls:#?}");
    s.assert_clean().await;
    let a_running = s.cluster.is_running(&a);
    eprintln!(
        "paused_owner_does_not_start_a_queryable_tool_past_its_window: node A running at the \
         end: {a_running}; ToolRetry {retries}; {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// Node A is stopped (SIGSTOP) while an at-most-once call it started hangs
/// at the tool server; node B takes over and resolves the call as unknown.
/// A resumes (SIGCONT), receives the answer, and it arrives as the call's
/// late result. The tools' timeout is raised so that the answer, not the
/// timeout, ends A's call.
#[tokio::test(flavor = "multi_thread")]
async fn sigstop_during_a_hanging_at_most_once_call() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("tools-hang").await;
    s.server.respond("amo", Behaviour::DelayMs(HANG_MS));
    let client = CommandClient::new(Arc::clone(&s.storage), &s.tools);
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.tools).await;
    let timeout = [("TRUSO_TOOL_TIMEOUT_MS", LONG_TOOL_TIMEOUT_MS)];
    let a = s.spawn("a", &timeout);
    s.wait_ready(&a).await;
    s.run(&client, "hang-1", "amo", 1).await;
    let deadline = Instant::now() + T;
    while s.server.invocations().is_empty() {
        assert!(Instant::now() < deadline, "A did not call the tool");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    s.cluster.pause(&a);
    let b = s.spawn("b", &timeout);
    outputs
        .wait_for(1, "the unknown outcome", &mut s.cluster, &[&b])
        .await;

    s.cluster.resume(&a);
    outputs
        .wait_for(2, "the late result", &mut s.cluster, &[&b])
        .await;
    assert_eq!(s.server.invocations().len(), 1, "invocations");
    assert_eq!(
        s.outcomes("hang-1").await,
        [Outcome::Unknown, Outcome::LateOk]
    );
    let journal = s.journal().await;
    assert_eq!(
        journal
            .iter()
            .filter(|e| e.kind() == Kind::LateResult)
            .count(),
        1
    );
    // B resolved it as a call found pending at takeover, not by a timeout.
    assert_eq!(unknown_reasons(&journal), [Some(OWNER_CHANGED.to_owned())]);
    s.assert_clean().await;
    let a_running = s.cluster.is_running(&a);
    eprintln!(
        "sigstop_during_a_hanging_at_most_once_call: node A running at the end: {a_running}; \
         {:.1} s",
        started.elapsed().as_secs_f64()
    );
}
