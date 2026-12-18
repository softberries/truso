//! The digest-agent scenario shared by `blobs.rs` and `erase.rs`, apart
//! from `common` because not every test file uses it.
//!
//! The test process runs a [`ToolServer`], whose `idem` answers with a JSON
//! string of 5 MiB, and a fake of the Anthropic Messages API (a
//! [`ScriptedServer`] with a responder), which answers a prompt
//! `payload <seed> <len>` with a text of `len` bytes made from `<seed>`.
//! The nodes run the chaos node's digest agent, which asks one or the other
//! for a payload on each command and emits its length, its SHA-256 and the
//! agent's running digest. Every node shares one local blob store. With
//! `encrypted`, the nodes register the digest agent type encrypted
//! (`TRUSO_ENCRYPTED`).
//!
//! [`kill_at`] is the M2b kill scenario: node A killed with SIGKILL around
//! storing 5 MiB payloads as blobs, node B finishing on A's state
//! directory, node C replaying with none.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::common::{
    OutputCount, T, all_outputs, assert_store_trusted, assert_store_used, field, fixture, setup,
    store,
};
use serde_json::{Value, json};
use truso_blob::{BlobRef, ObjectBlobStore};
use truso_storage::{AgentKeys, Storage, headers};
use truso_testkit::{
    Behaviour, CommandClient, JournalChecker, NodeHandle, ProcessCluster, Reply, ScriptedServer,
    ToolServer,
};

/// Partitions of every agent type's topics.
pub const PARTITIONS: i32 = 4;
/// The digest agents the commands of [`kill_at`] go to.
const AGENTS: [&str; 3] = ["agent-0", "agent-1", "agent-2"];
/// Commands each agent gets while node A or B runs; one more goes to each
/// once node C has replayed.
const COMMANDS: u64 = 4;
/// Bytes of every payload of [`kill_at`]: 5 MiB.
const PAYLOAD: usize = 5 * 1024 * 1024;
/// The response limit the nodes give the HTTP tools: the payload and the
/// two quotes of its JSON string fit.
const TOOL_LIMIT: usize = PAYLOAD + 1024;
/// The tool the digest agent calls; idempotent, so a call cut short by the
/// kill is made again and every command gets a payload.
const TOOL: &str = "idem";
/// The fail points node A is killed at, one scenario each, with the hit
/// that is held for the kill: past the first payloads, before the last.
/// The two transaction points come first.
///
/// Node A gets one command at a time (see [`SEQUENCE`]), so its
/// transactions alternate: a command's (its `Called` event and intent, no
/// blob), then that call's result's (the result record and the `Digested`
/// event, both over the threshold, so both stored as blobs). The two
/// transaction points are hit once per transaction, after the blob puts,
/// so an even hit holds a result's transaction: the 4th that of the second
/// command (`agent-1`, an LLM response), the 6th that of the third
/// (`agent-2`, a tool result). `after_send_before_commit` is later in the
/// same transaction than `after_blob_put_before_commit`: its blobs are put
/// and its records sent, uncommitted. The scenario proves, before the kill,
/// that the held transaction stored a blob no committed record names
/// ([`Scenario::held_orphans`]); if the count is off, it fails.
/// `after_tool_call_before_outcome_send` counts tool calls: the 2nd is
/// `agent-2`'s, the tool has run and its 5 MiB result is neither stored nor
/// sent.
pub const FAIL_POINTS: [(&str, u32); 3] = [
    ("after_blob_put_before_commit", 4),
    ("after_send_before_commit", 6),
    ("after_tool_call_before_outcome_send", 2),
];
/// The most bytes a journal record may take as stored (its encoded
/// envelope): the blob threshold, 64 KiB, plus 4 KiB for the envelope.
const MAX_RECORD: usize = 64 * 1024 + 4 * 1024;
/// How often a node's log or the outputs are read while waiting.
pub const POLL: Duration = Duration::from_millis(250);
/// The node binary: `chaos_node`, built with the runtime's fail points.
const NODE: &str = env!("CARGO_BIN_EXE_chaos_node");
/// Message of the line logged when a partition has been opened.
const RECOVERED: &str = "partition recovered";
/// The model in the fake LLM's answers.
const MODEL: &str = "claude-opus-5-5";
/// Byte strings found only in plaintext of the digest agents: the
/// separator and seed start of every LLM payload ([`llm_payload`] of a
/// seed `agent-<i>/<n>`), and the start of every LLM prompt.
const PLAIN_PATTERNS: [&[u8]; 2] = [b"|agent-", b"payload agent-"];
/// A run of this many `x` is the tool's payload (`Behaviour::Big`).
const X_RUN: usize = 64;

/// Where command `n` of agent number `i` gets its payload from: the tool
/// and the LLM alternate, per agent and across agents.
fn uses_tool(i: usize, n: u64) -> bool {
    (i as u64 + n).is_multiple_of(2)
}

/// The seed of the LLM payload of command `n` of `agent`.
pub fn seed(agent: &str, n: u64) -> String {
    format!("{agent}/{n}")
}

/// The text the fake LLM answers for `seed` and `len`: `<seed>|` repeated,
/// cut to `len` bytes.
pub fn llm_payload(seed: &str, len: usize) -> String {
    format!("{seed}|").repeat(len / (seed.len() + 1) + 1)[..len].to_owned()
}

/// The payload the digest agent should receive for command `n` of agent
/// number `i`.
fn expected_payload(i: usize, n: u64) -> Vec<u8> {
    if uses_tool(i, n) {
        // `Behaviour::Big`: a JSON string of `x`, whose text the agent hashes.
        vec![b'x'; PAYLOAD]
    } else {
        llm_payload(&seed(AGENTS[i], n), PAYLOAD).into_bytes()
    }
}

/// SHA-256 of `bytes`, 64 lowercase hex characters, as the agent computes it.
pub fn sha256(bytes: &[u8]) -> String {
    BlobRef::of(bytes, "").hex()
}

/// The agent's running digest after it takes in a payload whose SHA-256 is
/// `sha`; the same as the chaos node's `digest::chain`.
pub fn chain(running: &str, sha: &str) -> String {
    sha256(format!("{running}{sha}").as_bytes())
}

/// The command `n` of agent number `i`, as the digest agent reads it.
fn command(i: usize, n: u64) -> Value {
    if uses_tool(i, n) {
        json!({"Tool": {"n": n, "tool": TOOL}})
    } else {
        let prompt = format!("payload {} {PAYLOAD}", seed(AGENTS[i], n));
        json!({"Llm": {"n": n, "prompt": prompt}})
    }
}

/// Whether `bytes` hold plaintext of a digest agent of these tests: one of
/// [`PLAIN_PATTERNS`], or a run of [`X_RUN`] `x`. Sealed bytes hold none
/// but by a chance of about one in 2^56 per position.
pub fn holds_plaintext(bytes: &[u8]) -> bool {
    let pattern = PLAIN_PATTERNS
        .iter()
        .any(|p| bytes.windows(p.len()).any(|w| w == *p));
    let mut run = 0;
    let x_run = bytes.iter().any(|&b| {
        run = if b == b'x' { run + 1 } else { 0 };
        run >= X_RUN
    });
    pattern || x_run
}

/// The fake LLM's answer to one request: a message whose text is
/// [`llm_payload`] for the prompt `payload <seed> <len>`, or a 400 if the
/// request holds no such prompt.
fn answer(body: &Value) -> Reply {
    let prompt = body["messages"][0]["content"][0]["text"]
        .as_str()
        .unwrap_or_default();
    let parsed = match prompt.split(' ').collect::<Vec<_>>()[..] {
        ["payload", seed, len] => len.parse::<usize>().ok().map(|len| (seed, len)),
        _ => None,
    };
    let Some((seed, len)) = parsed else {
        let error = json!({
            "type": "error",
            "error": {"type": "invalid_request_error", "message": format!("no payload prompt: {prompt:?}")},
        });
        return Reply::json(400, &error);
    };
    Reply::json(
        200,
        &json!({
            "id": "msg_chaos",
            "type": "message",
            "role": "assistant",
            "model": MODEL,
            "content": [{"type": "text", "text": llm_payload(seed, len)}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }),
    )
}

/// One scenario: its agent types' names, its fake servers, its blob store
/// and its nodes.
pub struct Scenario {
    /// Storage for the test's clients and readers.
    pub storage: Arc<dyn Storage>,
    counter: String,
    echo: String,
    tools: String,
    /// The digest agent's type name.
    pub digest: String,
    /// Whether the nodes register the digest agent type encrypted.
    encrypted: bool,
    /// The state store the nodes are given: `TRUSO_STORE` if set, else
    /// redb. A test may replace it before it starts a node.
    pub store: String,
    server: ToolServer,
    /// The tools' base URL, `<server>/tools`.
    tool_url: String,
    /// The fake LLM; kept so that it serves until the scenario ends.
    _llm: ScriptedServer,
    llm_url: String,
    /// The blob store every node shares, inside the cluster's directory.
    blob_dir: String,
    /// The test's own client of that store, for the checks.
    blobs: ObjectBlobStore,
    /// The nodes.
    pub cluster: ProcessCluster,
    /// A file never created: a held fail point holds until the kill.
    pub release: String,
    /// A client of the digest agent type.
    pub client: CommandClient,
}

impl Scenario {
    /// Sets up the four agent types' storage and starts the fake servers;
    /// the digest agent type is encrypted if `encrypted`.
    pub async fn new(prefix: &str, encrypted: bool) -> Scenario {
        let (storage, [counter, echo, tools, digest]) = setup(
            [
                &format!("{prefix}-counter"),
                &format!("{prefix}-echo"),
                &format!("{prefix}-tools"),
                prefix,
            ],
            PARTITIONS,
        )
        .await;
        let server = ToolServer::start().await;
        server.respond(TOOL, Behaviour::Big(PAYLOAD));
        let tool_url = server.url("").trim_end_matches('/').to_owned();
        let llm = ScriptedServer::start().await;
        llm.respond_with(|request| answer(&request.body));
        let llm_url = llm.url();
        let cluster = ProcessCluster::new(Path::new(NODE), fixture().await);
        let blob_dir = cluster.log_dir().join("blobs");
        std::fs::create_dir_all(&blob_dir).expect("create the blob directory");
        let blobs = ObjectBlobStore::local(&blob_dir).expect("open the blob store");
        let blob_dir = blob_dir.to_str().expect("UTF-8 log dir").to_owned();
        let release = cluster.log_dir().join("release");
        let release = release.to_str().expect("UTF-8 log dir").to_owned();
        let client = CommandClient::new(Arc::clone(&storage), &digest);
        Scenario {
            storage,
            counter,
            echo,
            tools,
            digest,
            encrypted,
            store: store("redb"),
            server,
            tool_url,
            _llm: llm,
            llm_url,
            blob_dir,
            blobs,
            cluster,
            release,
            client,
        }
    }

    /// The state directory of logical node `label`.
    pub fn state_dir(&self, label: &str) -> String {
        let dir = self.cluster.state_dir(label);
        dir.to_str().expect("UTF-8 state dir").to_owned()
    }

    /// Starts a node with the state directory of logical node `label` and
    /// `extra` added to its environment.
    pub fn spawn(&mut self, label: &str, extra: &[(&str, &str)]) -> NodeHandle {
        let state_dir = self.state_dir(label);
        let partitions = PARTITIONS.to_string();
        let limit = TOOL_LIMIT.to_string();
        let mut env = vec![
            ("TRUSO_STORE", self.store.as_str()),
            ("TRUSO_STATE_DIR", state_dir.as_str()),
            ("TRUSO_PARTITIONS", partitions.as_str()),
            // As in tools.rs: a killed node's partitions are free after 6 s.
            ("TRUSO_LIVENESS_TIMEOUT_MS", "6000"),
            ("TRUSO_COUNTER_NAME", self.counter.as_str()),
            ("TRUSO_ECHO_LLM_NAME", self.echo.as_str()),
            ("TRUSO_TOOL_AGENT_NAME", self.tools.as_str()),
            ("TRUSO_TOOL_URL", self.tool_url.as_str()),
            ("TRUSO_TOOL_MAX_RESPONSE_BYTES", limit.as_str()),
            ("TRUSO_LLM_URL", self.llm_url.as_str()),
            ("TRUSO_BLOB_DIR", self.blob_dir.as_str()),
            ("TRUSO_DIGEST_AGENT_NAME", self.digest.as_str()),
        ];
        if self.encrypted {
            env.push(("TRUSO_ENCRYPTED", "true"));
        }
        env.extend_from_slice(extra);
        self.cluster.spawn(&env)
    }

    /// Waits until `node`, the only node, has opened every partition of
    /// the digest agent.
    pub async fn wait_ready(&self, node: &NodeHandle) {
        let digest = self.digest.as_str();
        let deadline = Instant::now() + T;
        loop {
            let log = self.cluster.log(node);
            let open: BTreeSet<&str> = log
                .lines()
                .filter(|l| l.contains(RECOVERED) && field(l, "agent_type") == Some(digest))
                .filter_map(|l| field(l, "partition"))
                .collect();
            if open.len() == PARTITIONS as usize {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "node {} did not open every digest agent partition within {T:?}:\n{log}",
                node.id()
            );
            tokio::time::sleep(POLL).await;
        }
    }

    /// Sends command `n` to every agent.
    async fn send_round(&self, n: u64) {
        for (i, agent) in AGENTS.iter().enumerate() {
            self.client.send_json(agent, &command(i, n)).await;
        }
    }

    /// Sends the `k`-th command of [`SEQUENCE`].
    async fn send_one(&self, k: usize) {
        let (n, i) = SEQUENCE[k];
        self.client.send_json(AGENTS[i], &command(i, n)).await;
    }

    /// The blobs in the store that no committed journal record and no
    /// command names: what a transaction held between its blob puts and its
    /// commit has stored (a result command's payload is stored before the
    /// command is sent, and named by it). Of an unencrypted type, only
    /// those that hold a `Digested` event (stored only by a runner's
    /// offload); a sealed blob shows nothing of what it holds. Returns their
    /// hex hashes.
    async fn held_orphans(&self) -> Vec<String> {
        let journal = tokio::time::timeout(T, self.journal())
            .await
            .expect("the committed journal could not be read while node A holds");
        let mut named: BTreeSet<String> = journal
            .iter()
            .filter_map(|env| env.blob.as_ref())
            .map(|blob| blob.hash.iter().map(|b| format!("{b:02x}")).collect())
            .collect();
        let reader = self.storage.reader();
        for p in 0..PARTITIONS {
            let commands = tokio::time::timeout(T, reader.read_commands(&self.digest, p))
                .await
                .expect("the commands could not be read while node A holds")
                .unwrap();
            for rec in commands.into_iter().flatten() {
                let header = rec.headers.iter().find(|(name, _)| name == headers::BLOB);
                if let Some((_, value)) = header {
                    let value = std::str::from_utf8(value).expect("a UTF-8 blob header");
                    let blob = BlobRef::from_header(value).expect("a valid blob header");
                    named.insert(blob.hex());
                }
            }
        }
        let mut orphans = Vec::new();
        let Ok(prefixes) = std::fs::read_dir(Path::new(&self.blob_dir).join("blobs")) else {
            return orphans;
        };
        for prefix in prefixes.flatten() {
            for file in std::fs::read_dir(prefix.path())
                .expect("read a blob prefix")
                .flatten()
            {
                let hex = file.file_name().to_string_lossy().into_owned();
                if named.contains(&hex) {
                    continue;
                }
                let bytes = std::fs::read(file.path()).expect("read a blob");
                if self.encrypted || bytes.starts_with(br#"{"Digested":"#) {
                    orphans.push(hex);
                }
            }
        }
        orphans
    }

    /// Every committed journal record of the digest agent.
    pub async fn journal(&self) -> Vec<truso_core::Envelope> {
        let reader = self.storage.reader();
        let mut journal = Vec::new();
        for p in 0..PARTITIONS {
            let records = reader.read_partition(&self.digest, p, 0).await.unwrap();
            journal.extend(records.into_iter().map(|(_, env)| env));
        }
        journal
    }

    /// The committed key of every digest agent, over all partitions. Read
    /// it while no node is stopped inside a transaction (see
    /// `KeyRead::load`).
    pub async fn keys(&self) -> AgentKeys {
        let mut keys = AgentKeys::new();
        let read = self.storage.keys();
        for p in 0..PARTITIONS {
            let load = read.load(&self.digest, p);
            let loaded = tokio::time::timeout(T, load)
                .await
                .expect("the keys could not be read")
                .unwrap();
            keys.extend(loaded);
        }
        keys
    }

    /// Checks the digest agent's committed history: C1 to C4 and C6 with
    /// the blobs resolved (and sealed records opened), C5 against the tool
    /// server's log on the resolved and opened journal, and every record's
    /// stored size. Returns how many records hold a blob reference.
    async fn assert_clean(&self) -> usize {
        JournalChecker::check_with_blobs(
            self.storage.as_ref(),
            &self.digest,
            PARTITIONS,
            &self.blobs,
        )
        .await
        .unwrap()
        .assert_clean();
        let invocations = self.server.invocations();
        let mut journal = self.journal().await;
        let mut with_blob = 0;
        for env in &journal {
            let size = env.encode_to_vec().len();
            assert!(
                size < MAX_RECORD,
                "journal record of {} at seq {} ({:?}) takes {size} bytes",
                env.agent_id,
                env.seq,
                env.kind()
            );
            with_blob += usize::from(env.blob.is_some());
        }
        JournalChecker::resolve(&self.blobs, &mut journal)
            .await
            .expect("every blob reference resolves");
        if self.encrypted {
            let undecryptable = JournalChecker::decrypt(&self.keys().await, &mut journal);
            assert!(undecryptable.is_empty(), "{undecryptable:#?}");
        }
        let idempotent = BTreeSet::from([TOOL.to_owned()]);
        let violations = JournalChecker::check_tools(&journal, &invocations, &idempotent);
        assert!(violations.is_empty(), "C5: {violations:#?}");
        with_blob
    }

    /// Asserts that no committed journal record of the digest agent (its
    /// payload or reason, as stored), no blob and no node log holds
    /// plaintext of a digest agent ([`holds_plaintext`]); for an encrypted
    /// type. Returns how many journal records and blobs were read.
    pub async fn assert_no_plaintext(&self) -> (usize, usize) {
        let journal = self.journal().await;
        for env in &journal {
            assert!(
                !holds_plaintext(&env.payload),
                "plaintext in the journal record of {} at seq {} ({:?})",
                env.agent_id,
                env.seq,
                env.kind()
            );
            assert!(
                !env.reason
                    .as_deref()
                    .is_some_and(|r| holds_plaintext(r.as_bytes())),
                "plaintext in the reason of {} at seq {}",
                env.agent_id,
                env.seq
            );
        }
        let mut blobs = 0;
        for file in files_under(&Path::new(&self.blob_dir).join("blobs")) {
            let bytes = std::fs::read(&file).expect("read a blob");
            assert!(!holds_plaintext(&bytes), "plaintext in {}", file.display());
            blobs += 1;
        }
        let mut logs = 0;
        for file in files_under(self.cluster.log_dir()) {
            let is_log = file
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("node-") && n.ends_with(".log"));
            if is_log {
                let log = std::fs::read(&file).expect("read a node log");
                assert!(!holds_plaintext(&log), "plaintext in {}", file.display());
                logs += 1;
            }
        }
        // Without a log read, the check above proves nothing.
        assert!(
            logs > 0,
            "no node log under {}",
            self.cluster.log_dir().display()
        );
        (journal.len(), blobs)
    }

    /// Checks that every command `0..commands` of every agent has exactly
    /// one output, with the expected payload's length and SHA-256 and the
    /// running digest over that agent's payloads up to it.
    async fn assert_outputs(&self, commands: u64) {
        let mut seen: BTreeMap<(String, u64), Vec<Value>> = BTreeMap::new();
        for out in all_outputs(self.storage.as_ref(), &self.digest, PARTITIONS).await {
            let value: Value = serde_json::from_slice(&out.payload).expect("output is JSON");
            let n = value["n"].as_u64().expect("output has n");
            seen.entry((out.agent_id.clone(), n))
                .or_default()
                .push(value);
        }
        let expected = AGENTS.len() * commands as usize;
        assert_eq!(
            seen.len(),
            expected,
            "outputs per command: {:?}",
            seen.keys()
        );
        for (i, agent) in AGENTS.iter().enumerate() {
            let mut running = String::new();
            for n in 0..commands {
                let outs = &seen[&(agent.to_string(), n)];
                assert_eq!(outs.len(), 1, "{agent} command {n}: {outs:#?}");
                let payload = expected_payload(i, n);
                let sha = sha256(&payload);
                running = chain(&running, &sha);
                assert_eq!(
                    outs[0],
                    json!({"n": n, "len": payload.len(), "sha256": sha, "running": running}),
                    "{agent} command {n}"
                );
            }
        }
    }
}

/// Every file under `dir`, recursively; none if `dir` cannot be read.
fn files_under(dir: &Path) -> Vec<std::path::PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut files = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// The order node A gets commands in, one at a time: `(n, agent index)`,
/// round by round.
const SEQUENCE: [(u64, usize); 12] = [
    (0, 0),
    (0, 1),
    (0, 2),
    (1, 0),
    (1, 1),
    (1, 2),
    (2, 0),
    (2, 1),
    (2, 2),
    (3, 0),
    (3, 1),
    (3, 2),
];

/// One scenario: node A is killed with SIGKILL while it holds at the
/// `hit`-th hit of `fail_point`; node B, restarted on A's state directory,
/// finishes the work; node C, with an empty state directory, replays it and
/// takes one more command per agent. With `encrypted`, the digest agent
/// type is encrypted, and in the end no journal record, blob or node log
/// holds its plaintext.
pub async fn kill_at(fail_point: &str, hit: u32, encrypted: bool) {
    let started = Instant::now();
    let prefix = if encrypted { "blobs-enc" } else { "blobs" };
    let mut s = Scenario::new(prefix, encrypted).await;
    eprintln!(
        "{prefix}: {fail_point}:{hit}: node logs in {}",
        s.cluster.log_dir().display()
    );
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.digest).await;
    let spec = format!("{fail_point}:{hit}:hold");
    let hold_line = format!("failpoint-hold {fail_point}");
    let release = s.release.clone();
    let per_round = AGENTS.len();

    // 1. Node A takes one command at a time, each answered before the
    //    next, until it holds at the fail point. For the two transaction
    //    points the held transaction must have stored a blob no committed
    //    record names; then A is killed.
    let a = s.spawn(
        "ab",
        &[
            ("TRUSO_FAILPOINT", &spec),
            ("TRUSO_FAILPOINT_RELEASE", &release),
        ],
    );
    s.wait_ready(&a).await;
    let mut sent = 0;
    let mut held = false;
    while sent < SEQUENCE.len() && !held {
        s.send_one(sent).await;
        sent += 1;
        let deadline = Instant::now() + T;
        loop {
            if s.cluster.log(&a).contains(&hold_line) {
                held = true;
                break;
            }
            if outputs.get() >= sent {
                break;
            }
            assert!(
                s.cluster.is_running(&a),
                "{spec}: node A exited:\n{}",
                s.cluster.log(&a)
            );
            assert!(
                Instant::now() < deadline,
                "{spec}: command {} not answered within {T:?} ({} outputs)",
                sent - 1,
                outputs.get()
            );
            tokio::time::sleep(POLL).await;
        }
    }
    assert!(
        held,
        "{spec}: the fail point was not hit in {sent} commands"
    );
    let orphans = if fail_point == "after_tool_call_before_outcome_send" {
        Vec::new()
    } else {
        let orphans = s.held_orphans().await;
        assert!(
            !orphans.is_empty(),
            "{spec}: the held transaction stored no blob that no committed record names, \
             so the kill would not land between a blob put and its commit"
        );
        orphans
    };
    s.cluster.kill9(a);
    let at_kill = outputs.get();
    assert!(
        at_kill < sent,
        "{spec}: every command sent was answered before the kill ({at_kill} of {sent})"
    );

    // 2. Node B, on A's state directory, answers the command A held and
    //    takes the rest, one at a time.
    let b = s.spawn("ab", &[]);
    outputs
        .wait_for(sent, "B answers the command A held", &mut s.cluster, &[&b])
        .await;
    while sent < SEQUENCE.len() {
        s.send_one(sent).await;
        sent += 1;
        outputs
            .wait_for(sent, "a command on B", &mut s.cluster, &[&b])
            .await;
    }
    s.assert_outputs(COMMANDS).await;
    let with_blob = s.assert_clean().await;
    // Every payload is journaled at least twice over the threshold: as the
    // tool or LLM result, and in the event that digests it.
    assert!(
        with_blob >= 2 * per_round * COMMANDS as usize,
        "{spec}: only {with_blob} journal records hold a blob"
    );

    // 3. B stops; node C, with an empty state directory, replays the
    //    journal, reading every payload back from the blob store (each
    //    `Digested` event holds one), then takes one more command per agent.
    //    Its running digest after it continues the one computed here from
    //    the expected payloads, so the replayed state equals the live one.
    s.cluster.terminate(&b);
    let status = s.cluster.wait_exit(b, T);
    assert!(
        status.success(),
        "{spec}: node B did not stop cleanly: {status:?}"
    );
    let c = s.spawn("c", &[]);
    s.wait_ready(&c).await;
    s.send_round(COMMANDS).await;
    outputs
        .wait_for(
            per_round * (COMMANDS as usize + 1),
            "C's round",
            &mut s.cluster,
            &[&c],
        )
        .await;
    s.assert_outputs(COMMANDS + 1).await;
    s.assert_clean().await;
    assert_store_used(&s.store, &s.state_dir("ab"), &s.digest);
    assert_store_used(&s.store, &s.state_dir("c"), &s.digest);
    assert_store_trusted(&s.store, &s.cluster);
    let sealed = if encrypted {
        let (records, blobs) = s.assert_no_plaintext().await;
        format!(", no plaintext in {records} journal records, {blobs} blobs and the node logs")
    } else {
        String::new()
    };
    let blob_bytes = size_of_dir(Path::new(&s.blob_dir));
    eprintln!(
        "{prefix}: {spec}: {at_kill} outputs before the kill, held orphan blobs {orphans:?}, \
         {with_blob} records with a blob, {} tool invocations, blob store {:.1} MiB{sealed}; \
         {:.1} s",
        s.server.invocations().len(),
        blob_bytes as f64 / (1024.0 * 1024.0),
        started.elapsed().as_secs_f64()
    );
}

/// Bytes of the files under `path`, recursively; for the run's summary.
fn size_of_dir(path: &Path) -> u64 {
    match std::fs::read_dir(path) {
        Ok(dir) => dir.flatten().map(|e| size_of_dir(&e.path())).sum(),
        Err(_) => std::fs::metadata(path).map(|m| m.len()).unwrap_or(0),
    }
}
