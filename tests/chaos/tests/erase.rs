//! Erase and per-agent encryption (M2c) under kill -9, with nodes as
//! separate processes: an erase is all or nothing whether the owner dies
//! just before or just after its commit (its `Erased` record and the
//! deletion of its key commit together, and a stale local store does not
//! bring the agent back nor quarantine it), 5 MiB payloads of an encrypted
//! type survive the M2b kills with nothing in plaintext, and an owner
//! stopped inside the transaction that puts a new agent's key can neither
//! write nor replace that key after another node took over.
//!
//! Every test runs the chaos node's digest agent encrypted, through
//! `digest_scenario`; outside [`encrypted_5mb_payloads_survive_kill9`] its
//! payloads are 64-byte LLM answers, under the blob threshold. Each ends
//! with no journal record, blob or node log holding the agents' plaintext.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use common::{OutputCount, T, all_outputs, assert_store_trusted, field, fixture, store};
use digest_scenario::{
    FAIL_POINTS, PARTITIONS, POLL, Scenario, chain, kill_at, llm_payload, seed, sha256,
};
use rng::Rng;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use truso_core::{Envelope, Kind};
use truso_state::StoreKind;
use truso_storage::{DeadReason, DeadRecord, partition_for};
use truso_testkit::{Backend, JournalChecker, NodeHandle};

mod common;
mod digest_scenario;
mod rng;

/// Bytes of the LLM payload of every command here.
const SMALL: usize = 64;
/// The erase fail points, each hit once by a transaction that erases.
const ERASE_POINTS: [&str; 2] = ["erase_before_commit", "erase_after_commit"];
/// Agents of [`erase_is_all_or_nothing_under_repeated_kills`]; the first
/// [`ERASED`] are erased.
const AGENTS: usize = 20;
/// How many of the [`AGENTS`] are erased.
const ERASED: usize = 10;
/// Kills of the owner in that test, each with the erases of one group
/// ([`ERASE_GROUPS`]) sent before it.
const KILLS: usize = 3;
/// The agents erased before each kill, as ranges of agent numbers.
const ERASE_GROUPS: [std::ops::Range<usize>; KILLS] = [0..3, 3..6, 6..ERASED];
/// Message of the runtime's error line for a quarantined agent.
const QUARANTINED: &str = "the agent is quarantined";
/// Message of the runner's error line for a fenced writer.
const FENCED: &str = "writer fenced";
/// Kafka only: transaction timeout of a node held inside a transaction,
/// well above `T`, so that the broker's own timeout cannot be what fences
/// it (as in zombie.rs).
const HELD_TXN_TIMEOUT_MS: &str = "600000";

/// Held by each test for its whole run: each runs node processes against
/// the shared backend, and together they exhaust a node's PostgreSQL pool
/// (its acquire timeout is the liveness timeout) on a laptop.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// Agent number `i`.
fn agent(i: usize) -> String {
    format!("agent-{i}")
}

/// Command `n` of `agent`: ask the LLM for [`SMALL`] bytes.
fn small(agent: &str, n: u64) -> Value {
    let prompt = format!("payload {} {SMALL}", seed(agent, n));
    json!({"Llm": {"n": n, "prompt": prompt}})
}

/// The running digest of `agent` after its commands `0..commands`.
fn running_after(agent: &str, commands: u64) -> String {
    (0..commands).fold(String::new(), |running, n| {
        chain(
            &running,
            &sha256(llm_payload(&seed(agent, n), SMALL).as_bytes()),
        )
    })
}

/// The disk store the tests that restart a node on its state directory
/// give it: `TRUSO_STORE` unless that is `memory`, else redb.
fn disk_store() -> String {
    let store = store("redb");
    if store == "memory" {
        "redb".to_owned()
    } else {
        store
    }
}

/// Waits until `node` logs that it holds at `fail_point`.
///
/// # Panics
///
/// If `node` exits first, or does not hold within `T`.
async fn wait_hold(s: &mut Scenario, node: &NodeHandle, fail_point: &str) {
    let line = format!("failpoint-hold {fail_point}");
    let deadline = Instant::now() + T;
    while !s.cluster.log(node).contains(&line) {
        assert!(
            s.cluster.is_running(node),
            "node {} exited before holding at {fail_point}:\n{}",
            node.id(),
            s.cluster.log(node)
        );
        assert!(
            Instant::now() < deadline,
            "node {} did not hold at {fail_point} within {T:?}",
            node.id()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// How many `Erased` records each agent has in `journal`.
fn erased_records(journal: &[Envelope]) -> BTreeMap<String, usize> {
    let mut erased = BTreeMap::new();
    for env in journal.iter().filter(|e| e.kind() == Kind::Erased) {
        *erased.entry(env.agent_id.clone()).or_default() += 1;
    }
    erased
}

/// The records of `agent` in `journal`, in seq order.
fn records_of<'a>(journal: &'a [Envelope], agent: &str) -> Vec<&'a Envelope> {
    let mut of: Vec<&Envelope> = journal.iter().filter(|e| e.agent_id == agent).collect();
    of.sort_by_key(|e| e.seq);
    of
}

/// Asserts that every sealed record of `agent` in `journal` names key id
/// `key_id`, and that there is at least one; returns how many.
fn assert_sealed_with(journal: &[Envelope], agent: &str, key_id: &str) -> usize {
    let sealed: Vec<&Envelope> = records_of(journal, agent)
        .into_iter()
        .filter(|e| e.encryption.is_some())
        .collect();
    assert!(!sealed.is_empty(), "no sealed record of {agent}");
    for env in &sealed {
        let named = &env.encryption.as_ref().expect("sealed").key_id;
        assert_eq!(
            named, key_id,
            "record {} of {agent} names another key",
            env.seq
        );
    }
    sealed.len()
}

/// The running digest the `Digested` events of `agent` in `journal`, opened,
/// add up to.
fn running_of(journal: &[Envelope], agent: &str) -> String {
    let mut running = String::new();
    for env in records_of(journal, agent) {
        if env.kind() != Kind::Event {
            continue;
        }
        let event: Value = serde_json::from_slice(&env.payload).expect("an opened event");
        if let Some(payload) = event["Digested"]["payload"].as_str() {
            running = chain(&running, &sha256(payload.as_bytes()));
        }
    }
    running
}

/// Every dead letter of the digest agent type.
async fn dead_letters(s: &Scenario) -> Vec<DeadRecord> {
    let read = s.storage.reader();
    tokio::time::timeout(T, read.read_dead(&s.digest))
        .await
        .expect("the dead letters could not be read")
        .unwrap()
}

/// The agents of the dead letters of reason `reason` in `dead`, one entry
/// per dead letter.
fn dead_agents(dead: &[DeadRecord], reason: DeadReason) -> Vec<String> {
    dead.iter()
        .filter(|d| d.reason == reason)
        .map(|d| String::from_utf8_lossy(d.key.as_deref().unwrap_or_default()).into_owned())
        .collect()
}

/// Waits until the dead letters hold `n` of reason `erased`, while `nodes`
/// keep running; returns every dead letter then.
async fn wait_dead_erased(s: &mut Scenario, n: usize, nodes: &[&NodeHandle]) -> Vec<DeadRecord> {
    let deadline = Instant::now() + T;
    loop {
        let dead = dead_letters(s).await;
        if dead_agents(&dead, DeadReason::Erased).len() >= n {
            return dead;
        }
        for node in nodes {
            assert!(
                s.cluster.is_running(node),
                "node {} exited while {n} dead letters `erased` were awaited:\n{}",
                node.id(),
                s.cluster.log(node)
            );
        }
        assert!(
            Instant::now() < deadline,
            "{n} dead letters `erased` not committed within {T:?}: {:?}",
            dead.iter().map(|d| d.reason).collect::<Vec<_>>()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Waits until the journal holds an `Erased` record of every agent of
/// `agents`, while `node` keeps running; returns the journal then.
async fn wait_erased(s: &mut Scenario, agents: &[String], node: &NodeHandle) -> Vec<Envelope> {
    let deadline = Instant::now() + T;
    loop {
        let journal = tokio::time::timeout(T, s.journal())
            .await
            .expect("the journal could not be read");
        let erased = erased_records(&journal);
        if agents.iter().all(|a| erased.contains_key(a)) {
            return journal;
        }
        assert!(
            s.cluster.is_running(node),
            "node {} exited while erases were awaited:\n{}",
            node.id(),
            s.cluster.log(node)
        );
        assert!(
            Instant::now() < deadline,
            "not every agent of {agents:?} erased within {T:?}: {erased:?}"
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Stops `node` with SIGTERM and asserts that it exits cleanly.
fn stop(s: &mut Scenario, node: NodeHandle) {
    s.cluster.terminate(&node);
    let status = s.cluster.wait_exit(node, T);
    assert!(status.success(), "a node did not stop cleanly: {status:?}");
}

/// Asserts the end state every test here shares: the journal checker finds
/// the history clean (sealed records opened with the committed keys,
/// erased agents checked structurally), and no journal record, blob or
/// node log holds plaintext. Run it once the nodes stopped.
async fn assert_end(s: &Scenario) {
    let check = JournalChecker::check(s.storage.as_ref(), &s.digest, PARTITIONS);
    tokio::time::timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap()
        .assert_clean();
    s.assert_no_plaintext().await;
}

/// The outputs of every agent, as `(n, running)` in the order read.
async fn outputs_by_agent(s: &Scenario) -> BTreeMap<String, Vec<(u64, String)>> {
    let mut by_agent: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
    for out in all_outputs(s.storage.as_ref(), &s.digest, PARTITIONS).await {
        let value: Value = serde_json::from_slice(&out.payload).expect("output is JSON");
        let n = value["n"].as_u64().expect("output has n");
        let running = value["running"].as_str().expect("output has running");
        by_agent
            .entry(out.agent_id.clone())
            .or_default()
            .push((n, running.to_owned()));
    }
    by_agent
}

/// The outputs `agent` should have after commands `0..commands`.
fn expected_outputs(agent: &str, commands: u64) -> Vec<(u64, String)> {
    (0..commands)
        .map(|n| (n, running_after(agent, n + 1)))
        .collect()
}

/// An erase that node A holds just before its commit, when A is killed,
/// leaves the agent whole: its key loads, it has no `Erased` record, and
/// its journal opens with that key into the digest it answered. The erase,
/// redelivered, is then done by node B: the `Erased` record lands, the key
/// is gone, and a later command is dead-lettered `erased`.
///
/// B holds before its first transaction (the redelivered erase's), so the
/// agent is observed after B fenced A and before B erases it. Every command
/// of the agent after the erase is refused, so its wholeness is shown on
/// its journal, opened with the key, rather than by a further answer.
#[tokio::test(flavor = "multi_thread")]
async fn kill_before_the_erase_commits_leaves_the_agent_whole() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("erase-before", true).await;
    eprintln!(
        "erase-before: node logs in {}",
        s.cluster.log_dir().display()
    );
    let agent = agent(0);
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.digest).await;
    let release = s.release.clone();

    // 1. A answers three commands, then holds the erase before its commit.
    let a = s.spawn(
        "ab",
        &[
            ("TRUSO_FAILPOINT", "erase_before_commit:1:hold"),
            ("TRUSO_FAILPOINT_RELEASE", &release),
        ],
    );
    s.wait_ready(&a).await;
    // One at a time: the running digest depends on the order the LLM
    // answers arrive in.
    for n in 0..3 {
        s.client.send_json(&agent, &small(&agent, n)).await;
        outputs
            .wait_for(n as usize + 1, "A's commands", &mut s.cluster, &[&a])
            .await;
    }
    s.client.erase(&agent).await.unwrap();
    wait_hold(&mut s, &a, "erase_before_commit").await;
    let journal = tokio::time::timeout(T, s.journal())
        .await
        .expect("the journal could not be read while A holds");
    assert_eq!(erased_records(&journal), BTreeMap::new());
    s.cluster.kill9(a);

    // 2. B, on A's state directory, holds before its first transaction:
    //    it has opened the partition (fencing A) and not erased yet.
    let release_b = s.cluster.log_dir().join("release-b");
    let release_b_str = release_b.to_str().expect("UTF-8 log dir").to_owned();
    let b = s.spawn(
        "ab",
        &[
            ("TRUSO_FAILPOINT", "before_txn_begin:1:hold"),
            ("TRUSO_FAILPOINT_RELEASE", &release_b_str),
        ],
    );
    wait_hold(&mut s, &b, "before_txn_begin").await;
    let keys = s.keys().await;
    let key_id = keys
        .get(&agent)
        .unwrap_or_else(|| panic!("the key of {agent} is gone after a kill before the commit"))
        .id()
        .to_owned();
    let mut journal = s.journal().await;
    assert_eq!(erased_records(&journal), BTreeMap::new());
    let sealed = assert_sealed_with(&journal, &agent, &key_id);
    let undecryptable = JournalChecker::decrypt(&keys, &mut journal);
    assert!(undecryptable.is_empty(), "{undecryptable:#?}");
    let running = running_after(&agent, 3);
    assert_eq!(running_of(&journal, &agent), running);
    assert_eq!(
        outputs_by_agent(&s).await[&agent],
        expected_outputs(&agent, 3)
    );

    // 3. Released, B erases the agent: the Erased record lands and the key
    //    is gone; a later command is dead-lettered `erased`.
    std::fs::write(&release_b, b"").expect("create the release file");
    wait_erased(&mut s, std::slice::from_ref(&agent), &b).await;
    s.client.send_json(&agent, &small(&agent, 3)).await;
    let dead = wait_dead_erased(&mut s, 1, &[&b]).await;
    assert_eq!(
        dead_agents(&dead, DeadReason::Erased),
        std::slice::from_ref(&agent)
    );
    assert_eq!(
        dead.len(),
        1,
        "{:?}",
        dead.iter().map(|d| d.reason).collect::<Vec<_>>()
    );
    stop(&mut s, b);
    assert!(
        !s.keys().await.contains_key(&agent),
        "the key of {agent} is still stored"
    );
    let journal = s.journal().await;
    assert_eq!(
        erased_records(&journal),
        BTreeMap::from([(agent.clone(), 1)])
    );
    assert_eq!(outputs.get(), 3, "the agent answered after the erase");
    assert_end(&s).await;
    assert_store_trusted(&s.store, &s.cluster);
    eprintln!(
        "kill_before_the_erase_commits_leaves_the_agent_whole: {sealed} sealed records opened \
         with the key before the erase; {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// An erase whose commit returned when node A is killed, before A updated
/// its local store: B, restarted on the same state directory (whose cell of
/// the agent is stale, with its key id), finds the `Erased` record at the
/// tail and treats the agent as erased, not quarantined: commands are
/// dead-lettered `erased`, and once B stops its store yields nothing of the
/// agent through its readers (the erased marker cell, no key id, no
/// quarantine entry). Raw freed pages of the store file are not checked: a
/// documented limit of M2c.
///
/// The state store is a disk store even when `TRUSO_STORE` is `memory`:
/// the test is about what a stale store holds.
#[tokio::test(flavor = "multi_thread")]
async fn kill_after_the_erase_commits_before_the_local_store_is_updated() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("erase-after", true).await;
    s.store = disk_store();
    eprintln!(
        "erase-after: node logs in {}",
        s.cluster.log_dir().display()
    );
    let agent = agent(0);
    let p = partition_for(&agent, PARTITIONS);
    let neighbour = (1..)
        .map(self::agent)
        .find(|a| partition_for(a, PARTITIONS) == p)
        .expect("an agent of the same partition");
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.digest).await;
    let release = s.release.clone();

    // 1. A answers both agents, then holds right after the erase committed.
    let a = s.spawn(
        "ab",
        &[
            ("TRUSO_FAILPOINT", "erase_after_commit:1:hold"),
            ("TRUSO_FAILPOINT_RELEASE", &release),
        ],
    );
    s.wait_ready(&a).await;
    // One at a time: the running digest depends on the order the LLM
    // answers arrive in.
    for n in 0..3 {
        s.client.send_json(&agent, &small(&agent, n)).await;
        outputs
            .wait_for(n as usize + 1, "A's commands", &mut s.cluster, &[&a])
            .await;
    }
    s.client.send_json(&neighbour, &small(&neighbour, 0)).await;
    outputs
        .wait_for(4, "A's commands", &mut s.cluster, &[&a])
        .await;
    s.client.erase(&agent).await.unwrap();
    wait_hold(&mut s, &a, "erase_after_commit").await;
    let erased = s.journal().await;
    assert_eq!(
        erased_records(&erased),
        BTreeMap::from([(agent.clone(), 1)])
    );
    let keys = s.keys().await;
    assert!(
        !keys.contains_key(&agent),
        "the erase committed with the key"
    );
    assert!(keys.contains_key(&neighbour));
    s.cluster.kill9(a);

    // 2. The kill landed before the local store was updated: its cell of
    //    the agent is not erased and it still holds the key id.
    let kind: StoreKind = s.store.parse().expect("a store kind");
    let dir = std::path::Path::new(&s.state_dir("ab"))
        .join(&s.digest)
        .join(p.to_string());
    let cell_key = format!("c/{agent}");
    let key_id_key = format!("k/{agent}");
    {
        let store = truso_state::open(kind, Some(&dir)).expect("open A's store");
        let cell = store
            .get(cell_key.as_bytes())
            .unwrap()
            .expect("a stale cell");
        let cell: Value = serde_json::from_slice(&cell).unwrap();
        assert_eq!(cell["erased"], false, "the store was updated: {cell}");
        assert!(
            store.get(key_id_key.as_bytes()).unwrap().is_some(),
            "the stale store holds no key id"
        );
    }

    // 3. B, on the same state directory: the agent is erased, not
    //    quarantined; its neighbour answers.
    let b = s.spawn("ab", &[]);
    s.wait_ready(&b).await;
    s.client.send_json(&agent, &small(&agent, 3)).await;
    s.client.send_json(&neighbour, &small(&neighbour, 1)).await;
    outputs
        .wait_for(5, "the neighbour on B", &mut s.cluster, &[&b])
        .await;
    let dead = wait_dead_erased(&mut s, 1, &[&b]).await;
    assert_eq!(
        dead_agents(&dead, DeadReason::Erased),
        std::slice::from_ref(&agent)
    );
    assert_eq!(
        dead.len(),
        1,
        "{:?}",
        dead.iter().map(|d| d.reason).collect::<Vec<_>>()
    );
    let log = s.cluster.log(&b);
    assert!(!log.contains(QUARANTINED), "B quarantined an agent:\n{log}");
    stop(&mut s, b);

    // 4. B's store, through its readers: the erased marker cell, with the
    //    default state and no pending calls, and no key id or quarantine
    //    entry; the neighbour keeps its key id.
    {
        let store = truso_state::open(kind, Some(&dir)).expect("open B's store");
        let cell = store
            .get(cell_key.as_bytes())
            .unwrap()
            .expect("the erased marker cell");
        let cell: Value = serde_json::from_slice(&cell).unwrap();
        assert_eq!(cell["erased"], true, "{cell}");
        assert_eq!(
            cell["state"],
            json!({"running": "", "pending": {}}),
            "{cell}"
        );
        assert_eq!(cell["pending_calls"], json!({}), "{cell}");
        assert_eq!(store.get(key_id_key.as_bytes()).unwrap(), None);
        assert_eq!(store.get(format!("q/{agent}").as_bytes()).unwrap(), None);
        assert!(
            store
                .get(format!("k/{neighbour}").as_bytes())
                .unwrap()
                .is_some()
        );
    }
    let journal = s.journal().await;
    assert_eq!(
        records_of(&journal, &agent),
        records_of(&erased, &agent),
        "the agent ran again"
    );
    let outs = outputs_by_agent(&s).await;
    assert_eq!(outs[&agent], expected_outputs(&agent, 3));
    assert_eq!(outs[&neighbour], expected_outputs(&neighbour, 2));
    assert_end(&s).await;
    assert_store_trusted(&s.store, &s.cluster);
    eprintln!(
        "kill_after_the_erase_commits_before_the_local_store_is_updated: {} store; {:.1} s",
        s.store,
        started.elapsed().as_secs_f64()
    );
}

/// The M2b scenario of `blobs.rs` with the digest agent type encrypted,
/// killed at the two transaction fail points: every digest is right, the
/// checker (opening sealed records and blobs) finds the history clean, and
/// no blob, journal record or node log holds the fill pattern.
#[tokio::test(flavor = "multi_thread")]
async fn encrypted_5mb_payloads_survive_kill9() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    // The first two are the transaction points.
    for (fail_point, hit) in &FAIL_POINTS[..2] {
        kill_at(fail_point, *hit, true).await;
    }
    eprintln!(
        "encrypted_5mb_payloads_survive_kill9: 2 scenarios, {:.1} s",
        started.elapsed().as_secs_f64()
    );
}

/// 20 agents with keys; 10 are erased in three groups while the owner is
/// killed three times, each at one of the two erase fail points chosen at
/// random, then a node without a fail point finishes. In the end each
/// erased agent has one `Erased` record and no key, each other agent a key
/// and no `Erased` record, never a mix; erased agents' commands are
/// dead-lettered `erased`, the others answer, and the checker finds the
/// history clean.
#[tokio::test(flavor = "multi_thread")]
async fn erase_is_all_or_nothing_under_repeated_kills() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut rng = Rng::new("erase_is_all_or_nothing_under_repeated_kills");
    let mut s = Scenario::new("erase-kills", true).await;
    eprintln!(
        "erase-kills: node logs in {}",
        s.cluster.log_dir().display()
    );
    let agents: Vec<String> = (0..AGENTS).map(agent).collect();
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.digest).await;
    let release = s.release.clone();
    let mut kills = Vec::new();

    // 1. Every agent answers one command, so each has a key; then three
    //    times: a group of erases is sent and the owner is killed while it
    //    holds at a random erase fail point. Each node restarts on the
    //    state directory the last one left.
    for (k, group) in ERASE_GROUPS.iter().enumerate() {
        let point = ERASE_POINTS[rng.range(0, ERASE_POINTS.len() as u64) as usize];
        kills.push(point);
        let spec = format!("{point}:1:hold");
        let node = s.spawn(
            "node",
            &[
                ("TRUSO_FAILPOINT", &spec),
                ("TRUSO_FAILPOINT_RELEASE", &release),
            ],
        );
        if k == 0 {
            s.wait_ready(&node).await;
            for a in &agents {
                s.client.send_json(a, &small(a, 0)).await;
            }
            outputs
                .wait_for(AGENTS, "the first commands", &mut s.cluster, &[&node])
                .await;
            assert_eq!(s.keys().await.len(), AGENTS, "an agent has no key");
        }
        for a in &agents[group.clone()] {
            s.client.erase(a).await.unwrap();
        }
        wait_hold(&mut s, &node, point).await;
        s.cluster.kill9(node);
    }

    // 2. A node without a fail point finishes the erases; then every agent
    //    gets one more command.
    let last = s.spawn("node", &[]);
    wait_erased(&mut s, &agents[..ERASED], &last).await;
    for a in &agents {
        s.client.send_json(a, &small(a, 1)).await;
    }
    outputs
        .wait_for(
            AGENTS + (AGENTS - ERASED),
            "the second commands",
            &mut s.cluster,
            &[&last],
        )
        .await;
    let dead = wait_dead_erased(&mut s, ERASED, &[&last]).await;
    stop(&mut s, last);

    // 3. Each agent is wholly erased or wholly not.
    let keys = s.keys().await;
    let journal = s.journal().await;
    let erased = erased_records(&journal);
    let mut mixed = Vec::new();
    for (i, a) in agents.iter().enumerate() {
        let (records, has_key) = (erased.get(a).copied().unwrap_or(0), keys.contains_key(a));
        let whole = if i < ERASED {
            records == 1 && !has_key
        } else {
            records == 0 && has_key
        };
        if !whole {
            mixed.push(format!("{a}: {records} Erased records, key {has_key}"));
        }
    }
    assert!(mixed.is_empty(), "kills {kills:?}: {mixed:#?}");
    let mut dead_erased = dead_agents(&dead, DeadReason::Erased);
    dead_erased.sort();
    let mut expected: Vec<String> = agents[..ERASED].to_vec();
    expected.sort();
    assert_eq!(dead_erased, expected, "kills {kills:?}");
    assert_eq!(
        dead.len(),
        ERASED,
        "kills {kills:?}: {:?}",
        dead.iter().map(|d| d.reason).collect::<Vec<_>>()
    );
    let outs = outputs_by_agent(&s).await;
    for (i, a) in agents.iter().enumerate() {
        let commands = if i < ERASED { 1 } else { 2 };
        assert_eq!(
            outs[a],
            expected_outputs(a, commands),
            "kills {kills:?}: {a}"
        );
    }
    for a in &agents[ERASED..] {
        assert_sealed_with(&journal, a, keys[a].id());
    }
    assert_end(&s).await;
    assert_store_trusted(&s.store, &s.cluster);
    eprintln!(
        "erase_is_all_or_nothing_under_repeated_kills: seed {}, kills {kills:?}; {:.1} s",
        rng.seed,
        started.elapsed().as_secs_f64()
    );
}

/// Node A owns the partition of a new agent of the encrypted type and is
/// stopped (held at `after_send_before_commit`, then SIGSTOP) inside the
/// transaction of the agent's first command, which puts the agent's new
/// key. Node B takes the partition over and processes the same command,
/// with a key of its own. When A resumes, its commit is fenced: the stored
/// key of the agent is the one every record of it names and opens with (so
/// A's key did not replace B's), no other agent has a key, the agent's
/// records have no gap or duplicate, and the checker finds the history
/// clean. Whether A's key bytes were ever written anywhere is not checked.
#[tokio::test(flavor = "multi_thread")]
async fn zombie_owner_cannot_write_or_replace_a_key() {
    let _one = ONE_AT_A_TIME.lock().await;
    let started = Instant::now();
    let mut s = Scenario::new("erase-zombie", true).await;
    eprintln!(
        "erase-zombie: node logs in {}",
        s.cluster.log_dir().display()
    );
    let postgres = fixture().await.backend() == Backend::Postgres;
    let agent = agent(0);
    let mut outputs = OutputCount::follow(s.storage.as_ref(), &s.digest).await;
    let release = s.release.clone();

    // 1. A holds inside its first transaction, the one that puts the new
    //    agent's key, and is stopped there.
    let mut a_env = vec![
        ("TRUSO_FAILPOINT", "after_send_before_commit:1:hold"),
        ("TRUSO_FAILPOINT_RELEASE", release.as_str()),
    ];
    if !postgres {
        a_env.push(("TRUSO_TRANSACTION_TIMEOUT_MS", HELD_TXN_TIMEOUT_MS));
    }
    let a = s.spawn("a", &a_env);
    s.wait_ready(&a).await;
    s.client.send_json(&agent, &small(&agent, 0)).await;
    wait_hold(&mut s, &a, "after_send_before_commit").await;
    s.cluster.pause(&a);

    // 2. B takes over and answers the command.
    let b = s.spawn("b", &[]);
    outputs
        .wait_for(1, "B answers the command A holds", &mut s.cluster, &[&b])
        .await;

    // 3. A resumes: its held commit is fenced.
    std::fs::write(&release, b"").expect("create the release file");
    s.cluster.resume(&a);
    let digest = s.digest.clone();
    let deadline = Instant::now() + T;
    loop {
        let log = s.cluster.log(&a);
        let fenced = log
            .lines()
            .any(|l| l.contains(FENCED) && field(l, "agent_type") == Some(digest.as_str()));
        if fenced {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "A was not fenced within {T:?}:\n{log}"
        );
        tokio::time::sleep(POLL).await;
    }

    // 4. The cluster still works, A included.
    s.client.send_json(&agent, &small(&agent, 1)).await;
    outputs
        .wait_for(2, "after the resume", &mut s.cluster, &[&a, &b])
        .await;
    stop(&mut s, a);
    stop(&mut s, b);

    // 5. One key, B's: every record of the agent names it and opens with it.
    let keys = s.keys().await;
    let key_id = keys
        .get(&agent)
        .unwrap_or_else(|| panic!("{agent} has no key"))
        .id()
        .to_owned();
    let with_keys: BTreeSet<&String> = keys.keys().collect();
    assert_eq!(with_keys, BTreeSet::from([&agent]), "keys of other agents");
    let mut journal = s.journal().await;
    let sealed = assert_sealed_with(&journal, &agent, &key_id);
    let seqs: Vec<u64> = records_of(&journal, &agent).iter().map(|e| e.seq).collect();
    let expected: Vec<u64> = (1..=seqs.len() as u64).collect();
    assert_eq!(seqs, expected, "a record is missing or duplicated");
    let undecryptable = JournalChecker::decrypt(&keys, &mut journal);
    assert!(undecryptable.is_empty(), "{undecryptable:#?}");
    assert_eq!(running_of(&journal, &agent), running_after(&agent, 2));
    let outs = outputs_by_agent(&s).await;
    assert_eq!(outs[&agent], expected_outputs(&agent, 2));
    assert_end(&s).await;
    eprintln!(
        "zombie_owner_cannot_write_or_replace_a_key: {sealed} sealed records under one key; \
         {:.1} s",
        started.elapsed().as_secs_f64()
    );
}
