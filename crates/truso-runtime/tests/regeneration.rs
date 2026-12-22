//! Regeneration of an agent's context view (M3c) on a node, on the storage
//! of `TRUSO_TEST_STORAGE`, through the public API only.
//!
//! The tests try to break the claims: a regeneration rebuilds the turns up
//! to the view's cut from the journal (retracted turns left out, offloaded
//! turns read back), summarises them in chunks of `keep_recent` with the
//! named summariser and journals one new view, and no intent for its chunk
//! calls; it is refused without a view, for an unknown summariser and while
//! another runs; a conversation call made while it runs is sent
//! uncompacted; a failure keeps the view; a node that stops mid way, or
//! recovers from a snapshot taken mid way, runs it again from the first
//! chunk and journals one view; a truncated journal or a missing blob ends
//! it with a fixed reason; and an encrypted type's regeneration is sealed,
//! never logged, and ends with nothing journaled if the agent is erased.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{Instant, timeout};
use truso_blob::{BlobStore, ObjectBlobStore};
use truso_core::{
    CallId, Compaction, ConversationChange, Envelope, Kind, LlmOutput, LlmRequest, Message, Role,
    RollingSummariser, Summariser, ViewUpdate,
};
use truso_runtime::{BlobOptions, SnapshotPolicy};
use truso_storage::{Storage, headers, partition_for};
use truso_testkit::{Backend, JournalChecker, skip_unless};

mod support;
use support::{Log, MARKER};

#[path = "support/talk.rs"]
mod talk;
use talk::{
    AGENT, Llm, PARTITIONS, QUIET, SUM, Setup, Step, T, agent_journal, assert_checked,
    assert_snapshot_matches_the_journal, count, dead_erased, decode, echoed, exactly_replies,
    fixture, fold, has, holds_marker, journal_until, of_kind, policy, recovered, replies, said,
    say, setup, snapshot, start, state_dir, stop, talk,
};

// ---- The second summariser -------------------------------------------------

/// System text of a [`Terse`] request; a rolling request has another.
const TERSE_SYSTEM: &str = "Summarise the conversation tersely.";

/// A second summariser, named `"terse"`: the rolling summariser's request
/// (model [`SUM`]) with [`TERSE_SYSTEM`] as its system text, so that its
/// calls are told apart from the rolling summariser's; reads the summary as
/// the rolling summariser does, and renders it as `"[T] {summary}"`.
struct Terse(RollingSummariser);

impl Summariser for Terse {
    fn name(&self) -> &str {
        "terse"
    }

    fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
        LlmRequest {
            system: Some(TERSE_SYSTEM.to_owned()),
            ..self.0.request(previous, turns)
        }
    }

    fn summary(&self, output: &LlmOutput) -> Option<String> {
        self.0.summary(output)
    }

    fn render(&self, summary: &str) -> String {
        format!("[T] {summary}")
    }
}

/// [`Setup::compacting`] with [`Terse`] registered through
/// `AgentOptions::summariser`.
fn regenerating() -> Setup {
    let terse = Terse(RollingSummariser {
        model: SUM.into(),
        max_tokens: 256,
    });
    Setup {
        summarisers: vec![Arc::new(terse)],
        ..Setup::compacting()
    }
}

// ---- Reading regenerations -------------------------------------------------

/// What one regeneration journaled.
struct Regen {
    /// Its call id: the envelope call id of its `CompactionStarted`.
    call: CallId,
    /// Its `CompactionStarted` payload.
    compaction: Compaction,
    /// Its outcome: the `LlmResult` or `LlmFailed` of its call id.
    outcome: Option<Envelope>,
    /// The view it wrote, if any.
    view: Option<ViewUpdate>,
}

/// The view updates of plaintext `records`, in order.
fn views(records: &[Envelope]) -> Vec<ViewUpdate> {
    of_kind(records, Kind::ContextViewUpdated)
        .into_iter()
        .map(decode)
        .collect()
}

/// The regenerations started in plaintext `records` (compactions without a
/// deferred call), in order.
fn regens(records: &[Envelope]) -> Vec<Regen> {
    of_kind(records, Kind::CompactionStarted)
        .into_iter()
        .filter_map(|start| {
            let compaction: Compaction = decode(start);
            if compaction.deferred.is_some() {
                return None;
            }
            let call = CallId::from(start.call_id.as_deref().expect("a call id"));
            let outcome = records
                .iter()
                .find(|e| {
                    matches!(e.kind(), Kind::LlmResult | Kind::LlmFailed)
                        && e.call_id.as_deref() == Some(call.as_str())
                })
                .cloned();
            let view = views(records).into_iter().find(|v| v.call_id == call);
            Some(Regen {
                call,
                compaction,
                outcome,
                view,
            })
        })
        .collect()
}

/// The single regeneration of `records`.
fn the_regen(records: &[Envelope]) -> Regen {
    let mut all = regens(records);
    assert_eq!(all.len(), 1, "regenerations started: {}", all.len());
    all.remove(0)
}

/// Whether `n` regenerations have started.
fn started(n: usize) -> impl Fn(&[Envelope]) -> bool {
    move |records| regens(records).len() >= n
}

/// Whether the `n`-th regeneration (from 1) has its outcome.
fn settled(n: usize) -> impl Fn(&[Envelope]) -> bool {
    move |records| {
        regens(records)
            .get(n - 1)
            .is_some_and(|regen| regen.outcome.is_some())
    }
}

/// The compactions with a deferred call (live ones) in `records`.
fn live_compactions(records: &[Envelope]) -> Vec<&Envelope> {
    of_kind(records, Kind::CompactionStarted)
        .into_iter()
        .filter(|e| decode::<Compaction>(e).deferred.is_some())
        .collect()
}

/// The turns of plaintext `records` up to `cut`: their conversation
/// changes folded (appends pushed, retracts popped).
fn turns_upto(records: &[Envelope], cut: u64) -> Vec<Message> {
    let mut turns = Vec::new();
    for env in of_kind(records, Kind::ConversationChanged) {
        if env.seq > cut {
            break;
        }
        match decode(env) {
            ConversationChange::Append(message) => turns.push(message),
            ConversationChange::Retract(n) => {
                turns.truncate(turns.len().saturating_sub(n as usize));
            }
            ConversationChange::Usage(_) | ConversationChange::Call(_) => {}
        }
    }
    turns
}

/// One turn as a rolling transcript line.
fn line(message: &Message) -> String {
    let role = match message.role {
        Role::User => "user",
        Role::Assistant => "assistant",
    };
    format!("{role}: {}", message.text())
}

/// The previous summary and the transcript lines of a rolling (or terse)
/// request.
fn parts(req: &LlmRequest) -> (String, Vec<String>) {
    let body: String = req.messages.iter().map(Message::text).collect();
    let rest = body
        .strip_prefix("Previous summary:\n")
        .expect("a rolling request");
    let (previous, turns) = rest.split_once("\n\nNew turns:\n").expect("new turns");
    (
        previous.to_owned(),
        turns.split('\n').map(str::to_owned).collect(),
    )
}

/// Asserts that `asked` are the summary calls of one regeneration over
/// `turns`: one call per chunk of the policy's `keep_recent` turns, in
/// order, each holding exactly its chunk's turns and, after the first,
/// `summary` as the previous summary.
fn assert_chunks(asked: &[LlmRequest], turns: &[Message], summary: &str) {
    let keep = policy().keep_recent;
    assert_eq!(asked.len(), turns.len().div_ceil(keep), "summary calls");
    for (i, (req, chunk)) in asked.iter().zip(turns.chunks(keep)).enumerate() {
        let (previous, lines) = parts(req);
        let expected: Vec<String> = chunk.iter().map(line).collect();
        assert_eq!(lines, expected, "chunk {i}");
        let expected_previous = if i == 0 { "(none)" } else { summary };
        assert_eq!(previous, expected_previous, "chunk {i}");
    }
}

/// The summary requests `llm` received from the `from`-th on.
fn sum_requests(llm: &Llm, from: usize) -> Vec<LlmRequest> {
    llm.sum.requests.lock().unwrap()[from..].to_vec()
}

/// Asserts that the journal of [`AGENT`] stays at `len` records for
/// [`QUIET`].
async fn assert_quiet(storage: &Arc<dyn Storage>, name: &str, len: usize) {
    let until = Instant::now() + QUIET;
    while Instant::now() < until {
        let now = agent_journal(storage, name).await.len();
        assert_eq!(now, len, "a record was journaled");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Talks with [`AGENT`] until two live compactions have written views;
/// returns the journal then and the latest view.
async fn two_views(
    storage: &Arc<dyn Storage>,
    name: &str,
    client: &truso_testkit::CommandClient,
    text: impl Fn(usize) -> String,
) -> (Vec<Envelope>, ViewUpdate) {
    talk(client, 1, 4, text).await;
    let records = agent_journal(storage, name).await;
    let all = views(&records);
    assert_eq!(all.len(), 2, "live views");
    (records, all[1].clone())
}

/// The local file of the blob `env` references, in store directory `dir`.
fn blob_file(dir: &Path, env: &Envelope) -> PathBuf {
    let blob = env.blob.as_ref().expect("the record holds a reference");
    let hex: String = blob.hash.iter().map(|b| format!("{b:02x}")).collect();
    dir.join("blobs").join(&hex[..2]).join(hex)
}

/// A turn text that is offloaded at a 1024-byte threshold.
fn large(i: usize) -> String {
    format!("LARGE-{i}-{}", "x".repeat(1100))
}

// ---- Tests -----------------------------------------------------------------

#[tokio::test]
async fn regeneration_rebuilds_the_view_from_the_journal() {
    let (storage, name, client) = setup("regen-rebuild").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    let (before, last) = two_views(&storage, &name, &client, said).await;
    let intents = of_kind(&before, Kind::LlmIntent).len();
    let from = llm.sum.calls();

    client.regenerate(AGENT, None).await.unwrap();
    journal_until(&storage, &name, settled(1)).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    let regen = the_regen(&records);
    assert_eq!(regen.compaction.summary_call, regen.call);
    assert_eq!(regen.compaction.cut_seq, last.covers_up_to);
    assert_eq!(regen.compaction.generator, "rolling");
    let outcome = regen.outcome.expect("an outcome");
    assert_eq!(outcome.kind(), Kind::LlmResult);
    let view = regen.view.expect("the regeneration wrote no view");
    assert_eq!(
        (view.version, view.generator.as_str(), view.covers_up_to),
        (last.version + 1, "rolling", last.covers_up_to)
    );
    assert_eq!(view.summary, "the summary");
    assert_eq!(views(&records).len(), 3);
    // The chunk calls journal no intent.
    assert_eq!(of_kind(&records, Kind::LlmIntent).len(), intents);
    assert_eq!(count(&records, Kind::LlmIntent, &regen.call), 0);

    let turns = turns_upto(&records, last.covers_up_to);
    assert!(turns.len() > policy().keep_recent, "{} turns", turns.len());
    let asked = sum_requests(&llm, from);
    assert_chunks(&asked, &turns, "the summary");
    assert_eq!(asked.len(), turns.len().div_ceil(policy().keep_recent));
    for req in &asked {
        assert_ne!(req.system.as_deref(), Some(TERSE_SYSTEM));
    }

    let cell = fold(&records);
    assert!(cell.regenerating().is_none());
    assert_eq!(cell.conversation.view.map(|v| v.version), Some(3));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_with_another_generator() {
    let (storage, name, client) = setup("regen-terse").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    let (_, last) = two_views(&storage, &name, &client, said).await;
    let from = llm.sum.calls();

    // Accepted: `step` finds `terse` in the merged policy; completed with a
    // view of `terse`: the dispatcher finds it too.
    client.regenerate(AGENT, Some("terse")).await.unwrap();
    let records = journal_until(&storage, &name, settled(1)).await;
    let regen = the_regen(&records);
    assert_eq!(regen.compaction.generator, "terse");
    let view = regen.view.expect("the regeneration wrote no view");
    assert_eq!(
        (view.version, view.generator.as_str(), view.covers_up_to),
        (last.version + 1, "terse", last.covers_up_to)
    );
    let asked = sum_requests(&llm, from);
    assert!(!asked.is_empty());
    for req in &asked {
        assert_eq!(req.system.as_deref(), Some(TERSE_SYSTEM));
    }
    assert_chunks(
        &asked,
        &turns_upto(&records, last.covers_up_to),
        "the summary",
    );

    // The next live compaction uses the policy's own summariser.
    let from = llm.sum.calls();
    talk(&client, 5, 5, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let all = views(&records);
    assert_eq!(all.len(), 4);
    assert_eq!(
        (all[3].version, all[3].generator.as_str()),
        (view.version + 1, "rolling")
    );
    let live = sum_requests(&llm, from);
    assert_eq!(live.len(), 1);
    assert_ne!(live[0].system.as_deref(), Some(TERSE_SYSTEM));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_skips_retracted_turns() {
    let (storage, name, client) = setup("regen-retracted").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    // The third conversation call fails: the agent retracts `said(3)`.
    llm.conv.then([
        Step::Answer,
        Step::Answer,
        Step::Fail("conversation refused".into()),
    ]);
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    journal_until(&storage, &name, has(Kind::LlmFailed)).await;
    for i in 4..=6 {
        say(&client, said(i)).await;
        replies(&client, i - 1).await;
    }
    let records = agent_journal(&storage, &name).await;
    let retracted = of_kind(&records, Kind::ConversationChanged)
        .into_iter()
        .find(|e| matches!(decode(e), ConversationChange::Append(m) if m.text() == said(3)))
        .expect("the turn was appended")
        .seq;
    assert!(
        of_kind(&records, Kind::ConversationChanged)
            .into_iter()
            .any(|e| decode::<ConversationChange>(e) == ConversationChange::Retract(1)),
        "the turn was not retracted"
    );
    let last = views(&records).pop().expect("a view");
    assert!(
        retracted <= last.covers_up_to,
        "the retracted turn ({retracted}) is not before the cut ({})",
        last.covers_up_to
    );
    let from = llm.sum.calls();

    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, settled(1)).await;
    stop(node).await;
    assert!(the_regen(&records).view.is_some());
    let turns = turns_upto(&records, last.covers_up_to);
    assert!(turns.iter().all(|t| t.text() != said(3)));
    let asked = sum_requests(&llm, from);
    assert_chunks(&asked, &turns, "the summary");
    for req in &asked {
        let (_, lines) = parts(req);
        assert!(
            lines.iter().all(|l| !l.contains(&said(3))),
            "the retracted turn was summarised: {lines:?}"
        );
    }
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_racing_a_converse() {
    let (storage, name, client) = setup("regen-race").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    two_views(&storage, &name, &client, said).await;

    // The regeneration's first summary call is held.
    llm.sum.then([Step::Hold]);
    client.regenerate(AGENT, None).await.unwrap();
    journal_until(&storage, &name, started(1)).await;
    llm.sum.held().await;

    // A `Say` past the trigger is answered, uncompacted.
    say(&client, said(5)).await;
    replies(&client, 5).await;
    let records = agent_journal(&storage, &name).await;
    assert_eq!(live_compactions(&records).len(), 2, "a compaction started");
    let intent = of_kind(&records, Kind::LlmIntent)
        .pop()
        .expect("the conversation call");
    let request: LlmRequest = decode(intent);
    // Every turn the view does not cover but the reply.
    let mut turns: Vec<Message> = fold(&records)
        .conversation
        .turns
        .into_iter()
        .map(|t| t.message)
        .collect();
    assert_eq!(turns.pop().map(|m| m.text()), Some(echoed(5)));
    assert!(turns.len() > policy().max_turns.unwrap(), "{}", turns.len());
    assert_eq!(request.messages, turns);
    assert!(the_regen(&records).outcome.is_none());

    // Released, the regeneration writes its view; the next `Say` compacts.
    llm.sum.release();
    let records = journal_until(&storage, &name, settled(1)).await;
    let view = the_regen(&records)
        .view
        .expect("the regeneration wrote no view");
    assert_eq!(view.version, 3);
    talk(&client, 6, 6, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let live = live_compactions(&records);
    assert_eq!(live.len(), 3);
    let regen_view = of_kind(&records, Kind::ContextViewUpdated)[2].seq;
    assert!(live[2].seq > regen_view);
    assert_eq!(views(&records).last().map(|v| v.version), Some(4));
    assert_eq!(
        exactly_replies(&client, 6).await,
        (1..=6).map(echoed).collect::<Vec<_>>()
    );
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_refusals() {
    let (storage, name, client) = setup("regen-refusals").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    let rejections = |n: usize| move |r: &[Envelope]| of_kind(r, Kind::InputRejected).len() >= n;
    let reason =
        |records: &[Envelope], i: usize| of_kind(records, Kind::InputRejected)[i].reason.clone();

    // No view yet.
    talk(&client, 1, 2, said).await;
    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, rejections(1)).await;
    assert_eq!(reason(&records, 0).as_deref(), Some("no_view"));
    talk(&client, 3, 4, said).await;
    assert_eq!(llm.sum.calls(), 2, "only the two live compactions");

    // No summariser of that name.
    client.regenerate(AGENT, Some("nope")).await.unwrap();
    let records = journal_until(&storage, &name, rejections(2)).await;
    assert_eq!(reason(&records, 1).as_deref(), Some("unknown_generator"));

    // A second regeneration while the first is held.
    llm.sum.then([Step::Hold]);
    client.regenerate(AGENT, None).await.unwrap();
    journal_until(&storage, &name, started(1)).await;
    llm.sum.held().await;
    client.regenerate(AGENT, Some("terse")).await.unwrap();
    let records = journal_until(&storage, &name, rejections(3)).await;
    assert_eq!(reason(&records, 2).as_deref(), Some("compaction_running"));

    llm.sum.release();
    let records = journal_until(&storage, &name, settled(1)).await;
    stop(node).await;
    let regen = the_regen(&records);
    assert!(regen.view.is_some());
    // Every summary call is one of the live compactions or of the one
    // regeneration.
    let chunks = turns_upto(&records, regen.compaction.cut_seq)
        .len()
        .div_ceil(policy().keep_recent);
    assert_eq!(llm.sum.calls(), 2 + chunks);
    assert_eq!(of_kind(&records, Kind::InputRejected).len(), 3);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_failure_keeps_the_view() {
    let (storage, name, client) = setup("regen-fails").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    let (_, last) = two_views(&storage, &name, &client, said).await;

    llm.sum.otherwise(Step::Fail("summary refused".into()));
    let from = llm.sum.calls();
    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, settled(1)).await;
    let regen = the_regen(&records);
    let outcome = regen.outcome.expect("an outcome");
    assert_eq!(outcome.kind(), Kind::LlmFailed);
    assert_eq!(outcome.reason.as_deref(), Some("provider_failed"));
    assert!(regen.view.is_none());
    assert_eq!(views(&records).len(), 2);
    assert_eq!(llm.sum.calls(), from + 1, "a call after the failed chunk");
    let cell = fold(&records);
    assert!(cell.regenerating().is_none());
    assert_eq!(
        cell.conversation.view.map(|v| v.version),
        Some(last.version)
    );

    // A later regeneration succeeds.
    llm.sum.otherwise(Step::Answer);
    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, settled(2)).await;
    stop(node).await;
    let view = regens(&records)
        .remove(1)
        .view
        .expect("the second regeneration wrote no view");
    assert_eq!(view.version, last.version + 1);
    assert_eq!(views(&records).len(), 3);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn regeneration_survives_restart() {
    let (storage, name, client) = setup("regen-restart").await;
    let (first, second) = (state_dir(), state_dir());
    let llm = Llm::new("the summary");
    let node = start(&name, "a", first.path(), &regenerating(), &llm).await;
    let (_, last) = two_views(&storage, &name, &client, said).await;
    llm.sum.then([Step::Hold]);
    client.regenerate(AGENT, None).await.unwrap();
    journal_until(&storage, &name, started(1)).await;
    llm.sum.held().await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    assert!(the_regen(&records).outcome.is_none());

    // A fresh node runs the regeneration again, from its first chunk.
    let fresh = Llm::new("the summary");
    let node = start(&name, "b", second.path(), &regenerating(), &fresh).await;
    let records = journal_until(&storage, &name, settled(1)).await;
    let regen = the_regen(&records);
    let view = regen.view.expect("the regeneration wrote no view");
    assert_eq!(view.version, last.version + 1);
    let turns = turns_upto(&records, last.covers_up_to);
    assert_chunks(&sum_requests(&fresh, 0), &turns, "the summary");

    // The old node's task was aborted with its partition when it stopped:
    // releasing its held call sends nothing, so nothing changes. That a late
    // outcome would be ignored is not exercised here; it rests on the core
    // test `duplicate_regeneration_result_is_ignored`.
    llm.sum.release();
    let len = agent_journal(&storage, &name).await.len();
    assert_quiet(&storage, &name, len).await;
    talk(&client, 5, 5, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    assert_eq!(llm.sum.calls(), 3, "two live summaries and the held chunk");
    assert_eq!(
        views(&records)
            .iter()
            .filter(|v| v.call_id == regen.call)
            .count(),
        1
    );
    assert_eq!(count(&records, Kind::LlmResult, &regen.call), 1);
    assert_eq!(
        count(&records, Kind::DuplicateResultIgnored, &regen.call),
        0
    );
    assert_checked(&storage, &name).await;
}

/// An agent id other than [`AGENT`] of [`AGENT`]'s partition.
fn neighbour() -> String {
    let p = partition_for(AGENT, PARTITIONS);
    (0..)
        .map(|i| format!("n{i}"))
        .find(|id| partition_for(id, PARTITIONS) == p)
        .expect("an agent id of the partition")
}

/// The records of partition `p` of `name` from offset `from`, with their
/// offsets.
async fn partition_records(
    storage: &Arc<dyn Storage>,
    name: &str,
    p: i32,
    from: i64,
) -> Vec<(i64, Envelope)> {
    timeout(T, storage.reader().read_partition(name, p, from))
        .await
        .expect("journal read did not reach the end")
        .unwrap()
}

#[tokio::test]
async fn regeneration_of_a_truncated_journal_is_refused() {
    let f = fixture().await;
    if skip_unless(
        f,
        Backend::Postgres,
        "Kafka has no supported way to truncate a journal from a test; \
         the unit tests of the dispatcher cover the check",
    ) {
        return;
    }
    let (storage, name, client) = setup("regen-truncated").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &regenerating(), &llm).await;
    // A record of another agent first: the agent's records start above it.
    let other = neighbour();
    let p = partition_for(AGENT, PARTITIONS);
    client.send_raw(&other, b"not a command").await;
    timeout(T, async {
        while !partition_records(&storage, &name, p, 0)
            .await
            .iter()
            .any(|(_, env)| env.agent_id == other)
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the other agent's record was not journaled");
    let (_, last) = two_views(&storage, &name, &client, said).await;
    let first = partition_records(&storage, &name, p, 0)
        .await
        .iter()
        .filter(|(_, env)| env.agent_id == AGENT)
        .map(|(offset, _)| *offset)
        .min()
        .expect("the agent's records");
    assert!(first > 0, "the agent's first record is at offset {first}");

    // Every record below the agent's first is deleted, as by an operator.
    f.postgres().unwrap().psql(
        r#"DELETE FROM truso.journal
           WHERE agent_type = :'t' AND partition = :'p' AND "offset" < :'o'"#,
        &[
            ("t", &name),
            ("p", &p.to_string()),
            ("o", &first.to_string()),
        ],
    );
    let (start_at, _) = storage.reader().offsets(&name, p).await.unwrap();
    assert_eq!(start_at, first);
    let from = llm.sum.calls();

    client.regenerate(AGENT, None).await.unwrap();
    let records = timeout(T, async {
        loop {
            let mut records: Vec<Envelope> = partition_records(&storage, &name, p, start_at)
                .await
                .into_iter()
                .map(|(_, env)| env)
                .filter(|env| env.agent_id == AGENT)
                .collect();
            records.sort_by_key(|env| env.seq);
            if settled(1)(&records) {
                return records;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the regeneration did not end");
    stop(node).await;
    let regen = the_regen(&records);
    let outcome = regen.outcome.expect("an outcome");
    assert_eq!(outcome.kind(), Kind::LlmFailed);
    assert_eq!(outcome.reason.as_deref(), Some("journal_truncated"));
    assert!(regen.view.is_none());
    assert_eq!(views(&records).len(), 2);
    assert_eq!(
        fold(&records).conversation.view.map(|v| v.version),
        Some(last.version)
    );
    assert_eq!(llm.sum.calls(), from);
}

#[tokio::test]
async fn regeneration_with_blobs() {
    let (storage, name, client) = setup("regen-blobs").await;
    let (dir, blob_dir) = (state_dir(), state_dir());
    let blobs: Arc<dyn BlobStore> = Arc::new(ObjectBlobStore::local(blob_dir.path()).unwrap());
    let opts = BlobOptions { threshold: 1024 };
    let setup = regenerating().blobs(Arc::clone(&blobs), opts);
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &setup, &llm).await;
    talk(&client, 1, 4, large).await;
    let from = llm.sum.calls();

    client.regenerate(AGENT, None).await.unwrap();
    journal_until(&storage, &name, settled(1)).await;
    stop(node).await;
    let mut records = agent_journal(&storage, &name).await;
    let cut = the_regen(&records).compaction.cut_seq;
    let offloaded = of_kind(&records, Kind::ConversationChanged)
        .into_iter()
        .filter(|e| e.seq <= cut && e.blob.is_some())
        .count();
    assert!(offloaded >= 2, "turns offloaded: {offloaded}");
    JournalChecker::resolve(blobs.as_ref(), &mut records)
        .await
        .unwrap();
    let regen = the_regen(&records);
    let view = regen.view.expect("the regeneration wrote no view");
    assert_eq!(view.version, 3);
    let turns = turns_upto(&records, cut);
    assert!(turns.iter().all(|t| t.text().contains("LARGE-")));
    assert_chunks(&sum_requests(&llm, from), &turns, "the summary");
    let check =
        JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, blobs.as_ref());
    timeout(T, check).await.unwrap().unwrap().assert_clean();
}

#[tokio::test]
async fn regeneration_with_a_missing_blob_fails() {
    let (storage, name, client) = setup("regen-missing-blob").await;
    let (dir, blob_dir) = (state_dir(), state_dir());
    let blobs: Arc<dyn BlobStore> = Arc::new(ObjectBlobStore::local(blob_dir.path()).unwrap());
    let opts = BlobOptions { threshold: 1024 };
    let setup = regenerating().blobs(Arc::clone(&blobs), opts);
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &setup, &llm).await;
    let (records, last) = two_views(&storage, &name, &client, large).await;

    // The blobs of the turns the view covers are gone.
    let gone: Vec<&Envelope> = of_kind(&records, Kind::ConversationChanged)
        .into_iter()
        .filter(|e| e.seq <= last.covers_up_to && e.blob.is_some())
        .collect();
    assert!(!gone.is_empty(), "no turn was offloaded");
    for env in gone {
        std::fs::remove_file(blob_file(blob_dir.path(), env)).unwrap();
    }
    let from = llm.sum.calls();

    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, settled(1)).await;
    stop(node).await;
    let regen = the_regen(&records);
    let outcome = regen.outcome.expect("an outcome");
    assert_eq!(outcome.kind(), Kind::LlmFailed);
    assert_eq!(outcome.reason.as_deref(), Some("journal_unreadable"));
    assert!(regen.view.is_none());
    assert_eq!(views(&records).len(), 2);
    assert_eq!(llm.sum.calls(), from);
}

#[tokio::test]
async fn encrypted_regeneration_leaks_nothing() {
    let (storage, name, client) = setup("regen-encrypted").await;
    let dir = state_dir();
    let llm = Llm::new(format!("summary {MARKER}"));
    let marked = |i: usize| format!("{} {MARKER}", said(i));
    let setup = regenerating().encrypted();
    let node = start(&name, "a", dir.path(), &setup, &llm).await;
    talk(&client, 1, 4, marked).await;
    let views_of = |n: usize| move |r: &[Envelope]| of_kind(r, Kind::ContextViewUpdated).len() >= n;
    journal_until(&storage, &name, views_of(2)).await;

    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, views_of(3)).await;
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    let mut opened = records.clone();
    assert!(JournalChecker::decrypt(&keys, &mut opened).is_empty());
    let regen = the_regen(&opened);
    let view = regen.view.as_ref().expect("the regeneration wrote no view");
    assert_eq!((view.version, view.generator.as_str()), (3, "rolling"));
    assert!(view.summary.contains(MARKER));

    // Its records are sealed; no record holds the marker in plaintext.
    let call = Some(regen.call.as_str());
    let start_record = records
        .iter()
        .find(|e| e.kind() == Kind::CompactionStarted && e.call_id.as_deref() == call)
        .expect("the regeneration's start");
    let result = records
        .iter()
        .find(|e| e.kind() == Kind::LlmResult && e.call_id.as_deref() == call)
        .expect("the regeneration's result");
    let view_record = of_kind(&records, Kind::ContextViewUpdated)[2];
    for env in [start_record, result, view_record] {
        assert!(env.encryption.is_some(), "unsealed record, seq {}", env.seq);
    }
    for env in &records {
        assert!(
            !holds_marker(&env.payload),
            "plaintext payload, seq {}",
            env.seq
        );
        assert!(
            !env.reason.as_deref().is_some_and(|r| r.contains(MARKER)),
            "plaintext reason, seq {}",
            env.seq
        );
    }
    // So is the outcome command.
    let commands = timeout(T, storage.reader().read_commands(&name, p))
        .await
        .unwrap()
        .unwrap();
    let outcome = commands
        .into_iter()
        .flatten()
        .find(|rec| rec.call_id.as_deref() == call)
        .expect("the regeneration's outcome command");
    assert!(!outcome.payload.is_empty());
    assert!(!holds_marker(&outcome.payload), "plaintext outcome");
    assert!(
        outcome.headers.iter().any(|(k, _)| k == headers::ENC),
        "the outcome names no key"
    );

    // Erased while a regeneration is held: it journals nothing more.
    llm.sum.then([Step::Hold]);
    client.regenerate(AGENT, None).await.unwrap();
    let starts = |n: usize| move |r: &[Envelope]| of_kind(r, Kind::CompactionStarted).len() >= n;
    journal_until(&storage, &name, starts(4)).await;
    llm.sum.held().await;
    client.erase(AGENT).await.unwrap();
    let erased = journal_until(&storage, &name, has(Kind::Erased)).await;
    llm.sum.release();
    let dead = dead_erased(&storage, &name).await;
    assert!(
        dead.iter()
            .any(|d| d.key.as_deref() == Some(AGENT.as_bytes())),
        "the regeneration's outcome was not dead-lettered"
    );
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(records, erased, "a record was written after the erase");
    assert_eq!(records.last().map(Envelope::kind), Some(Kind::Erased));
    assert_eq!(of_kind(&records, Kind::ContextViewUpdated).len(), 3);
    let keys = storage.keys().load(&name, p).await.unwrap();
    assert!(
        !keys.contains_key(AGENT),
        "the key of the agent is still stored"
    );
    let record = snapshot(&storage, &name).await.expect("the erased marker");
    assert!(record.erased && record.payload.is_empty(), "{record:?}");

    let leaks = Log::global().leaks();
    assert!(leaks.is_empty(), "the log holds the marker: {leaks:?}");
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn snapshot_with_a_pending_regeneration_recovers() {
    let (storage, name, client) = setup("regen-snapshot").await;
    let (first, second) = (state_dir(), state_dir());
    let every_record = SnapshotPolicy {
        every: 1,
        max_lag: 100_000,
    };
    let setup = regenerating().snapshots(every_record);
    let llm = Llm::new("the summary");
    let node = start(&name, "a", first.path(), &setup, &llm).await;
    let (_, last) = two_views(&storage, &name, &client, said).await;
    llm.sum.then([Step::Hold]);
    client.regenerate(AGENT, None).await.unwrap();
    let records = journal_until(&storage, &name, started(1)).await;
    llm.sum.held().await;
    stop(node).await;
    let call = the_regen(&records).call;
    let opened = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert_eq!(
        opened.regenerating().map(|(id, _)| id.clone()),
        Some(call.clone()),
        "the snapshot was not taken mid regeneration"
    );
    let journaled = agent_journal(&storage, &name).await.len();

    let fresh = Llm::new("the summary");
    let node = start(&name, "b", second.path(), &setup, &fresh).await;
    let recoveries = recovered(&name, "b").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, 1, "{recoveries:?}");
    assert!(recoveries.iter().all(|r| !r.wiped), "{recoveries:?}");
    let replayed: usize = recoveries.iter().map(|r| r.replayed).sum();
    assert!(replayed < journaled, "{recoveries:?}");
    let records = journal_until(&storage, &name, settled(1)).await;
    stop(node).await;
    let regen = the_regen(&records);
    assert_eq!(regen.call, call);
    let view = regen.view.expect("the regeneration wrote no view");
    assert_eq!(view.version, last.version + 1);
    assert_chunks(
        &sum_requests(&fresh, 0),
        &turns_upto(&records, last.covers_up_to),
        "the summary",
    );

    let cell = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert!(cell.regenerating().is_none());
    assert_eq!(cell.conversation.view.map(|v| v.version), Some(3));
    assert_checked(&storage, &name).await;
}
