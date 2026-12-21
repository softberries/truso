//! The runtime-kept conversation and its inline compaction (M3c) on a node,
//! on the storage of `TRUSO_TEST_STORAGE`, through the public API only.
//!
//! The tests try to break the claims: a compaction delays the conversation
//! call and sends it once, with the summary, under its own call id; a node
//! that stops at either point of a compaction (summary call out, or summary
//! journaled and the delayed call out) leaves a journal on which a fresh
//! node resolves each call once; a failing summary sends the call
//! uncompacted and the next call compacts again; a snapshot taken mid
//! compaction opens to the fold of the journal; an erase during a
//! compaction leaves no view and no key; an encrypted type's turns and
//! summaries are sealed and never logged; an offloaded summary is read back
//! at recovery; and a node without a policy never compacts.

use std::sync::Arc;

use tokio::time::timeout;
use truso_blob::{BlobStore, ObjectBlobStore};
use truso_core::{
    AgentCell, CallId, Compaction, ConversationChange, Envelope, Kind, LlmRequest, Message,
    apply_journal,
};
use truso_runtime::{BlobOptions, SnapshotPolicy};
use truso_storage::partition_for;
use truso_testkit::JournalChecker;

mod support;
use support::{Log, MARKER};

#[path = "support/talk.rs"]
mod talk;
use talk::{
    AGENT, CONV, Llm, PARTITIONS, Setup, Step, T, Talker, agent_journal, assert_checked,
    assert_snapshot_matches_the_journal, count, dead_erased, decode, echoed, exactly_replies, fold,
    has, holds_marker, journal_until, of_kind, recovered, said, say, setup, snapshot, start,
    state_dir, stop, talk,
};

impl Setup {
    /// No conversation policy: nothing is compacted.
    fn without_policy(mut self) -> Setup {
        self.conversation = None;
        self
    }
}

/// The compactions started in `records`, in order.
fn compactions(records: &[Envelope]) -> Vec<Compaction> {
    of_kind(records, Kind::CompactionStarted)
        .into_iter()
        .map(decode)
        .collect()
}

/// The single compaction started in `records`.
fn the_compaction(records: &[Envelope]) -> Compaction {
    let mut all = compactions(records);
    assert_eq!(all.len(), 1, "compactions started: {}", all.len());
    all.remove(0)
}

// ---- Tests -----------------------------------------------------------------

#[tokio::test]
async fn compaction_on_a_node() {
    let (storage, name, client) = setup("conv-compaction").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    let node = start(&name, "a", dir.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 6, said).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    let started = of_kind(&records, Kind::CompactionStarted);
    assert!(!started.is_empty(), "no compaction started");
    assert!(
        !of_kind(&records, Kind::ContextViewUpdated).is_empty(),
        "no view was written"
    );
    for start in started {
        let call_id = CallId::from(start.call_id.clone().expect("a call id").as_str());
        let intent = records
            .iter()
            .find(|e| e.kind() == Kind::LlmIntent && e.call_id == start.call_id);
        let intent = intent.expect("the delayed call was never sent");
        assert!(intent.seq > start.seq, "the delayed call came first");
        assert_eq!(count(&records, Kind::LlmResult, &call_id), 1, "{call_id}");
        let compaction: Compaction = decode(start);
        assert_eq!(
            count(&records, Kind::LlmResult, &compaction.summary_call),
            1
        );
    }
    let expected: Vec<String> = (1..=6).map(echoed).collect();
    assert_eq!(exactly_replies(&client, 6).await, expected);
    let cell = fold(&records);
    let view = cell.conversation.view.as_ref().expect("a view");
    assert!(view.version >= 1, "{view:?}");
    assert_eq!(view.summary, "the summary");
    assert_eq!(llm.sum.calls() as u64, view.version);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn crash_after_compaction_started_resolves_the_call_once() {
    let (storage, name, client) = setup("conv-crash-started").await;
    let (first, second) = (state_dir(), state_dir());

    // The third `Say` compacts; its summary never comes back on this node.
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    let records = journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;
    stop(node).await;
    let compaction = the_compaction(&records);
    let records = agent_journal(&storage, &name).await;
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        0
    );

    // A fresh node sends the summary call again and the delayed call once.
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &Setup::compacting(), &llm).await;
    llm.sum.held().await;
    llm.sum.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(the_compaction(&records), compaction);
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    let deferred = &compaction.deferred.as_ref().unwrap().call_id;
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(count(&records, Kind::LlmResult, deferred), 1);
    assert_eq!(of_kind(&records, Kind::ContextViewUpdated).len(), 1);
    assert_eq!((llm.sum.calls(), llm.conv.calls()), (1, 1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn crash_after_the_summary_result_resolves_the_call_once() {
    let (storage, name, client) = setup("conv-crash-summarised").await;
    let (first, second) = (state_dir(), state_dir());

    // The third `Say` compacts; its delayed call never comes back on this
    // node.
    let llm = Llm::new("the summary");
    llm.conv.then([Step::Answer, Step::Answer]);
    llm.conv.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    let records = journal_until(&storage, &name, has(Kind::ContextViewUpdated)).await;
    llm.conv.held().await;
    stop(node).await;
    let compaction = the_compaction(&records);
    let deferred = &compaction.deferred.as_ref().unwrap().call_id;
    let records = agent_journal(&storage, &name).await;
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(count(&records, Kind::LlmResult, deferred), 0);

    // A fresh node sends the delayed call again, and not the summary call.
    let llm = Llm::new("the summary");
    llm.conv.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &Setup::compacting(), &llm).await;
    llm.conv.held().await;
    llm.conv.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(count(&records, Kind::LlmResult, deferred), 1);
    assert_eq!(count(&records, Kind::LlmIntent, deferred), 1);
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        1
    );
    assert_eq!(of_kind(&records, Kind::ContextViewUpdated).len(), 1);
    assert_eq!((llm.sum.calls(), llm.conv.calls()), (0, 1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn summary_failure_sends_the_call_uncompacted_and_retries_later() {
    let (storage, name, client) = setup("conv-summary-fails").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Fail("summary refused".into()));
    let node = start(&name, "a", dir.path(), &Setup::compacting(), &llm).await;
    talk(&client, 1, 3, said).await;
    let records = agent_journal(&storage, &name).await;
    let compaction = the_compaction(&records);
    assert_eq!(
        count(&records, Kind::LlmFailed, &compaction.summary_call),
        1
    );
    assert_eq!(
        count(&records, Kind::LlmResult, &compaction.summary_call),
        0
    );
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());

    // The delayed call holds every turn up to its `upto_seq`.
    let upto = compaction.deferred.as_ref().unwrap().upto_seq;
    let turns: Vec<Message> = of_kind(&records, Kind::ConversationChanged)
        .into_iter()
        .filter(|e| e.seq <= upto)
        .filter_map(|e| match decode(e) {
            ConversationChange::Append(message) => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(turns.len(), 5);
    let intent = records
        .iter()
        .find(|e| {
            e.kind() == Kind::LlmIntent
                && e.call_id.as_deref()
                    == Some(compaction.deferred.as_ref().unwrap().call_id.as_str())
        })
        .expect("the delayed call was not sent");
    let request: LlmRequest = decode(intent);
    assert_eq!(request.messages, turns);
    assert_eq!(request.system.as_deref(), Some("Be brief."));
    let failed = records
        .iter()
        .find(|e| {
            e.kind() == Kind::LlmFailed
                && e.call_id.as_deref() == Some(compaction.summary_call.as_str())
        })
        .expect("the summary failure was not recorded");
    assert!(
        failed.seq < intent.seq,
        "the delayed call ({}) was sent before the summary failed ({})",
        intent.seq,
        failed.seq
    );

    // The next `Say` compacts again.
    talk(&client, 4, 4, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let all = compactions(&records);
    assert_eq!(all.len(), 2);
    assert!(all[1].deferred.as_ref().unwrap().upto_seq > intent.seq);
    assert_eq!(
        exactly_replies(&client, 4).await,
        (1..=4).map(echoed).collect::<Vec<_>>()
    );
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn snapshot_mid_compaction_recovers_like_full_replay() {
    let (storage, name, client) = setup("conv-snapshot").await;
    let (first, second) = (state_dir(), state_dir());
    let every_record = SnapshotPolicy {
        every: 1,
        max_lag: 100_000,
    };
    let setup = Setup::compacting().snapshots(every_record);

    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "a", first.path(), &setup, &llm).await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;
    stop(node).await;
    let opened = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert!(
        opened.conversation.compacting.is_some(),
        "the snapshot was not taken mid compaction"
    );
    let journaled = agent_journal(&storage, &name).await.len();

    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(&name, "b", second.path(), &setup, &llm).await;
    let recoveries = recovered(&name, "b").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert_eq!(from_snapshots, 1, "{recoveries:?}");
    assert!(recoveries.iter().all(|r| !r.wiped), "{recoveries:?}");
    let replayed: usize = recoveries.iter().map(|r| r.replayed).sum();
    assert!(replayed < journaled, "{recoveries:?}");
    llm.sum.held().await;
    llm.sum.release();
    let got = exactly_replies(&client, 3).await;
    assert_eq!(got, [echoed(1), echoed(2), echoed(3)]);
    stop(node).await;

    let cell = assert_snapshot_matches_the_journal(&storage, &name).await;
    assert!(cell.conversation.compacting.is_none());
    assert_eq!(cell.conversation.view.map(|v| v.version), Some(1));
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn erase_during_compaction_leaves_no_view_and_no_key() {
    let (storage, name, client) = setup("conv-erase").await;
    let dir = state_dir();
    let llm = Llm::new("the summary");
    llm.sum.otherwise(Step::Hold);
    let node = start(
        &name,
        "a",
        dir.path(),
        &Setup::compacting().encrypted(),
        &llm,
    )
    .await;
    talk(&client, 1, 2, said).await;
    say(&client, said(3)).await;
    journal_until(&storage, &name, has(Kind::CompactionStarted)).await;
    llm.sum.held().await;

    client.erase(AGENT).await.unwrap();
    let erased = journal_until(&storage, &name, has(Kind::Erased)).await;
    llm.sum.release();
    let dead = dead_erased(&storage, &name).await;
    assert!(
        dead.iter()
            .any(|d| d.key.as_deref() == Some(AGENT.as_bytes())),
        "the summary result was not dead-lettered"
    );
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(records, erased, "a record was written after the erase");
    assert_eq!(records.last().map(Envelope::kind), Some(Kind::Erased));
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());
    assert_eq!(
        of_kind(&records, Kind::LlmIntent).len(),
        3,
        "two conversation calls and the summary call"
    );
    let record = snapshot(&storage, &name).await.expect("the erased marker");
    assert!(record.erased && record.payload.is_empty(), "{record:?}");
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    assert!(
        !keys.contains_key(AGENT),
        "the key of the agent is still stored"
    );
    assert_eq!(exactly_replies(&client, 2).await, [echoed(1), echoed(2)]);
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn encrypted_conversation_is_sealed_and_never_logged() {
    let (storage, name, client) = setup("conv-encrypted").await;
    let dir = state_dir();
    let llm = Llm::new(format!("summary {MARKER}"));
    // The first summary fails with the marker in its reason; the others
    // answer.
    llm.sum.then([Step::Fail(format!("refused {MARKER}"))]);
    let marked = |i: usize| format!("{} {MARKER}", said(i));
    let node = start(
        &name,
        "a",
        dir.path(),
        &Setup::compacting().encrypted(),
        &llm,
    )
    .await;
    talk(&client, 1, 6, marked).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert!(of_kind(&records, Kind::CompactionStarted).len() >= 2);
    assert!(!of_kind(&records, Kind::LlmFailed).is_empty());
    assert!(!of_kind(&records, Kind::ContextViewUpdated).is_empty());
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
        if matches!(
            env.kind(),
            Kind::ConversationChanged | Kind::CompactionStarted | Kind::ContextViewUpdated
        ) {
            assert!(env.encryption.is_some(), "unsealed record, seq {}", env.seq);
        }
    }

    // Folding the sealed records fails without plaintext in the error.
    let mut cell = AgentCell::<Talker>::default();
    let err = records
        .iter()
        .find_map(|env| apply_journal(&mut cell, env).err())
        .expect("a sealed record folded without its key");
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains(MARKER), "an error text holds the marker");
    }
    // Opened with the key, the conversation holds the marker, and the
    // cell's `Debug` does not.
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    let mut opened = records.clone();
    assert!(JournalChecker::decrypt(&keys, &mut opened).is_empty());
    let cell = fold(&opened);
    let view = cell.conversation.view.as_ref().expect("a view");
    assert!(view.summary.contains(MARKER));
    assert!(
        cell.conversation
            .turns
            .iter()
            .any(|t| t.message.text().contains(MARKER))
    );
    assert!(
        !format!("{cell:?}").contains(MARKER),
        "the cell's Debug holds the marker"
    );

    let leaks = Log::global().leaks();
    assert!(leaks.is_empty(), "the log holds the marker: {leaks:?}");
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn large_summary_is_offloaded_and_read_back_at_recovery() {
    let (storage, name, client) = setup("conv-blob").await;
    let (first, second, blob_dir) = (state_dir(), state_dir(), state_dir());
    let blobs: Arc<dyn BlobStore> = Arc::new(ObjectBlobStore::local(blob_dir.path()).unwrap());
    let opts = BlobOptions { threshold: 1024 };
    // No trailing blank: the rolling summariser trims the summary.
    let summary = format!("LARGE-SUMMARY{}", " of the turns".repeat(400));
    assert!(summary.len() > 4 * opts.threshold);

    let llm = Llm::new(summary.clone());
    let setup = Setup::compacting().blobs(Arc::clone(&blobs), opts);
    let node = start(&name, "a", first.path(), &setup, &llm).await;
    talk(&client, 1, 3, said).await;
    stop(node).await;
    let records = agent_journal(&storage, &name).await;
    let views = of_kind(&records, Kind::ContextViewUpdated);
    assert_eq!(views.len(), 1);
    assert!(
        views[0].blob.is_some() && views[0].payload.is_empty(),
        "the view was not offloaded"
    );

    // A fresh node without a policy replays the journal and sends the
    // recovered summary.
    let llm = Llm::new("unused");
    let node = start(
        &name,
        "b",
        second.path(),
        &setup.clone().without_policy(),
        &llm,
    )
    .await;
    talk(&client, 4, 4, said).await;
    stop(node).await;
    let mut records = agent_journal(&storage, &name).await;
    JournalChecker::resolve(blobs.as_ref(), &mut records)
        .await
        .unwrap();
    let last = records
        .iter()
        .rev()
        .find(|e| e.kind() == Kind::LlmIntent)
        .unwrap();
    let request: LlmRequest = decode(last);
    assert_eq!(request.model, CONV);
    let system = request.system.expect("a system text");
    assert_eq!(
        system,
        format!("Be brief.\n\nSummary of the earlier conversation:\n{summary}")
    );
    assert_eq!(llm.sum.calls(), 0);
    let check =
        JournalChecker::check_with_blobs(storage.as_ref(), &name, PARTITIONS, blobs.as_ref());
    timeout(T, check).await.unwrap().unwrap().assert_clean();
}

#[tokio::test]
async fn node_without_a_policy_converses_without_compacting() {
    let (storage, name, client) = setup("conv-no-policy").await;
    let dir = state_dir();
    let llm = Llm::new("unused");
    let setup = Setup::compacting().without_policy();
    let node = start(&name, "a", dir.path(), &setup, &llm).await;
    talk(&client, 1, 10, said).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert!(of_kind(&records, Kind::CompactionStarted).is_empty());
    assert!(of_kind(&records, Kind::ContextViewUpdated).is_empty());
    let intents = of_kind(&records, Kind::LlmIntent);
    assert_eq!(intents.len(), 10);
    for (i, intent) in intents.into_iter().enumerate() {
        let request: LlmRequest = decode(intent);
        let texts: Vec<String> = request.messages.iter().map(Message::text).collect();
        let expected: Vec<String> = (1..=i + 1)
            .flat_map(|k| [said(k), echoed(k)])
            .take(2 * i + 1)
            .collect();
        assert_eq!(texts, expected, "request {}", i + 1);
    }
    assert_eq!(llm.sum.calls(), 0);
    assert_eq!(
        exactly_replies(&client, 10).await,
        (1..=10).map(echoed).collect::<Vec<_>>()
    );
    assert_checked(&storage, &name).await;
}
