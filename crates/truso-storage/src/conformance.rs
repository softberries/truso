//! The contract of the storage traits as tests every backend must pass.
//!
//! Each case is a `pub async fn` taking a backend and a fresh agent-type
//! name, and panics if the backend breaks the contract. Cases use only the
//! traits and types of this crate. [`conformance_tests!`](crate::conformance_tests)
//! turns them into one `#[tokio::test]` each; the calling crate needs `tokio`
//! with its `macros` and `rt` features.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::{sleep, timeout};
use truso_core::{Envelope, Kind, OutputRecord};

use crate::{
    CommandRecord, CommandSource, ConsumerEvent, DeadReason, DeadRecord, OutputMessage, Owner,
    PartitionWriter, Storage, StorageError, headers, partition_for,
};

/// Expands to one `#[tokio::test]` per conformance case, each running the
/// case against the backend `$make` yields.
///
/// `$make` is an async expression yielding `(Arc<dyn Storage>, String)`: the
/// backend and a fresh agent-type name. It is evaluated once per test.
#[macro_export]
macro_rules! conformance_tests {
    (@cases $make:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let (storage, name) = $make.await;
                $crate::conformance::$case(storage, name).await;
            }
        )*
    };
    ($make:expr) => {
        $crate::conformance_tests!(@cases $make;
            ensure_is_idempotent,
            ensure_with_another_partition_count_is_an_error,
            commit_makes_journal_outputs_dead_and_position_visible_together,
            aborted_step_leaves_nothing,
            reader_sees_only_committed_records,
            journal_offsets_increase_in_append_order,
            read_partition_from_an_offset_returns_that_record_onward,
            offsets_bracket_the_partition,
            second_writer_fences_the_first,
            fenced_writer_stays_fenced,
            commands_are_delivered_in_send_order_per_partition,
            uncommitted_command_is_redelivered_to_the_next_source,
            committed_command_is_not_redelivered,
            same_agent_id_always_maps_to_one_partition,
            send_to_partition_lands_in_that_partition,
            headers_round_trip,
            record_without_a_key_arrives_as_dead,
            record_over_max_record_bytes_is_too_large_and_the_writer_recovers,
            two_sources_share_the_partitions_and_one_takes_all_when_the_other_stops,
            outputs_are_read_in_order_with_seq_and_codec,
            published_owner_is_loaded,
            committed_offsets_report_the_consumed_position,
        );
    };
}

/// How long a case waits for something the backend must deliver.
const WAIT: Duration = Duration::from_secs(60);
/// How long a case waits to see that nothing more is delivered.
const QUIET: Duration = Duration::from_secs(3);
/// Pause after appending, so that records have left the writer before it is
/// fenced or aborts: the case then tests what storage did with them, not
/// what the writer dropped locally.
const SETTLE: Duration = Duration::from_secs(1);
/// The agent whose journal records the cases write.
const AGENT: &str = "agent-1";
/// Largest [`Storage::max_record_bytes`] the over-limit case tests (64 MiB):
/// it allocates a record one byte over the limit.
const MAX_TESTED_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// Journal record number `seq` of [`AGENT`].
fn env(seq: u64) -> Envelope {
    Envelope {
        schema_version: 1,
        agent_id: AGENT.into(),
        seq,
        kind: Kind::Event as i32,
        payload: format!("{{\"n\":{seq}}}").into_bytes(),
        payload_codec: "json".into(),
        ..Default::default()
    }
}

/// Output number `seq`, with `codec`.
fn out(seq: u64, codec: &str) -> OutputRecord {
    OutputRecord {
        seq,
        payload: format!("out-{seq}").into_bytes(),
        codec: codec.into(),
    }
}

/// The next event of `source`, or a panic after [`WAIT`].
async fn next_event(source: &dyn CommandSource) -> ConsumerEvent {
    timeout(WAIT, source.next())
        .await
        .expect("no event within timeout")
        .expect("next event")
}

/// The next command of `source`, skipping assignment changes.
async fn next_command(source: &dyn CommandSource) -> CommandRecord {
    loop {
        match next_event(source).await {
            ConsumerEvent::Command(c) => return c,
            ConsumerEvent::Dead(d) => panic!("expected a command, got dead {d:?}"),
            _ => {}
        }
    }
}

/// The next record `source` yields as dead, skipping assignment changes.
async fn next_dead(source: &dyn CommandSource) -> DeadRecord {
    loop {
        match next_event(source).await {
            ConsumerEvent::Dead(d) => return d,
            ConsumerEvent::Command(c) => panic!("expected a dead record, got {c:?}"),
            _ => {}
        }
    }
}

/// Applies an assignment change to `owned`; panics on a command or dead record.
fn apply(owned: &mut BTreeSet<i32>, event: ConsumerEvent) {
    match event {
        ConsumerEvent::Assigned(p) => owned.extend(p),
        ConsumerEvent::Revoked(p) => {
            for p in p {
                owned.remove(&p);
            }
        }
        other => panic!("unexpected record while waiting for assignment: {other:?}"),
    }
}

/// Waits until `source` is assigned every one of `partitions` partitions.
async fn wait_assigned(source: &dyn CommandSource, partitions: i32) {
    let all: BTreeSet<i32> = (0..partitions).collect();
    let mut owned = BTreeSet::new();
    while owned != all {
        apply(&mut owned, next_event(source).await);
    }
}

/// Sets up `name` with `partitions` partitions and joins its command
/// processing as the only node, once it holds every partition.
async fn joined(storage: &dyn Storage, name: &str, partitions: i32) -> Box<dyn CommandSource> {
    storage.ensure(name, partitions).await.expect("ensure");
    let source = storage.commands(name).await.expect("commands");
    wait_assigned(source.as_ref(), partitions).await;
    source
}

/// Commits one unit of work holding journal records `seqs`, with the command
/// position `next_offset`; returns their offsets.
async fn commit_journal(
    w: &dyn PartitionWriter,
    seqs: impl IntoIterator<Item = u64>,
    next_offset: i64,
) -> Vec<i64> {
    w.begin().expect("begin");
    for seq in seqs {
        w.append_journal(&env(seq)).expect("append_journal");
    }
    w.commit(next_offset).await.expect("commit").journal_offsets
}

/// The seqs of journal records.
fn seqs(records: &[(i64, Envelope)]) -> Vec<u64> {
    records.iter().map(|(_, e)| e.seq).collect()
}

/// `ensure` succeeds again, also concurrently, and sets the partition count;
/// a count that is not positive and an agent type never set up are
/// configuration errors.
pub async fn ensure_is_idempotent(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 4).await.expect("first ensure");
    storage.ensure(&name, 4).await.expect("second ensure");
    let (a, b) = tokio::join!(storage.ensure(&name, 4), storage.ensure(&name, 4));
    a.expect("concurrent ensure");
    b.expect("concurrent ensure");
    assert_eq!(storage.partition_count(&name).await.unwrap(), 4);

    let fresh = format!("{name}-fresh");
    let (a, b) = tokio::join!(storage.ensure(&fresh, 2), storage.ensure(&fresh, 2));
    a.expect("concurrent first ensure");
    b.expect("concurrent first ensure");
    assert_eq!(storage.partition_count(&fresh).await.unwrap(), 2);

    let missing = format!("{name}-missing");
    let res = storage.partition_count(&missing).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = storage.ensure(&missing, 0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}

/// `ensure` with another partition count than the existing one is a
/// [`StorageError::LayoutMismatch`] on `partitions`.
pub async fn ensure_with_another_partition_count_is_an_error(
    storage: Arc<dyn Storage>,
    name: String,
) {
    storage.ensure(&name, 4).await.unwrap();
    match storage.ensure(&name, 8).await.unwrap_err() {
        StorageError::LayoutMismatch {
            topic,
            setting,
            expected,
            found,
        } => {
            assert!(!topic.is_empty(), "mismatch names no storage object");
            assert_eq!(setting, "partitions");
            assert_eq!((expected.as_str(), found.as_str()), ("8", "4"));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(storage.partition_count(&name).await.unwrap(), 4);
}

/// Nothing a unit of work appends is visible before its commit; after it,
/// its journal record, output, dead letter and command position all are.
/// A dead letter reads back with its key, payload and headers as received,
/// plus its reason and source; one from another partition is refused.
pub async fn commit_makes_journal_outputs_dead_and_position_visible_together(
    storage: Arc<dyn Storage>,
    name: String,
) {
    storage.ensure(&name, 2).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (partition, offset) = sink
        .send_raw(1, None, b"payload", &[(headers::KIND, b"command")])
        .await
        .unwrap();
    assert_eq!(partition, 1);
    let source = storage.commands(&name).await.unwrap();
    let dead = next_dead(source.as_ref()).await;
    assert_eq!((dead.partition, dead.offset), (1, offset));
    let reader = storage.reader();
    let w = source.open_partition(1).await.unwrap();

    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_output(AGENT, &out(1, "json")).unwrap();
    w.append_dead(&dead).unwrap();
    sleep(SETTLE).await;
    assert!(reader.read_partition(&name, 1, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, 1).await.unwrap().is_empty());
    assert!(reader.read_dead(&name).await.unwrap().is_empty());
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, None]
    );

    let info = w.commit(offset + 1).await.unwrap();
    let journal = reader.read_partition(&name, 1, 0).await.unwrap();
    assert_eq!(seqs(&journal), [1]);
    assert_eq!(info.journal_offsets, [journal[0].0]);
    let outputs = reader.read_outputs(&name, 1).await.unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!((outputs[0].seq, outputs[0].partition), (1, 1));
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, Some(offset + 1)]
    );

    let read = reader.read_dead(&name).await.unwrap();
    assert_eq!(read.len(), 1);
    let got = &read[0];
    assert_eq!((got.partition, got.offset), (1, offset));
    assert_eq!(got.key, None);
    assert_eq!(got.payload, b"payload");
    assert_eq!(got.reason, DeadReason::NoKey);
    assert_eq!(got.truncated, None);
    assert_eq!(
        got.headers[0],
        (headers::KIND.to_owned(), b"command".to_vec())
    );
    let header = |name: &str| {
        got.headers
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| String::from_utf8(v.clone()).unwrap())
    };
    assert_eq!(header(headers::DEAD_REASON).as_deref(), Some("no_key"));
    let source_header = header(headers::DEAD_SOURCE).expect("dead source header");
    assert!(
        source_header.ends_with(&format!(":1:{offset}")),
        "{source_header}"
    );

    // Only to the writer's own partition.
    let other = DeadRecord {
        partition: 0,
        ..dead
    };
    w.begin().unwrap();
    let res = w.append_dead(&other);
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    w.abort().await.unwrap();
}

/// An aborted unit of work leaves no journal record, output, dead letter or
/// command position; the writer then commits as usual.
pub async fn aborted_step_leaves_nothing(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    sink.send("a", b"{}", &[]).await.unwrap();
    let source = storage.commands(&name).await.unwrap();
    let cmd = next_command(source.as_ref()).await;
    let reader = storage.reader();
    let w = source.open_partition(0).await.unwrap();

    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_journal(&env(2)).unwrap();
    w.append_output(AGENT, &out(1, "json")).unwrap();
    w.append_dead(&cmd.clone().into_dead(DeadReason::Misplaced))
        .unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();

    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, 0).await.unwrap().is_empty());
    assert!(reader.read_dead(&name).await.unwrap().is_empty());
    assert_eq!(reader.committed_offsets(&name, 1).await.unwrap(), [None]);

    commit_journal(w.as_ref(), [3], cmd.offset + 1).await;
    let records = reader.read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&records), [3]);
}

/// A reader sees the committed units of work and not the one still open.
pub async fn reader_sees_only_committed_records(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let reader = storage.reader();
    let w = source.open_partition(0).await.unwrap();

    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_output(AGENT, &out(1, "json")).unwrap();
    w.commit(0).await.unwrap();

    w.begin().unwrap();
    w.append_journal(&env(2)).unwrap();
    w.append_output(AGENT, &out(2, "json")).unwrap();
    sleep(SETTLE).await;
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1]
    );
    let outputs = reader.read_outputs(&name, 0).await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.seq).collect::<Vec<_>>(), [1]);

    w.commit(0).await.unwrap();
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1, 2]
    );
    let outputs = reader.read_outputs(&name, 0).await.unwrap();
    assert_eq!(outputs.iter().map(|o| o.seq).collect::<Vec<_>>(), [1, 2]);
}

/// Journal records read back in append order, at strictly increasing
/// offsets, which are the offsets their commits reported.
pub async fn journal_offsets_increase_in_append_order(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut reported = commit_journal(w.as_ref(), 1..=3, 0).await;
    reported.extend(commit_journal(w.as_ref(), 4..=5, 0).await);

    let records = storage.reader().read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&records), [1, 2, 3, 4, 5]);
    assert_eq!(records[0].1, env(1));
    let offsets: Vec<i64> = records.iter().map(|(o, _)| *o).collect();
    assert_eq!(reported, offsets);
    assert!(offsets[0] >= 0, "{offsets:?}");
    assert!(offsets.windows(2).all(|w| w[0] < w[1]), "{offsets:?}");
}

/// `read_partition` from a record's offset returns that record and every
/// later one; from the end, nothing.
pub async fn read_partition_from_an_offset_returns_that_record_onward(
    storage: Arc<dyn Storage>,
    name: String,
) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), 1..=2, 0).await;
    commit_journal(w.as_ref(), 3..=5, 0).await;
    let reader = storage.reader();
    let all = reader.read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&all), [1, 2, 3, 4, 5]);

    for i in 0..all.len() {
        let from = reader.read_partition(&name, 0, all[i].0).await.unwrap();
        assert_eq!(from, all[i..], "from offset {}", all[i].0);
    }
    let (_, end) = reader.offsets(&name, 0).await.unwrap();
    assert!(
        reader
            .read_partition(&name, 0, end)
            .await
            .unwrap()
            .is_empty()
    );
}

/// `offsets` brackets the records: the start is at or below the first
/// record and the end above the last; a read from the start returns them all.
pub async fn offsets_bracket_the_partition(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let reader = storage.reader();
    let (start, end) = reader.offsets(&name, 0).await.unwrap();
    assert!(start <= end, "({start}, {end})");
    assert!(
        reader
            .read_partition(&name, 0, start)
            .await
            .unwrap()
            .is_empty()
    );

    commit_journal(w.as_ref(), 1..=3, 0).await;
    let offsets = commit_journal(w.as_ref(), 4..=5, 0).await;
    let (start, end) = reader.offsets(&name, 0).await.unwrap();
    let records = reader.read_partition(&name, 0, start).await.unwrap();
    assert_eq!(seqs(&records), [1, 2, 3, 4, 5]);
    assert!(start <= records[0].0, "start {start} above {records:?}");
    assert!(
        end > offsets[1],
        "end {end} not past the last record {offsets:?}"
    );
}

/// Opening a partition again fences the earlier writer: its commit is
/// [`StorageError::Fenced`] and none of its records becomes visible; the new
/// writer commits.
pub async fn second_writer_fences_the_first(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let reader = storage.reader();
    let a = source.open_partition(0).await.unwrap();
    a.begin().unwrap();
    a.append_journal(&env(1)).unwrap();
    a.append_output(AGENT, &out(1, "json")).unwrap();
    sleep(SETTLE).await;

    let b = source.open_partition(0).await.unwrap();
    let res = a.commit(1).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, 0).await.unwrap().is_empty());
    assert_eq!(reader.committed_offsets(&name, 1).await.unwrap(), [None]);

    commit_journal(b.as_ref(), [2], 0).await;
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [2]
    );
}

/// A fenced writer fails every later call with [`StorageError::Fenced`].
pub async fn fenced_writer_stays_fenced(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 1).await;
    let a = source.open_partition(0).await.unwrap();
    a.begin().unwrap();
    a.append_journal(&env(1)).unwrap();
    sleep(SETTLE).await;
    let _b = source.open_partition(0).await.unwrap();
    let res = a.commit(1).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "commit: {res:?}");

    let res = a.append_journal(&env(2));
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "append_journal: {res:?}"
    );
    let res = a.append_output(AGENT, &out(2, "json"));
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "append_output: {res:?}"
    );
    let res = a.begin();
    assert!(matches!(res, Err(StorageError::Fenced)), "begin: {res:?}");
    let res = a.abort().await;
    assert!(matches!(res, Err(StorageError::Fenced)), "abort: {res:?}");
    let res = a.commit(1).await;
    assert!(
        matches!(res, Err(StorageError::Fenced)),
        "commit again: {res:?}"
    );
}

/// Two agents in two partitions: the commands of each partition arrive in
/// the order they were sent, at the offsets their sends returned.
pub async fn commands_are_delivered_in_send_order_per_partition(
    storage: Arc<dyn Storage>,
    name: String,
) {
    const PARTITIONS: i32 = 2;
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let a = "agent-a".to_owned();
    let b = (0..)
        .map(|i| format!("agent-b{i}"))
        .find(|b| partition_for(b, PARTITIONS) != partition_for(&a, PARTITIONS))
        .unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let mut sent = Vec::new();
    for i in 0..5 {
        for agent in [&a, &b] {
            let payload = format!("{agent}-{i}");
            let at = sink.send(agent, payload.as_bytes(), &[]).await.unwrap();
            sent.push((at, payload.into_bytes()));
        }
    }

    let source = storage.commands(&name).await.unwrap();
    let mut received = Vec::new();
    while received.len() < sent.len() {
        let c = next_command(source.as_ref()).await;
        received.push(((c.partition, c.offset), c.payload));
    }
    for p in 0..PARTITIONS {
        let of = |v: &[((i32, i64), Vec<u8>)]| -> Vec<((i32, i64), Vec<u8>)> {
            v.iter().filter(|((q, _), _)| *q == p).cloned().collect()
        };
        let want = of(&sent);
        assert_eq!(want.len(), 5, "partition {p}");
        assert!(want.windows(2).all(|w| w[0].0.1 < w[1].0.1), "{want:?}");
        assert_eq!(of(&received), want, "partition {p}");
    }
}

/// A command whose unit of work was aborted, not committed, is delivered
/// again to the source that joins after the first one left.
pub async fn uncommitted_command_is_redelivered_to_the_next_source(
    storage: Arc<dyn Storage>,
    name: String,
) {
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (_, first) = sink.send("a", b"first", &[]).await.unwrap();
    let (_, second) = sink.send("a", b"second", &[]).await.unwrap();

    let source = storage.commands(&name).await.unwrap();
    assert_eq!(next_command(source.as_ref()).await.offset, first);
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), [1], first + 1).await;
    let cmd = next_command(source.as_ref()).await;
    assert_eq!(cmd.offset, second);
    w.begin().unwrap();
    w.append_journal(&env(2)).unwrap();
    w.abort().await.unwrap();
    drop(w);
    drop(source);

    let next = storage.commands(&name).await.unwrap();
    let again = next_command(next.as_ref()).await;
    assert_eq!((again.offset, again.payload), (second, b"second".to_vec()));
}

/// A command whose unit of work committed past it is not delivered again to
/// the source that joins after the first one left.
pub async fn committed_command_is_not_redelivered(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (_, first) = sink.send("a", b"first", &[]).await.unwrap();

    let source = storage.commands(&name).await.unwrap();
    let cmd = next_command(source.as_ref()).await;
    assert_eq!(cmd.offset, first);
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), [1], cmd.offset + 1).await;
    drop(w);
    drop(source);

    let (_, second) = sink.send("a", b"second", &[]).await.unwrap();
    let next = storage.commands(&name).await.unwrap();
    let cmd = next_command(next.as_ref()).await;
    assert_eq!(
        (cmd.offset, cmd.payload),
        (second, b"second".to_vec()),
        "the committed command was delivered again"
    );
}

/// Every send keyed by one agent id lands in one partition, the one
/// [`partition_for`] gives.
pub async fn same_agent_id_always_maps_to_one_partition(storage: Arc<dyn Storage>, name: String) {
    const PARTITIONS: i32 = 12;
    storage.ensure(&name, PARTITIONS).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let reader = storage.reader();
    for key in ["acct-1", "acct-2", "chargeback-42", "a", ""] {
        let expected = partition_for(key, PARTITIONS);
        for _ in 0..2 {
            let (partition, offset) = sink.send(key, b"{}", &[]).await.unwrap();
            assert_eq!(partition, expected, "placement of {key:?}");
            let records = reader.read_commands(&name, partition).await.unwrap();
            let found = records.iter().any(|r| {
                r.as_ref()
                    .is_ok_and(|c| c.offset == offset && c.agent_id == key)
            });
            assert!(found, "{key:?} not at {partition}/{offset}: {records:?}");
        }
    }
}

/// `send_to_partition` writes to the given partition whatever the key maps to.
pub async fn send_to_partition_lands_in_that_partition(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 4).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let other = (partition_for("acct-1", 4) + 1) % 4;
    let (partition, offset) = sink
        .send_to_partition(other, "acct-1", b"{}", &[(headers::KIND, "x")])
        .await
        .unwrap();
    assert_eq!(partition, other);
    let records = storage.reader().read_commands(&name, other).await.unwrap();
    assert_eq!(records.len(), 1);
    let rec = records[0].as_ref().unwrap();
    assert_eq!((rec.partition, rec.offset), (other, offset));
    assert_eq!(rec.agent_id, "acct-1");
    assert_eq!(rec.kind, "x");
}

/// A command's `truso-*` headers arrive in their fields, with defaults where
/// absent, and every header arrives as sent, in order.
pub async fn headers_round_trip(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let plain_at = sink.send("acct-1", b"{\"x\":1}", &[]).await.unwrap();
    let sent = [
        (headers::KIND, "llm_result"),
        (headers::CODEC, "text"),
        (headers::CALL_ID, "call-7"),
        (headers::COMMAND_ID, "cmd-9"),
        (headers::REASON, "why"),
    ];
    let full_at = sink.send("acct-1", b"hello", &sent).await.unwrap();

    let source = storage.commands(&name).await.unwrap();
    let plain = next_command(source.as_ref()).await;
    assert_eq!(plain.agent_id, "acct-1");
    assert_eq!(plain.payload, b"{\"x\":1}");
    assert_eq!(plain.kind, "command");
    assert_eq!(plain.codec, "json");
    assert_eq!(plain.call_id, None);
    assert_eq!(plain.command_id, None);
    assert_eq!(plain.reason, None);
    assert_eq!((plain.partition, plain.offset), plain_at);

    let full = next_command(source.as_ref()).await;
    assert_eq!((full.partition, full.offset), full_at);
    assert_eq!(full.payload, b"hello");
    assert_eq!(full.kind, "llm_result");
    assert_eq!(full.codec, "text");
    assert_eq!(full.call_id.as_deref(), Some("call-7"));
    assert_eq!(full.command_id.as_deref(), Some("cmd-9"));
    assert_eq!(full.reason.as_deref(), Some("why"));
    let want: Vec<(String, Vec<u8>)> = sent
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.as_bytes().to_vec()))
        .collect();
    assert_eq!(full.headers, want);
}

/// Records that cannot be decoded as commands (no key, a key or a `truso-*`
/// header that is not UTF-8) arrive as dead, as sent and in their place;
/// a non-UTF-8 value of another header is no reason. `read_commands` agrees.
pub async fn record_without_a_key_arrives_as_dead(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let bad_utf8: &[u8] = &[0xff, 0xfe];
    let (_, no_key_at) = sink
        .send_raw(0, None, b"no key", &[("x-other", bad_utf8)])
        .await
        .unwrap();
    let (_, bad_key_at) = sink
        .send_raw(0, Some(bad_utf8), b"bad key", &[])
        .await
        .unwrap();
    let (_, bad_header_at) = sink
        .send_raw(
            0,
            Some(b"a"),
            b"bad header",
            &[(headers::COMMAND_ID, bad_utf8)],
        )
        .await
        .unwrap();
    let (_, fine_at) = sink
        .send_raw(0, Some(b"a"), b"fine", &[("x-other", bad_utf8)])
        .await
        .unwrap();

    let source = storage.commands(&name).await.unwrap();
    let no_key = next_dead(source.as_ref()).await;
    assert_eq!(
        no_key,
        DeadRecord {
            partition: 0,
            offset: no_key_at,
            key: None,
            payload: b"no key".to_vec(),
            headers: vec![("x-other".into(), bad_utf8.to_vec())],
            reason: DeadReason::NoKey,
            truncated: None,
        }
    );
    let bad_key = next_dead(source.as_ref()).await;
    assert_eq!(bad_key.reason, DeadReason::BadKey);
    assert_eq!(bad_key.key.as_deref(), Some(bad_utf8));
    assert_eq!(bad_key.offset, bad_key_at);
    let bad_header = next_dead(source.as_ref()).await;
    assert_eq!(bad_header.reason, DeadReason::BadHeader);
    assert_eq!(bad_header.key.as_deref(), Some(&b"a"[..]));
    assert_eq!(bad_header.offset, bad_header_at);
    let fine = next_command(source.as_ref()).await;
    assert_eq!(
        (fine.offset, fine.payload.as_slice()),
        (fine_at, &b"fine"[..])
    );
    assert_eq!(fine.headers, [("x-other".to_owned(), bad_utf8.to_vec())]);

    let read = storage.reader().read_commands(&name, 0).await.unwrap();
    let reasons: Vec<_> = read
        .iter()
        .map(|r| r.as_ref().err().map(|d| d.reason))
        .collect();
    assert_eq!(
        reasons,
        [
            Some(DeadReason::NoKey),
            Some(DeadReason::BadKey),
            Some(DeadReason::BadHeader),
            None
        ]
    );
}

/// A journal record over [`Storage::max_record_bytes`] fails with
/// [`StorageError::RecordTooLarge`] at the append or at the commit; after
/// the abort, the writer commits the next unit of work.
///
/// Skipped, with a printed reason, if the limit is over 64 MiB: the case
/// allocates a record over it.
pub async fn record_over_max_record_bytes_is_too_large_and_the_writer_recovers(
    storage: Arc<dyn Storage>,
    name: String,
) {
    let limit = storage.max_record_bytes();
    let over = match limit.checked_add(1) {
        Some(over) if limit <= MAX_TESTED_RECORD_BYTES => over,
        _ => {
            println!(
                "skipped: max_record_bytes {limit} is over {MAX_TESTED_RECORD_BYTES}, \
                 the largest record this case allocates"
            );
            return;
        }
    };
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut big = env(1);
    big.payload = vec![b'x'; over];
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    let res = match w.append_journal(&big) {
        Ok(()) => w.commit(0).await.map(|_| ()),
        Err(e) => Err(e),
    };
    assert!(matches!(res, Err(StorageError::RecordTooLarge)), "{res:?}");
    w.abort().await.unwrap();

    // The writer stays usable. A backend may fail the first unit of work
    // after a refused record as abortable once; the runtime retries those.
    let mut attempt = 1;
    loop {
        w.begin().unwrap();
        w.append_journal(&env(1)).unwrap();
        match w.commit(0).await {
            Ok(_) => break,
            Err(StorageError::Abortable(_)) if attempt < 5 => {
                w.abort().await.unwrap();
                attempt += 1;
                sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("attempt {attempt}: {e:?}"),
        }
    }
    let records = storage.reader().read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&records), [1]);
}

/// Two sources share the partitions between them, each partition held by
/// one; when one stops, the other is assigned them all.
pub async fn two_sources_share_the_partitions_and_one_takes_all_when_the_other_stops(
    storage: Arc<dyn Storage>,
    name: String,
) {
    const PARTITIONS: i32 = 4;
    let all: BTreeSet<i32> = (0..PARTITIONS).collect();
    let first = joined(storage.as_ref(), &name, PARTITIONS).await;
    let second = storage.commands(&name).await.unwrap();

    let mut owned = (all.clone(), BTreeSet::new());
    timeout(WAIT, async {
        while owned.0.is_empty()
            || owned.1.is_empty()
            || !owned.0.is_disjoint(&owned.1)
            || owned.0.union(&owned.1).cloned().collect::<BTreeSet<_>>() != all
        {
            tokio::select! {
                e = first.next() => apply(&mut owned.0, e.expect("first source")),
                e = second.next() => apply(&mut owned.1, e.expect("second source")),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("partitions not shared within timeout: {owned:?}"));

    drop(second);
    timeout(WAIT, async {
        while owned.0 != all {
            apply(&mut owned.0, first.next().await.expect("first source"));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("first source not assigned every partition: {owned:?}"));
}

/// The output source yields committed outputs, not aborted ones, in order,
/// with their agent, seq, payload, codec and position; `read_outputs`
/// returns the same. An agent type never set up has no outputs to follow.
pub async fn outputs_are_read_in_order_with_seq_and_codec(storage: Arc<dyn Storage>, name: String) {
    let source = joined(storage.as_ref(), &name, 2).await;
    let w = source.open_partition(1).await.unwrap();
    w.begin().unwrap();
    w.append_output("agent-x", &out(1, "json")).unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    w.begin().unwrap();
    w.append_output("agent-x", &out(2, "json")).unwrap();
    w.append_output("agent-x", &out(3, "text")).unwrap();
    w.commit(0).await.unwrap();

    let mut tail = storage.outputs(&name).await.unwrap();
    let mut got: Vec<OutputMessage> = Vec::new();
    for _ in 0..2 {
        got.push(timeout(WAIT, tail.next()).await.unwrap().unwrap());
    }
    let summary: Vec<_> = got
        .iter()
        .map(|m| {
            (
                m.agent_id.as_str(),
                m.seq,
                m.payload.as_slice(),
                m.codec.as_str(),
                m.partition,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("agent-x", 2, &b"out-2"[..], "json", 1),
            ("agent-x", 3, &b"out-3"[..], "text", 1),
        ]
    );
    assert!(got[0].offset < got[1].offset, "{got:?}");
    assert!(
        timeout(QUIET, tail.next()).await.is_err(),
        "output source yielded more than the committed outputs"
    );
    assert_eq!(storage.reader().read_outputs(&name, 1).await.unwrap(), got);

    let res = storage.outputs(&format!("{name}-missing")).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "not Config");
}

/// A published owner is loaded back, by this and by another owner map;
/// publishing again replaces it.
pub async fn published_owner_is_loaded(storage: Arc<dyn Storage>, name: String) {
    storage.ensure(&name, 2).await.unwrap();
    let owner = |node: &str, since_ms| Owner {
        node_id: node.into(),
        address: format!("{node}:7000"),
        since_ms,
    };
    let owners = storage.owners();
    owners.publish(&name, 0, &owner("a", 1)).await.unwrap();
    owners.publish(&name, 1, &owner("b", 2)).await.unwrap();
    owners.publish(&name, 0, &owner("c", 3)).await.unwrap();

    for map in [owners, storage.owners()] {
        let loaded = map.load().await.unwrap();
        assert_eq!(loaded.get(&(name.clone(), 0)), Some(&owner("c", 3)));
        assert_eq!(loaded.get(&(name.clone(), 1)), Some(&owner("b", 2)));
        assert_eq!(loaded.keys().filter(|(t, _)| *t == name).count(), 2);
    }
}

/// `committed_offsets` reports the command position of each partition's
/// last commit, `None` before any, and not that of a unit of work still open.
pub async fn committed_offsets_report_the_consumed_position(
    storage: Arc<dyn Storage>,
    name: String,
) {
    storage.ensure(&name, 2).await.unwrap();
    let reader = storage.reader();
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, None]
    );
    let sink = storage.command_sink(&name).unwrap();
    let (_, first) = sink.send_to_partition(1, "a", b"1", &[]).await.unwrap();
    let (_, second) = sink.send_to_partition(1, "a", b"2", &[]).await.unwrap();
    let source = storage.commands(&name).await.unwrap();
    assert_eq!(next_command(source.as_ref()).await.offset, first);
    assert_eq!(next_command(source.as_ref()).await.offset, second);

    let w = source.open_partition(1).await.unwrap();
    commit_journal(w.as_ref(), [1], first + 1).await;
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, Some(first + 1)]
    );
    w.begin().unwrap();
    w.append_journal(&env(2)).unwrap();
    sleep(SETTLE).await;
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, Some(first + 1)]
    );
    w.commit(second + 1).await.unwrap();
    assert_eq!(
        reader.committed_offsets(&name, 2).await.unwrap(),
        [None, Some(second + 1)]
    );
}
