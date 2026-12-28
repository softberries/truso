//! The contract of the storage traits as tests every backend must pass.
//!
//! Each case is a `pub async fn` taking a [`StorageFactory`] and a fresh
//! agent-type name, and panics if the backend breaks the contract. A case
//! calls the factory once for each independent instance it needs, as
//! separate processes would create them: two writers, sources or readers
//! built from different instances share nothing but the backend's stored
//! state. Cases use only the traits and types of this crate.
//! [`conformance_tests!`](crate::conformance_tests) turns them into one
//! `#[tokio::test]` each; the calling crate needs `tokio` with its `macros`
//! and `rt` features.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::time::Duration;

use tokio::time::{sleep, timeout};
use truso_core::{Envelope, Kind, OutputRecord};
use truso_crypt::AgentKey;

use crate::{
    AgentKeys, CommandRecord, CommandSource, ConsumerEvent, DeadReason, DeadRecord, FollowFrom,
    JournalChunk, JournalFollow, JournalRead, NewCommand, OutputFollow, OutputMessage, Owner,
    PartitionSnapshots, PartitionWriter, SNAPSHOT_FORMAT, SnapshotRecord, Storage, StorageError,
    StorageFactory, headers, partition_for,
};

/// Expands to one `#[tokio::test]` per conformance case, each running the
/// case against the backend `$make` yields.
///
/// `$make` is an async expression yielding `(StorageFactory, String)`: a
/// factory of independent instances of the backend, all on the same stored
/// state, and a fresh agent-type name. It is evaluated once per test.
#[macro_export]
macro_rules! conformance_tests {
    (@cases $make:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let (make, name) = $make.await;
                $crate::conformance::$case(make, name).await;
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
            read_chunk_pages_the_journal_in_order,
            read_chunk_from_an_offset_starts_at_that_record,
            read_chunk_at_the_end_is_empty_and_ended,
            read_chunk_of_exactly_max_records_ends_on_the_next_call,
            read_chunk_sees_only_committed_records,
            read_chunk_with_max_zero_is_refused,
            offsets_bracket_the_partition,
            second_writer_fences_the_first,
            fenced_writer_stays_fenced,
            commands_are_delivered_in_send_order_per_partition,
            uncommitted_command_is_redelivered_to_the_next_source,
            committed_command_is_not_redelivered,
            same_agent_id_always_maps_to_one_partition,
            send_to_partition_lands_in_that_partition,
            headers_round_trip,
            blob_header_round_trips,
            dead_record_with_reason_blob_missing_reads_back,
            record_without_a_key_arrives_as_dead,
            record_over_max_record_bytes_is_too_large_and_the_writer_recovers,
            two_sources_share_the_partitions_and_one_takes_all_when_the_other_stops,
            outputs_are_read_in_order_with_seq_and_codec,
            published_owner_is_loaded,
            committed_offsets_report_the_consumed_position,
            commit_between_assignment_and_open_is_not_redelivered,
            second_instance_fences_the_first,
            uncommitted_records_are_invisible_to_another_instance,
            reassigned_partition_restarts_at_its_committed_position,
            concurrent_senders_lose_and_reorder_nothing,
            reader_never_sees_a_partial_commit,
            reopening_an_idle_partition_changes_nothing,
            empty_commit_only_moves_the_position,
            abort_with_nothing_appended_is_ok,
            commit_position_may_move_backwards,
            record_just_under_the_limit_is_accepted,
            oversized_send_is_refused_and_stores_nothing,
            consumed_commands_are_still_readable,
            timestamp_is_stable_across_redelivery,
            hostile_names_round_trip,
            nul_in_an_agent_id_header_name_or_agent_type_is_refused,
            send_to_an_unknown_agent_type_reaches_no_known_agent_type,
            long_partitions_read_back_whole_and_in_order,
            reads_end_promptly_when_empty_or_after_an_aborted_tail,
            command_appended_in_a_unit_is_visible_only_after_commit,
            command_of_an_aborted_unit_is_never_visible,
            command_of_a_fenced_writer_is_never_visible,
            commands_of_one_unit_keep_their_order,
            command_to_the_writers_own_type_and_partition_is_delivered,
            appended_command_wakes_a_waiting_source,
            oversize_command_is_refused_and_the_unit_aborts_cleanly,
            append_command_refuses_nul_in_names,
            command_to_a_negative_partition_fails_the_unit,
            find_partitions_tells_a_missing_type_from_a_set_up_one,
            journal_follower_from_the_end_sees_only_later_records,
            journal_follower_sees_records_in_offset_order_once,
            follower_resumed_after_an_offset_skips_and_repeats_nothing,
            follower_does_not_see_uncommitted_or_aborted_records,
            follower_does_not_fence_the_writer_or_take_commands,
            record_committed_right_after_open_is_delivered,
            dropped_next_loses_nothing,
            follower_reopened_at_its_next_offset_misses_nothing,
            follow_with_max_zero_is_refused,
            follow_of_a_missing_type_or_partition_is_refused,
            outputs_follower_from_the_end_sees_only_later_records,
            outputs_follower_sees_records_in_offset_order_once,
            outputs_follower_resumed_after_an_offset_skips_and_repeats_nothing,
            outputs_follower_does_not_see_uncommitted_or_aborted_records,
            outputs_follower_record_committed_right_after_open_is_delivered,
            outputs_follower_dropped_next_loses_nothing,
            outputs_follower_reopened_at_its_next_offset_misses_nothing,
            outputs_follower_with_max_zero_is_refused,
            outputs_follower_of_a_missing_type_or_partition_is_refused,
            agent_outputs_page_through_equals_the_agents_outputs,
            agent_outputs_bounded_scan_makes_progress,
            agent_outputs_cursor_survives_new_outputs,
            agent_outputs_of_an_unknown_agent_is_empty,
            bad_cursor_is_refused,
            dead_page_through_equals_read_dead,
            dead_page_cursor_survives_new_dead_letters,
            page_limit_zero_is_refused,
        );
    };
}

/// Expands to one `#[tokio::test]` per key conformance case (the key store,
/// [`PartitionWriter::erase_commands`] and the dead-letter reasons of
/// encryption), each running the case against the backend `$make` yields,
/// as [`conformance_tests!`](crate::conformance_tests) does.
///
/// `erases_commands` states the backend's contract of
/// [`PartitionWriter::erase_commands`]: `true` if it blanks the agent's
/// commands, `false` if it leaves them as they are.
#[macro_export]
macro_rules! key_conformance_tests {
    (@cases $make:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let (make, name) = $make.await;
                $crate::conformance::$case(make, name).await;
            }
        )*
    };
    ($make:expr, erases_commands = $erases:expr) => {
        $crate::key_conformance_tests!(@cases $make;
            key_put_in_a_committed_unit_is_loaded,
            key_put_then_abort_is_not_loaded,
            key_delete_removes_it,
            key_put_replaces_the_agents_key,
            keys_are_per_partition,
            fenced_writers_key_write_never_appears,
            fenced_writers_key_delete_and_erase_change_nothing,
            key_and_journal_commit_together,
            key_debug_and_errors_hold_no_key_bytes,
            erase_commands_then_abort_changes_nothing,
            dead_record_with_the_new_reasons_reads_back,
        );

        #[tokio::test]
        async fn erase_commands_follows_the_backends_contract() {
            let (make, name) = $make.await;
            $crate::conformance::erase_commands_follows_the_backends_contract(
                make, name, $erases,
            )
            .await;
        }
    };
}

/// Expands to one `#[tokio::test]` per snapshot conformance case, as
/// [`key_conformance_tests!`](crate::key_conformance_tests) does.
#[macro_export]
macro_rules! snapshot_conformance_tests {
    (@cases $make:expr; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() {
                let (make, name) = $make.await;
                $crate::conformance::$case(make, name).await;
            }
        )*
    };
    ($make:expr) => {
        $crate::snapshot_conformance_tests!(@cases $make;
            snapshot_put_in_a_committed_unit_is_loaded,
            latest_snapshot_of_an_agent_wins,
            watermark_round_trips_and_may_move_backwards,
            aborted_unit_writes_no_snapshot_and_no_watermark,
            fenced_writers_snapshot_and_watermark_never_appear,
            load_of_an_empty_partition_is_empty,
            snapshots_are_per_partition,
            snapshot_and_journal_commit_together,
            hostile_agent_ids_round_trip_and_are_not_the_watermark,
            snapshot_for_an_agent_id_with_nul_is_refused,
            large_snapshot_payload_round_trips,
            scan_returns_each_agents_latest_snapshot_once,
            scan_of_an_empty_partition_is_empty,
            scan_skips_aborted_and_fenced_snapshots,
            scan_is_per_partition,
            scan_page_of_one_works_and_zero_is_refused,
            scan_heads_are_those_of_the_snapshots,
            rewound_scan_returns_every_snapshot_again,
            two_scans_of_one_partition_agree,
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

/// Writes `skipped: <why>` to standard error, for a case that returns early.
///
/// The line goes to the process's standard error, not through the test
/// harness's captured output, so a normal `cargo test` run shows it next to
/// the test's `ok`.
fn skipped(why: &str) {
    // A failed write only loses the notice; the case is skipped either way.
    let _ = writeln!(std::io::stderr().lock(), "skipped: {why}");
}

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

/// Applies an assignment change to `owned`; panics on a command or dead
/// record, and on an assignment naming a partition already held.
fn apply(owned: &mut BTreeSet<i32>, event: ConsumerEvent) {
    match event {
        ConsumerEvent::Assigned(p) => {
            let held: Vec<i32> = p.iter().filter(|p| owned.contains(p)).copied().collect();
            assert!(
                held.is_empty(),
                "assignment {p:?} names partitions already held: {held:?}"
            );
            owned.extend(p);
        }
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

/// Polls `first`, which holds all `partitions` partitions, and `second`,
/// which just joined, until each holds some and every partition is held by
/// exactly one; returns what each holds. Panics on a command or dead record.
async fn share(
    first: &dyn CommandSource,
    second: &dyn CommandSource,
    partitions: i32,
) -> (BTreeSet<i32>, BTreeSet<i32>) {
    let all: BTreeSet<i32> = (0..partitions).collect();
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
    owned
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
pub async fn ensure_is_idempotent(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn ensure_with_another_partition_count_is_an_error(make: StorageFactory, name: String) {
    let storage = make().await;
    storage.ensure(&name, 4).await.unwrap();
    match storage.ensure(&name, 8).await.unwrap_err() {
        StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found,
        } => {
            assert!(!object.is_empty(), "mismatch names no storage object");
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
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
pub async fn aborted_step_leaves_nothing(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn reader_sees_only_committed_records(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn journal_offsets_increase_in_append_order(make: StorageFactory, name: String) {
    let storage = make().await;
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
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

/// The chunks of at most `max` records of partition 0 of `name`, read on from
/// each one's `next` until it is `None`, starting at offset 0.
async fn chunks_of(reader: &dyn JournalRead, name: &str, max: usize) -> Vec<JournalChunk> {
    let mut chunks = Vec::new();
    let mut from = Some(0);
    while let Some(offset) = from {
        let chunk = timeout(WAIT, reader.read_chunk(name, 0, offset, max))
            .await
            .expect("chunk within timeout")
            .expect("read_chunk");
        from = chunk.next;
        chunks.push(chunk);
    }
    chunks
}

/// Following `next` from 0 yields the whole journal in order, an aborted
/// unit of work left out, in chunks of at most `max` records; every chunk
/// but the last is full.
pub async fn read_chunk_pages_the_journal_in_order(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), 1..=3, 0).await;
    commit_journal(w.as_ref(), 4..=12, 0).await;
    w.begin().unwrap();
    for seq in 100..104 {
        w.append_journal(&env(seq)).unwrap();
    }
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    commit_journal(w.as_ref(), [13], 0).await;
    commit_journal(w.as_ref(), 14..=25, 0).await;

    let reader = storage.reader();
    let all = reader.read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&all), (1..=25).collect::<Vec<_>>());
    for max in [1, 10, 25, 1_000] {
        let chunks = chunks_of(reader.as_ref(), &name, max).await;
        for chunk in &chunks {
            assert!(chunk.records.len() <= max, "max {max}: {chunk:?}");
            if chunk.next.is_some() {
                assert_eq!(chunk.records.len(), max, "{chunk:?}");
            }
        }
        let read: Vec<(i64, Envelope)> = chunks.into_iter().flat_map(|c| c.records).collect();
        assert!(read == all, "max {max}: got seqs {:?}", seqs(&read));
    }
}

/// `read_chunk` from a record's offset starts at that record, whatever was
/// read before; below the first stored offset it fails, as `read_partition`.
pub async fn read_chunk_from_an_offset_starts_at_that_record(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), 1..=2, 0).await;
    commit_journal(w.as_ref(), 3..=6, 0).await;
    let reader = storage.reader();
    let all = reader.read_partition(&name, 0, 0).await.unwrap();
    // Forwards, where a read may continue the one before, then backwards,
    // where it may not.
    for (offset, envelope) in all.iter().chain(all.iter().rev()) {
        let chunk = reader.read_chunk(&name, 0, *offset, 1).await.unwrap();
        assert_eq!(chunk.records[0].0, *offset);
        assert!(chunk.records[0].1 == *envelope, "offset {offset}");
        assert_eq!(chunk.records.len(), 1);
    }
    let res = reader.read_chunk(&name, 0, -1, 1).await;
    assert!(res.is_err(), "{res:?}");
}

/// A chunk read from the partition's end is empty, has no `next` and ends
/// promptly, also on a partition never written.
pub async fn read_chunk_at_the_end_is_empty_and_ended(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let reader = storage.reader();
    let assert_ended = async |what: &str| {
        let (_, end) = reader.offsets(&name, 0).await.unwrap();
        let chunk = timeout(PROMPT, reader.read_chunk(&name, 0, end, 10))
            .await
            .unwrap_or_else(|_| panic!("{what}: not ended within {PROMPT:?}"))
            .unwrap();
        assert!(chunk.records.is_empty(), "{what}: {chunk:?}");
        assert_eq!(chunk.next, None, "{what}");
    };
    assert_ended("never written").await;
    commit_journal(w.as_ref(), 1..=3, 0).await;
    assert_ended("after three records").await;
}

/// A chunk that takes the last record exactly at `max` either says it is the
/// last or is followed by an empty one that does.
pub async fn read_chunk_of_exactly_max_records_ends_on_the_next_call(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), 1..=10, 0).await;
    let reader = storage.reader();
    let chunk = reader.read_chunk(&name, 0, 0, 10).await.unwrap();
    assert_eq!(seqs(&chunk.records), (1..=10).collect::<Vec<_>>());
    if let Some(next) = chunk.next {
        let rest = timeout(PROMPT, reader.read_chunk(&name, 0, next, 10))
            .await
            .expect("the read from the end did not end")
            .unwrap();
        assert!(rest.records.is_empty(), "{rest:?}");
        assert_eq!(rest.next, None);
    }
}

/// Chunks hold no record of a unit of work still open; after its commit they
/// do, also for a reader that stood at the end when the commit came.
pub async fn read_chunk_sees_only_committed_records(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let last = commit_journal(w.as_ref(), 1..=2, 0).await[1];
    let reader = storage.reader();
    let standing = storage.reader();
    // A full chunk: this reader has not been told that the partition ends.
    let chunk = standing.read_chunk(&name, 0, 0, 2).await.unwrap();
    assert_eq!(seqs(&chunk.records), [1, 2]);

    w.begin().unwrap();
    w.append_journal(&env(3)).unwrap();
    w.append_journal(&env(4)).unwrap();
    sleep(SETTLE).await;
    let chunk = reader.read_chunk(&name, 0, 0, 10).await.unwrap();
    assert_eq!(seqs(&chunk.records), [1, 2]);
    assert_eq!(chunk.next, None);

    w.commit(0).await.unwrap();
    let chunk = reader.read_chunk(&name, 0, 0, 10).await.unwrap();
    assert_eq!(seqs(&chunk.records), [1, 2, 3, 4]);
    assert_eq!(chunk.next, None);
    let chunk = standing.read_chunk(&name, 0, last + 1, 10).await.unwrap();
    assert_eq!(seqs(&chunk.records), [3, 4], "after standing at the end");
    assert_eq!(chunk.next, None);
}

/// A chunk of no records is refused with [`StorageError::Config`].
pub async fn read_chunk_with_max_zero_is_refused(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_journal(w.as_ref(), 1..=2, 0).await;
    let res = storage.reader().read_chunk(&name, 0, 0, 0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}

/// `offsets` brackets the records: the start is at or below the first
/// record and the end above the last; a read from the start returns them all.
pub async fn offsets_bracket_the_partition(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn second_writer_fences_the_first(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn fenced_writer_stays_fenced(make: StorageFactory, name: String) {
    let storage = make().await;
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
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
pub async fn committed_command_is_not_redelivered(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn same_agent_id_always_maps_to_one_partition(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn send_to_partition_lands_in_that_partition(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn headers_round_trip(make: StorageFactory, name: String) {
    let storage = make().await;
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

/// A command with a [`headers::BLOB`] header and an empty payload, as an
/// outcome whose payload is in the blob store is sent, arrives with the
/// header value unchanged and an empty payload.
pub async fn blob_header_round_trips(make: StorageFactory, name: String) {
    let storage = make().await;
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let value = format!("{}:5242882:application/json", "0f".repeat(32));
    let sent = [
        (headers::KIND, headers::KIND_TOOL_RESULT),
        (headers::CALL_ID, "acct-1:2"),
        (headers::CODEC, "json"),
        (headers::BLOB, value.as_str()),
    ];
    let at = sink.send("acct-1", b"", &sent).await.unwrap();

    let source = storage.commands(&name).await.unwrap();
    let got = next_command(source.as_ref()).await;
    assert_eq!((got.partition, got.offset), at);
    assert!(got.payload.is_empty(), "{:?}", got.payload);
    assert_eq!(got.kind, headers::KIND_TOOL_RESULT);
    let blob: Vec<_> = got
        .headers
        .iter()
        .filter(|(k, _)| k == headers::BLOB)
        .map(|(_, v)| v.as_slice())
        .collect();
    assert_eq!(blob, [value.as_bytes()]);
    let read = storage.reader().read_commands(&name, 0).await.unwrap();
    let read = read[0].as_ref().unwrap();
    assert!(read.payload.is_empty());
    assert_eq!(read.headers, got.headers);
}

/// A command dead-lettered with [`DeadReason::BlobMissing`] reads back with
/// that reason, its [`headers::BLOB`] header and its empty payload.
pub async fn dead_record_with_reason_blob_missing_reads_back(make: StorageFactory, name: String) {
    let storage = make().await;
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let value = format!("{}:70000:text/plain", "ab".repeat(32));
    let sent = [
        (headers::KIND, headers::KIND_LLM_RESULT),
        (headers::BLOB, value.as_str()),
    ];
    let (partition, offset) = sink.send("acct-1", b"", &sent).await.unwrap();
    let source = storage.commands(&name).await.unwrap();
    let rec = next_command(source.as_ref()).await;
    let w = source.open_partition(partition).await.unwrap();
    w.begin().unwrap();
    w.append_dead(&rec.into_dead(DeadReason::BlobMissing))
        .unwrap();
    w.commit(offset + 1).await.unwrap();

    let read = storage.reader().read_dead(&name).await.unwrap();
    assert_eq!(read.len(), 1, "{read:?}");
    let got = &read[0];
    assert_eq!((got.partition, got.offset), (partition, offset));
    assert_eq!(got.reason, DeadReason::BlobMissing);
    assert_eq!(got.key.as_deref(), Some(&b"acct-1"[..]));
    assert!(got.payload.is_empty());
    assert_eq!(got.truncated, None);
    let header = |name: &str| {
        got.headers
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(header(headers::BLOB), Some(value.into_bytes()));
    assert_eq!(header(headers::DEAD_REASON), Some(b"blob_missing".to_vec()));
}

/// Records that cannot be decoded as commands (no key, a key or a `truso-*`
/// header that is not UTF-8) arrive as dead, as sent and in their place;
/// a non-UTF-8 value of another header is no reason. `read_commands` agrees.
pub async fn record_without_a_key_arrives_as_dead(make: StorageFactory, name: String) {
    let storage = make().await;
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let limit = storage.max_record_bytes();
    let over = match limit.checked_add(1) {
        Some(over) if limit <= MAX_TESTED_RECORD_BYTES => over,
        _ => {
            skipped(&format!(
                "max_record_bytes {limit} is over {MAX_TESTED_RECORD_BYTES}, \
                 the largest record this case allocates"
            ));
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
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    const PARTITIONS: i32 = 4;
    let all: BTreeSet<i32> = (0..PARTITIONS).collect();
    let first = joined(storage.as_ref(), &name, PARTITIONS).await;
    let second = storage.commands(&name).await.unwrap();

    let mut owned = share(first.as_ref(), second.as_ref(), PARTITIONS).await;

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
pub async fn outputs_are_read_in_order_with_seq_and_codec(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn published_owner_is_loaded(make: StorageFactory, name: String) {
    let storage = make().await;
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
pub async fn committed_offsets_report_the_consumed_position(make: StorageFactory, name: String) {
    let storage = make().await;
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

/// Milliseconds since the Unix epoch, by this machine's clock.
fn now_ms() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock before 1970");
    i64::try_from(since.as_millis()).expect("clock past i64 milliseconds")
}

/// Every command of one partition [`crate::JournalRead::read_commands`]
/// returns; panics on a dead record.
async fn commands_of(storage: &dyn Storage, name: &str, partition: i32) -> Vec<CommandRecord> {
    storage
        .reader()
        .read_commands(name, partition)
        .await
        .expect("read_commands")
        .into_iter()
        .map(|r| r.unwrap_or_else(|d| panic!("dead record {d:?}")))
        .collect()
}

/// A stale writer commits after its partition was assigned to another
/// source but before that source opened it. The new owner's delivery starts
/// at the committed position as of its open: the command the stale commit
/// consumed is not delivered again.
pub async fn commit_between_assignment_and_open_is_not_redelivered(
    make: StorageFactory,
    name: String,
) {
    const PARTITIONS: i32 = 2;
    let (a, b) = (make().await, make().await);
    let first = joined(a.as_ref(), &name, PARTITIONS).await;
    let stale: Vec<Box<dyn PartitionWriter>> = {
        let mut writers = Vec::new();
        for p in 0..PARTITIONS {
            writers.push(first.open_partition(p).await.unwrap());
        }
        writers
    };
    let sink = a.command_sink(&name).unwrap();
    let mut sent = Vec::new();
    for p in 0..PARTITIONS {
        sent.push(
            sink.send_to_partition(p, "a", b"first", &[])
                .await
                .unwrap()
                .1,
        );
    }
    for _ in 0..PARTITIONS {
        let c = next_command(first.as_ref()).await;
        assert_eq!(c.offset, sent[c.partition as usize], "{c:?}");
    }
    for (p, w) in stale.iter().enumerate() {
        w.begin().unwrap();
        w.append_journal(&env(p as u64 + 1)).unwrap();
    }

    let second = b.commands(&name).await.unwrap();
    let (kept, moved) = share(first.as_ref(), second.as_ref(), PARTITIONS).await;
    assert_eq!(moved.len(), 1, "{kept:?} {moved:?}");
    let p = *moved.first().unwrap();
    let q = *kept.first().unwrap();
    // Let the new owner settle on its assignment before the stale commit.
    sleep(SETTLE).await;
    stale[p as usize]
        .commit(sent[p as usize] + 1)
        .await
        .expect("commit of the writer opened before the reassignment");
    stale[q as usize].abort().await.unwrap();

    let w = second.open_partition(p).await.unwrap();
    let reader = make().await.reader();
    let committed = reader.committed_offsets(&name, PARTITIONS).await.unwrap();
    assert_eq!(committed[p as usize], Some(sent[p as usize] + 1));
    let (_, next) = sink
        .send_to_partition(p, "a", b"second", &[])
        .await
        .unwrap();
    let c = next_command(second.as_ref()).await;
    assert_eq!(
        (c.partition, c.offset, c.payload.as_slice()),
        (p, next, &b"second"[..]),
        "the command the stale writer consumed was delivered again"
    );
    commit_journal(w.as_ref(), [10], next + 1).await;
    let journal = reader.read_partition(&name, p, 0).await.unwrap();
    assert_eq!(seqs(&journal), [p as u64 + 1, 10]);
}

/// A writer opened through one storage instance is fenced by an open of its
/// partition through another: its commit is [`StorageError::Fenced`] and
/// none of its records becomes visible to a third instance. A writer of
/// another partition is not fenced.
pub async fn second_instance_fences_the_first(make: StorageFactory, name: String) {
    const PARTITIONS: i32 = 2;
    let (a, b, c) = (make().await, make().await, make().await);
    let first = joined(a.as_ref(), &name, PARTITIONS).await;
    let mut old = Vec::new();
    for p in 0..PARTITIONS {
        let w = first.open_partition(p).await.unwrap();
        w.begin().unwrap();
        w.append_journal(&env(1)).unwrap();
        w.append_output(AGENT, &out(1, "json")).unwrap();
        old.push(w);
    }
    sleep(SETTLE).await;

    let second = b.commands(&name).await.unwrap();
    let (kept, moved) = share(first.as_ref(), second.as_ref(), PARTITIONS).await;
    let (p, q) = (*moved.first().unwrap(), *kept.first().unwrap());
    let new = second.open_partition(p).await.unwrap();
    let res = old[p as usize].commit(1).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    let reader = c.reader();
    assert!(reader.read_partition(&name, p, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, p).await.unwrap().is_empty());
    assert_eq!(
        reader.committed_offsets(&name, PARTITIONS).await.unwrap()[p as usize],
        None
    );

    old[q as usize]
        .commit(0)
        .await
        .expect("writer of the kept partition");
    commit_journal(new.as_ref(), [2], 0).await;
    assert_eq!(
        seqs(&reader.read_partition(&name, p, 0).await.unwrap()),
        [2]
    );
    assert_eq!(
        seqs(&reader.read_partition(&name, q, 0).await.unwrap()),
        [1]
    );
}

/// What a unit of work appends is invisible to a reader of another storage
/// instance until the commit, and visible to it once the commit returns.
pub async fn uncommitted_records_are_invisible_to_another_instance(
    make: StorageFactory,
    name: String,
) {
    let (a, b) = (make().await, make().await);
    let source = joined(a.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = a.command_sink(&name).unwrap();
    let (_, offset) = sink.send("a", b"{}", &[]).await.unwrap();
    assert_eq!(next_command(source.as_ref()).await.offset, offset);
    let reader = b.reader();

    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_output(AGENT, &out(1, "json")).unwrap();
    sleep(SETTLE).await;
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, 0).await.unwrap().is_empty());
    assert_eq!(reader.committed_offsets(&name, 1).await.unwrap(), [None]);

    w.commit(offset + 1).await.unwrap();
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1]
    );
    assert_eq!(reader.read_outputs(&name, 0).await.unwrap().len(), 1);
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(offset + 1)]
    );
}

/// A source that loses a partition and is assigned it again is told so by
/// an assignment naming it alone, and after opening it is delivered its
/// commands from the committed position on, as another source left it:
/// nothing below the position again, nothing at or above it skipped.
pub async fn reassigned_partition_restarts_at_its_committed_position(
    make: StorageFactory,
    name: String,
) {
    const PARTITIONS: i32 = 2;
    const PER_PARTITION: usize = 6;
    let (a, b) = (make().await, make().await);
    let first = joined(a.as_ref(), &name, PARTITIONS).await;
    let mut writers = Vec::new();
    for p in 0..PARTITIONS {
        writers.push(first.open_partition(p).await.unwrap());
    }
    let sink = a.command_sink(&name).unwrap();
    let mut sent: Vec<Vec<i64>> = vec![Vec::new(); PARTITIONS as usize];
    for i in 0..PER_PARTITION {
        for p in 0..PARTITIONS {
            let payload = format!("{p}-{i}");
            let (_, o) = sink
                .send_to_partition(p, "a", payload.as_bytes(), &[])
                .await
                .unwrap();
            sent[p as usize].push(o);
        }
    }
    let mut received: Vec<Vec<i64>> = vec![Vec::new(); PARTITIONS as usize];
    for _ in 0..PER_PARTITION * PARTITIONS as usize {
        let c = next_command(first.as_ref()).await;
        received[c.partition as usize].push(c.offset);
    }
    assert_eq!(received, sent);
    // Commands 0 to 2 of each partition are consumed; 3 to 5 were yielded
    // but not consumed.
    for p in 0..PARTITIONS as usize {
        commit_journal(writers[p].as_ref(), [1], sent[p][3]).await;
    }

    let second = b.commands(&name).await.unwrap();
    let (mut owned, moved) = share(first.as_ref(), second.as_ref(), PARTITIONS).await;
    let p = *moved.first().unwrap();
    let w = second.open_partition(p).await.unwrap();
    let c = next_command(second.as_ref()).await;
    assert_eq!((c.partition, c.offset), (p, sent[p as usize][3]));
    commit_journal(w.as_ref(), [2], sent[p as usize][4]).await;
    drop(w);
    drop(second);

    timeout(WAIT, async {
        while !owned.contains(&p) {
            apply(&mut owned, first.next().await.expect("first source"));
        }
    })
    .await
    .unwrap_or_else(|_| panic!("partition {p} not assigned again: {owned:?}"));
    let _w = first.open_partition(p).await.unwrap();
    for want in &sent[p as usize][4..] {
        let c = next_command(first.as_ref()).await;
        assert_eq!((c.partition, c.offset), (p, *want), "{c:?}");
    }
    let more = timeout(QUIET, first.next()).await;
    assert!(more.is_err(), "more than the unconsumed commands: {more:?}");
}

/// Eight senders, each its own storage instance, send 200 commands each to
/// one partition while a source reads it. Every send returns its own offset,
/// each sender's in increasing order, and the source yields all 1,600, in
/// offset order, each at the offset its send returned.
pub async fn concurrent_senders_lose_and_reorder_nothing(make: StorageFactory, name: String) {
    const SENDERS: usize = 8;
    const PER_SENDER: usize = 200;
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let _w = source.open_partition(0).await.unwrap();

    let mut senders = tokio::task::JoinSet::new();
    for s in 0..SENDERS {
        let sink = make().await.command_sink(&name).unwrap();
        senders.spawn(async move {
            let mut sent = Vec::with_capacity(PER_SENDER);
            for i in 0..PER_SENDER {
                let payload = format!("{s}-{i}").into_bytes();
                let (p, o) = sink.send_to_partition(0, "a", &payload, &[]).await.unwrap();
                assert_eq!(p, 0);
                sent.push((o, payload));
            }
            sent
        });
    }
    let read = async {
        let mut received = Vec::with_capacity(SENDERS * PER_SENDER);
        while received.len() < SENDERS * PER_SENDER {
            let c = next_command(source.as_ref()).await;
            received.push((c.offset, c.payload));
        }
        received
    };
    let (received, sent) = tokio::join!(read, senders.join_all());

    let mut all = Vec::new();
    for s in sent {
        assert!(s.windows(2).all(|w| w[0].0 < w[1].0), "a sender's order");
        all.extend(s);
    }
    all.sort();
    let unique: BTreeSet<i64> = all.iter().map(|(o, _)| *o).collect();
    assert_eq!(unique.len(), SENDERS * PER_SENDER, "offsets not unique");
    assert!(
        received.windows(2).all(|w| w[0].0 < w[1].0),
        "not yielded in offset order"
    );
    assert_eq!(received, all);
    let more = timeout(QUIET, source.next()).await;
    assert!(more.is_err(), "more than was sent: {more:?}");
}

/// A reader of another storage instance, reading while a writer commits
/// units of 50 journal records, sees whole units only.
pub async fn reader_never_sees_a_partial_commit(make: StorageFactory, name: String) {
    const UNIT: usize = 50;
    const UNITS: usize = 20;
    let (a, b) = (make().await, make().await);
    let source = joined(a.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let reader = b.reader();

    let write = async {
        for u in 0..UNITS {
            let first = (u * UNIT) as u64 + 1;
            commit_journal(w.as_ref(), first..first + UNIT as u64, 0).await;
            sleep(Duration::from_millis(20)).await;
        }
    };
    let read = async {
        let mut reads = 0;
        loop {
            let records = reader.read_partition(&name, 0, 0).await.unwrap();
            reads += 1;
            assert_eq!(records.len() % UNIT, 0, "partial unit: {}", records.len());
            assert!(
                seqs(&records).into_iter().eq(1..=records.len() as u64),
                "records out of order"
            );
            if records.len() == UNIT * UNITS {
                return reads;
            }
        }
    };
    let ((), reads) = timeout(WAIT, async { tokio::join!(write, read) })
        .await
        .expect("units not all read within timeout");
    assert!(reads > 0);
}

/// Opening a partition again while its writer is idle changes no record, no
/// offset and no position, and the commands already yielded are not
/// yielded again; the new writer then commits as usual.
pub async fn reopening_an_idle_partition_changes_nothing(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (_, first) = sink.send("a", b"first", &[]).await.unwrap();
    let cmd = next_command(source.as_ref()).await;
    assert_eq!(cmd.offset, first);
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_output(AGENT, &out(1, "json")).unwrap();
    w.append_dead(&cmd.into_dead(DeadReason::Misplaced))
        .unwrap();
    w.commit(first + 1).await.unwrap();

    let reader = make().await.reader();
    let snapshot = || async {
        (
            reader.read_partition(&name, 0, 0).await.unwrap(),
            reader.offsets(&name, 0).await.unwrap(),
            reader.read_outputs(&name, 0).await.unwrap(),
            reader.read_dead(&name).await.unwrap(),
            reader.committed_offsets(&name, 1).await.unwrap(),
        )
    };
    let before = snapshot().await;
    let again = source.open_partition(0).await.unwrap();
    assert_eq!(snapshot().await, before);

    let (_, second) = sink.send("a", b"second", &[]).await.unwrap();
    let cmd = next_command(source.as_ref()).await;
    assert_eq!(
        (cmd.offset, cmd.payload.as_slice()),
        (second, &b"second"[..])
    );
    commit_journal(again.as_ref(), [2], second + 1).await;
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1, 2]
    );
}

/// A commit with nothing appended stores the command position and nothing
/// else: no journal record, output or dead letter, and the journal's
/// offsets unchanged.
pub async fn empty_commit_only_moves_the_position(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (_, offset) = sink.send("a", b"{}", &[]).await.unwrap();
    assert_eq!(next_command(source.as_ref()).await.offset, offset);
    let reader = make().await.reader();
    let offsets = reader.offsets(&name, 0).await.unwrap();

    w.begin().unwrap();
    let info = w.commit(offset + 1).await.unwrap();
    assert!(info.journal_offsets.is_empty(), "{info:?}");
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(offset + 1)]
    );
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(reader.read_outputs(&name, 0).await.unwrap().is_empty());
    assert!(reader.read_dead(&name).await.unwrap().is_empty());
    assert_eq!(reader.offsets(&name, 0).await.unwrap(), offsets);
}

/// Aborting a unit of work with nothing appended succeeds, also twice in a
/// row, leaves no position, and the writer then commits as usual.
pub async fn abort_with_nothing_appended_is_ok(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    for _ in 0..2 {
        w.begin().unwrap();
        w.abort().await.expect("abort of an empty unit of work");
    }
    let reader = storage.reader();
    assert_eq!(reader.committed_offsets(&name, 1).await.unwrap(), [None]);
    commit_journal(w.as_ref(), [1], 0).await;
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1]
    );
}

/// `commit` stores the position given even when it is below the last one,
/// and the next source is delivered commands from it.
pub async fn commit_position_may_move_backwards(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let mut sent = Vec::new();
    for i in 0..3 {
        sent.push(
            sink.send("a", format!("{i}").as_bytes(), &[])
                .await
                .unwrap()
                .1,
        );
    }
    for o in &sent {
        assert_eq!(next_command(source.as_ref()).await.offset, *o);
    }
    let reader = storage.reader();
    commit_journal(w.as_ref(), [1], sent[2] + 1).await;
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(sent[2] + 1)]
    );
    commit_journal(w.as_ref(), [2], sent[0] + 1).await;
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(sent[0] + 1)]
    );
    drop(w);
    drop(source);

    let next = joined(make().await.as_ref(), &name, 1).await;
    let _w = next.open_partition(0).await.unwrap();
    for o in &sent[1..] {
        assert_eq!(next_command(next.as_ref()).await.offset, *o);
    }
}

/// A record of [`Storage::max_record_bytes`] less 4,096 bytes is accepted by
/// a send and by `append_journal` plus `commit`, and reads back whole.
///
/// Skipped, with a notice on standard error, if the limit is over 64 MiB or
/// under 8 KiB.
pub async fn record_just_under_the_limit_is_accepted(make: StorageFactory, name: String) {
    let storage = make().await;
    let limit = storage.max_record_bytes();
    if !(8 * 1024..=MAX_TESTED_RECORD_BYTES).contains(&limit) {
        skipped(&format!(
            "max_record_bytes {limit} is outside 8 KiB to {MAX_TESTED_RECORD_BYTES}, \
             the records this case allocates"
        ));
        return;
    }
    let size = limit - 4096;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let (_, offset) = sink
        .send("a", &vec![b'c'; size], &[])
        .await
        .expect("send just under the limit");
    let commands = commands_of(storage.as_ref(), &name, 0).await;
    assert_eq!(commands.len(), 1);
    assert_eq!(
        (commands[0].offset, commands[0].payload.len()),
        (offset, size)
    );

    let mut big = env(1);
    big.payload = vec![b'j'; size];
    w.begin().unwrap();
    w.append_journal(&big).expect("append just under the limit");
    w.commit(offset + 1)
        .await
        .expect("commit just under the limit");
    let records = storage.reader().read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, big);
}

/// A send of a record over [`Storage::max_record_bytes`], by its payload or
/// by its key, payload and headers together, fails with
/// [`StorageError::RecordTooLarge`] and stores nothing; the sink then sends
/// as usual.
///
/// Skipped, with a notice on standard error, if the limit is over 64 MiB.
pub async fn oversized_send_is_refused_and_stores_nothing(make: StorageFactory, name: String) {
    let storage = make().await;
    let limit = storage.max_record_bytes();
    if limit > MAX_TESTED_RECORD_BYTES {
        skipped(&format!(
            "max_record_bytes {limit} is over {MAX_TESTED_RECORD_BYTES}, \
             the largest record this case allocates"
        ));
        return;
    }
    storage.ensure(&name, 1).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let over = vec![b'x'; limit + 1];
    let res = sink.send("a", &over, &[]).await;
    assert!(
        matches!(res, Err(StorageError::RecordTooLarge)),
        "send: {res:?}"
    );
    let res = sink.send_to_partition(0, "a", &over, &[]).await;
    assert!(
        matches!(res, Err(StorageError::RecordTooLarge)),
        "send_to_partition: {res:?}"
    );
    let res = sink.send_raw(0, None, &over, &[]).await;
    assert!(
        matches!(res, Err(StorageError::RecordTooLarge)),
        "send_raw: {res:?}"
    );
    // Under the limit by its payload, over it with its key and headers.
    let payload = vec![b'x'; limit - 8];
    let value = "v".repeat(64);
    let res = sink.send("a", &payload, &[("x-big", value.as_str())]).await;
    assert!(
        matches!(res, Err(StorageError::RecordTooLarge)),
        "send with headers: {res:?}"
    );
    assert!(commands_of(storage.as_ref(), &name, 0).await.is_empty());

    let (_, offset) = sink.send("a", b"small", &[]).await.unwrap();
    let commands = commands_of(storage.as_ref(), &name, 0).await;
    assert_eq!(commands.len(), 1);
    assert_eq!(
        (commands[0].offset, commands[0].payload.as_slice()),
        (offset, &b"small"[..])
    );
}

/// Commands stay readable after a commit consumed them: `read_commands`, of
/// another storage instance too, returns every command sent.
pub async fn consumed_commands_are_still_readable(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let mut sent = Vec::new();
    for i in 0..3 {
        let payload = format!("{i}").into_bytes();
        let (_, o) = sink.send("a", &payload, &[]).await.unwrap();
        sent.push((o, payload));
    }
    for (o, _) in &sent {
        assert_eq!(next_command(source.as_ref()).await.offset, *o);
    }
    commit_journal(w.as_ref(), [1], sent[2].0 + 1).await;

    for s in [storage, make().await] {
        let read: Vec<(i64, Vec<u8>)> = commands_of(s.as_ref(), &name, 0)
            .await
            .into_iter()
            .map(|c| (c.offset, c.payload))
            .collect();
        assert_eq!(read, sent);
    }
}

/// A command's timestamp is set by storage when the command is stored (near
/// the time of the send), and is the same on a delivery after a
/// reassignment, to a source of another storage instance, and in
/// `read_commands`.
pub async fn timestamp_is_stable_across_redelivery(make: StorageFactory, name: String) {
    /// Allowed difference between this machine's clock and storage's.
    const SKEW_MS: i64 = 5 * 60 * 1000;
    let (a, b) = (make().await, make().await);
    let source = joined(a.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = a.command_sink(&name).unwrap();
    let before = now_ms();
    let (_, offset) = sink.send("a", b"{}", &[]).await.unwrap();
    let after = now_ms();
    let first = next_command(source.as_ref()).await;
    assert_eq!(first.offset, offset);
    assert!(
        (before - SKEW_MS..=after + SKEW_MS).contains(&first.timestamp_ms),
        "timestamp {} not near the send ({before}..{after})",
        first.timestamp_ms
    );
    // Wait so that a timestamp taken at delivery would differ.
    sleep(Duration::from_millis(1100)).await;
    drop(w);
    drop(source);

    let next = joined(b.as_ref(), &name, 1).await;
    let _w = next.open_partition(0).await.unwrap();
    let again = next_command(next.as_ref()).await;
    assert_eq!(again.offset, offset);
    assert_eq!(again.timestamp_ms, first.timestamp_ms);
    let read = commands_of(b.as_ref(), &name, 0).await;
    assert_eq!(read[0].timestamp_ms, first.timestamp_ms);
}

/// An agent id and header values holding quotes, a semicolon, a percent
/// sign, a backslash, a newline and non-ASCII characters come back
/// byte-equal: in delivered and read commands, journal records, outputs and
/// dead letters.
pub async fn hostile_names_round_trip(make: StorageFactory, name: String) {
    const PARTITIONS: i32 = 4;
    const HOSTILE: &str = "it's \"q\"; DROP TABLE t; -- 100% \\ \n zażółć 日本 _%";
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, PARTITIONS).await;
    let p = partition_for(HOSTILE, PARTITIONS);
    let w = source.open_partition(p).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let sent = [(headers::COMMAND_ID, HOSTILE), ("x-hostile", HOSTILE)];
    let (partition, offset) = sink.send(HOSTILE, HOSTILE.as_bytes(), &sent).await.unwrap();
    assert_eq!(partition, p);
    let want_headers: Vec<(String, Vec<u8>)> = sent
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.as_bytes().to_vec()))
        .collect();

    let cmd = next_command(source.as_ref()).await;
    let read = commands_of(make().await.as_ref(), &name, p).await;
    for c in [&cmd, &read[0]] {
        assert_eq!((c.partition, c.offset), (p, offset));
        assert_eq!(c.agent_id, HOSTILE);
        assert_eq!(c.payload, HOSTILE.as_bytes());
        assert_eq!(c.command_id.as_deref(), Some(HOSTILE));
        assert_eq!(c.headers, want_headers);
    }

    let mut journal = env(1);
    journal.agent_id = HOSTILE.into();
    w.begin().unwrap();
    w.append_journal(&journal).unwrap();
    w.append_output(HOSTILE, &out(1, "json")).unwrap();
    w.append_dead(&cmd.clone().into_dead(DeadReason::Misplaced))
        .unwrap();
    w.commit(offset + 1).await.unwrap();

    let reader = make().await.reader();
    let records = reader.read_partition(&name, p, 0).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, journal);
    let outputs = reader.read_outputs(&name, p).await.unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].agent_id, HOSTILE);
    let dead = reader.read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].key.as_deref(), Some(HOSTILE.as_bytes()));
    assert_eq!(dead[0].payload, HOSTILE.as_bytes());
    assert_eq!(dead[0].headers[..want_headers.len()], want_headers[..]);
}

/// U+0000 (NUL) is refused on every backend: a send keyed by an agent id
/// holding it ([`CommandSink::send`] and
/// [`CommandSink::send_to_partition`]), and a send with a header name
/// holding it (also [`CommandSink::send_raw`]), fail with
/// [`StorageError::Config`] and store nothing; [`Storage::ensure`],
/// [`Storage::partition_count`], [`Storage::commands`],
/// [`Storage::command_sink`] and [`Storage::outputs`] of an agent type
/// holding it fail with [`StorageError::Config`]. The next
/// valid command of the partition is delivered and committed after the
/// refusals: they cannot stop the partition.
pub async fn nul_in_an_agent_id_header_name_or_agent_type_is_refused(
    make: StorageFactory,
    name: String,
) {
    const NUL_ID: &str = "nul\0id";
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let refused = |what: &str, res: Result<(i32, i64), StorageError>| {
        assert!(
            matches!(res, Err(StorageError::Config(_))),
            "{what}: expected a Config error, got {res:?}"
        );
    };
    refused("send", sink.send(NUL_ID, b"nul", &[]).await);
    refused(
        "send_to_partition",
        sink.send_to_partition(0, NUL_ID, b"nul", &[]).await,
    );
    refused(
        "send with a NUL header name",
        sink.send(AGENT, b"nul", &[("x-\0-name", "v")]).await,
    );
    refused(
        "send_raw with a NUL header name",
        sink.send_raw(0, Some(AGENT.as_bytes()), b"nul", &[("x-\0", b"v")])
            .await,
    );
    let nul_type = format!("{name}\0type");
    let type_refused = |what: &str, res: Result<(), StorageError>| {
        assert!(
            matches!(res, Err(StorageError::Config(_))),
            "{what} of an agent type holding NUL: expected a Config error, got {res:?}"
        );
    };
    type_refused("ensure", storage.ensure(&nul_type, 1).await);
    type_refused(
        "partition_count",
        storage.partition_count(&nul_type).await.map(|_| ()),
    );
    type_refused("commands", storage.commands(&nul_type).await.map(|_| ()));
    type_refused("command_sink", storage.command_sink(&nul_type).map(|_| ()));
    type_refused("outputs", storage.outputs(&nul_type).await.map(|_| ()));

    let (_, next_at) = sink.send(AGENT, b"next", &[]).await.unwrap();
    let next = next_command(source.as_ref()).await;
    assert_eq!((next.offset, next.agent_id.as_str()), (next_at, AGENT));
    commit_journal(w.as_ref(), [1], next_at + 1).await;

    let reader = make().await.reader();
    let read = reader.read_commands(&name, 0).await.unwrap();
    assert_eq!(read.len(), 1, "a refused send stored something: {read:?}");
    assert!(reader.read_dead(&name).await.unwrap().is_empty());
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(next_at + 1)]
    );
}

/// A command sink of, or a send to, an agent type never set up may
/// succeed or fail (PostgreSQL fails with [`StorageError::Config`]; Kafka
/// may create the topic); whatever it does, nothing is delivered to, or
/// stored for, an agent type that is set up. The outcome of the send is
/// not asserted.
pub async fn send_to_an_unknown_agent_type_reaches_no_known_agent_type(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let _w = source.open_partition(0).await.unwrap();
    let unknown = format!("{name}-unknown");
    // Not asserted: the contract allows success and any failure here.
    if let Ok(sink) = storage.command_sink(&unknown) {
        let _ = timeout(WAIT, sink.send("a", b"stray", &[])).await;
    }
    let more = timeout(QUIET, source.next()).await;
    assert!(more.is_err(), "delivered to a known type: {more:?}");
    assert!(commands_of(storage.as_ref(), &name, 0).await.is_empty());
}

/// Records read back by a reader of another instance from partitions
/// longer than one read of a backend may return at once (PostgreSQL pages
/// its reads): the journal from the first offset and from offsets inside
/// it, the outputs and the commands, each whole, once and in order.
pub async fn long_partitions_read_back_whole_and_in_order(make: StorageFactory, name: String) {
    const RECORDS: u64 = 1_201;
    const SENDERS: u64 = 8;
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut offsets = Vec::new();
    for unit in [0..500, 500..1_000, 1_000..RECORDS] {
        w.begin().unwrap();
        for seq in unit {
            w.append_journal(&env(seq)).unwrap();
            w.append_output(AGENT, &out(seq, "json")).unwrap();
        }
        offsets.extend(w.commit(0).await.unwrap().journal_offsets);
    }
    let mut senders = tokio::task::JoinSet::new();
    for s in 0..SENDERS {
        let sink = storage.command_sink(&name).unwrap();
        senders.spawn(async move {
            for i in (s..RECORDS).step_by(SENDERS as usize) {
                let payload = i.to_string().into_bytes();
                sink.send_to_partition(0, "a", &payload, &[]).await.unwrap();
            }
        });
    }
    senders.join_all().await;

    let reader = make().await.reader();
    let journal = reader.read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&journal), (0..RECORDS).collect::<Vec<_>>());
    let read: Vec<i64> = journal.iter().map(|(o, _)| *o).collect();
    assert_eq!(read, offsets, "offsets read are not the offsets committed");
    for from in [1, 499, 500, 501, 1_000, 1_200] {
        let tail = reader
            .read_partition(&name, 0, offsets[from])
            .await
            .unwrap();
        assert_eq!(
            seqs(&tail),
            (from as u64..RECORDS).collect::<Vec<_>>(),
            "from the offset of record {from}"
        );
    }
    let outputs = reader.read_outputs(&name, 0).await.unwrap();
    let out_seqs: Vec<u64> = outputs.iter().map(|m| m.seq).collect();
    assert_eq!(out_seqs, (0..RECORDS).collect::<Vec<_>>());
    assert!(outputs.windows(2).all(|p| p[0].offset < p[1].offset));
    let commands = reader.read_commands(&name, 0).await.unwrap();
    let commands: Vec<CommandRecord> = commands
        .into_iter()
        .map(|c| c.expect("a command, not a dead record"))
        .collect();
    assert!(commands.windows(2).all(|p| p[0].offset < p[1].offset));
    let mut payloads: Vec<u64> = commands
        .iter()
        .map(|c| String::from_utf8_lossy(&c.payload).parse().unwrap())
        .collect();
    payloads.sort_unstable();
    assert_eq!(payloads, (0..RECORDS).collect::<Vec<_>>());
}

/// How long a read of a few records may take, where it must end promptly.
const PROMPT: Duration = Duration::from_secs(10);

/// Reads end promptly where there is nothing (more) to read: an empty
/// partition, from its end, and a partition whose last unit of work was
/// aborted (its records, and on Kafka its transaction markers, after the
/// last committed record).
pub async fn reads_end_promptly_when_empty_or_after_an_aborted_tail(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let reader = make().await.reader();
    let read = |from: i64| {
        let reader = &reader;
        let name = &name;
        async move {
            timeout(PROMPT, reader.read_partition(name, 0, from))
                .await
                .unwrap_or_else(|_| panic!("read from {from} did not end within {PROMPT:?}"))
                .unwrap()
        }
    };
    assert!(read(0).await.is_empty(), "empty partition");
    let (_, end) = reader.offsets(&name, 0).await.unwrap();
    assert!(
        read(end).await.is_empty(),
        "from the end of an empty partition"
    );

    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_journal(&env(2)).unwrap();
    w.commit(0).await.unwrap();
    w.begin().unwrap();
    w.append_journal(&env(3)).unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    let records = read(0).await;
    assert_eq!(seqs(&records), [1, 2], "after an aborted tail");
    let (_, end) = reader.offsets(&name, 0).await.unwrap();
    assert!(
        read(end).await.is_empty(),
        "from the end, after an aborted tail"
    );
    let after = records.last().unwrap().0 + 1;
    assert!(
        read(after).await.is_empty(),
        "from after the last committed record"
    );
}

/// How long after the commit a waiting source may take to yield an appended
/// command. Well over every backend's default poll interval, so it bounds a
/// lost wake-up, not the wake-up itself; a backend tests that on its own.
const WAKE_BOUND: Duration = Duration::from_secs(5);

/// A command for [`AGENT`] with `payload` and no headers.
fn new_command(payload: impl Into<Vec<u8>>) -> NewCommand {
    NewCommand {
        agent_id: AGENT.into(),
        payload: payload.into(),
        headers: Vec::new(),
    }
}

/// The name of the agent type the cases of appended commands send to; the
/// writer is of agent type `name`.
fn target_of(name: &str) -> String {
    format!("{name}-target")
}

/// Joins agent type `target`, set up with one partition, and opens that
/// partition, so that `next` yields its commands.
async fn receiving(
    storage: &dyn Storage,
    target: &str,
) -> (Box<dyn CommandSource>, Box<dyn PartitionWriter>) {
    let source = joined(storage, target, 1).await;
    let writer = source.open_partition(0).await.expect("open the target");
    (source, writer)
}

/// Commits one unit of work holding only `cmd`, to `partition` of `target`.
/// A backend may fail the first unit after a refused record as abortable
/// once; it is then aborted and tried again, as the runtime does.
async fn commit_command(w: &dyn PartitionWriter, target: &str, partition: i32, cmd: &NewCommand) {
    let mut attempt = 1;
    loop {
        w.begin().expect("begin");
        w.append_command(target, partition, cmd)
            .expect("append_command");
        match w.commit(0).await {
            Ok(_) => return,
            Err(StorageError::Abortable(_)) if attempt < 5 => {
                w.abort().await.expect("abort");
                attempt += 1;
                sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("attempt {attempt}: {e:?}"),
        }
    }
}

/// Asserts that `source`, the only reader of partition 0 of `target`, yields
/// the command with `payload` next and that it is the only one stored: no
/// command appended earlier became visible.
async fn assert_only_command(
    storage: &dyn Storage,
    source: &dyn CommandSource,
    target: &str,
    payload: &[u8],
) {
    let got = next_command(source).await;
    assert_eq!(got.payload, payload, "another command was delivered");
    assert_eq!(commands_of(storage, target, 0).await, [got]);
}

/// A command appended to another agent type is neither delivered nor read
/// before the unit of work commits; after it, it is delivered to the source
/// of the type and partition named, and only there, with its key, payload,
/// headers (a value that is not UTF-8 included) and a timestamp of storage,
/// and `read_commands` of another instance returns the same record.
pub async fn command_appended_in_a_unit_is_visible_only_after_commit(
    make: StorageFactory,
    name: String,
) {
    /// Allowed difference between this machine's clock and storage's.
    const SKEW_MS: i64 = 5 * 60 * 1000;
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let receiver = joined(storage.as_ref(), &target, 2).await;
    let _t0 = receiver.open_partition(0).await.unwrap();
    let _t1 = receiver.open_partition(1).await.unwrap();
    let cmd = NewCommand {
        agent_id: "zażółć \"q\"".into(),
        payload: b"{\"n\":1}".to_vec(),
        headers: vec![
            (
                headers::KIND.into(),
                headers::KIND_AGENT_MESSAGE.as_bytes().to_vec(),
            ),
            (headers::FROM_TYPE.into(), name.as_bytes().to_vec()),
            (headers::FROM_ID.into(), AGENT.as_bytes().to_vec()),
            ("x-raw".into(), vec![0xff, 0x00, 0xfe]),
            ("x-empty".into(), Vec::new()),
        ],
    };

    let before = now_ms();
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_command(&target, 1, &cmd).unwrap();
    let early = timeout(QUIET, receiver.next()).await;
    assert!(early.is_err(), "delivered before the commit: {early:?}");
    assert!(commands_of(storage.as_ref(), &target, 1).await.is_empty());

    let info = w.commit(0).await.unwrap();
    assert_eq!(info.journal_offsets.len(), 1, "a command is not journal");
    let got = next_command(receiver.as_ref()).await;
    let after = now_ms();
    assert_eq!(got.partition, 1);
    assert_eq!(got.agent_id, cmd.agent_id);
    assert_eq!(got.payload, cmd.payload);
    assert_eq!(got.headers, cmd.headers);
    assert_eq!(got.kind, headers::KIND_AGENT_MESSAGE);
    assert!(
        (before - SKEW_MS..=after + SKEW_MS).contains(&got.timestamp_ms),
        "timestamp {} not near the commit ({before}..{after})",
        got.timestamp_ms
    );
    let other = make().await;
    assert_eq!(commands_of(other.as_ref(), &target, 1).await, [got]);
    assert!(commands_of(other.as_ref(), &target, 0).await.is_empty());
    assert!(commands_of(other.as_ref(), &name, 0).await.is_empty());
    let journal = other.reader().read_partition(&name, 0, 0).await.unwrap();
    assert_eq!(seqs(&journal), [1]);
}

/// A command of an aborted unit of work is never delivered nor read; one of
/// the next unit is.
pub async fn command_of_an_aborted_unit_is_never_visible(make: StorageFactory, name: String) {
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    w.begin().unwrap();
    w.append_command(&target, 0, &new_command("aborted"))
        .unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    commit_command(w.as_ref(), &target, 0, &new_command("kept")).await;
    assert_only_command(storage.as_ref(), receiver.as_ref(), &target, b"kept").await;
}

/// A writer fenced between its append and its commit fails with
/// [`StorageError::Fenced`] and its command is never delivered nor read;
/// the newer writer's is.
pub async fn command_of_a_fenced_writer_is_never_visible(make: StorageFactory, name: String) {
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let stale = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    stale.begin().unwrap();
    stale
        .append_command(&target, 0, &new_command("fenced"))
        .unwrap();
    sleep(SETTLE).await;
    let newer = source.open_partition(0).await.unwrap();
    let res = stale.commit(0).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    commit_command(newer.as_ref(), &target, 0, &new_command("kept")).await;
    assert_only_command(storage.as_ref(), receiver.as_ref(), &target, b"kept").await;
}

/// 20 commands one unit of work appends to one partition, between commands
/// to another partition, are delivered and read in append order, and so are
/// those of the next unit, after them.
pub async fn commands_of_one_unit_keep_their_order(make: StorageFactory, name: String) {
    const COMMANDS: usize = 20;
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let receiver = joined(storage.as_ref(), &target, 2).await;
    let _t0 = receiver.open_partition(0).await.unwrap();
    let _t1 = receiver.open_partition(1).await.unwrap();

    for unit in 0..2 {
        w.begin().unwrap();
        for i in 0..COMMANDS {
            let cmd = new_command(format!("{unit}-{i}"));
            w.append_command(&target, 0, &cmd).unwrap();
            if i % 3 == 0 {
                w.append_command(&target, 1, &cmd).unwrap();
            }
        }
        w.commit(0).await.unwrap();
    }

    let expected = |step: usize| -> Vec<Vec<u8>> {
        (0..2)
            .flat_map(|unit| {
                (0..COMMANDS)
                    .step_by(step)
                    .map(move |i| format!("{unit}-{i}").into_bytes())
            })
            .collect()
    };
    let want = [expected(1), expected(3)];
    let mut got = [Vec::new(), Vec::new()];
    for _ in 0..want[0].len() + want[1].len() {
        let c = next_command(receiver.as_ref()).await;
        got[usize::try_from(c.partition).unwrap()].push(c);
    }
    for (p, got) in (0..).zip(got) {
        let payloads: Vec<Vec<u8>> = got.iter().map(|c| c.payload.clone()).collect();
        assert_eq!(payloads, want[usize::try_from(p).unwrap()], "partition {p}");
        assert!(got.windows(2).all(|w| w[0].offset < w[1].offset));
        assert_eq!(commands_of(storage.as_ref(), &target, p).await, got);
    }
}

/// A command appended to the writer's own agent type and partition is
/// delivered to the writer's own source after the commit, behind the
/// command sent before it, and is consumed as any other.
pub async fn command_to_the_writers_own_type_and_partition_is_delivered(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let (source, w) = receiving(storage.as_ref(), &name).await;
    let sink = storage.command_sink(&name).unwrap();
    let (_, first) = sink.send(AGENT, b"first", &[]).await.unwrap();
    assert_eq!(next_command(source.as_ref()).await.offset, first);

    // The unit that consumes a command appends another to the same partition.
    w.begin().unwrap();
    w.append_journal(&env(1)).unwrap();
    w.append_command(&name, 0, &new_command("second")).unwrap();
    w.commit(first + 1).await.unwrap();
    let second = next_command(source.as_ref()).await;
    assert_eq!(second.payload, b"second");
    assert!(second.offset > first);

    commit_journal(w.as_ref(), [2], second.offset + 1).await;
    let reader = storage.reader();
    assert_eq!(
        reader.committed_offsets(&name, 1).await.unwrap(),
        [Some(second.offset + 1)]
    );
    let more = timeout(QUIET, source.next()).await;
    assert!(more.is_err(), "delivered more: {more:?}");
}

/// A source of the target type already waiting in `next` yields the command
/// within [`WAKE_BOUND`] of the commit.
pub async fn appended_command_wakes_a_waiting_source(make: StorageFactory, name: String) {
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    let commit = async {
        // `next` waits by now.
        sleep(SETTLE).await;
        w.begin().unwrap();
        w.append_command(&target, 0, &new_command("wake")).unwrap();
        w.commit(0).await.unwrap();
        std::time::Instant::now()
    };
    let receive = async {
        let c = next_command(receiver.as_ref()).await;
        (c, std::time::Instant::now())
    };
    let (committed, (got, at)) = tokio::join!(commit, receive);
    assert_eq!(got.payload, b"wake");
    let took = at.saturating_duration_since(committed);
    assert!(took < WAKE_BOUND, "delivered {took:?} after the commit");
}

/// A command over [`Storage::max_record_bytes`], by its payload or by its
/// key, payload and headers together, fails with
/// [`StorageError::RecordTooLarge`] at the append or at the commit. The unit
/// of work then aborts, nothing of it is visible, and the writer commits
/// the next one.
///
/// Skipped, with a notice on standard error, if the limit is over 64 MiB.
pub async fn oversize_command_is_refused_and_the_unit_aborts_cleanly(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let limit = storage.max_record_bytes();
    if limit > MAX_TESTED_RECORD_BYTES {
        skipped(&format!(
            "max_record_bytes {limit} is over {MAX_TESTED_RECORD_BYTES}, \
             the largest record this case allocates"
        ));
        return;
    }
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    let mut with_headers = new_command(vec![b'x'; limit - 8]);
    with_headers.headers = vec![("x-big".into(), vec![b'v'; 64])];
    for big in [new_command(vec![b'x'; limit + 1]), with_headers] {
        w.begin().unwrap();
        w.append_journal(&env(1)).unwrap();
        w.append_command(&target, 0, &new_command("beside"))
            .unwrap();
        let res = match w.append_command(&target, 0, &big) {
            Ok(()) => w.commit(0).await.map(|_| ()),
            Err(e) => Err(e),
        };
        assert!(matches!(res, Err(StorageError::RecordTooLarge)), "{res:?}");
        w.abort().await.unwrap();
    }

    commit_command(w.as_ref(), &target, 0, &new_command("kept")).await;
    assert_only_command(storage.as_ref(), receiver.as_ref(), &target, b"kept").await;
    let journal = storage.reader().read_partition(&name, 0, 0).await.unwrap();
    assert!(journal.is_empty(), "a refused unit left journal records");
}

/// U+0000 in the agent type name, the agent id or a header name fails the
/// append with [`StorageError::Config`], naming no value; the unit of work
/// goes on without the command and commits. In a header value it is data.
pub async fn append_command_refuses_nul_in_names(make: StorageFactory, name: String) {
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    let nul_id = NewCommand {
        agent_id: "nul\0id".into(),
        ..new_command("nul")
    };
    let nul_header = NewCommand {
        headers: vec![("ok".into(), Vec::new()), ("nul\0".into(), Vec::new())],
        ..new_command("nul")
    };
    w.begin().unwrap();
    for (what, agent_type, cmd) in [
        ("type name", format!("{target}\0nul"), new_command("nul")),
        ("agent id", target.clone(), nul_id),
        ("header name", target.clone(), nul_header),
    ] {
        match w.append_command(&agent_type, 0, &cmd) {
            Err(StorageError::Config(msg)) => assert!(!msg.contains("nul"), "{what}: {msg}"),
            other => panic!("{what}: expected a Config error, got {other:?}"),
        }
    }
    let mut kept = new_command("kept");
    kept.headers = vec![("x-nul".into(), vec![0])];
    w.append_command(&target, 0, &kept).unwrap();
    w.commit(0).await.unwrap();
    assert_only_command(storage.as_ref(), receiver.as_ref(), &target, b"kept").await;
}

/// A command to a negative partition fails the unit of work, at the append
/// or at the commit, with an error that quotes nothing of the command:
/// neither it nor the unit's other records become visible, on any partition
/// of the target, and the writer commits the next unit.
pub async fn command_to_a_negative_partition_fails_the_unit(make: StorageFactory, name: String) {
    let storage = make().await;
    let target = target_of(&name);
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let (receiver, _t) = receiving(storage.as_ref(), &target).await;

    let cmd = NewCommand {
        agent_id: "marker-id".into(),
        ..new_command("marker-body")
    };
    // -1 is what a Kafka client takes for "any partition".
    for partition in [-1, i32::MIN] {
        w.begin().unwrap();
        w.append_journal(&env(1)).unwrap();
        w.append_command(&target, 0, &new_command("beside"))
            .unwrap();
        let res = match w.append_command(&target, partition, &cmd) {
            Ok(()) => w.commit(0).await.map(|_| ()),
            Err(e) => Err(e),
        };
        let error = res.expect_err("a command to a negative partition was accepted");
        let text = format!("{error:?} {error}");
        assert!(!text.contains("marker"), "partition {partition}: {text}");
        w.abort().await.unwrap();
    }

    commit_command(w.as_ref(), &target, 0, &new_command("kept")).await;
    assert_only_command(storage.as_ref(), receiver.as_ref(), &target, b"kept").await;
    let journal = storage.reader().read_partition(&name, 0, 0).await.unwrap();
    assert!(journal.is_empty(), "a refused unit left journal records");
}

/// `find_partitions` is `None` for an agent type never set up, also after
/// it was asked for, and the partition count once `ensure` has set it up,
/// for another instance too; `partition_count` still fails for a missing
/// one. A name holding U+0000 is a [`StorageError::Config`].
pub async fn find_partitions_tells_a_missing_type_from_a_set_up_one(
    make: StorageFactory,
    name: String,
) {
    let (storage, other) = (make().await, make().await);
    // Another agent type is set up, so that the backend's storage exists.
    storage.ensure(&target_of(&name), 1).await.unwrap();
    for _ in 0..2 {
        assert_eq!(storage.find_partitions(&name).await.unwrap(), None);
    }
    let res = storage.partition_count(&name).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");

    storage.ensure(&name, 3).await.unwrap();
    for s in [&storage, &other] {
        assert_eq!(s.find_partitions(&name).await.unwrap(), Some(3));
    }
    let res = storage.find_partitions("nul\0type").await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}

/// Partitions of the agent types of the key cases.
const KEY_PARTITIONS: i32 = 2;

/// What a follower case follows.
#[derive(Clone, Copy, Debug)]
enum Followed {
    Journal,
    Outputs,
}

/// A record a follower or a reader returned, whole.
#[derive(Clone, Debug, PartialEq)]
enum Followable {
    Journal(i64, Box<Envelope>),
    Output(OutputMessage),
}

impl Followable {
    fn offset(&self) -> i64 {
        match self {
            Followable::Journal(offset, _) => *offset,
            Followable::Output(m) => m.offset,
        }
    }

    fn seq(&self) -> u64 {
        match self {
            Followable::Journal(_, env) => env.seq,
            Followable::Output(m) => m.seq,
        }
    }
}

/// An open follower of either kind.
enum Follower {
    Journal(Box<dyn JournalFollow>),
    Outputs(Box<dyn OutputFollow>),
}

impl Follower {
    async fn next(&mut self, max: usize) -> Result<Vec<Followable>, StorageError> {
        Ok(match self {
            Follower::Journal(f) => {
                let records = f.next(max).await?;
                records
                    .into_iter()
                    .map(|(offset, env)| Followable::Journal(offset, Box::new(env)))
                    .collect()
            }
            Follower::Outputs(f) => {
                let records = f.next(max).await?;
                records.into_iter().map(Followable::Output).collect()
            }
        })
    }

    fn next_offset(&self) -> i64 {
        match self {
            Follower::Journal(f) => f.next_offset(),
            Follower::Outputs(f) => f.next_offset(),
        }
    }

    /// The next records, at least one and at most `max`, or a panic after
    /// [`WAIT`].
    async fn some(&mut self, max: usize) -> Vec<Followable> {
        let records = timeout(WAIT, self.next(max))
            .await
            .expect("nothing followed within timeout")
            .expect("next of a follower");
        assert!(
            (1..=max).contains(&records.len()),
            "{} records for a max of {max}",
            records.len()
        );
        records
    }

    /// Panics if anything is delivered within [`QUIET`].
    async fn assert_quiet(&mut self) {
        if let Ok(more) = timeout(QUIET, self.next(100)).await {
            panic!("delivered what it must not: {more:?}");
        }
    }
}

impl Followed {
    async fn try_open(
        self,
        storage: &dyn Storage,
        name: &str,
        partition: i32,
        from: FollowFrom,
    ) -> Result<Follower, StorageError> {
        Ok(match self {
            Followed::Journal => {
                Follower::Journal(storage.follow_journal(name, partition, from).await?)
            }
            Followed::Outputs => {
                Follower::Outputs(storage.follow_outputs(name, partition, from).await?)
            }
        })
    }

    async fn open(
        self,
        storage: &dyn Storage,
        name: &str,
        partition: i32,
        from: FollowFrom,
    ) -> Follower {
        self.try_open(storage, name, partition, from)
            .await
            .expect("open a follower")
    }

    /// Every record of the partition, as the reader returns them, once they
    /// are `count`: a read right after a commit may miss it for a moment on
    /// Kafka (see the traits' module documentation).
    async fn stored(
        self,
        storage: &dyn Storage,
        name: &str,
        partition: i32,
        count: usize,
    ) -> Vec<Followable> {
        let reader = storage.reader();
        timeout(WAIT, async {
            loop {
                let records: Vec<_> = match self {
                    Followed::Journal => {
                        let records = reader.read_partition(name, partition, 0).await.unwrap();
                        records
                            .into_iter()
                            .map(|(offset, env)| Followable::Journal(offset, Box::new(env)))
                            .collect()
                    }
                    Followed::Outputs => {
                        let records = reader.read_outputs(name, partition).await.unwrap();
                        records.into_iter().map(Followable::Output).collect()
                    }
                };
                assert!(records.len() <= count, "more than {count} stored");
                if records.len() == count {
                    return records;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("records not stored within timeout")
    }
}

/// Begins a unit of work holding a journal record and an output for each of
/// `seqs`.
fn begin_both(w: &dyn PartitionWriter, seqs: impl IntoIterator<Item = u64>) {
    w.begin().expect("begin");
    for seq in seqs {
        w.append_journal(&env(seq)).expect("append_journal");
        w.append_output(AGENT, &out(seq, "json"))
            .expect("append_output");
    }
}

/// Commits one unit of work of [`begin_both`].
async fn commit_both(w: &dyn PartitionWriter, seqs: impl IntoIterator<Item = u64>) {
    begin_both(w, seqs);
    w.commit(0).await.expect("commit");
}

/// Pause between the units of [`commit_in_mixed_units`]: long enough that a
/// follower that polls (PostgreSQL's, every 20 ms) reads them in several
/// batches, not all in one.
const UNIT_PAUSE: Duration = Duration::from_millis(8);

/// Commits records `1..=count` in units of mixed sizes, with an aborted unit
/// after every third.
async fn commit_in_mixed_units(w: &dyn PartitionWriter, count: u64) {
    let mut first = 1;
    for (i, size) in [1, 7, 2, 30, 1, 13].into_iter().cycle().enumerate() {
        if first > count {
            return;
        }
        let last = count.min(first + size - 1);
        commit_both(w, first..=last).await;
        first = last + 1;
        if i % 3 == 2 {
            begin_both(w, [9_000]);
            w.abort().await.expect("abort");
        }
        sleep(UNIT_PAUSE).await;
    }
}

/// The seqs of followed records.
fn followed_seqs(records: &[Followable]) -> Vec<u64> {
    records.iter().map(Followable::seq).collect()
}

async fn from_the_end(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 2).await;
    let w = source.open_partition(1).await.unwrap();
    let other = source.open_partition(0).await.unwrap();
    commit_both(w.as_ref(), 1..=3).await;
    what.stored(storage.as_ref(), &name, 1, 3).await;

    let mut follower = what.open(storage.as_ref(), &name, 1, FollowFrom::End).await;
    follower.assert_quiet().await;
    commit_both(other.as_ref(), [100]).await;
    commit_both(w.as_ref(), 4..=5).await;
    commit_both(w.as_ref(), [6]).await;
    let mut got = Vec::new();
    while got.len() < 3 {
        got.extend(follower.some(100).await);
    }
    assert_eq!(followed_seqs(&got), [4, 5, 6]);
    follower.assert_quiet().await;
    let stored = what.stored(storage.as_ref(), &name, 1, 6).await;
    assert_eq!(got, stored[3..]);
}

/// A follower opened at the end of a journal partition yields the records
/// committed afterwards, whole, and neither the earlier ones nor those of
/// another partition.
pub async fn journal_follower_from_the_end_sees_only_later_records(
    make: StorageFactory,
    name: String,
) {
    from_the_end(make, name, Followed::Journal).await;
}

/// As [`journal_follower_from_the_end_sees_only_later_records`], for outputs.
pub async fn outputs_follower_from_the_end_sees_only_later_records(
    make: StorageFactory,
    name: String,
) {
    from_the_end(make, name, Followed::Outputs).await;
}

async fn in_order_once(make: StorageFactory, name: String, what: Followed) {
    const RECORDS: usize = 200;
    let (a, b) = (make().await, make().await);
    let source = joined(a.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut follower = what.open(b.as_ref(), &name, 0, FollowFrom::End).await;

    let write = commit_in_mixed_units(w.as_ref(), RECORDS as u64);
    let follow = async {
        let mut got = Vec::new();
        for max in [1, 3, 64].into_iter().cycle() {
            got.extend(follower.some(max).await);
            if got.len() >= RECORDS {
                break;
            }
        }
        got
    };
    let ((), got) = tokio::join!(write, follow);
    assert_eq!(got, what.stored(a.as_ref(), &name, 0, RECORDS).await);
    assert!(followed_seqs(&got).into_iter().eq(1..=RECORDS as u64));
    follower.assert_quiet().await;
}

/// A follower running while 200 journal records are committed in units of
/// mixed sizes, aborted units between them, yields what
/// [`JournalRead::read_partition`] returns: each record once, in order.
pub async fn journal_follower_sees_records_in_offset_order_once(
    make: StorageFactory,
    name: String,
) {
    in_order_once(make, name, Followed::Journal).await;
}

/// As [`journal_follower_sees_records_in_offset_order_once`], for outputs.
pub async fn outputs_follower_sees_records_in_offset_order_once(
    make: StorageFactory,
    name: String,
) {
    in_order_once(make, name, Followed::Outputs).await;
}

async fn resumed(make: StorageFactory, name: String, what: Followed) {
    const RECORDS: usize = 60;
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;
    commit_in_mixed_units(w.as_ref(), RECORDS as u64).await;

    // Each follower is dropped after one batch, whatever it had fetched
    // beyond that; the next starts after the last record returned.
    let mut got = Vec::new();
    while got.len() < RECORDS {
        got.extend(follower.some(7).await);
        drop(follower);
        let last = got.last().map(Followable::offset).unwrap();
        follower = what
            .open(storage.as_ref(), &name, 0, FollowFrom::After(last))
            .await;
    }
    assert_eq!(got, what.stored(storage.as_ref(), &name, 0, RECORDS).await);
    // The last one was opened after the last record.
    follower.assert_quiet().await;
    commit_both(w.as_ref(), [1_000]).await;
    assert_eq!(followed_seqs(&follower.some(7).await), [1_000]);
}

/// A follower dropped after some journal records and opened again after the
/// last of them continues with the next: together they yield the partition,
/// no record missing and none twice.
pub async fn follower_resumed_after_an_offset_skips_and_repeats_nothing(
    make: StorageFactory,
    name: String,
) {
    resumed(make, name, Followed::Journal).await;
}

/// As [`follower_resumed_after_an_offset_skips_and_repeats_nothing`], for
/// outputs.
pub async fn outputs_follower_resumed_after_an_offset_skips_and_repeats_nothing(
    make: StorageFactory,
    name: String,
) {
    resumed(make, name, Followed::Outputs).await;
}

async fn committed_only(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;

    begin_both(w.as_ref(), 1..=2);
    sleep(SETTLE).await;
    follower.assert_quiet().await;
    w.abort().await.unwrap();
    follower.assert_quiet().await;

    commit_both(w.as_ref(), [3]).await;
    assert_eq!(followed_seqs(&follower.some(100).await), [3]);
    follower.assert_quiet().await;
}

/// A follower does not yield the journal records of a unit of work still
/// open, nor of an aborted one, and goes on with the next committed.
pub async fn follower_does_not_see_uncommitted_or_aborted_records(
    make: StorageFactory,
    name: String,
) {
    committed_only(make, name, Followed::Journal).await;
}

/// As [`follower_does_not_see_uncommitted_or_aborted_records`], for outputs.
pub async fn outputs_follower_does_not_see_uncommitted_or_aborted_records(
    make: StorageFactory,
    name: String,
) {
    committed_only(make, name, Followed::Outputs).await;
}

/// Followers of another instance, opened while a node owns the partition,
/// take nothing from it: its writer still commits, its source keeps the
/// partition and receives the next command.
pub async fn follower_does_not_fence_the_writer_or_take_commands(
    make: StorageFactory,
    name: String,
) {
    let (a, b) = (make().await, make().await);
    let source = joined(a.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    commit_both(w.as_ref(), [1]).await;
    Followed::Journal.stored(a.as_ref(), &name, 0, 1).await;
    Followed::Outputs.stored(a.as_ref(), &name, 0, 1).await;

    let mut journal = Followed::Journal
        .open(b.as_ref(), &name, 0, FollowFrom::End)
        .await;
    let mut outputs = Followed::Outputs
        .open(b.as_ref(), &name, 0, FollowFrom::End)
        .await;
    begin_both(w.as_ref(), [2]);
    w.commit(0).await.expect("the writer is not fenced");
    assert_eq!(followed_seqs(&journal.some(100).await), [2]);
    assert_eq!(followed_seqs(&outputs.some(100).await), [2]);

    let sink = a.command_sink(&name).unwrap();
    for n in 0..3 {
        let sent = sink.send("a", b"{}", &[]).await.unwrap();
        match next_event(source.as_ref()).await {
            ConsumerEvent::Command(c) => assert_eq!((c.partition, c.offset), sent),
            other => panic!("expected command {n}, got {other:?}"),
        }
    }
    w.begin().unwrap();
    w.commit(3).await.expect("the writer is still not fenced");
    let committed = a.reader().committed_offsets(&name, 1).await.unwrap();
    assert_eq!(committed, [Some(3)]);
}

async fn right_after_open(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    for seq in 1..=5 {
        let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;
        commit_both(w.as_ref(), [seq]).await;
        assert_eq!(followed_seqs(&follower.some(100).await), [seq]);
        what.stored(storage.as_ref(), &name, 0, seq as usize).await;
    }
    // Appended before the open, committed after it.
    begin_both(w.as_ref(), 6..=7);
    sleep(SETTLE).await;
    let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;
    w.commit(0).await.unwrap();
    let mut got = follower.some(100).await;
    if got.len() < 2 {
        got.extend(follower.some(100).await);
    }
    assert_eq!(followed_seqs(&got), [6, 7]);
}

/// A journal record committed as soon as a follower from the end is open is
/// delivered, although the follower was not waiting yet; so is one appended
/// before the follower was opened, in a unit of work committed after.
pub async fn record_committed_right_after_open_is_delivered(make: StorageFactory, name: String) {
    right_after_open(make, name, Followed::Journal).await;
}

/// As [`record_committed_right_after_open_is_delivered`], for outputs.
pub async fn outputs_follower_record_committed_right_after_open_is_delivered(
    make: StorageFactory,
    name: String,
) {
    right_after_open(make, name, Followed::Outputs).await;
}

async fn dropped_next(make: StorageFactory, name: String, what: Followed) {
    const RECORDS: usize = 200;
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;

    let write = commit_in_mixed_units(w.as_ref(), RECORDS as u64);
    let follow = async {
        let (mut got, mut dropped) = (Vec::new(), 0);
        for wait_ms in (0..5).cycle() {
            if got.len() >= RECORDS {
                break;
            }
            match timeout(Duration::from_millis(wait_ms), follower.next(3)).await {
                Ok(records) => got.extend(records.expect("next of a follower")),
                Err(_) => dropped += 1,
            }
        }
        (got, dropped)
    };
    let ((), (got, dropped)) = timeout(WAIT, async { tokio::join!(write, follow) })
        .await
        .expect("records not all followed within timeout");
    assert!(dropped > 0, "no call of next was dropped");
    assert_eq!(got, what.stored(storage.as_ref(), &name, 0, RECORDS).await);
    follower.assert_quiet().await;
}

/// Calls of [`JournalFollow::next`] given up after 0 to 4 ms, again and
/// again while records are committed, lose none and repeat none.
pub async fn dropped_next_loses_nothing(make: StorageFactory, name: String) {
    dropped_next(make, name, Followed::Journal).await;
}

/// As [`dropped_next_loses_nothing`], for outputs.
pub async fn outputs_follower_dropped_next_loses_nothing(make: StorageFactory, name: String) {
    dropped_next(make, name, Followed::Outputs).await;
}

async fn reopened(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let open = |from| what.open(storage.as_ref(), &name, 0, from);

    // On an empty partition, at its end and from its start.
    let at_end = open(FollowFrom::End).await.next_offset();
    let mut from_start = open(FollowFrom::After(-1)).await;
    let start = from_start.next_offset();
    commit_both(w.as_ref(), 1..=3).await;
    let stored = what.stored(storage.as_ref(), &name, 0, 3).await;
    let mut got = Vec::new();
    while got.len() < 3 {
        got.extend(from_start.some(100).await);
    }
    assert_eq!(got, stored);
    for from in [at_end - 1, start - 1, -1] {
        let mut follower = open(FollowFrom::After(from)).await;
        assert_eq!(follower.some(1).await, stored[..1], "after {from}");
    }

    // At the end of a partition with records, given up with nothing
    // returned; the records are committed while no follower is open.
    let mut follower = open(FollowFrom::End).await;
    let end = follower.next_offset();
    assert!(
        end > stored[2].offset(),
        "{end} is not past the last record"
    );
    let nothing = timeout(Duration::from_millis(50), follower.next(1)).await;
    assert!(nothing.is_err(), "{nothing:?}");
    assert_eq!(follower.next_offset(), end, "moved with nothing returned");
    drop(follower);
    commit_both(w.as_ref(), 4..=5).await;
    commit_both(w.as_ref(), 6..=8).await;
    let stored = what.stored(storage.as_ref(), &name, 0, 8).await;

    // Replaced after each batch, whatever it had received beyond that.
    let (mut next, mut got) = (end, Vec::new());
    while got.len() < 5 {
        let mut follower = open(FollowFrom::After(next - 1)).await;
        assert!(follower.next_offset() >= next);
        got.extend(follower.some(2).await);
        next = follower.next_offset();
        assert!(next > got[got.len() - 1].offset(), "{next} was returned");
        if let Some(following) = stored.get(3 + got.len()) {
            assert!(next <= following.offset(), "{next} skips a record");
        }
    }
    assert_eq!(got, stored[3..]);
}

/// A follower opened after the [`JournalFollow::next_offset`] of another,
/// less one, goes on exactly where that one was: one opened at the end that
/// returned nothing, one that returned some records, one on an empty
/// partition. After offset -1 is from the first record.
pub async fn follower_reopened_at_its_next_offset_misses_nothing(
    make: StorageFactory,
    name: String,
) {
    reopened(make, name, Followed::Journal).await;
}

/// As [`follower_reopened_at_its_next_offset_misses_nothing`], for outputs.
pub async fn outputs_follower_reopened_at_its_next_offset_misses_nothing(
    make: StorageFactory,
    name: String,
) {
    reopened(make, name, Followed::Outputs).await;
}

async fn max_zero(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, 1).await;
    let w = source.open_partition(0).await.unwrap();
    let mut follower = what.open(storage.as_ref(), &name, 0, FollowFrom::End).await;
    let res = timeout(WAIT, follower.next(0)).await.expect("no wait");
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    // The refusal does not end the follower.
    commit_both(w.as_ref(), [1]).await;
    assert_eq!(followed_seqs(&follower.some(1).await), [1]);
}

/// [`JournalFollow::next`] of at most 0 records is refused at once, and the
/// follower stays usable.
pub async fn follow_with_max_zero_is_refused(make: StorageFactory, name: String) {
    max_zero(make, name, Followed::Journal).await;
}

/// As [`follow_with_max_zero_is_refused`], for outputs.
pub async fn outputs_follower_with_max_zero_is_refused(make: StorageFactory, name: String) {
    max_zero(make, name, Followed::Outputs).await;
}

async fn missing(make: StorageFactory, name: String, what: Followed) {
    let storage = make().await;
    storage.ensure(&name, 2).await.unwrap();
    let absent = format!("{name}-missing");
    let nul = format!("{name}\0");
    for from in [FollowFrom::End, FollowFrom::After(0)] {
        for (agent_type, partition) in [(&absent, 0), (&name, 2), (&name, -1), (&nul, 0)] {
            let res = what
                .try_open(storage.as_ref(), agent_type, partition, from)
                .await;
            assert!(
                matches!(res, Err(StorageError::Config(_))),
                "{agent_type:?}/{partition} {from:?}: not Config"
            );
        }
    }
}

/// Following a journal partition that is not set up fails at the open.
pub async fn follow_of_a_missing_type_or_partition_is_refused(make: StorageFactory, name: String) {
    missing(make, name, Followed::Journal).await;
}

/// As [`follow_of_a_missing_type_or_partition_is_refused`], for outputs.
pub async fn outputs_follower_of_a_missing_type_or_partition_is_refused(
    make: StorageFactory,
    name: String,
) {
    missing(make, name, Followed::Outputs).await;
}

/// The agents whose outputs the paging cases interleave; the first is the
/// one asked for.
const PAGED: [&str; 3] = ["paged-a", "paged-b", "paged-c"];
/// The most calls a paging case makes before it gives up on the end.
const MAX_PAGES: usize = 2_000;

/// One writer per partition of `name`, which is set up with `partitions`.
struct Writers {
    // The writers go first: a writer may keep its source's membership alive.
    writers: Vec<Box<dyn PartitionWriter>>,
    _source: Box<dyn CommandSource>,
}

impl Writers {
    async fn open(storage: &dyn Storage, name: &str, partitions: i32) -> Writers {
        let source = joined(storage, name, partitions).await;
        let mut writers = Vec::new();
        for p in 0..partitions {
            writers.push(source.open_partition(p).await.expect("open_partition"));
        }
        Writers {
            writers,
            _source: source,
        }
    }

    /// Commits one unit of work per partition used, holding the outputs
    /// `(agent, seq)` in order, each on its agent's partition.
    async fn outputs(&self, outputs: &[(&str, u64)]) {
        let partitions = i32::try_from(self.writers.len()).expect("partitions");
        for (p, w) in (0..).zip(&self.writers) {
            let of_p: Vec<_> = outputs
                .iter()
                .filter(|(agent, _)| partition_for(agent, partitions) == p)
                .collect();
            if of_p.is_empty() {
                continue;
            }
            w.begin().expect("begin");
            for (agent, seq) in of_p {
                w.append_output(agent, &out(*seq, "json"))
                    .expect("append_output");
            }
            w.commit(0).await.expect("commit");
        }
    }

    /// Commits `count` dead letters to `partition`, at source offsets from
    /// `from`.
    async fn dead(&self, partition: i32, from: i64, count: i64) {
        let w = &self.writers[usize::try_from(partition).expect("partition")];
        w.begin().expect("begin");
        for offset in from..from + count {
            w.append_dead(&DeadRecord {
                partition,
                offset,
                key: Some(b"a".to_vec()),
                payload: format!("{partition}-{offset}").into_bytes(),
                headers: Vec::new(),
                reason: DeadReason::Misplaced,
                truncated: None,
            })
            .expect("append_dead");
        }
        w.commit(0).await.expect("commit");
    }
}

/// The outputs `from..from + count` of `asked`, each followed by one of each
/// other agent of [`PAGED`].
fn interleaved(from: u64, count: u64) -> Vec<(&'static str, u64)> {
    (from..from + count)
        .flat_map(|seq| PAGED.map(|agent| (agent, seq)))
        .collect()
}

/// Every output of `agent` as the store holds it, by
/// [`JournalRead::read_outputs`].
async fn stored_outputs(
    reader: &dyn JournalRead,
    name: &str,
    partitions: i32,
    agent: &str,
) -> Vec<OutputMessage> {
    let mut outputs = reader
        .read_outputs(name, partition_for(agent, partitions))
        .await
        .expect("read_outputs");
    outputs.retain(|o| o.agent_id == agent);
    outputs
}

/// Reads `agent`'s outputs from `cursor` until there are no more; returns
/// them with the last cursor.
async fn outputs_from(
    reader: &dyn JournalRead,
    name: &str,
    agent: &str,
    mut cursor: Option<String>,
    limit: usize,
    max_scan: usize,
) -> (Vec<OutputMessage>, String) {
    let mut outputs = Vec::new();
    for _ in 0..MAX_PAGES {
        let page = reader
            .read_agent_outputs(name, agent, cursor.as_deref(), limit, max_scan)
            .await
            .expect("read_agent_outputs");
        assert!(page.items.len() <= limit, "{page:?}");
        outputs.extend(page.items);
        if !page.more {
            return (outputs, page.next);
        }
        cursor = Some(page.next);
    }
    panic!("no end after {MAX_PAGES} pages");
}

/// As [`outputs_from`], for dead letters.
async fn dead_from(
    reader: &dyn JournalRead,
    name: &str,
    mut cursor: Option<String>,
    limit: usize,
) -> (Vec<DeadRecord>, String) {
    let mut dead = Vec::new();
    for _ in 0..MAX_PAGES {
        let page = reader
            .read_dead_page(name, cursor.as_deref(), limit)
            .await
            .expect("read_dead_page");
        assert!(page.items.len() <= limit, "{page:?}");
        dead.extend(page.items);
        if !page.more {
            return (dead, page.next);
        }
        cursor = Some(page.next);
    }
    panic!("no end after {MAX_PAGES} pages");
}

/// Pages of one agent's outputs, read until [`Page::more`] is `false`, are
/// that agent's outputs in order, whatever other agents' lie between.
pub async fn agent_outputs_page_through_equals_the_agents_outputs(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 1).await;
    for unit in 0..10 {
        writers.outputs(&interleaved(unit * 25, 25)).await;
    }
    let reader = storage.reader();
    let want = stored_outputs(reader.as_ref(), &name, 1, PAGED[0]).await;
    assert_eq!(want.len(), 250);
    let (got, _) = outputs_from(reader.as_ref(), &name, PAGED[0], None, 100, 10_000).await;
    assert_eq!(got, want);
}

/// With a `max_scan` smaller than what lies between an agent's outputs,
/// repeated calls still end with every one of them.
pub async fn agent_outputs_bounded_scan_makes_progress(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 1).await;
    let others: Vec<(&str, u64)> = (0..45).map(|seq| (PAGED[1], seq)).collect();
    for seq in 0..3 {
        writers.outputs(&others).await;
        writers.outputs(&[(PAGED[0], seq)]).await;
    }
    writers.outputs(&others).await;
    let reader = storage.reader();
    let want = stored_outputs(reader.as_ref(), &name, 1, PAGED[0]).await;
    assert_eq!(want.len(), 3);
    let (got, _) = outputs_from(reader.as_ref(), &name, PAGED[0], None, 2, 10).await;
    assert_eq!(got, want);
}

/// The cursor of a read that reached the end returns, later, what was
/// committed since and nothing else; also after a page that filled its limit
/// exactly at the end. Over three partitions.
pub async fn agent_outputs_cursor_survives_new_outputs(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 3).await;
    writers.outputs(&interleaved(0, 4)).await;
    let reader = storage.reader();
    for agent in PAGED {
        let want = stored_outputs(reader.as_ref(), &name, 3, agent).await;
        assert_eq!(want.len(), 4);
        for limit in [3, 4, 5] {
            let (got, _) = outputs_from(reader.as_ref(), &name, agent, None, limit, 10_000).await;
            assert_eq!(got, want, "{agent} in pages of {limit}");
        }
    }
    let (_, next) = outputs_from(reader.as_ref(), &name, PAGED[0], None, 100, 10_000).await;
    let (none, next) =
        outputs_from(reader.as_ref(), &name, PAGED[0], Some(next), 100, 10_000).await;
    assert_eq!(none, []);

    writers.outputs(&interleaved(4, 3)).await;
    let want = stored_outputs(reader.as_ref(), &name, 3, PAGED[0]).await;
    let (got, _) = outputs_from(reader.as_ref(), &name, PAGED[0], Some(next), 100, 10_000).await;
    assert_eq!(got, want[4..]);
}

/// An agent with no outputs has an empty listing, on a partition with no
/// records and on one with other agents'; an agent type that is not set up,
/// and U+0000 in a name, are refused.
pub async fn agent_outputs_of_an_unknown_agent_is_empty(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 1).await;
    let reader = storage.reader();
    for _ in 0..2 {
        let (got, next) = outputs_from(reader.as_ref(), &name, "nobody", None, 10, 10_000).await;
        assert_eq!(got, []);
        let (got, _) = outputs_from(reader.as_ref(), &name, "nobody", Some(next), 10, 10_000).await;
        assert_eq!(got, []);
        writers.outputs(&interleaved(0, 2)).await;
    }
    let absent = format!("{name}-missing");
    let nul = format!("{name}\0");
    for (agent_type, agent) in [(&absent, "a"), (&nul, "a"), (&name, "a\0")] {
        let res = reader
            .read_agent_outputs(agent_type, agent, None, 10, 10)
            .await;
        assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    }
    for agent_type in [&absent, &nul] {
        let res = reader.read_dead_page(agent_type, None, 10).await;
        assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    }
}

/// A cursor that does not parse, one of the other listing included, is
/// [`StorageError::Config`], and the error does not repeat it.
pub async fn bad_cursor_is_refused(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 2).await;
    writers.outputs(&interleaved(0, 1)).await;
    let reader = storage.reader();
    let (_, outputs) = outputs_from(reader.as_ref(), &name, PAGED[0], None, 10, 10_000).await;
    let (_, dead) = dead_from(reader.as_ref(), &name, None, 10).await;

    let junk = [
        "",
        "0",
        "nonsense-secret",
        "o",
        "s",
        "d",
        "o-1",
        "s-1,-1",
        "d-1,0",
    ];
    for bad in junk.into_iter().chain([dead.as_str()]) {
        let err = reader
            .read_agent_outputs(&name, PAGED[0], Some(bad), 10, 10)
            .await
            .expect_err("outputs cursor accepted");
        assert!(matches!(err, StorageError::Config(_)), "{bad:?}: {err}");
        assert!(!err.to_string().contains("secret"), "{err}");
    }
    for bad in junk.into_iter().chain([outputs.as_str(), "d0", "d0,0,0"]) {
        let err = reader
            .read_dead_page(&name, Some(bad), 10)
            .await
            .expect_err("dead cursor accepted");
        assert!(matches!(err, StorageError::Config(_)), "{bad:?}: {err}");
        assert!(!err.to_string().contains("secret"), "{err}");
    }
}

/// Pages of dead letters, read until [`Page::more`] is `false`, are what
/// [`JournalRead::read_dead`] returns, over three partitions.
pub async fn dead_page_through_equals_read_dead(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 3).await;
    for (partition, count) in [(0, 5), (1, 1), (2, 4)] {
        writers.dead(partition, 0, count).await;
    }
    let reader = storage.reader();
    let want = reader.read_dead(&name).await.expect("read_dead");
    assert_eq!(want.len(), 10);
    for limit in [2, 5, 100] {
        let (got, _) = dead_from(reader.as_ref(), &name, None, limit).await;
        assert_eq!(got, want, "in pages of {limit}");
    }
}

/// A later call with the cursor of a finished listing returns the dead
/// letters committed since, also those of a partition before the last one
/// listed.
pub async fn dead_page_cursor_survives_new_dead_letters(make: StorageFactory, name: String) {
    let storage = make().await;
    let writers = Writers::open(storage.as_ref(), &name, 3).await;
    let reader = storage.reader();
    let (none, next) = dead_from(reader.as_ref(), &name, None, 2).await;
    assert_eq!(none, []);
    writers.dead(1, 0, 3).await;
    let (first, next) = dead_from(reader.as_ref(), &name, Some(next), 2).await;
    assert_eq!(first, reader.read_dead(&name).await.expect("read_dead"));

    writers.dead(2, 10, 2).await;
    writers.dead(0, 20, 1).await;
    let (new, next) = dead_from(reader.as_ref(), &name, Some(next), 2).await;
    let at: Vec<_> = new.iter().map(|d| (d.partition, d.offset)).collect();
    assert_eq!(at, [(0, 20), (2, 10), (2, 11)]);
    let (none, _) = dead_from(reader.as_ref(), &name, Some(next), 2).await;
    assert_eq!(none, []);
}

/// A `limit` or `max_scan` of 0 is [`StorageError::Config`].
pub async fn page_limit_zero_is_refused(make: StorageFactory, name: String) {
    let storage = make().await;
    storage.ensure(&name, 1).await.expect("ensure");
    let reader = storage.reader();
    for (limit, max_scan) in [(0, 10), (10, 0)] {
        let res = reader
            .read_agent_outputs(&name, "a", None, limit, max_scan)
            .await;
        assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    }
    let res = reader.read_dead_page(&name, None, 0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}

/// A new random agent key.
fn new_key() -> AgentKey {
    AgentKey::generate().expect("generate a key")
}

/// The committed keys of partition `partition` of `name`, read through `storage`.
async fn keys_of(storage: &dyn Storage, name: &str, partition: i32) -> AgentKeys {
    storage
        .keys()
        .load(name, partition)
        .await
        .expect("load keys")
}

/// Commits one unit of work that puts `key` as the key of `agent_id`.
async fn commit_key(w: &dyn PartitionWriter, agent_id: &str, key: &AgentKey) {
    w.begin().expect("begin");
    w.put_key(agent_id, key).expect("put_key");
    w.commit(0).await.expect("commit");
}

/// A key put in a committed unit of work is loaded, through this storage
/// instance and through another; nothing else is.
pub async fn key_put_in_a_committed_unit_is_loaded(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    assert!(keys_of(storage.as_ref(), &name, 0).await.is_empty());

    let k = new_key();
    commit_key(w.as_ref(), "a", &k).await;
    let keys = keys_of(storage.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("a"), Some(&k));
    let other = make().await;
    assert_eq!(keys_of(other.as_ref(), &name, 0).await.get("a"), Some(&k));
}

/// A key put in a unit of work that is aborted is not loaded; the writer
/// then commits keys as usual.
pub async fn key_put_then_abort_is_not_loaded(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    w.put_key("a", &new_key()).unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    assert!(keys_of(storage.as_ref(), &name, 0).await.is_empty());

    let k = new_key();
    commit_key(w.as_ref(), "b", &k).await;
    let keys = keys_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("b"), Some(&k));
}

/// A committed delete removes the agent's key and no other; deleting a key
/// that does not exist commits; a put then a delete in one unit of work
/// leaves no key.
pub async fn key_delete_removes_it(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let kb = new_key();
    commit_key(w.as_ref(), "a", &new_key()).await;
    commit_key(w.as_ref(), "b", &kb).await;

    w.begin().unwrap();
    w.delete_key("a").unwrap();
    w.commit(0).await.unwrap();
    let keys = keys_of(make().await.as_ref(), &name, 0).await;
    assert!(!keys.contains_key("a"), "{keys:?}");
    assert_eq!(keys.get("b"), Some(&kb));

    w.begin().unwrap();
    w.delete_key("a").unwrap();
    w.delete_key("never-had-one").unwrap();
    w.commit(0).await.expect("delete of an absent key");

    w.begin().unwrap();
    w.put_key("c", &new_key()).unwrap();
    w.delete_key("c").unwrap();
    w.commit(0).await.unwrap();
    let keys = keys_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("b"), Some(&kb));
}

/// A put replaces the agent's key, in a later unit of work and within one
/// (the later put wins); a delete then a put in one unit leaves the put.
pub async fn key_put_replaces_the_agents_key(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let (k1, k2) = (new_key(), new_key());
    commit_key(w.as_ref(), "a", &k1).await;
    commit_key(w.as_ref(), "a", &k2).await;
    let keys = keys_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("a"), Some(&k2));

    let (k3, k4) = (new_key(), new_key());
    w.begin().unwrap();
    w.put_key("a", &k3).unwrap();
    w.put_key("a", &k4).unwrap();
    w.commit(0).await.unwrap();
    assert_eq!(
        keys_of(make().await.as_ref(), &name, 0).await.get("a"),
        Some(&k4)
    );

    let k5 = new_key();
    w.begin().unwrap();
    w.delete_key("a").unwrap();
    w.put_key("a", &k5).unwrap();
    w.commit(0).await.unwrap();
    assert_eq!(
        keys_of(make().await.as_ref(), &name, 0).await.get("a"),
        Some(&k5)
    );
}

/// Keys belong to a partition: a key put on one is not loaded from another,
/// the same agent id has a key of its own on each, and a delete on one
/// leaves the other's.
pub async fn keys_are_per_partition(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w0 = source.open_partition(0).await.unwrap();
    let w1 = source.open_partition(1).await.unwrap();
    let (k0, k1) = (new_key(), new_key());
    commit_key(w0.as_ref(), "a", &k0).await;
    assert!(keys_of(storage.as_ref(), &name, 1).await.is_empty());

    commit_key(w1.as_ref(), "a", &k1).await;
    assert_eq!(
        keys_of(storage.as_ref(), &name, 0).await.get("a"),
        Some(&k0)
    );
    assert_eq!(
        keys_of(storage.as_ref(), &name, 1).await.get("a"),
        Some(&k1)
    );

    w0.begin().unwrap();
    w0.delete_key("a").unwrap();
    w0.commit(0).await.unwrap();
    assert!(keys_of(storage.as_ref(), &name, 0).await.is_empty());
    assert_eq!(
        keys_of(storage.as_ref(), &name, 1).await.get("a"),
        Some(&k1)
    );
}

/// A key put by a writer that is fenced before its commit never appears,
/// to this storage instance or another; the new writer's key does.
pub async fn fenced_writers_key_write_never_appears(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w1 = source.open_partition(0).await.unwrap();
    w1.begin().unwrap();
    w1.put_key("a", &new_key()).unwrap();
    sleep(SETTLE).await;

    let w2 = source.open_partition(0).await.unwrap();
    let res = w1.commit(0).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    assert!(keys_of(storage.as_ref(), &name, 0).await.is_empty());
    assert!(keys_of(make().await.as_ref(), &name, 0).await.is_empty());
    let res = w1.put_key("a", &new_key());
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");

    let k = new_key();
    commit_key(w2.as_ref(), "a", &k).await;
    let keys = keys_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("a"), Some(&k));
}

/// A key delete and an [`PartitionWriter::erase_commands`] of a writer
/// that is fenced before its commit change nothing: the agent's key still
/// loads and its commands read back unchanged, through another instance.
/// Holds whatever the backend's `erase_commands` contract.
pub async fn fenced_writers_key_delete_and_erase_change_nothing(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let before = send_commands_of_a_and_b(storage.as_ref(), &name).await;
    let w1 = source.open_partition(0).await.unwrap();
    let k = new_key();
    commit_key(w1.as_ref(), "a", &k).await;

    w1.begin().unwrap();
    w1.delete_key("a").unwrap();
    w1.erase_commands("a").unwrap();
    sleep(SETTLE).await;
    let w2 = source.open_partition(0).await.unwrap();
    let res = w1.commit(0).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");

    let observer = make().await;
    let keys = keys_of(observer.as_ref(), &name, 0).await;
    assert_eq!(keys.len(), 1, "{keys:?}");
    assert_eq!(keys.get("a"), Some(&k), "a fenced writer deleted the key");
    assert_eq!(
        commands_of(observer.as_ref(), &name, 0).await,
        before,
        "a fenced writer changed the commands"
    );

    // The new writer still commits, and the key is untouched by it.
    commit_journal(w2.as_ref(), [1], 0).await;
    assert_eq!(
        keys_of(observer.as_ref(), &name, 0).await.get("a"),
        Some(&k)
    );
}

/// A key and a journal record put in one unit of work are invisible until
/// its commit, and visible together once it returns.
pub async fn key_and_journal_commit_together(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let observer = make().await;
    let reader = observer.reader();
    let k = new_key();

    w.begin().unwrap();
    w.put_key(AGENT, &k).unwrap();
    w.append_journal(&env(1)).unwrap();
    sleep(SETTLE).await;
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    assert!(keys_of(observer.as_ref(), &name, 0).await.is_empty());

    w.commit(0).await.unwrap();
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1]
    );
    assert_eq!(
        keys_of(observer.as_ref(), &name, 0).await.get(AGENT),
        Some(&k)
    );
}

/// Partitions of the agent types of the snapshot cases.
const SNAPSHOT_PARTITIONS: i32 = 2;

/// A snapshot record at `next_seq` whose payload is `payload`.
fn snap(next_seq: u64, payload: &[u8]) -> SnapshotRecord {
    SnapshotRecord {
        next_seq,
        schema_version: 1,
        format: SNAPSHOT_FORMAT,
        erased: false,
        key_id: None,
        encryption: None,
        payload: payload.to_vec(),
        blob: None,
    }
}

/// The committed snapshots and watermark of partition `partition` of
/// `name`, read through `storage`, the snapshots sorted by agent id.
async fn snapshots_of(storage: &dyn Storage, name: &str, partition: i32) -> PartitionSnapshots {
    let mut loaded = storage
        .snapshots()
        .load(name, partition)
        .await
        .expect("load snapshots");
    loaded.snapshots.sort_by(|a, b| a.0.cmp(&b.0));
    loaded
}

/// Commits one unit of work that puts the snapshot `record` of `agent_id`.
async fn commit_snapshot(w: &dyn PartitionWriter, agent_id: &str, record: &SnapshotRecord) {
    w.begin().expect("begin");
    w.put_snapshot(agent_id, record).expect("put_snapshot");
    w.commit(0).await.expect("commit");
}

/// A snapshot put in a committed unit of work is loaded, through this
/// storage instance and through another; nothing else is.
pub async fn snapshot_put_in_a_committed_unit_is_loaded(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    assert!(
        snapshots_of(storage.as_ref(), &name, 0)
            .await
            .snapshots
            .is_empty()
    );

    let r = snap(7, b"state-a");
    commit_snapshot(w.as_ref(), "a", &r).await;
    let loaded = snapshots_of(storage.as_ref(), &name, 0).await;
    assert_eq!(loaded.snapshots, [("a".to_string(), r.clone())]);
    assert_eq!(loaded.watermark, None);
    let other = make().await;
    assert_eq!(
        snapshots_of(other.as_ref(), &name, 0).await.snapshots,
        [("a".to_string(), r)]
    );
}

/// The later snapshot of an agent replaces the earlier, across two units of
/// work and within one; other agents' snapshots stay.
pub async fn latest_snapshot_of_an_agent_wins(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let other = snap(1, b"b");
    commit_snapshot(w.as_ref(), "b", &other).await;
    commit_snapshot(w.as_ref(), "a", &snap(2, b"first")).await;
    commit_snapshot(w.as_ref(), "a", &snap(5, b"second")).await;
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(
        loaded.snapshots,
        [
            ("a".to_string(), snap(5, b"second")),
            ("b".to_string(), other.clone())
        ]
    );

    w.begin().unwrap();
    w.put_snapshot("a", &snap(8, b"third")).unwrap();
    w.put_snapshot("a", &snap(9, b"fourth")).unwrap();
    w.commit(0).await.unwrap();
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(
        loaded.snapshots,
        [
            ("a".to_string(), snap(9, b"fourth")),
            ("b".to_string(), other)
        ]
    );
}

/// The watermark round-trips, and a lower value than the last is accepted
/// and loaded; the last put of a unit of work wins.
pub async fn watermark_round_trips_and_may_move_backwards(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    for (put, want) in [(40, 40), (10, 10)] {
        w.begin().unwrap();
        w.put_watermark(put).unwrap();
        w.commit(0).await.unwrap();
        let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
        assert_eq!(loaded.watermark, Some(want));
        assert!(loaded.snapshots.is_empty(), "{loaded:?}");
    }

    w.begin().unwrap();
    w.put_watermark(70).unwrap();
    w.put_watermark(20).unwrap();
    w.commit(0).await.unwrap();
    assert_eq!(
        snapshots_of(make().await.as_ref(), &name, 0)
            .await
            .watermark,
        Some(20)
    );
}

/// A snapshot and a watermark put in a unit of work that is aborted are not
/// loaded; the writer then commits as usual.
pub async fn aborted_unit_writes_no_snapshot_and_no_watermark(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    commit_snapshot(w.as_ref(), "kept", &snap(1, b"kept")).await;
    w.begin().unwrap();
    w.put_snapshot("a", &snap(3, b"x")).unwrap();
    w.put_snapshot("kept", &snap(9, b"replaced")).unwrap();
    w.put_watermark(99).unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    let loaded = snapshots_of(storage.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, None);
    assert_eq!(loaded.snapshots, [("kept".to_string(), snap(1, b"kept"))]);

    commit_snapshot(w.as_ref(), "b", &snap(2, b"b")).await;
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(loaded.snapshots.len(), 2, "{loaded:?}");
}

/// A snapshot and a watermark put by a writer that is fenced before its
/// commit never appear, to this storage instance or another; the new
/// writer's do.
pub async fn fenced_writers_snapshot_and_watermark_never_appear(
    make: StorageFactory,
    name: String,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w1 = source.open_partition(0).await.unwrap();
    commit_snapshot(w1.as_ref(), "kept", &snap(1, b"kept")).await;
    let before = snapshots_of(storage.as_ref(), &name, 0).await;

    w1.begin().unwrap();
    w1.put_snapshot("a", &snap(4, b"x")).unwrap();
    w1.put_snapshot("kept", &snap(8, b"replaced")).unwrap();
    w1.put_watermark(55).unwrap();
    sleep(SETTLE).await;
    let w2 = source.open_partition(0).await.unwrap();
    let res = w1.commit(0).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    assert_eq!(snapshots_of(storage.as_ref(), &name, 0).await, before);
    assert_eq!(snapshots_of(make().await.as_ref(), &name, 0).await, before);
    let res = w1.put_snapshot("a", &snap(4, b"x"));
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");

    commit_snapshot(w2.as_ref(), "b", &snap(2, b"b")).await;
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, None);
    assert_eq!(loaded.snapshots.len(), 2, "{loaded:?}");
}

/// An empty partition has no watermark and no snapshots.
pub async fn load_of_an_empty_partition_is_empty(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let _w = source.open_partition(0).await.unwrap();
    let loaded = snapshots_of(storage.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, None);
    assert!(loaded.snapshots.is_empty(), "{loaded:?}");
}

/// Snapshots and watermarks belong to a partition: those put on one are not
/// loaded from another, and the same agent id has a snapshot of its own on
/// each.
pub async fn snapshots_are_per_partition(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w0 = source.open_partition(0).await.unwrap();
    let w1 = source.open_partition(1).await.unwrap();
    w0.begin().unwrap();
    w0.put_snapshot("a", &snap(1, b"zero")).unwrap();
    w0.put_watermark(10).unwrap();
    w0.commit(0).await.unwrap();
    let loaded = snapshots_of(storage.as_ref(), &name, 1).await;
    assert_eq!(loaded.watermark, None);
    assert!(loaded.snapshots.is_empty(), "{loaded:?}");

    w1.begin().unwrap();
    w1.put_snapshot("a", &snap(2, b"one")).unwrap();
    w1.put_watermark(20).unwrap();
    w1.commit(0).await.unwrap();
    let p0 = snapshots_of(storage.as_ref(), &name, 0).await;
    let p1 = snapshots_of(storage.as_ref(), &name, 1).await;
    assert_eq!(p0.watermark, Some(10));
    assert_eq!(p0.snapshots, [("a".to_string(), snap(1, b"zero"))]);
    assert_eq!(p1.watermark, Some(20));
    assert_eq!(p1.snapshots, [("a".to_string(), snap(2, b"one"))]);
}

/// A snapshot, a watermark and a journal record put in one unit of work are
/// invisible until its commit, and visible together once it returns.
pub async fn snapshot_and_journal_commit_together(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let observer = make().await;
    let reader = observer.reader();
    let r = snap(1, b"state");

    w.begin().unwrap();
    w.put_snapshot(AGENT, &r).unwrap();
    w.put_watermark(0).unwrap();
    w.append_journal(&env(1)).unwrap();
    sleep(SETTLE).await;
    assert!(reader.read_partition(&name, 0, 0).await.unwrap().is_empty());
    let loaded = snapshots_of(observer.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, None);
    assert!(loaded.snapshots.is_empty(), "{loaded:?}");

    w.commit(0).await.unwrap();
    assert_eq!(
        seqs(&reader.read_partition(&name, 0, 0).await.unwrap()),
        [1]
    );
    let loaded = snapshots_of(observer.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, Some(0));
    assert_eq!(loaded.snapshots, [(AGENT.to_string(), r)]);
}

/// Agent ids holding quotes, SQL, a newline and non-ASCII characters, the
/// empty id and the id `truso-watermark` round-trip byte-equal and none is
/// mistaken for the watermark, which is written too.
pub async fn hostile_agent_ids_round_trip_and_are_not_the_watermark(
    make: StorageFactory,
    name: String,
) {
    const HOSTILE: &str = "it's \"q\"; DROP TABLE t; -- 100% \\ \n zażółć 日本 _%";
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let ids = [HOSTILE, "", "truso-watermark"];
    w.begin().unwrap();
    for (i, id) in ids.iter().enumerate() {
        w.put_snapshot(id, &snap(i as u64 + 1, id.as_bytes()))
            .unwrap();
    }
    w.put_watermark(33).unwrap();
    w.commit(0).await.unwrap();

    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, Some(33));
    let mut want: Vec<(String, SnapshotRecord)> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| (id.to_string(), snap(i as u64 + 1, id.as_bytes())))
        .collect();
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(loaded.snapshots, want);
}

/// An agent id holding U+0000 is refused with [`StorageError::Config`], and
/// nothing is stored.
pub async fn snapshot_for_an_agent_id_with_nul_is_refused(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    let res = w.put_snapshot("a\0b", &snap(1, b"x"));
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = w.put_snapshot("\0truso-watermark", &snap(1, b"x"));
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    w.commit(0).await.unwrap();
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, None);
    assert!(loaded.snapshots.is_empty(), "{loaded:?}");
}

/// A snapshot with a payload of 1 MiB, or of 8 KiB under
/// [`Storage::max_record_bytes`] if that is smaller (the room for the key
/// and the record's own fields), round-trips byte-equal.
pub async fn large_snapshot_payload_round_trips(make: StorageFactory, name: String) {
    let storage = make().await;
    let len = (1024 * 1024).min(storage.max_record_bytes().saturating_sub(8192));
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let r = snap(3, &payload);
    commit_snapshot(w.as_ref(), "big", &r).await;
    let loaded = snapshots_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(loaded.snapshots, [("big".to_string(), r)]);
}

/// Scans partition `partition` of `name` in pages of `max` up to the first
/// one that is shorter; returns the watermark and the pages. Panics if a
/// page is longer than `max` or the page after the last is not empty.
async fn scan_of(
    storage: &dyn Storage,
    name: &str,
    partition: i32,
    max: usize,
) -> (Option<i64>, Vec<Vec<(String, SnapshotRecord)>>) {
    let mut scan = storage
        .snapshots()
        .scan(name, partition)
        .await
        .expect("scan");
    let mut pages = Vec::new();
    loop {
        let page = timeout(WAIT, scan.next_page(max))
            .await
            .expect("page within timeout")
            .expect("next_page");
        assert!(page.len() <= max, "{} entries, max {max}", page.len());
        let last = page.len() < max;
        pages.push(page);
        if last {
            break;
        }
    }
    let after = timeout(WAIT, scan.next_page(max))
        .await
        .expect("page after the last within timeout")
        .expect("page after the last");
    assert!(after.is_empty(), "{after:?} after the last page");
    (scan.watermark(), pages)
}

/// The entries of `pages` by agent id; panics if an agent comes twice.
fn by_agent(pages: Vec<Vec<(String, SnapshotRecord)>>) -> BTreeMap<String, SnapshotRecord> {
    let mut agents = BTreeMap::new();
    for (agent_id, record) in pages.into_iter().flatten() {
        assert!(
            agents.insert(agent_id.clone(), record).is_none(),
            "{agent_id:?} came twice"
        );
    }
    agents
}

/// The id of agent `i` of the scan cases: the empty id, and ids whose order
/// differs between a language's collation and their bytes, so that a backend
/// paging by agent id must use one order throughout.
fn scan_agent(i: u64) -> String {
    match i % 5 {
        0 if i == 0 => String::new(),
        0 => format!("a-{i}"),
        1 => format!("B-{i}"),
        2 => format!("ż/%-{i}"),
        3 => format!("{i}"),
        _ => format!("_c{i}"),
    }
}

/// Over all pages a scan returns the latest snapshot of each agent once, and
/// the last watermark, as `load` does.
pub async fn scan_returns_each_agents_latest_snapshot_once(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..25 {
        w.put_snapshot(&scan_agent(i), &snap(1, format!("first-{i}").as_bytes()))
            .unwrap();
    }
    w.put_watermark(10).unwrap();
    w.commit(0).await.unwrap();
    w.begin().unwrap();
    for i in (0..25).step_by(5) {
        w.put_snapshot(&scan_agent(i), &snap(2, format!("second-{i}").as_bytes()))
            .unwrap();
    }
    w.put_watermark(20).unwrap();
    w.commit(0).await.unwrap();

    let loaded = snapshots_of(storage.as_ref(), &name, 0).await;
    assert_eq!(loaded.watermark, Some(20));
    let want: BTreeMap<String, SnapshotRecord> = loaded.snapshots.into_iter().collect();
    assert_eq!(want.len(), 25);
    assert_eq!(want.values().filter(|r| r.next_seq == 2).count(), 5);

    let (watermark, pages) = scan_of(make().await.as_ref(), &name, 0, 10).await;
    assert_eq!(watermark, loaded.watermark);
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [10, 10, 5]);
    assert_eq!(by_agent(pages), want);
    // A last page that is full is followed by an empty one.
    let (_, pages) = scan_of(storage.as_ref(), &name, 0, 5).await;
    assert_eq!(
        pages.iter().map(Vec::len).collect::<Vec<_>>(),
        [5, 5, 5, 5, 5, 0]
    );
    assert_eq!(by_agent(pages), want);
}

/// A scan of an empty partition has no watermark and an empty first page.
pub async fn scan_of_an_empty_partition_is_empty(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let _w = source.open_partition(0).await.unwrap();
    let (watermark, pages) = scan_of(storage.as_ref(), &name, 0, 10).await;
    assert_eq!(watermark, None);
    assert_eq!(pages, [Vec::new()]);
}

/// Snapshots and watermarks of an aborted unit of work, and of a writer
/// fenced before its commit, are not scanned; the ones they would have
/// replaced are.
pub async fn scan_skips_aborted_and_fenced_snapshots(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w1 = source.open_partition(0).await.unwrap();
    w1.begin().unwrap();
    w1.put_snapshot("kept", &snap(1, b"kept")).unwrap();
    w1.put_watermark(5).unwrap();
    w1.commit(0).await.unwrap();

    w1.begin().unwrap();
    w1.put_snapshot("aborted", &snap(3, b"x")).unwrap();
    w1.put_snapshot("kept", &snap(8, b"aborted")).unwrap();
    w1.put_watermark(98).unwrap();
    sleep(SETTLE).await;
    w1.abort().await.unwrap();

    w1.begin().unwrap();
    w1.put_snapshot("fenced", &snap(4, b"x")).unwrap();
    w1.put_snapshot("kept", &snap(9, b"fenced")).unwrap();
    w1.put_watermark(99).unwrap();
    sleep(SETTLE).await;
    let _w2 = source.open_partition(0).await.unwrap();
    let res = w1.commit(0).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");

    let (watermark, pages) = scan_of(make().await.as_ref(), &name, 0, 10).await;
    assert_eq!(watermark, Some(5));
    assert_eq!(pages, [[("kept".to_string(), snap(1, b"kept"))]]);
}

/// A scan returns the snapshots and watermark of its partition only.
pub async fn scan_is_per_partition(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    for (p, payload) in [(0, b"zero"), (1, b"one!")] {
        let w = source.open_partition(p).await.unwrap();
        w.begin().unwrap();
        w.put_snapshot("a", &snap(1, payload)).unwrap();
        w.put_watermark(10 + i64::from(p)).unwrap();
        w.commit(0).await.unwrap();
    }
    for (p, payload) in [(0, b"zero"), (1, b"one!")] {
        let (watermark, pages) = scan_of(storage.as_ref(), &name, p, 10).await;
        assert_eq!(watermark, Some(10 + i64::from(p)));
        assert_eq!(pages, [[("a".to_string(), snap(1, payload))]]);
    }
}

/// Pages of one entry cover every agent; a page of none is refused with
/// [`StorageError::Config`] and moves nothing.
pub async fn scan_page_of_one_works_and_zero_is_refused(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..7 {
        w.put_snapshot(&scan_agent(i), &snap(i, b"x")).unwrap();
    }
    w.commit(0).await.unwrap();
    let (_, pages) = scan_of(storage.as_ref(), &name, 0, 1).await;
    assert_eq!(pages.len(), 8);
    assert_eq!(by_agent(pages).len(), 7);

    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();
    let res = scan.next_page(0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    assert_eq!(scan.next_page(10).await.unwrap().len(), 7);
    let res = scan.next_page(0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}

/// The heads of a scan are those of the snapshots its pages return, however
/// the two are taken in turn; a page of no heads is refused with
/// [`StorageError::Config`] and moves nothing.
pub async fn scan_heads_are_those_of_the_snapshots(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..12 {
        w.put_snapshot(&scan_agent(i), &snap(1, b"first")).unwrap();
    }
    w.commit(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..6 {
        let record = match i {
            0 => SnapshotRecord::erased_marker(40, 3),
            i => SnapshotRecord {
                key_id: Some(format!("key-{i}")),
                schema_version: 7,
                ..snap(20 + i, b"second")
            },
        };
        w.put_snapshot(&scan_agent(i), &record).unwrap();
    }
    w.commit(0).await.unwrap();

    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();
    let res = scan.next_heads(0).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let (mut heads, mut records) = (Vec::new(), Vec::new());
    for want in [5, 5, 2, 0] {
        let page = timeout(WAIT, scan.next_heads(5)).await.expect("heads");
        let page = page.unwrap();
        assert_eq!(page.len(), want);
        heads.extend(page);
        let page = timeout(WAIT, scan.next_page(5)).await.expect("page");
        records.extend(page.unwrap());
    }
    let records = by_agent(vec![records]);
    assert_eq!(records.len(), 12);
    assert_eq!(heads.len(), 12);
    let heads: BTreeMap<_, _> = heads.into_iter().collect();
    let want: BTreeMap<_, _> = (records.iter())
        .map(|(agent_id, record)| (agent_id.clone(), record.head()))
        .collect();
    assert_eq!(heads, want);
}

/// A scan rewound before its first page, in the middle or after its last page
/// returns every snapshot once from there on, and gives no head again.
pub async fn rewound_scan_returns_every_snapshot_again(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..12 {
        w.put_snapshot(&scan_agent(i), &snap(i, b"x")).unwrap();
    }
    w.commit(0).await.unwrap();

    let mut scan = storage.snapshots().scan(&name, 0).await.unwrap();
    assert_eq!(scan.next_heads(100).await.unwrap().len(), 12);
    // How many pages of 5 are taken before the rewind.
    for before in [0, 1, 2, 3, 4] {
        for _ in 0..before {
            let page = timeout(WAIT, scan.next_page(5)).await.expect("page");
            page.unwrap();
        }
        scan.rewind();
        let mut pages = Vec::new();
        for _ in 0..3 {
            let page = timeout(WAIT, scan.next_page(5)).await.expect("page");
            pages.push(page.unwrap());
        }
        assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [5, 5, 2]);
        assert_eq!(by_agent(pages).len(), 12, "after {before} pages");
        scan.rewind();
    }
    assert!(scan.next_heads(100).await.unwrap().is_empty());
}

/// A scan leaves nothing behind that another would see: a second one, of
/// the same [`crate::SnapshotRead`], returns the same.
pub async fn two_scans_of_one_partition_agree(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, SNAPSHOT_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    for i in 0..12 {
        w.put_snapshot(&scan_agent(i), &snap(i, b"x")).unwrap();
    }
    w.put_watermark(3).unwrap();
    w.commit(0).await.unwrap();

    let snapshots = storage.snapshots();
    let mut seen = Vec::new();
    for max in [5, 100] {
        let mut scan = snapshots.scan(&name, 0).await.unwrap();
        let mut pages = Vec::new();
        loop {
            let page = scan.next_page(max).await.unwrap();
            if page.is_empty() {
                break;
            }
            pages.push(page);
        }
        seen.push((scan.watermark(), by_agent(pages)));
    }
    assert_eq!(seen[0].0, Some(3));
    assert_eq!(seen[0].1.len(), 12);
    assert_eq!(seen[0], seen[1]);
}

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Neither the `Debug` of loaded keys nor the error of a fenced writer that
/// held a key shows the key bytes, as hex or as a byte list; the key id is
/// shown.
pub async fn key_debug_and_errors_hold_no_key_bytes(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let w = source.open_partition(0).await.unwrap();
    let k = new_key();
    commit_key(w.as_ref(), "a", &k).await;
    let loaded = keys_of(storage.as_ref(), &name, 0).await;
    assert_eq!(loaded.get("a"), Some(&k));

    let hex_bytes = hex(k.expose());
    let list = format!("{:?}", k.expose());
    let list = list.trim_start_matches('[').trim_end_matches(']');
    let check = |text: &str| {
        assert!(!text.contains(&hex_bytes), "key bytes as hex in {text}");
        assert!(
            !text.contains(&hex_bytes.to_uppercase()),
            "key bytes as hex in {text}"
        );
        assert!(!text.contains(list), "key bytes as a list in {text}");
    };
    let debug = format!("{loaded:?}");
    assert!(debug.contains(k.id()), "{debug}");
    check(&debug);

    w.begin().unwrap();
    w.put_key("b", &new_key()).unwrap();
    w.put_key("a", &k).unwrap();
    sleep(SETTLE).await;
    let _newer = source.open_partition(0).await.unwrap();
    let err = w.commit(0).await.unwrap_err();
    check(&format!("{err:?} {err}"));
}

/// Sends two commands of agent `a` and one of `b` to partition 0, with
/// headers, and returns every command of the partition as read back.
async fn send_commands_of_a_and_b(storage: &dyn Storage, name: &str) -> Vec<CommandRecord> {
    let sink = storage.command_sink(name).unwrap();
    let sent = [
        (headers::KIND, headers::KIND_COMMAND),
        (headers::COMMAND_ID, "cmd-1"),
        (headers::CODEC, "text"),
    ];
    for (agent, payload) in [("a", "secret-1"), ("b", "keep"), ("a", "secret-2")] {
        sink.send_to_partition(0, agent, payload.as_bytes(), &sent)
            .await
            .unwrap();
    }
    let commands = commands_of(storage, name, 0).await;
    assert_eq!(commands.len(), 3, "{commands:?}");
    commands
}

/// After a committed [`PartitionWriter::erase_commands`] of `a`, every
/// command of the partition is still read and delivered, at its offset,
/// with its key and timestamp. If the backend erases commands (`erases`),
/// `a`'s have an empty payload and no headers and `b`'s is unchanged;
/// otherwise every command is unchanged.
pub async fn erase_commands_follows_the_backends_contract(
    make: StorageFactory,
    name: String,
    erases: bool,
) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let before = send_commands_of_a_and_b(storage.as_ref(), &name).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    w.erase_commands("a").unwrap();
    w.commit(0).await.unwrap();

    let expected: Vec<CommandRecord> = before
        .iter()
        .map(|c| {
            if erases && c.agent_id == "a" {
                CommandRecord {
                    payload: Vec::new(),
                    kind: headers::KIND_COMMAND.into(),
                    codec: "json".into(),
                    command_id: None,
                    headers: Vec::new(),
                    ..c.clone()
                }
            } else {
                c.clone()
            }
        })
        .collect();
    let after = commands_of(make().await.as_ref(), &name, 0).await;
    assert_eq!(after, expected);

    // Delivered the same way, from the committed position 0.
    drop(w);
    source.close().await;
    drop(source);
    let fresh = make().await;
    let source = joined(fresh.as_ref(), &name, KEY_PARTITIONS).await;
    let mut delivered = Vec::new();
    for _ in 0..expected.len() {
        delivered.push(next_command(source.as_ref()).await);
    }
    assert_eq!(delivered, expected);
}

/// An [`PartitionWriter::erase_commands`] in a unit of work that is aborted
/// changes no command.
pub async fn erase_commands_then_abort_changes_nothing(make: StorageFactory, name: String) {
    let storage = make().await;
    let source = joined(storage.as_ref(), &name, KEY_PARTITIONS).await;
    let before = send_commands_of_a_and_b(storage.as_ref(), &name).await;
    let w = source.open_partition(0).await.unwrap();
    w.begin().unwrap();
    w.erase_commands("a").unwrap();
    sleep(SETTLE).await;
    w.abort().await.unwrap();
    assert_eq!(commands_of(make().await.as_ref(), &name, 0).await, before);
}

/// Commands dead-lettered with [`DeadReason::Erased`],
/// [`DeadReason::KeyMissing`] and [`DeadReason::BadEncryption`] read back
/// with those reasons, in their [`headers::DEAD_REASON`] header too.
pub async fn dead_record_with_the_new_reasons_reads_back(make: StorageFactory, name: String) {
    let storage = make().await;
    storage.ensure(&name, KEY_PARTITIONS).await.unwrap();
    let sink = storage.command_sink(&name).unwrap();
    let reasons = [
        DeadReason::Erased,
        DeadReason::KeyMissing,
        DeadReason::BadEncryption,
    ];
    for _ in reasons {
        sink.send("acct-1", b"", &[]).await.unwrap();
    }
    let source = storage.commands(&name).await.unwrap();
    let mut recs = Vec::new();
    for _ in reasons {
        recs.push(next_command(source.as_ref()).await);
    }
    let partition = recs[0].partition;
    let w = source.open_partition(partition).await.unwrap();
    w.begin().unwrap();
    for (rec, reason) in recs.iter().zip(reasons) {
        w.append_dead(&rec.clone().into_dead(reason)).unwrap();
    }
    w.commit(recs[2].offset + 1).await.unwrap();

    let read = storage.reader().read_dead(&name).await.unwrap();
    assert_eq!(read.len(), 3, "{read:?}");
    for ((got, rec), reason) in read.iter().zip(&recs).zip(reasons) {
        assert_eq!((got.partition, got.offset), (rec.partition, rec.offset));
        assert_eq!(got.reason, reason);
        let header = got
            .headers
            .iter()
            .rev()
            .find(|(k, _)| k == headers::DEAD_REASON)
            .map(|(_, v)| v.clone());
        assert_eq!(header, Some(reason.as_str().as_bytes().to_vec()));
    }
}
