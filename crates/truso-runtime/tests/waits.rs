//! Timers and human waits (M4a) on real nodes, on the storage of
//! `TRUSO_TEST_STORAGE`, through the public API only.
//!
//! Every test runs two or three nodes in one process on one
//! [`ManualClock`] that starts at the real time, with batching off, and
//! moves the clock by days only while no command is in flight. The tests
//! try to break the claims: a timer or a wait timeout fires once, never
//! before its due time, across restarts on fresh and on kept state
//! directories, from snapshots and after a partition move; overdue timers
//! fire in due order; cancelled and replaced timers and stale firings do
//! not fire; a reply to a wait that is not open, or one the agent rejects,
//! changes nothing; an encrypted type's requests, replies and timer ids
//! are sealed and never logged; a quarantined agent's firing is
//! dead-lettered once. The same holds for an agent that was evicted from
//! memory (M4c): it resumes from the node's local store on whatever names
//! it, a new node on that store reads only the agents it needs, and an
//! erased or quarantined agent stays so.
//!
//! The manual clock does not move the arrival timestamps of commands
//! (storage sets them, in real time): a due time is the arrival timestamp
//! plus the delay, so the tests move the clock relative to the due time
//! read from the journal.
//!
//! Most tests end by comparing the node's cell with the fold of the
//! journal. The cell is read from the snapshot the last node commits with
//! each input. Except in the snapshot test, the nodes before it take none,
//! so the last one still recovers from the journal or its local store.
//! The tests of encrypted types do not compare the cell.
//!
//! The eviction tests read the passivation metrics from a recorder of their
//! own: the runtime is current-thread, so the node records on the test's
//! thread. They assert that the agent left memory before the input that must
//! bring it back, and that it was read from the store then.

use std::sync::Arc;
use std::time::Duration;

use metrics_util::debugging::DebuggingRecorder;
use serde_json::{Value, json};
use tokio::time::timeout;
use truso_core::{Envelope, Kind, WaitId};
use truso_runtime::{Clock, Passivation};
use truso_storage::{Storage, partition_for};
use truso_testkit::{JournalChecker, ManualClock, Violation, change_keys};

mod support;
use support::{Log, MARKER};

#[path = "support/node.rs"]
mod node;
use node::{
    IDLE, QUIET, T, activated, advance_to, assert_lone_rejection, assert_replayed, due, evict_idle,
    firings_sent, has, input_of, journal_of_until, json, kinds, of_kind, passivated, recovered_n,
    resident, resident_until, state_dir, stop,
};

#[path = "support/wait.rs"]
mod wait;
use wait::{
    AGENT, Cmd, Counts, DAY, PARTITIONS, Setup, agent_journal, ask, assert_cell_is_the_fold,
    assert_checked, assert_fold, cancel, dead_letters, exactly, journal_until, note, notes,
    outputs, recovered, recovered_partitions, send_firing, send_wait_timeout, setup, start, timer,
};

/// The wait id of the `n`-th wait of [`AGENT`].
fn wait_id(n: u64) -> WaitId {
    WaitId(format!("{AGENT}:w{n}"))
}

/// The JSON of `text`, as a reply's bytes.
fn reply_bytes(text: &str) -> Vec<u8> {
    serde_json::to_vec(text).unwrap()
}

/// The passivation of the `_when_passivated` tests: idle agents leave, and
/// one agent per partition stays at most.
const IDLE_AND_ONE: Passivation = Passivation {
    max_resident: Some(1),
    ..IDLE
};

#[tokio::test]
async fn seven_day_wait_is_answered_across_restarts() {
    seven_day_wait_is_answered("wait-answered", Setup::plain()).await;
}

#[tokio::test]
async fn seven_day_wait_is_answered_when_passivated() {
    let setup = Setup::plain().passivation(IDLE_AND_ONE);
    seven_day_wait_is_answered("wait-answered-passivated", setup).await;
}

/// A wait opened on one node is answered a week later on another, which
/// replayed the journal. The first node runs `first_setup`, the second the
/// same passivation with snapshots; under [`IDLE_AND_ONE`] the agent is
/// evicted before the reply.
async fn seven_day_wait_is_answered(prefix: &str, first_setup: Setup) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let evicts = first_setup.passivation == IDLE_AND_ONE;
    let second_setup = Setup::snapshotting().passivation(first_setup.passivation);
    let (storage, name, client, _slot) = setup(prefix).await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let node = start(&name, "a", first.path(), &first_setup, &clock);
    ask(&client, "approve?", None).await;
    let asked = outputs(&client, 1, T).await;
    assert_eq!(
        asked,
        [json!({"wait": wait_id(1).0, "request": "approve?"})]
    );
    let records = journal_until(&storage, &name, has(Kind::WaitOpened, 1)).await;
    assert_eq!(
        json(of_kind(&records, Kind::WaitOpened)[0]),
        json!({"wait": wait_id(1).0})
    );
    stop(node).await;

    // Another node, on a fresh state directory, a week later.
    let node = start(&name, "b", second.path(), &second_setup, &clock);
    assert_replayed(&recovered(&name, "b").await);
    if evicts {
        evict_idle(&snapshotter, &name, &clock).await;
    }
    clock.advance(7 * DAY);
    client
        .reply(AGENT, &wait_id(1), &reply_bytes("yes"))
        .await
        .unwrap();
    let outs = exactly(&client, 2).await;
    let answered = note(
        "answered",
        &wait_id(1).0,
        None,
        Some(json!("yes")),
        Counts {
            answered: 1,
            ..Counts::default()
        },
    );
    assert_eq!(notes(&outs), std::slice::from_ref(&answered));
    journal_until(&storage, &name, has(Kind::WaitClosed, 1)).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::WaitOpened).len(), 1);
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_eq!(
        json(closed[0]),
        json!({"wait": wait_id(1).0, "how": "answered"})
    );
    // The reply's records: its input, the handler's records, then the close.
    let input = input_of(&records, closed[0]);
    assert_eq!(input[0].kind(), Kind::InputReceived);
    assert_eq!(input[0].payload, reply_bytes("yes"));
    assert_eq!(input.last().unwrap().kind(), Kind::WaitClosed);
    assert!(kinds(&input).contains(&Kind::Event));
    assert!(kinds(&input).contains(&Kind::OutputEmitted));
    assert_fold(&records, &answered);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn seven_day_timeout_fires_once_and_not_early() {
    seven_day_timeout_fires_once("wait-timeout", Setup::plain()).await;
}

#[tokio::test]
async fn seven_day_timeout_fires_once_when_passivated() {
    let setup = Setup::plain().passivation(IDLE_AND_ONE);
    seven_day_timeout_fires_once("wait-timeout-passivated", setup).await;
}

/// A wait's timeout of a week fires on time, once, on a second node that
/// replayed the journal a second before it. The nodes run as in
/// [`seven_day_wait_is_answered`]; under [`IDLE_AND_ONE`] the agent is
/// evicted from the first one before the week passes there.
async fn seven_day_timeout_fires_once(prefix: &str, first_setup: Setup) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let evicts = first_setup.passivation == IDLE_AND_ONE;
    let second_setup = Setup::snapshotting().passivation(first_setup.passivation);
    let (storage, name, client, _slot) = setup(prefix).await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let node = start(&name, "a", first.path(), &first_setup, &clock);
    ask(&client, "approve?", Some(7 * DAY)).await;
    let records = journal_until(&storage, &name, has(Kind::WaitOpened, 1)).await;
    let opened = of_kind(&records, Kind::WaitOpened)[0];
    let due_ms = due(opened);
    assert_eq!(due_ms, opened.timestamp_ms + 7 * DAY.as_millis() as i64);
    if evicts {
        evict_idle(&snapshotter, &name, &clock).await;
    }
    // A second short of the due time, then a restart on a fresh directory.
    advance_to(&clock, due_ms - 1_000);
    if evicts {
        // The week alone brings nobody back.
        tokio::time::sleep(QUIET).await;
        assert_eq!(resident(&snapshotter, &name), 0);
        assert_eq!(firings_sent(&name, "a"), 0, "a firing was sent early");
    }
    stop(node).await;
    let node = start(&name, "b", second.path(), &second_setup, &clock);
    assert_replayed(&recovered(&name, "b").await);
    tokio::time::sleep(QUIET).await;
    let records = agent_journal(&storage, &name).await;
    assert!(
        of_kind(&records, Kind::WaitClosed).is_empty(),
        "closed early"
    );
    assert_eq!(firings_sent(&name, "b"), 0, "a firing was sent early");

    clock.advance(Duration::from_secs(1));
    let outs = exactly(&client, 2).await;
    let timed_out = note(
        "timed_out",
        &wait_id(1).0,
        Some(due_ms),
        None,
        Counts {
            timed_out: 1,
            ..Counts::default()
        },
    );
    assert_eq!(notes(&outs), std::slice::from_ref(&timed_out));
    let records = journal_until(&storage, &name, has(Kind::WaitClosed, 1)).await;
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_eq!(
        json(closed[0]),
        json!({"wait": wait_id(1).0, "how": "timed_out"})
    );
    let input = input_of(&records, closed[0]);
    assert_eq!(&kinds(&input)[..2], [Kind::InputReceived, Kind::WaitClosed]);
    assert!(input[0].payload.is_empty());

    // Past the resend interval: the consumed timeout is not sent again.
    clock.advance(Duration::from_secs(60));
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&name, "b"), 1);
    // A reply after the timeout is rejected, and changes nothing.
    client
        .reply(AGENT, &wait_id(1), &reply_bytes("late"))
        .await
        .unwrap();
    let records = journal_until(&storage, &name, has(Kind::InputRejected, 1)).await;
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_eq!(rejected.len(), 1);
    assert_lone_rejection(&records, rejected[0], "wait_not_open");
    assert_eq!(outputs(&client, 3, QUIET).await.len(), 2);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::WaitClosed).len(), 1);
    assert_fold(&records, &timed_out);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn seven_day_timer_fires_once_across_restarts() {
    seven_day_timer_fires_once("timer-7d", Setup::plain()).await;
}

#[tokio::test]
async fn seven_day_timer_fires_once_when_passivated() {
    let setup = Setup::plain().passivation(IDLE_AND_ONE);
    seven_day_timer_fires_once("timer-7d-passivated", setup).await;
}

/// As [`seven_day_timeout_fires_once`], for a timer.
async fn seven_day_timer_fires_once(prefix: &str, first_setup: Setup) {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let evicts = first_setup.passivation == IDLE_AND_ONE;
    let second_setup = Setup::snapshotting().passivation(first_setup.passivation);
    let (storage, name, client, _slot) = setup(prefix).await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let node = start(&name, "a", first.path(), &first_setup, &clock);
    timer(&client, "remind", 7 * DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let scheduled = of_kind(&records, Kind::TimerScheduled)[0];
    let due_ms = due(scheduled);
    assert_eq!(due_ms, scheduled.timestamp_ms + 7 * DAY.as_millis() as i64);
    assert_eq!(json(scheduled), json!({"id": "remind", "due": due_ms}));
    if evicts {
        evict_idle(&snapshotter, &name, &clock).await;
    }
    advance_to(&clock, due_ms - 1_000);
    if evicts {
        // The week alone brings nobody back.
        tokio::time::sleep(QUIET).await;
        assert_eq!(resident(&snapshotter, &name), 0);
        assert_eq!(firings_sent(&name, "a"), 0, "a firing was sent early");
    }
    stop(node).await;
    let node = start(&name, "b", second.path(), &second_setup, &clock);
    assert_replayed(&recovered(&name, "b").await);
    tokio::time::sleep(QUIET).await;
    let records = agent_journal(&storage, &name).await;
    assert!(
        of_kind(&records, Kind::TimerFired).is_empty(),
        "fired early"
    );
    assert_eq!(firings_sent(&name, "b"), 0, "a firing was sent early");

    clock.advance(Duration::from_secs(1));
    let fired = note(
        "fired",
        "remind",
        Some(due_ms),
        None,
        Counts {
            fired: 1,
            ..Counts::default()
        },
    );
    assert_eq!(
        notes(&exactly(&client, 1).await),
        std::slice::from_ref(&fired)
    );
    let records = journal_until(&storage, &name, has(Kind::TimerFired, 1)).await;
    let firing = of_kind(&records, Kind::TimerFired)[0];
    assert_eq!(json(firing), json!({"id": "remind", "due": due_ms}));
    let input = input_of(&records, firing);
    assert_eq!(&kinds(&input)[..2], [Kind::InputReceived, Kind::TimerFired]);
    assert!(input[0].payload.is_empty());
    assert!(kinds(&input).contains(&Kind::OutputEmitted));

    // Past the resend interval: the consumed firing is not sent again.
    clock.advance(Duration::from_secs(60));
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&name, "b"), 1);
    // A stale firing, as a node that lost the partition may send, is
    // rejected alone.
    send_firing(&storage, &name, "remind", due_ms).await;
    let records = journal_until(&storage, &name, has(Kind::InputRejected, 1)).await;
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_eq!(rejected.len(), 1);
    assert_lone_rejection(&records, rejected[0], "timer_not_pending");
    assert_eq!(outputs(&client, 2, QUIET).await.len(), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn overdue_timers_fire_in_due_order_after_restart() {
    let (storage, name, client, _slot) = setup("timer-overdue").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let node = start(&name, "a", dir.path(), &Setup::plain(), &clock);
    // Scheduled out of due order.
    timer(&client, "t3", 3 * DAY).await;
    timer(&client, "t1", DAY).await;
    timer(&client, "t2", 2 * DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 3)).await;
    let dues: Vec<i64> = of_kind(&records, Kind::TimerScheduled)
        .iter()
        .map(|e| due(e))
        .collect();
    let (d3, d1, d2) = (dues[0], dues[1], dues[2]);
    assert!(d1 < d2 && d2 < d3, "{dues:?}");
    stop(node).await;

    // Every timer is overdue when the node starts again, on the same state
    // directory: the cells come from the local store, not the journal.
    clock.advance(4 * DAY);
    let node = start(&name, "b", dir.path(), &Setup::snapshotting(), &clock);
    let recoveries = recovered(&name, "b").await;
    for r in &recoveries {
        assert!(
            r.replayed == 0 && r.from_snapshots == 0 && !r.wiped,
            "{r:?}"
        );
    }
    let got = notes(&exactly(&client, 3).await);
    let ids: Vec<(&str, Option<i64>)> = got.iter().map(|n| (n.id.as_str(), n.due)).collect();
    assert_eq!(ids, [("t1", Some(d1)), ("t2", Some(d2)), ("t3", Some(d3))]);
    let records = journal_until(&storage, &name, has(Kind::TimerFired, 3)).await;
    stop(node).await;

    let fired: Vec<Value> = of_kind(&records, Kind::TimerFired)
        .iter()
        .map(|e| json(e))
        .collect();
    assert_eq!(
        fired,
        [
            json!({"id": "t1", "due": d1}),
            json!({"id": "t2", "due": d2}),
            json!({"id": "t3", "due": d3}),
        ]
    );
    let records = agent_journal(&storage, &name).await;
    assert!(of_kind(&records, Kind::InputRejected).is_empty());
    assert_fold(&records, got.last().unwrap());
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn cancelled_and_replaced_timers_do_not_fire() {
    let (storage, name, client, _slot) = setup("timer-cancel").await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let node = start(&name, "a", first.path(), &Setup::plain(), &clock);
    timer(&client, "gone", DAY).await;
    timer(&client, "moved", DAY).await;
    cancel(&client, "gone").await;
    // Replaced: due three days out instead of one.
    timer(&client, "moved", 3 * DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 3)).await;
    let cancelled = of_kind(&records, Kind::TimerCancelled);
    assert_eq!(cancelled.len(), 1);
    assert_eq!(json(cancelled[0]), json!({"id": "gone"}));
    let scheduled = of_kind(&records, Kind::TimerScheduled);
    let (gone_due, old_due, new_due) = (due(scheduled[0]), due(scheduled[1]), due(scheduled[2]));
    assert!(new_due > old_due + DAY.as_millis() as i64);
    stop(node).await;

    let node = start(&name, "b", second.path(), &Setup::snapshotting(), &clock);
    assert_replayed(&recovered(&name, "b").await);
    // A day past the cancelled timer and the replaced due time.
    advance_to(&clock, new_due - DAY.as_millis() as i64);
    tokio::time::sleep(QUIET).await;
    let records = agent_journal(&storage, &name).await;
    assert!(
        of_kind(&records, Kind::TimerFired).is_empty(),
        "a timer fired"
    );
    assert_eq!(firings_sent(&name, "b"), 0);

    // Stale firings of both, as a node that lost the partition may send.
    send_firing(&storage, &name, "gone", gone_due).await;
    send_firing(&storage, &name, "moved", old_due).await;
    let records = journal_until(&storage, &name, has(Kind::InputRejected, 2)).await;
    for rejected in of_kind(&records, Kind::InputRejected) {
        assert_lone_rejection(&records, rejected, "timer_not_pending");
    }

    advance_to(&clock, new_due);
    let fired = note(
        "fired",
        "moved",
        Some(new_due),
        None,
        Counts {
            fired: 1,
            ..Counts::default()
        },
    );
    assert_eq!(
        notes(&exactly(&client, 1).await),
        std::slice::from_ref(&fired)
    );
    journal_until(&storage, &name, has(Kind::TimerFired, 1)).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_eq!(of_kind(&records, Kind::InputRejected).len(), 2);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn snapshot_with_pending_timers_recovers_and_fires() {
    let (storage, name, client, _slot) = setup("timer-snapshot").await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let setup = Setup::snapshotting();
    let node = start(&name, "a", first.path(), &setup, &clock);
    timer(&client, "snap", DAY).await;
    ask(&client, "approve?", Some(2 * DAY)).await;
    let records = journal_until(&storage, &name, |r| {
        has(Kind::TimerScheduled, 1)(r) && has(Kind::WaitOpened, 1)(r)
    })
    .await;
    let timer_due = due(of_kind(&records, Kind::TimerScheduled)[0]);
    let wait_due = due(of_kind(&records, Kind::WaitOpened)[0]);
    assert_eq!(outputs(&client, 1, T).await.len(), 1);
    stop(node).await;

    // The snapshot holds the timer and the wait, and opens to the fold of
    // the journal.
    let journaled = agent_journal(&storage, &name).await;
    let opened = assert_cell_is_the_fold(&storage, &name, &journaled).await;
    assert_eq!(opened.timers.len(), 1, "the snapshot holds no timer");
    assert_eq!(opened.waits.len(), 1, "the snapshot holds no wait");

    let node = start(&name, "b", second.path(), &setup, &clock);
    let recoveries = recovered(&name, "b").await;
    let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
    assert!(from_snapshots > 0, "{recoveries:?}");
    let replayed: usize = recoveries.iter().map(|r| r.replayed).sum();
    assert!(replayed < journaled.len(), "{recoveries:?}");

    advance_to(&clock, timer_due);
    let fired = note(
        "fired",
        "snap",
        Some(timer_due),
        None,
        Counts {
            fired: 1,
            ..Counts::default()
        },
    );
    assert_eq!(notes(&exactly(&client, 2).await), [fired]);
    journal_until(&storage, &name, has(Kind::TimerFired, 1)).await;
    advance_to(&clock, wait_due);
    let timed_out = note(
        "timed_out",
        &wait_id(1).0,
        Some(wait_due),
        None,
        Counts {
            fired: 1,
            timed_out: 1,
            ..Counts::default()
        },
    );
    assert_eq!(notes(&exactly(&client, 3).await)[1], timed_out);
    journal_until(&storage, &name, has(Kind::WaitClosed, 1)).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_eq!(of_kind(&records, Kind::WaitClosed).len(), 1);
    assert_fold(&records, &timed_out);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn rejected_reply_leaves_the_wait_open_on_a_node() {
    let (storage, name, client, _slot) = setup("wait-rejected").await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let node = start(&name, "a", first.path(), &Setup::plain(), &clock);
    ask(&client, "approve?", None).await;
    journal_until(&storage, &name, has(Kind::WaitOpened, 1)).await;
    // The agent rejects the reply; a reply to a wait never opened is
    // rejected before the agent sees it.
    client
        .reply(AGENT, &wait_id(1), &reply_bytes("refuse: not now"))
        .await
        .unwrap();
    client
        .reply(AGENT, &wait_id(9), &reply_bytes("yes"))
        .await
        .unwrap();
    // A timeout of the wait, which has none, as no node sends but a forged
    // or misrouted firing may carry, is rejected alone too.
    send_wait_timeout(&storage, &name, &wait_id(1), clock.now().as_millis()).await;
    let records = journal_until(&storage, &name, has(Kind::InputRejected, 3)).await;
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_lone_rejection(&records, rejected[0], "agent");
    assert_lone_rejection(&records, rejected[1], "wait_not_open");
    assert_lone_rejection(&records, rejected[2], "wait_not_open");
    assert!(of_kind(&records, Kind::WaitClosed).is_empty());
    stop(node).await;

    // On another node, the wait is still open: the next reply answers it.
    let node = start(&name, "b", second.path(), &Setup::snapshotting(), &clock);
    assert_replayed(&recovered(&name, "b").await);
    clock.advance(DAY);
    client
        .reply(AGENT, &wait_id(1), &reply_bytes("yes"))
        .await
        .unwrap();
    let answered = note(
        "answered",
        &wait_id(1).0,
        None,
        Some(json!("yes")),
        Counts {
            answered: 1,
            ..Counts::default()
        },
    );
    journal_until(&storage, &name, has(Kind::WaitClosed, 1)).await;
    // Answered, it is closed: one more reply is rejected.
    client
        .reply(AGENT, &wait_id(1), &reply_bytes("yes again"))
        .await
        .unwrap();
    let records = journal_until(&storage, &name, has(Kind::InputRejected, 4)).await;
    assert_lone_rejection(
        &records,
        of_kind(&records, Kind::InputRejected)[3],
        "wait_not_open",
    );
    assert_eq!(
        notes(&exactly(&client, 2).await),
        std::slice::from_ref(&answered)
    );
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_eq!(
        json(closed[0]),
        json!({"wait": wait_id(1).0, "how": "answered"})
    );
    assert_fold(&records, &answered);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn encrypted_wait_leaks_nothing() {
    let (storage, name, client, _slot) = setup("wait-encrypted").await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let setup = Setup::plain().encrypted();
    let secret_timer = format!("t-{MARKER}");
    let node = start(&name, "a", first.path(), &setup, &clock);
    ask(&client, &format!("approve {MARKER}?"), None).await;
    timer(&client, &secret_timer, DAY).await;
    timer(&client, "gone", DAY).await;
    cancel(&client, "gone").await;
    journal_until(&storage, &name, has(Kind::TimerCancelled, 1)).await;
    assert_eq!(outputs(&client, 1, T).await.len(), 1);
    stop(node).await;

    let node = start(&name, "b", second.path(), &setup, &clock);
    recovered(&name, "b").await;
    clock.advance(DAY + Duration::from_secs(60));
    journal_until(&storage, &name, has(Kind::TimerFired, 1)).await;
    let reply = format!("yes {MARKER}");
    client
        .reply(AGENT, &wait_id(1), &reply_bytes(&reply))
        .await
        .unwrap();
    let outs = exactly(&client, 3).await;
    assert_eq!(outs[0]["request"], format!("approve {MARKER}?"));
    let got = notes(&outs);
    assert_eq!(got[0].id, secret_timer);
    assert_eq!(got[1].reply, Some(json!(reply)));
    journal_until(&storage, &name, has(Kind::WaitClosed, 1)).await;
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    for kind in [
        Kind::TimerScheduled,
        Kind::TimerCancelled,
        Kind::TimerFired,
        Kind::WaitOpened,
        Kind::WaitClosed,
    ] {
        assert!(!of_kind(&records, kind).is_empty(), "no {kind:?} record");
    }
    let listed = [
        Kind::InputReceived,
        Kind::OutputEmitted,
        Kind::TimerScheduled,
        Kind::TimerCancelled,
        Kind::TimerFired,
        Kind::WaitOpened,
        Kind::WaitClosed,
    ];
    for env in &records {
        let holds = |bytes: &[u8]| bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes());
        assert!(!holds(&env.payload), "plaintext payload, seq {}", env.seq);
        assert!(
            !env.reason.as_deref().is_some_and(|r| r.contains(MARKER)),
            "plaintext reason, seq {}",
            env.seq
        );
        // The crypt layer seals every non-empty payload; a firing's input
        // record has none.
        if listed.contains(&env.kind()) && !env.payload.is_empty() {
            assert!(
                env.encryption.is_some(),
                "unsealed {:?}, seq {}",
                env.kind(),
                env.seq
            );
        }
    }

    // Opened with the key, the records hold the plaintext and fold to
    // the counts the node emitted. The node's cell is not compared: a
    // snapshot of it would be sealed, and `golden::restore` opens none.
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    let mut opened = records.clone();
    assert!(JournalChecker::decrypt(&keys, &mut opened).is_empty());
    let fired = of_kind(&opened, Kind::TimerFired);
    assert_eq!(json(fired[0])["id"], json!(secret_timer));
    let closed = of_kind(&opened, Kind::WaitClosed);
    assert_eq!(
        json(closed[0]),
        json!({"wait": wait_id(1).0, "how": "answered"})
    );
    assert_eq!(input_of(&opened, closed[0])[0].payload, reply_bytes(&reply));
    assert_fold(&opened, got.last().unwrap());

    let leaks = Log::global().leaks();
    assert!(leaks.is_empty(), "the log holds the marker: {leaks:?}");
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn firing_survives_a_partition_move() {
    let (storage, name, client, _slot) = setup("timer-move").await;
    let clock = ManualClock::starting_now();
    let (first, second) = (state_dir(), state_dir());
    let p = partition_for(AGENT, PARTITIONS);
    let node_a = start(&name, "a", first.path(), &Setup::plain(), &clock);
    recovered(&name, "a").await;
    timer(&client, "moving", DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let due_ms = due(of_kind(&records, Kind::TimerScheduled)[0]);

    // A second node joins; then the owner leaves, and the second node
    // holds every partition.
    let node_b = start(&name, "b", second.path(), &Setup::snapshotting(), &clock);
    let joined = recovered_n(&name, "b", 1).await.len();
    stop(node_a).await;
    recovered_n(&name, "b", joined + 1).await;
    timeout(T, async {
        while !(0..PARTITIONS).all(|q| recovered_partitions(&name, "b").contains(&q)) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("node b did not take every partition");
    assert!(recovered_partitions(&name, "b").contains(&p));

    advance_to(&clock, due_ms);
    let fired = note(
        "fired",
        "moving",
        Some(due_ms),
        None,
        Counts {
            fired: 1,
            ..Counts::default()
        },
    );
    assert_eq!(
        notes(&exactly(&client, 1).await),
        std::slice::from_ref(&fired)
    );
    journal_until(&storage, &name, has(Kind::TimerFired, 1)).await;
    stop(node_b).await;

    assert!(firings_sent(&name, "b") >= 1, "the new owner did not fire");
    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn firing_for_a_quarantined_agent_is_dead_lettered_once() {
    let (storage, name, client, _slot) = setup("timer-quarantine").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::plain().encrypted();
    let node = start(&name, "a", dir.path(), &setup, &clock);
    timer(&client, "locked", DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let p = partition_for(AGENT, PARTITIONS);
    let keys = storage.keys().load(&name, p).await.unwrap();
    let mut opened = records.clone();
    assert!(JournalChecker::decrypt(&keys, &mut opened).is_empty());
    let due_ms = due(of_kind(&opened, Kind::TimerScheduled)[0]);
    stop(node).await;

    // The key is lost: on the same state directory, the agent's cell is
    // intact and the agent is quarantined.
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key(AGENT)
    })
    .await;
    let node = start(&name, "b", dir.path(), &setup, &clock);
    recovered(&name, "b").await;
    // Past the due time and a resend interval: the wheel holds nothing of
    // the quarantined agent, so nothing is sent.
    advance_to(&clock, due_ms + 60_000);
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&name, "b"), 0);
    // A firing that arrives anyway is dead-lettered, once.
    send_firing(&storage, &name, "locked", due_ms).await;
    let dead = dead_letters(&storage, &name, 1).await;
    assert_eq!(
        dead.into_iter().collect::<Vec<_>>(),
        [("KeyMissing".to_owned(), 1)]
    );
    clock.advance(Duration::from_secs(60));
    tokio::time::sleep(QUIET).await;
    let dead = storage.reader().read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 1, "the firing looped: {dead:?}");
    assert_eq!(firings_sent(&name, "b"), 0);
    stop(node).await;

    assert_eq!(agent_journal(&storage, &name).await, records);
    assert!(outputs(&client, 1, QUIET).await.is_empty());
    assert_only_undecryptable(&storage, &name, &records).await;
}

/// Asserts that the journal checker reports each sealed record of
/// [`AGENT`], whose journal is `records` and whose key is gone, and nothing
/// else.
async fn assert_only_undecryptable(storage: &Arc<dyn Storage>, name: &str, records: &[Envelope]) {
    let expected: Vec<Violation> = records
        .iter()
        .filter(|env| env.encryption.is_some())
        .map(|env| Violation::Undecryptable {
            agent_id: AGENT.to_owned(),
            seq: env.seq,
        })
        .collect();
    assert!(!expected.is_empty());
    let check = JournalChecker::check(storage.as_ref(), name, PARTITIONS);
    let mut found = timeout(T, check)
        .await
        .expect("the check did not end")
        .unwrap()
        .violations;
    found.sort_by_key(|v| match v {
        Violation::Undecryptable { seq, .. } => *seq,
        _ => 0,
    });
    assert_eq!(found, expected);
}

// ---- Evicted agents ---------------------------------------------------------

/// The [`Counts`] of one timer fired.
const FIRED: Counts = Counts {
    fired: 1,
    answered: 0,
    timed_out: 0,
};

/// The timer id of an unencrypted type is content all the same: neither the
/// eviction nor the refill that reads the timer from the store logs it.
#[tokio::test]
async fn evicted_agent_resumes_on_its_timer() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-timer").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let id = format!("t-{MARKER}");
    let setup = Setup::snapshotting().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    timer(&client, &id, DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let due_ms = due(of_kind(&records, Kind::TimerScheduled)[0]);
    evict_idle(&snapshotter, &name, &clock).await;

    // The day passes with the agent in the store only: the wheel takes the
    // timer from there.
    advance_to(&clock, due_ms - 1_000);
    tokio::time::sleep(QUIET).await;
    assert_eq!(resident(&snapshotter, &name), 0, "read back early");
    assert_eq!(activated(&snapshotter, &name), 0, "read back early");
    assert_eq!(firings_sent(&name, "a"), 0, "a firing was sent early");
    advance_to(&clock, due_ms);
    let fired = note("fired", &id, Some(due_ms), None, FIRED);
    let outs = notes(&exactly(&client, 1).await);
    assert!(outs == std::slice::from_ref(&fired), "another output");
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    assert_eq!(firings_sent(&name, "a"), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
    let leaks = Log::global().leaks().len();
    assert_eq!(leaks, 0, "the log holds the timer id");
}

#[tokio::test]
async fn evicted_agent_resumes_on_a_human_reply() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-reply").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::snapshotting().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    ask(&client, "approve?", None).await;
    journal_until(&storage, &name, has(Kind::WaitOpened, 1)).await;
    evict_idle(&snapshotter, &name, &clock).await;

    client
        .reply(AGENT, &wait_id(1), &reply_bytes("yes"))
        .await
        .unwrap();
    let counts = Counts {
        answered: 1,
        ..Counts::default()
    };
    let answered = note("answered", &wait_id(1).0, None, Some(json!("yes")), counts);
    let outs = exactly(&client, 2).await;
    assert_eq!(notes(&outs), std::slice::from_ref(&answered));
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::WaitClosed).len(), 1);
    assert_fold(&records, &answered);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn evicted_agent_resumes_on_its_wait_timeout() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-timeout").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::snapshotting().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    ask(&client, "approve?", Some(DAY)).await;
    let records = journal_until(&storage, &name, has(Kind::WaitOpened, 1)).await;
    let due_ms = due(of_kind(&records, Kind::WaitOpened)[0]);
    evict_idle(&snapshotter, &name, &clock).await;

    advance_to(&clock, due_ms - 1_000);
    tokio::time::sleep(QUIET).await;
    assert_eq!(resident(&snapshotter, &name), 0, "read back early");
    assert_eq!(firings_sent(&name, "a"), 0, "a firing was sent early");
    advance_to(&clock, due_ms);
    let counts = Counts {
        timed_out: 1,
        ..Counts::default()
    };
    let timed_out = note("timed_out", &wait_id(1).0, Some(due_ms), None, counts);
    let outs = exactly(&client, 2).await;
    assert_eq!(notes(&outs), std::slice::from_ref(&timed_out));
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_eq!(
        json(closed[0]),
        json!({"wait": wait_id(1).0, "how": "timed_out"})
    );
    assert_fold(&records, &timed_out);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn evicted_erased_agent_stays_erased() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-erased").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    // An erase needs a key: the type is encrypted.
    let setup = Setup::plain().encrypted().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    ask(&client, &format!("approve {MARKER}?"), None).await;
    client.erase(AGENT).await.unwrap();
    let erased = journal_until(&storage, &name, has(Kind::Erased, 1)).await;
    evict_idle(&snapshotter, &name, &clock).await;

    // From the store it comes back erased, not as a new agent.
    ask(&client, &format!("again {MARKER}?"), None).await;
    let dead = dead_letters(&storage, &name, 1).await;
    assert_eq!(
        dead.into_iter().collect::<Vec<_>>(),
        [("Erased".to_owned(), 1)]
    );
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    assert_eq!(exactly(&client, 1).await.len(), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(records.last().unwrap().kind(), Kind::Erased);
    assert!(records == erased, "a record was written after the erase");
    let dead = storage.reader().read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_checked(&storage, &name).await;
    let leaks = Log::global().leaks().len();
    assert_eq!(leaks, 0, "the log holds a command");
}

#[tokio::test]
async fn evicted_quarantined_agent_stays_quarantined() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-quarantine").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::plain().encrypted().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    timer(&client, &format!("t-{MARKER}"), DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    stop(node).await;

    // The key is lost: on the same state directory, the agent's cell is
    // intact and the agent is quarantined.
    let p = partition_for(AGENT, PARTITIONS);
    change_keys(storage.as_ref(), &name, PARTITIONS, p, |w| {
        w.delete_key(AGENT)
    })
    .await;
    let node = start(&name, "b", dir.path(), &setup, &clock);
    recovered(&name, "b").await;
    // One command brings it into memory, to be evicted; the next one finds
    // it in the store.
    timer(&client, "second", DAY).await;
    dead_letters(&storage, &name, 1).await;
    evict_idle(&snapshotter, &name, &clock).await;
    let before = activated(&snapshotter, &name);
    timer(&client, "third", DAY).await;
    let dead = dead_letters(&storage, &name, 2).await;
    assert_eq!(
        dead.into_iter().collect::<Vec<_>>(),
        [("KeyMissing".to_owned(), 2)]
    );
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), before + 1);
    // Past the due time: the refills skip the quarantined agent.
    clock.advance(2 * DAY);
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&name, "b"), 0);
    stop(node).await;

    let after = agent_journal(&storage, &name).await;
    assert!(after == records, "a record was written without the key");
    let dead = storage.reader().read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 2);
    assert!(outputs(&client, 1, QUIET).await.is_empty());
    assert_only_undecryptable(&storage, &name, &records).await;
    let leaks = Log::global().leaks().len();
    assert_eq!(leaks, 0, "the log holds the timer id");
}

#[tokio::test]
async fn restart_on_the_same_store_activates_only_what_it_needs() {
    /// Agents of the type, [`AGENT`] included.
    const SLEEPERS: usize = 50;
    const SOON: Duration = Duration::from_secs(30);
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("restart-lazy").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::plain().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    // One timer in 30 s, one in a day, and a wait each for the others.
    let later = "sleeper-1";
    let scheduled = Cmd::Timer {
        id: "later".into(),
        after_ms: DAY.as_millis() as u64,
    };
    client.send_json(later, &scheduled).await;
    timer(&client, "soon", SOON).await;
    let question = || Cmd::Ask {
        question: "approve?".into(),
        timeout_ms: None,
    };
    for n in 2..SLEEPERS {
        client.send_json(&format!("sleeper-{n}"), &question()).await;
    }
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let due_ms = due(of_kind(&records, Kind::TimerScheduled)[0]);
    let one = has(Kind::TimerScheduled, 1);
    journal_of_until(&storage, &name, PARTITIONS, later, one).await;
    let asked = SLEEPERS - 2;
    assert_eq!(outputs(&client, asked, T).await.len(), asked);
    resident_until(&snapshotter, &name, SLEEPERS as u64).await;
    stop(node).await;

    let setup = Setup::snapshotting().passivation(IDLE);
    let node = start(&name, "b", dir.path(), &setup, &clock);
    for r in &recovered(&name, "b").await {
        assert!(
            r.replayed == 0 && r.from_snapshots == 0 && !r.wiped,
            "{r:?}"
        );
    }
    for line in Log::global().lines(&name, "b", "partition recovered") {
        assert_eq!(line["resident"], "0", "agents were read at the open");
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(resident(&snapshotter, &name), 0);
    assert_eq!(activated(&snapshotter, &name), 0);

    // A command brings in its agent, and the timer due in 30 s the other;
    // the one due in a day stays in the store.
    client.send_json("sleeper-7", &question()).await;
    assert_eq!(outputs(&client, asked + 1, T).await.len(), asked + 1);
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    advance_to(&clock, due_ms);
    let fired = note("fired", "soon", Some(due_ms), None, FIRED);
    let outs = exactly(&client, asked + 2).await;
    assert_eq!(notes(&outs), std::slice::from_ref(&fired));
    resident_until(&snapshotter, &name, 2).await;
    assert_eq!(activated(&snapshotter, &name), 2);
    assert_eq!(firings_sent(&name, "b"), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}

#[tokio::test]
async fn evicted_agent_with_a_timer_fires_after_a_restart_on_the_same_store() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (storage, name, client, _slot) = setup("evicted-restart").await;
    let clock = ManualClock::starting_now();
    let dir = state_dir();
    let setup = Setup::plain().passivation(IDLE);
    let node = start(&name, "a", dir.path(), &setup, &clock);
    timer(&client, "remind", DAY).await;
    let records = journal_until(&storage, &name, has(Kind::TimerScheduled, 1)).await;
    let due_ms = due(of_kind(&records, Kind::TimerScheduled)[0]);
    evict_idle(&snapshotter, &name, &clock).await;
    assert_eq!(passivated(&snapshotter, &name, "idle"), 1);
    stop(node).await;

    let setup = Setup::snapshotting().passivation(IDLE);
    let node = start(&name, "b", dir.path(), &setup, &clock);
    for r in &recovered(&name, "b").await {
        assert!(
            r.replayed == 0 && r.from_snapshots == 0 && !r.wiped,
            "{r:?}"
        );
    }
    advance_to(&clock, due_ms - 1_000);
    tokio::time::sleep(QUIET).await;
    assert_eq!(resident(&snapshotter, &name), 0, "read back early");
    assert_eq!(firings_sent(&name, "b"), 0, "a firing was sent early");
    advance_to(&clock, due_ms);
    let fired = note("fired", "remind", Some(due_ms), None, FIRED);
    assert_eq!(
        notes(&exactly(&client, 1).await),
        std::slice::from_ref(&fired)
    );
    resident_until(&snapshotter, &name, 1).await;
    assert_eq!(activated(&snapshotter, &name), 1);
    stop(node).await;

    let records = agent_journal(&storage, &name).await;
    assert_eq!(of_kind(&records, Kind::TimerFired).len(), 1);
    assert_fold(&records, &fired);
    assert_cell_is_the_fold(&storage, &name, &records).await;
    assert_checked(&storage, &name).await;
}
