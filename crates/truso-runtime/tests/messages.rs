//! Command ids and messages between agents (M4b) on real nodes, on the
//! storage of `TRUSO_TEST_STORAGE`, through the public API only.
//!
//! Every test runs two agent types, [`Desk`] and [`Clerk`], each on nodes of
//! its own, in one process, on one storage and one manual clock, with
//! batching off unless it says otherwise. The tests try to break the claims:
//! a message is handled once, in order and at the right partition, across
//! restarts; an ask ends once, by a reply, a rejection or its timeout,
//! across restarts and from snapshots; a message that cannot be sent rejects
//! its input alone; a command id is handled once inside its window; an
//! encrypted type's messages are readable only where that is documented.
//!
//! As in `waits.rs`, the manual clock does not move the arrival timestamps
//! of commands (storage sets them, in real time): an ask's due time is read
//! from the journal, and the test of the dedupe window waits in real time.
//!
//! Every test ends with [`Party::assert_sound`]: the last nodes snapshot
//! every record, so each node's own cell is compared with the fold of the
//! journal, and the checker finds both types clean.

use std::time::Duration;

use serde_json::{Value, json};
use truso_core::{AgentRef, Envelope, Kind, Peer};
use truso_storage::{DeadReason, headers, partition_for};

mod support;
use support::{Log, MARKER};

#[path = "support/node.rs"]
mod node;
use node::{
    QUIET, advance_to, assert_lone_rejection, assert_replayed, due, firings_sent, has, input_of,
    json, kinds, of_kind, state_dir, stop,
};

#[path = "support/message.rs"]
mod message;
use message::{Clerk, Counts, Desk, Heard, Note, Party, Setup, World, answer_to};

/// The agent that sends and asks in most tests.
const DESK: &str = "desk-1";
/// The agent it sends to and asks in most tests.
const CLERK: &str = "clerk-1";
/// Partition count of both agent types in most tests.
const PARTITIONS: i32 = 2;
const HOUR: Duration = Duration::from_secs(60 * 60);
/// The command id of the dedupe tests.
const COMMAND_ID: &str = "order-17";

/// The id of the `n`-th ask of `desk`.
fn ask_id(desk: &str, n: u64) -> String {
    format!("{desk}:w{n}")
}

/// Asserts that the payload of `env` is `expected`; prints neither.
fn assert_payload(env: &Envelope, expected: &Value) {
    assert!(json(env) == *expected, "another payload, seq {}", env.seq);
}

/// The `peer` of a message from `from`, or of a reply to `ask` of `outcome`.
fn peer(from: &AgentRef, ask: Option<&str>, outcome: Option<&str>) -> Option<Peer> {
    Some(Peer {
        agent_type: from.agent_type.clone(),
        agent_id: from.id.clone(),
        ask: ask.map(str::to_owned),
        outcome: outcome.map(str::to_owned),
    })
}

/// The JSON of `agent`, in journal payloads.
fn agent_json(agent: &AgentRef) -> Value {
    json!({"type": agent.agent_type, "id": agent.id})
}

fn heard(from: &AgentRef, text: &str) -> Heard {
    Heard {
        from: from.clone(),
        text: text.into(),
    }
}

/// The [`Note`] of the ask `ask`, answered by `from` with the answer to
/// `asked`.
fn answered(ask: String, from: &AgentRef, asked: &str, counts: Counts) -> Note {
    Note {
        what: "answered".into(),
        ask,
        from: Some(from.clone()),
        due: None,
        text: Some(answer_to(asked)),
        counts,
    }
}

/// The [`Note`] of the ask `ask`, timed out at `due`.
fn timed_out(ask: String, due: i64, counts: Counts) -> Note {
    Note {
        what: "timed_out".into(),
        ask,
        from: None,
        due: Some(due),
        text: None,
        counts,
    }
}

/// The outputs of `party` once there are exactly `n`, without the agents
/// that emitted them ([`Party::exactly`]).
async fn outputs_of<A: truso_core::Agent, O: serde::de::DeserializeOwned>(
    party: &Party<A>,
    n: usize,
) -> Vec<O> {
    let outs = party.exactly(n).await;
    outs.into_iter().map(|(_, out)| out).collect()
}

/// A [`Desk`] and a [`Clerk`] type of [`PARTITIONS`] partitions each.
async fn two_types(world: &World) -> (Party<Desk>, Party<Clerk>) {
    (
        world.party("desk", PARTITIONS).await,
        world.party("clerk", PARTITIONS).await,
    )
}

#[tokio::test]
async fn message_is_delivered_exactly_once_across_restarts() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir(), state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::plain());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::plain());
    clerks.recovered("a").await;
    desks.tell(DESK, &clerk, "one").await;
    // Stopped as soon as the message is committed: whether the clerk's
    // first node handled it is open.
    desks.journal_until(DESK, has(Kind::MessageSent, 1)).await;
    stop(desk_a).await;
    stop(clerk_a).await;

    // Other nodes, on fresh state directories: the replay sends nothing.
    let desk_b = desks.start("b", dirs[2].path(), Setup::snapshotting());
    let clerk_b = clerks.start("b", dirs[3].path(), Setup::snapshotting());
    assert_replayed(&desks.recovered("b").await);
    clerks.recovered("b").await;
    let outs: Vec<Heard> = outputs_of(&clerks, 1).await;
    assert_eq!(outs, [heard(&desk, "one")]);
    assert_eq!(
        clerks.commands().await.len(),
        1,
        "the message was sent again"
    );

    let sent = desks.journal(DESK).await;
    let messages = of_kind(&sent, Kind::MessageSent);
    assert_eq!(messages.len(), 1);
    assert_payload(
        messages[0],
        &json!({"to": agent_json(&clerk), "what": "message", "body": {"Say": {"text": "one"}}}),
    );
    let got = clerks.journal(CLERK).await;
    let received = of_kind(&got, Kind::InputReceived);
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].peer, peer(&desk, None, None));
    assert_payload(received[0], &json!({"Say": {"text": "one"}}));

    // The new nodes send and handle the next one, also once.
    desks.tell(DESK, &clerk, "two").await;
    let outs: Vec<Heard> = outputs_of(&clerks, 2).await;
    assert_eq!(outs[1], heard(&desk, "two"));
    stop(desk_b).await;
    stop(clerk_b).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn ask_is_answered_across_a_restart_of_both_nodes() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir(), state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::plain());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::plain());
    desks.ask(DESK, &clerk, "later", HOUR).await;
    let outs: Vec<Heard> = outputs_of(&clerks, 1).await;
    assert_eq!(outs, [heard(&desk, "later")]);
    stop(desk_a).await;
    stop(clerk_a).await;

    let desk_b = desks.start("b", dirs[2].path(), Setup::snapshotting());
    let clerk_b = clerks.start("b", dirs[3].path(), Setup::snapshotting());
    assert_replayed(&desks.recovered("b").await);
    assert_replayed(&clerks.recovered("b").await);
    clerks.flush(CLERK).await;
    let ask = ask_id(DESK, 1);
    let counts = Counts {
        answered: 1,
        ..Counts::default()
    };
    let expected = answered(ask.clone(), &clerk, "later", counts);
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, std::slice::from_ref(&expected));

    let records = desks.journal(DESK).await;
    let sent = of_kind(&records, Kind::MessageSent);
    assert_eq!(sent.len(), 1);
    assert_payload(
        sent[0],
        &json!({
            "to": agent_json(&clerk),
            "what": "ask",
            "body": {"Say": {"text": "later"}},
            "ask": ask,
        }),
    );
    let opened = of_kind(&records, Kind::WaitOpened);
    assert_eq!(opened.len(), 1);
    let due_ms = opened[0].timestamp_ms + HOUR.as_millis() as i64;
    assert_payload(
        opened[0],
        &json!({"wait": ask, "due": due_ms, "ask": agent_json(&clerk)}),
    );
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_payload(closed[0], &json!({"wait": ask, "how": "answered"}));
    let input = input_of(&records, closed[0]);
    assert_eq!(&kinds(&input)[..2], [Kind::InputReceived, Kind::WaitClosed]);
    assert_eq!(input[0].peer, peer(&clerk, Some(&ask), Some("answered")));
    assert_payload(input[0], &json!(answer_to("later")));
    // The clerk was asked and told so in its own journal.
    let asked = clerks.journal(CLERK).await;
    let received = of_kind(&asked, Kind::InputReceived)[0];
    assert_eq!(received.peer, peer(&desk, Some(&ask), None));

    // Past the due time of the answered ask: no timeout.
    advance_to(&world.clock, due_ms + 60_000);
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, [expected]);
    assert_eq!(firings_sent(&desks.name, "b"), 0);
    stop(desk_b).await;
    stop(clerk_b).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn ask_times_out_and_the_late_reply_is_rejected() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let clerk = clerks.agent(CLERK);
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.ask(DESK, &clerk, "later", HOUR).await;
    let _: Vec<Heard> = outputs_of(&clerks, 1).await;
    let records = desks.journal(DESK).await;
    let due_ms = due(of_kind(&records, Kind::WaitOpened)[0]);

    // A second short of the due time nothing happens.
    advance_to(&world.clock, due_ms - 1_000);
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&desks.name, "a"), 0, "timed out early");
    advance_to(&world.clock, due_ms);
    let ask = ask_id(DESK, 1);
    let counts = Counts {
        timed_out: 1,
        ..Counts::default()
    };
    let expected = [timed_out(ask.clone(), due_ms, counts)];
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, expected);

    clerks.flush(CLERK).await;
    let records = desks.journal_until(DESK, has(Kind::InputRejected, 1)).await;
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_lone_rejection(&records, rejected[0], "wait_not_open");
    assert_eq!(rejected[0].peer, peer(&clerk, Some(&ask), Some("answered")));
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, expected, "the late reply reached the agent");
    stop(desk_a).await;
    stop(clerk_a).await;

    let records = desks.journal(DESK).await;
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_payload(closed[0], &json!({"wait": ask, "how": "timed_out"}));
    assert_eq!(of_kind(&records, Kind::InputRejected).len(), 1);
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn rejected_ask_is_answered_by_the_runtime() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.ask(DESK, &clerk, "refuse", HOUR).await;
    let ask = ask_id(DESK, 1);
    let expected = [Note {
        what: "rejected".into(),
        ask: ask.clone(),
        from: Some(clerk.clone()),
        due: None,
        text: None,
        counts: Counts {
            rejected: 1,
            ..Counts::default()
        },
    }];
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, expected);

    // The clerk's step: the rejection and the reply, nothing of its own.
    let refused = clerks.journal(CLERK).await;
    let all: Vec<&Envelope> = refused.iter().collect();
    assert_eq!(kinds(&all), [Kind::InputRejected, Kind::MessageSent]);
    assert_eq!(refused[0].reason.as_deref(), Some("agent"));
    assert_eq!(refused[0].peer, peer(&desk, Some(&ask), None));
    assert_payload(
        &refused[1],
        &json!({"to": agent_json(&desk), "what": "rejected", "ask": ask}),
    );
    // The reply as sent: empty, with the outcome in its header.
    let commands = desks.commands().await;
    let replies: Vec<_> = commands
        .iter()
        .filter(|c| c.kind == headers::KIND_AGENT_REPLY)
        .collect();
    assert_eq!(replies.len(), 1);
    assert!(replies[0].payload.is_empty(), "the reply has a payload");
    let outcome = (
        headers::REPLY_OUTCOME.to_owned(),
        headers::OUTCOME_REJECTED.as_bytes().to_vec(),
    );
    assert!(replies[0].headers.contains(&outcome));
    // The asker's step.
    let records = desks.journal(DESK).await;
    let closed = of_kind(&records, Kind::WaitClosed);
    assert_eq!(closed.len(), 1);
    assert_payload(closed[0], &json!({"wait": ask, "how": "answered"}));
    let received = input_of(&records, closed[0])[0];
    assert_eq!(received.peer, peer(&clerk, Some(&ask), Some("rejected")));
    assert!(received.payload.is_empty());

    // Past the due time: the ask is closed, so it does not time out.
    let due_ms = due(of_kind(&records, Kind::WaitOpened)[0]);
    advance_to(&world.clock, due_ms + 60_000);
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, expected);
    assert_eq!(firings_sent(&desks.name, "a"), 0);
    let _: Vec<Heard> = outputs_of(&clerks, 0).await;
    stop(desk_a).await;
    stop(clerk_a).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn send_to_an_unknown_type_rejects_and_the_partition_goes_on() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let nowhere = AgentRef {
        agent_type: world.unused_name("nowhere").await,
        id: CLERK.into(),
    };
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.tell(DESK, &nowhere, "lost").await;
    desks.ask(DESK, &nowhere, "lost", HOUR).await;
    desks.tell(DESK, &clerk, "hello").await;
    let outs: Vec<Heard> = outputs_of(&clerks, 1).await;
    assert_eq!(outs, [heard(&desk, "hello")]);

    let records = desks.journal(DESK).await;
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_eq!(rejected.len(), 2);
    for env in rejected {
        assert_lone_rejection(&records, env, "unknown_target");
    }
    assert_eq!(of_kind(&records, Kind::MessageSent).len(), 1);
    assert!(of_kind(&records, Kind::WaitOpened).is_empty());
    let found = world.storage.find_partitions(&nowhere.agent_type).await;
    assert_eq!(found.unwrap(), None, "sending set the type up");
    assert!(desks.dead().await.is_empty());
    stop(desk_a).await;
    stop(clerk_a).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn type_set_up_later_becomes_reachable() {
    let world = World::new().await;
    let desks: Party<Desk> = world.party("desk", PARTITIONS).await;
    let desk = desks.agent(DESK);
    let clerk = AgentRef {
        agent_type: world.unused_name("clerk").await,
        id: CLERK.into(),
    };
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    desks.tell(DESK, &clerk, "early").await;
    let records = desks.journal_until(DESK, has(Kind::InputRejected, 1)).await;
    let rejected = of_kind(&records, Kind::InputRejected)[0];
    assert_lone_rejection(&records, rejected, "unknown_target");

    let name = clerk.agent_type.clone();
    let clerks: Party<Clerk> = world.party_named(name, PARTITIONS).await;
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.tell(DESK, &clerk, "hello").await;
    let outs: Vec<Heard> = outputs_of(&clerks, 1).await;
    assert_eq!(outs, [heard(&desk, "hello")]);
    stop(desk_a).await;
    stop(clerk_a).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

/// Default batching on both types: batches wait on the manual clock, so a
/// task keeps it at the pace of real time.
#[tokio::test]
async fn messages_arrive_in_send_order() {
    /// Messages of the one `Burst`, all sent by one decision.
    const BURST: u32 = 50;
    /// Messages of a `Tell` each, sent after it.
    const TELLS: u32 = 20;
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir()];
    let setup = Setup::snapshotting().batched();
    let clock = world.clock.clone();
    let ticks = tokio::spawn(async move {
        let tick = Duration::from_millis(5);
        loop {
            tokio::time::sleep(tick).await;
            clock.advance(tick);
        }
    });
    let desk_a = desks.start("a", dirs[0].path(), setup);
    let clerk_a = clerks.start("a", dirs[1].path(), setup);
    desks.burst(DESK, &clerk, BURST).await;
    for n in BURST..BURST + TELLS {
        desks.tell(DESK, &clerk, &n.to_string()).await;
    }
    // By seq: the order the clerk handled them in.
    let outs: Vec<Heard> = outputs_of(&clerks, (BURST + TELLS) as usize).await;
    let expected: Vec<Heard> = (0..BURST + TELLS)
        .map(|n| heard(&desk, &n.to_string()))
        .collect();
    assert!(outs == expected, "out of order");
    stop(desk_a).await;
    stop(clerk_a).await;
    ticks.abort();
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn types_with_different_partition_counts_reach_each_other() {
    const DESK_PARTITIONS: i32 = 2;
    const CLERK_PARTITIONS: i32 = 5;
    /// Agents of each type.
    const N: usize = 4;
    // Agents whose partition differs between the two counts: a message or a
    // reply placed by the sender's count misses each of them.
    let ids = |prefix: &str| -> Vec<String> {
        (0..)
            .map(|n| format!("{prefix}-{n}"))
            .filter(|id| partition_for(id, DESK_PARTITIONS) != partition_for(id, CLERK_PARTITIONS))
            .take(N)
            .collect()
    };
    let (desk_ids, clerk_ids) = (ids("desk"), ids("clerk"));
    let world = World::new().await;
    let desks: Party<Desk> = world.party("desk", DESK_PARTITIONS).await;
    let clerks: Party<Clerk> = world.party("clerk", CLERK_PARTITIONS).await;
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    // Each desk asks the clerk of its own number.
    for (desk, clerk) in desk_ids.iter().zip(&clerk_ids) {
        desks.ask(desk, &clerks.agent(clerk), "hello", HOUR).await;
    }
    let counts = Counts {
        answered: 1,
        ..Counts::default()
    };
    let mut expected: Vec<(String, Note)> = desk_ids
        .iter()
        .zip(&clerk_ids)
        .map(|(desk, clerk)| {
            let note = answered(ask_id(desk, 1), &clerks.agent(clerk), "hello", counts);
            (desk.clone(), note)
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(desks.exactly::<Note>(N).await, expected);
    assert_eq!(clerks.exactly::<Heard>(N).await.len(), N);
    assert!(desks.dead().await.is_empty(), "a reply was dead-lettered");
    assert!(clerks.dead().await.is_empty(), "an ask was dead-lettered");
    stop(desk_a).await;
    stop(clerk_a).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn reply_to_an_erased_asker_is_dead_lettered() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let clerk = clerks.agent(CLERK);
    // Another desk of the same partition, which a wedge would stop too.
    let p = partition_for(DESK, PARTITIONS);
    let neighbour = (2..)
        .map(|n| format!("desk-{n}"))
        .find(|id| partition_for(id, PARTITIONS) == p)
        .unwrap();
    let dirs = [state_dir(), state_dir()];
    // An erase needs a key: the desk type is encrypted.
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting().encrypted());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.ask(DESK, &clerk, "later", HOUR).await;
    let _: Vec<Heard> = outputs_of(&clerks, 1).await;
    desks.client.erase(DESK).await.unwrap();
    let erased = desks.journal_until(DESK, has(Kind::Erased, 1)).await;
    clerks.flush(CLERK).await;
    desks.dead_until(1).await;

    // Both types go on, and the ask of the erased agent does not time out.
    desks.ask(&neighbour, &clerk, "hello", 3 * HOUR).await;
    let counts = Counts {
        answered: 1,
        ..Counts::default()
    };
    let expected = answered(ask_id(&neighbour, 1), &clerk, "hello", counts);
    assert_eq!(desks.exactly::<Note>(1).await, [(neighbour, expected)]);
    world.clock.advance(2 * HOUR);
    tokio::time::sleep(QUIET).await;
    assert_eq!(firings_sent(&desks.name, "a"), 0);

    let dead = desks.dead().await;
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].reason, DeadReason::Erased);
    assert_eq!(dead[0].key.as_deref(), Some(DESK.as_bytes()));
    assert!(dead[0].payload.is_empty(), "the reply's body was kept");
    let kind = (
        headers::KIND.to_owned(),
        headers::KIND_AGENT_REPLY.as_bytes().to_vec(),
    );
    assert!(dead[0].headers.contains(&kind), "not the reply");
    assert!(
        desks.journal(DESK).await == erased,
        "a record was written after the erase"
    );
    assert!(clerks.dead().await.is_empty());
    stop(desk_a).await;
    stop(clerk_a).await;
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn client_retry_with_the_same_command_id_is_handled_once() {
    const OTHER: &str = "desk-2";
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir(), state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::plain());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::plain());
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    desks.journal_until(DESK, has(Kind::InputRejected, 1)).await;
    let _: Vec<Heard> = outputs_of(&clerks, 1).await;
    stop(desk_a).await;
    stop(clerk_a).await;

    // The id is remembered by a node that replayed the journal; another
    // agent has not seen it.
    let desk_b = desks.start("b", dirs[2].path(), Setup::snapshotting());
    let clerk_b = clerks.start("b", dirs[3].path(), Setup::snapshotting());
    assert_replayed(&desks.recovered("b").await);
    assert_replayed(&clerks.recovered("b").await);
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    desks.journal_until(DESK, has(Kind::InputRejected, 2)).await;
    desks.tell_with_id(OTHER, &clerk, "pay", COMMAND_ID).await;
    let outs: Vec<Heard> = outputs_of(&clerks, 2).await;
    let other = desks.agent(OTHER);
    assert_eq!(outs, [heard(&desk, "pay"), heard(&other, "pay")]);
    stop(desk_b).await;
    stop(clerk_b).await;

    let records = desks.journal(DESK).await;
    let received = of_kind(&records, Kind::InputReceived);
    assert_eq!(received.len(), 1);
    assert!(received[0].command_id.as_deref() == Some(COMMAND_ID));
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_eq!(rejected.len(), 2);
    for env in rejected {
        assert_lone_rejection(&records, env, "duplicate_command");
    }
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

/// The window counts from the arrival times storage sets, so this test's
/// desks remember an id for two seconds of real time.
#[tokio::test]
async fn duplicate_after_the_window_is_handled() {
    const WINDOW_S: u64 = 2;
    const WINDOW_MS: i64 = WINDOW_S as i64 * 1_000;
    let world = World::new().await;
    let desks: Party<Desk<WINDOW_S>> = world.party("desk", PARTITIONS).await;
    let clerks: Party<Clerk> = world.party("clerk", PARTITIONS).await;
    let clerk = clerks.agent(CLERK);
    let dirs = [state_dir(), state_dir()];
    let desk_a = desks.start("a", dirs[0].path(), Setup::snapshotting());
    let clerk_a = clerks.start("a", dirs[1].path(), Setup::snapshotting());
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    tokio::time::sleep(Duration::from_millis(WINDOW_S * 1_000 + 500)).await;
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    let _: Vec<Heard> = outputs_of(&clerks, 2).await;
    stop(desk_a).await;
    stop(clerk_a).await;

    let records = desks.journal(DESK).await;
    let received = of_kind(&records, Kind::InputReceived);
    let rejected = of_kind(&records, Kind::InputRejected);
    assert_eq!((received.len(), rejected.len()), (2, 1));
    assert_lone_rejection(&records, rejected[0], "duplicate_command");
    let after = |env: &Envelope| env.timestamp_ms - received[0].timestamp_ms;
    assert!((0..WINDOW_MS).contains(&after(rejected[0])));
    assert!(after(received[1]) >= WINDOW_MS);
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

#[tokio::test]
async fn snapshot_with_open_asks_and_a_window_recovers() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let (desk, clerk) = (desks.agent(DESK), clerks.agent(CLERK));
    let dirs = [state_dir(), state_dir(), state_dir(), state_dir()];
    let setup = Setup::snapshotting();
    let desk_a = desks.start("a", dirs[0].path(), setup);
    let clerk_a = clerks.start("a", dirs[1].path(), setup);
    desks.ask(DESK, &clerk, "later", HOUR).await;
    desks.ask(DESK, &clerk, "silent", 2 * HOUR).await;
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    let _: Vec<Heard> = outputs_of(&clerks, 3).await;
    stop(desk_a).await;
    stop(clerk_a).await;

    // The snapshot holds both asks and the id, and opens to the fold.
    let cell = desks.assert_cell_is_the_fold(DESK).await;
    assert_eq!((cell.asks.len(), cell.waits.len()), (2, 2));
    assert_eq!(cell.seen.len(), 1, "the snapshot holds no command id");
    clerks.assert_cell_is_the_fold(CLERK).await;
    let records = desks.journal(DESK).await;
    let silent_due = due(of_kind(&records, Kind::WaitOpened)[1]);

    let desk_b = desks.start("b", dirs[2].path(), setup);
    let clerk_b = clerks.start("b", dirs[3].path(), setup);
    let asked = clerks.journal(CLERK).await;
    for (recoveries, journal) in [
        (desks.recovered("b").await, &records),
        (clerks.recovered("b").await, &asked),
    ] {
        let from_snapshots: usize = recoveries.iter().map(|r| r.from_snapshots).sum();
        assert!(from_snapshots > 0, "{recoveries:?}");
        let replayed: usize = recoveries.iter().map(|r| r.replayed).sum();
        assert!(replayed < journal.len(), "{recoveries:?}");
    }

    // The id is still a duplicate, one ask is still answered, once, and the
    // other still times out, once.
    desks.tell_with_id(DESK, &clerk, "pay", COMMAND_ID).await;
    let records = desks.journal_until(DESK, has(Kind::InputRejected, 1)).await;
    let rejected = of_kind(&records, Kind::InputRejected)[0];
    assert_lone_rejection(&records, rejected, "duplicate_command");
    clerks.flush(CLERK).await;
    let mut counts = Counts {
        answered: 1,
        ..Counts::default()
    };
    let reply = answered(ask_id(DESK, 1), &clerk, "later", counts);
    let outs: Vec<Note> = outputs_of(&desks, 1).await;
    assert_eq!(outs, std::slice::from_ref(&reply));
    advance_to(&world.clock, silent_due);
    counts.timed_out = 1;
    let timeout = timed_out(ask_id(DESK, 2), silent_due, counts);
    let outs: Vec<Note> = outputs_of(&desks, 2).await;
    assert_eq!(outs, [reply, timeout]);
    let outs: Vec<Heard> = outputs_of(&clerks, 3).await;
    let expected = ["later", "silent", "pay"].map(|text| heard(&desk, text));
    assert_eq!(outs, expected);
    stop(desk_b).await;
    stop(clerk_b).await;

    let records = desks.journal(DESK).await;
    assert_eq!(of_kind(&records, Kind::WaitClosed).len(), 2);
    assert_eq!(of_kind(&records, Kind::InputRejected).len(), 1);
    desks.assert_sound().await;
    clerks.assert_sound().await;
}

fn holds_marker(bytes: &[u8]) -> bool {
    bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
}

/// Asserts that nothing stored for `agent` of the encrypted type `party`
/// but its commands and outputs holds the marker: every record of a kind in
/// `sealed` is there and sealed, and so is the snapshot.
async fn assert_sealed<A: truso_core::Agent>(
    world: &World,
    party: &Party<A>,
    agent: &str,
    sealed: &[Kind],
) {
    let records = party.journal(agent).await;
    for env in &records {
        // The whole record: payload, reason, command id and peer.
        assert!(
            !holds_marker(&env.encode_to_vec()),
            "plaintext in the journal of {}, seq {}",
            party.name,
            env.seq
        );
        assert!(
            env.payload.is_empty() || env.encryption.is_some(),
            "unsealed {:?} of {}, seq {}",
            env.kind(),
            party.name,
            env.seq
        );
    }
    for kind in sealed {
        assert!(
            of_kind(&records, *kind)
                .iter()
                .any(|env| env.encryption.is_some()),
            "no sealed {kind:?} of {}",
            party.name
        );
    }
    let p = partition_for(agent, PARTITIONS);
    let loaded = world.storage.snapshots().load(&party.name, p).await;
    let snapshots = loaded.unwrap().snapshots;
    assert!(!snapshots.is_empty(), "no snapshot of {}", party.name);
    for (_, snapshot) in &snapshots {
        assert!(snapshot.encryption.is_some(), "an unsealed snapshot");
        assert!(!holds_marker(&snapshot.payload), "plaintext in a snapshot");
    }
    assert!(party.dead().await.is_empty());
    for command in party.commands().await {
        let named =
            |(name, value): &(String, Vec<u8>)| name.contains(MARKER) || holds_marker(value);
        assert!(!command.headers.iter().any(named), "plaintext in a header");
    }
}

/// The documented plaintext is the commands, a message's body included, and
/// the outputs, which the agents emit for readers outside (never sealed,
/// M2c): the marker is in both, and not in the journals, the snapshots, the
/// commands' headers or the log. The nodes' state stores are not read.
#[tokio::test]
async fn encrypted_types_leak_only_the_documented_plaintext() {
    let world = World::new().await;
    let (desks, clerks) = two_types(&world).await;
    let clerk = clerks.agent(CLERK);
    let nowhere = AgentRef {
        agent_type: world.unused_name("nowhere").await,
        id: CLERK.into(),
    };
    let dirs = [state_dir(), state_dir(), state_dir(), state_dir()];
    let setup = Setup::snapshotting().encrypted();
    let desk_a = desks.start("a", dirs[0].path(), setup);
    let clerk_a = clerks.start("a", dirs[1].path(), setup);
    let text = |word: &str| format!("{word} {MARKER}");
    // A message, an ask answered, one rejected, one answered after a
    // restart, and a message that cannot be sent.
    desks.tell(DESK, &clerk, &text("note")).await;
    desks.ask(DESK, &clerk, &text("hello"), HOUR).await;
    desks.ask(DESK, &clerk, &text("refuse"), HOUR).await;
    desks.ask(DESK, &clerk, &text("later"), HOUR).await;
    desks.tell(DESK, &nowhere, &text("lost")).await;
    let _: Vec<Heard> = outputs_of(&clerks, 3).await;
    let _: Vec<Note> = outputs_of(&desks, 2).await;
    desks.journal_until(DESK, has(Kind::InputRejected, 1)).await;
    stop(desk_a).await;
    stop(clerk_a).await;
    let desk_b = desks.start("b", dirs[2].path(), setup);
    let clerk_b = clerks.start("b", dirs[3].path(), setup);
    clerks.flush(CLERK).await;
    let notes: Vec<Note> = outputs_of(&desks, 3).await;
    let answers: Vec<String> = notes.into_iter().filter_map(|note| note.text).collect();
    let expected = [answer_to(&text("hello")), answer_to(&text("later"))];
    assert!(answers == expected, "other answers");
    stop(desk_b).await;
    stop(clerk_b).await;

    // Journal kinds 1, 7, 24 and 26; only the desk makes asks.
    let (received, emitted) = (Kind::InputReceived, Kind::OutputEmitted);
    let (opened, sent) = (Kind::WaitOpened, Kind::MessageSent);
    let desk_kinds = [received, emitted, opened, sent];
    assert_sealed(&world, &desks, DESK, &desk_kinds).await;
    assert_sealed(&world, &clerks, CLERK, &[received, emitted, sent]).await;
    // The bodies: four messages to the clerk, two answers to the desk.
    let marked = |commands: Vec<truso_storage::CommandRecord>, kind: &str| {
        let of = commands.iter().filter(|c| c.kind == kind);
        of.filter(|c| holds_marker(&c.payload)).count()
    };
    let (to_clerk, to_desk) = (clerks.commands().await, desks.commands().await);
    assert_eq!(marked(to_clerk, headers::KIND_AGENT_MESSAGE), 4);
    assert_eq!(marked(to_desk, headers::KIND_AGENT_REPLY), 2);
    let leaks = Log::global().leaks().len();
    assert_eq!(leaks, 0, "the log holds the marker");
    desks.assert_sound().await;
    clerks.assert_sound().await;
}
