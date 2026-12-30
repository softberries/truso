//! The crash accounting must be able to report every kind of damage: each
//! test plants one.

use std::collections::BTreeMap;

use truso_bench::accounting::{Sent, Tally, follow_counters, tally};
use truso_bench::stub::Ledger;
use truso_bench::target::Done;

/// Commands `(agent, marker)`.
fn sent(commands: &[(&str, &str)]) -> Vec<Sent> {
    let sent = |(agent, marker): &(&str, &str)| Sent {
        agent: (*agent).to_owned(),
        marker: (*marker).to_owned(),
    };
    commands.iter().map(sent).collect()
}

fn done(markers: &[&str]) -> Vec<Done> {
    let done = |marker: &&str| Done {
        marker: (*marker).to_owned(),
        value: 0,
    };
    markers.iter().map(done).collect()
}

fn values(values: &[(&str, i64)]) -> BTreeMap<String, i64> {
    let value = |(agent, value): &(&str, i64)| ((*agent).to_owned(), *value);
    values.iter().map(value).collect()
}

/// The ledger of `markers`, each a flow carried out once.
fn ledger(markers: &[&str]) -> Ledger {
    let once = |key: String| (key, 1);
    let owned = || markers.iter().map(|m| (*m).to_owned());
    Ledger {
        llm: owned()
            .flat_map(|m| [format!("{m} 1"), format!("{m} 2")])
            .map(once)
            .collect(),
        tool_requests: owned().map(once).collect(),
        tool_effects: owned().map(once).collect(),
    }
}

const TWO: [(&str, &str); 2] = [("a", "m-0"), ("a", "m-1")];

#[test]
fn a_clean_run_counts_nothing() {
    let commands = sent(&[("a", "m-0"), ("b", "m-1"), ("a", "m-2")]);
    let markers = ["m-0", "m-1", "m-2"];
    for finals in [values(&[]), values(&[("a", 2), ("b", 1)])] {
        assert_eq!(
            tally(&commands, &done(&markers), &finals, &ledger(&markers)),
            Tally {
                commands: 3,
                ..Tally::default()
            }
        );
    }
}

#[test]
fn a_marker_without_a_completion_is_lost() {
    let t = tally(&sent(&TWO), &done(&["m-0"]), &values(&[]), &ledger(&[]));
    assert_eq!((t.commands, t.lost, t.applied_twice), (2, 1, 0));
}

#[test]
fn each_completion_of_a_marker_beyond_the_first_was_applied_again() {
    for (completions, again) in [
        (&["m-0", "m-1", "m-0"][..], 1),
        (&["m-0", "m-0", "m-0", "m-0", "m-1"], 3),
    ] {
        let t = tally(&sent(&TWO), &done(completions), &values(&[]), &ledger(&[]));
        assert_eq!((t.lost, t.applied_twice), (0, again));
        // The same repeats seen in the value alone are as many.
        let finals = values(&[("a", 2 + again as i64)]);
        let once = done(&["m-0", "m-1"]);
        let t = tally(&sent(&TWO), &once, &finals, &ledger(&[]));
        assert_eq!((t.lost, t.applied_twice), (0, again));
    }
}

#[test]
fn a_value_above_the_completed_count_was_applied_twice() {
    let completions = done(&["m-0", "m-1"]);
    let t = tally(
        &sent(&TWO),
        &completions,
        &values(&[("a", 4)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (0, 2));
}

#[test]
fn a_double_seen_in_the_completions_and_in_the_value_is_counted_once() {
    let completions = done(&["m-0", "m-0", "m-1"]);
    let t = tally(
        &sent(&TWO),
        &completions,
        &values(&[("a", 3)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (0, 1));
}

#[test]
fn a_loss_and_a_double_that_the_completions_show_do_not_cancel() {
    // Without a value, and with the one that would hide both.
    for finals in [values(&[]), values(&[("a", 2)])] {
        let t = tally(&sent(&TWO), &done(&["m-0", "m-0"]), &finals, &ledger(&[]));
        assert_eq!((t.lost, t.applied_twice), (1, 1));
    }
    // The double is only in the value: 1 completed, 1 unanswered, 3 applied.
    let t = tally(
        &sent(&TWO),
        &done(&["m-0"]),
        &values(&[("a", 3)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (1, 1));
}

/// The limit of a final value: one step gone and another applied twice leave
/// it as it should be.
#[test]
fn a_loss_and_a_double_within_one_value_cancel() {
    let completions = done(&["m-0", "m-1"]);
    let t = tally(
        &sent(&TWO),
        &completions,
        &values(&[("a", 2)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (0, 0));
}

/// Applied but never answered: the value holds it, and that is no double.
#[test]
fn an_unanswered_command_that_was_applied_is_not_a_double() {
    let t = tally(
        &sent(&TWO),
        &done(&["m-0"]),
        &values(&[("a", 2)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (1, 0));
}

#[test]
fn completed_commands_gone_from_the_value_are_lost() {
    let commands = sent(&[("a", "m-0"), ("b", "m-1"), ("a", "m-2"), ("b", "m-3")]);
    let completions = done(&["m-0", "m-1", "m-2"]);
    // Both of `a` are gone; `b` kept what completed, and one never did.
    let t = tally(
        &commands,
        &completions,
        &values(&[("a", 0), ("b", 1)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (3, 0));
    // A gain of one agent does not hide the loss of another.
    let t = tally(
        &commands,
        &done(&["m-0", "m-1", "m-2", "m-3"]),
        &values(&[("a", 0), ("b", 4)]),
        &ledger(&[]),
    );
    assert_eq!((t.lost, t.applied_twice), (2, 2));
}

#[test]
fn repeated_calls_and_effects_are_counted_beyond_the_first() {
    let mut calls = ledger(&["m-0", "m-1"]);
    calls.tool_requests.insert("m-0".to_owned(), 4);
    calls.tool_effects.insert("m-0".to_owned(), 2);
    calls.llm.insert("m-1 1".to_owned(), 3);
    let completions = done(&["m-0", "m-1"]);
    let t = tally(&sent(&TWO), &completions, &values(&[]), &calls);
    assert_eq!(
        t,
        Tally {
            commands: 2,
            side_effects_repeated: 1,
            llm_calls_repeated: 2,
            tool_requests_repeated: 3,
            ..Tally::default()
        }
    );
}

#[test]
fn what_was_not_sent_by_the_crash_load_is_left_out() {
    let mut calls = ledger(&["m-0", "m-1"]);
    for marker in ["prime-m-0", "m-10"] {
        calls.llm.insert(format!("{marker} 1"), 5);
        calls.tool_requests.insert(marker.to_owned(), 5);
        calls.tool_effects.insert(marker.to_owned(), 5);
    }
    let completions = done(&["m-0", "prime-m-0", "prime-m-0", "m-1"]);
    let finals = values(&[("a", 2), ("other", 9)]);
    let t = tally(&sent(&TWO), &completions, &finals, &calls);
    assert_eq!(
        t,
        Tally {
            commands: 2,
            ..Tally::default()
        }
    );
}

/// Commands `m-0`, `m-1`, ... of agent `a`, completed with these values.
fn outputs(values: &[i64]) -> (Vec<Sent>, Vec<Done>) {
    let marker = |n: usize| format!("m-{n}");
    let sent = |n| Sent {
        agent: "a".to_owned(),
        marker: marker(n),
    };
    let done = |(n, value): (usize, &i64)| Done {
        marker: marker(n),
        value: *value,
    };
    (
        (0..values.len()).map(sent).collect(),
        values.iter().enumerate().map(done).collect(),
    )
}

/// `(lost, applied_twice, state_regressions, value_gaps)` of agent `a`, at 0
/// before the first output.
fn damage(values: &[i64]) -> (u64, u64, u64, u64) {
    let (sent, completions) = outputs(values);
    let counters = follow_counters(&sent, &completions, 0);
    let t = tally(&sent, &completions, &counters.final_values, &ledger(&[]));
    (
        t.lost,
        t.applied_twice,
        counters.state_regressions,
        counters.value_gaps,
    )
}

#[test]
fn a_state_that_went_back_is_a_loss_of_what_the_last_output_lacks() {
    // Ten steps, back to 5, one more.
    let got = damage(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 6]);
    assert_eq!(got, (5, 0, 1, 0));
}

#[test]
fn damage_that_cancels_in_the_final_value_shows_in_the_sequence() {
    // Two unseen applications, then two steps gone: 6 outputs, value 6.
    assert_eq!(damage(&[1, 2, 5, 6, 5, 6]), (0, 0, 1, 2));
    // The other way round.
    assert_eq!(damage(&[1, 2, 1, 2, 5, 6]), (0, 0, 1, 2));
    // The same value again is a state that went back by one step.
    assert_eq!(damage(&[1, 2, 2, 4]), (0, 0, 1, 1));
    // Before the first output counts as well.
    assert_eq!(damage(&[2, 3]), (0, 1, 0, 1));
}

#[test]
fn a_correct_sequence_starts_where_the_priming_load_left_it() {
    // Two agents, their outputs mixed; `b` has an unanswered command, and the
    // completions of other loads are none of theirs.
    let commands = sent(&[("a", "m-0"), ("b", "m-1"), ("a", "m-2"), ("b", "m-3")]);
    let completions: Vec<Done> = [("prime-m-0", 1), ("m-2", 2), ("m-1", 2), ("m-0", 3)]
        .map(|(marker, value)| Done {
            marker: marker.to_owned(),
            value,
        })
        .into();
    let counters = follow_counters(&commands, &completions, 1);
    assert_eq!(counters.final_values, values(&[("a", 2), ("b", 1)]));
    assert_eq!((counters.state_regressions, counters.value_gaps), (0, 0));
}
