//! The timer wheel of a partition: when its agents' timers and wait
//! timeouts come due.
//!
//! The wheel is a view of the partition's cells, never a source of truth: it
//! holds an entry for each timer a cell holds and each open wait with a
//! timeout, with its due time, and is rebuilt from the cells when the
//! partition is opened. An erased or quarantined agent holds no entry.
//!
//! Firing an entry sends a command to the agent's partition
//! ([`crate::dispatch::Dispatcher::fire`]); `step` consumes it only if the
//! cell still holds the timer or wait with that due time. An entry leaves
//! the wheel only when an update shows that the cell no longer holds it, so
//! a firing that is lost, or not yet consumed, is sent again after
//! [`RESEND_AFTER`] of the node's monotonic time. A firing is never sent
//! before its due time on the node's wall clock.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use truso_core::{Agent, AgentCell, AgentId, Timestamp, WaitId};

/// How long after sending a firing that the cell has not consumed the
/// wheel sends it again, on the node's monotonic clock.
pub(crate) const RESEND_AFTER: Duration = Duration::from_secs(30);

/// What came due.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum What {
    /// The timer with this id.
    Timer(String),
    /// The timeout of this wait.
    Wait(WaitId),
}

/// As derived, but a timer id is never printed: its length is.
impl std::fmt::Debug for What {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            What::Timer(id) => f.debug_struct("Timer").field("id_len", &id.len()).finish(),
            What::Wait(wait) => f.debug_tuple("Wait").field(wait).finish(),
        }
    }
}

/// A timer or wait timeout that came due, to be sent to its agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Firing {
    /// The agent that holds it.
    pub agent_id: AgentId,
    /// Its due time.
    pub due: Timestamp,
    /// Which timer or wait.
    pub what: What,
}

/// The due timers and wait timeouts of one partition's agents.
#[derive(Debug, Default)]
pub(crate) struct Wheel {
    /// Every entry by due time, agent and id, with the monotonic time it was
    /// last returned by [`Wheel::take_due`], if it was.
    entries: BTreeMap<(Timestamp, AgentId, What), Option<Duration>>,
    /// The keys of each agent's entries.
    by_agent: HashMap<AgentId, Vec<(Timestamp, What)>>,
}

impl Wheel {
    /// The wheel of `cells`, of which the agents in `quarantined` hold
    /// nothing; due times already passed are kept, and fire at the first
    /// [`Wheel::take_due`].
    pub fn rebuild<A: Agent>(
        cells: &HashMap<AgentId, AgentCell<A>>,
        quarantined: &HashSet<AgentId>,
    ) -> Wheel {
        let mut wheel = Wheel::default();
        for (agent_id, cell) in cells {
            wheel.update(agent_id, cell, quarantined.contains(agent_id));
        }
        wheel
    }

    /// Makes the entries of `agent_id` those `cell` holds: its timers and
    /// its open waits with a timeout; none if the cell is erased or the
    /// agent `quarantined`. An entry the cell still holds with the same due
    /// time keeps when it was last returned.
    pub fn update<A: Agent>(&mut self, agent_id: &AgentId, cell: &AgentCell<A>, quarantined: bool) {
        let wanted: Vec<(Timestamp, What)> = if cell.erased || quarantined {
            Vec::new()
        } else {
            let timers = cell
                .timers
                .iter()
                .map(|(id, due)| (*due, What::Timer(id.clone())));
            let waits = cell
                .waits
                .iter()
                .filter_map(|(wait, due)| Some(((*due)?, What::Wait(wait.clone()))));
            timers.chain(waits).collect()
        };
        let old = self.by_agent.remove(agent_id).unwrap_or_default();
        let mut kept: HashMap<(Timestamp, What), Option<Duration>> = old
            .into_iter()
            .filter_map(|(due, what)| {
                let sent = self
                    .entries
                    .remove(&(due, agent_id.clone(), what.clone()))?;
                Some(((due, what), sent))
            })
            .collect();
        if wanted.is_empty() {
            return;
        }
        for (due, what) in &wanted {
            let sent = kept.remove(&(*due, what.clone())).flatten();
            self.entries
                .insert((*due, agent_id.clone(), what.clone()), sent);
        }
        self.by_agent.insert(agent_id.clone(), wanted);
    }

    /// The earliest due time of an entry not returned yet by
    /// [`Wheel::take_due`]; `None` if there is none.
    pub fn next_due(&self) -> Option<Timestamp> {
        self.entries
            .iter()
            .find(|(_, sent)| sent.is_none())
            .map(|((due, _, _), _)| *due)
    }

    /// The earliest monotonic time at which an entry already returned is
    /// returned again ([`RESEND_AFTER`] after it was); `None` if there is
    /// none.
    pub fn next_resend(&self) -> Option<Duration> {
        self.entries
            .values()
            .filter_map(|sent| sent.map(|at| at + RESEND_AFTER))
            .min()
    }

    /// The entries due at or before the wall-clock time `now` that were not
    /// returned within [`RESEND_AFTER`] before the monotonic time `mono`, in
    /// due order, then agent id, then id; each is marked as returned at
    /// `mono`. The entries stay in the wheel.
    pub fn take_due(&mut self, now: Timestamp, mono: Duration) -> Vec<Firing> {
        let mut due = Vec::new();
        for ((at, agent_id, what), sent) in &mut self.entries {
            if *at > now {
                break;
            }
            let resend = sent.is_none_or(|last| mono.saturating_sub(last) >= RESEND_AFTER);
            if resend {
                *sent = Some(mono);
                due.push(Firing {
                    agent_id: agent_id.clone(),
                    due: *at,
                    what: what.clone(),
                });
            }
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use counter::Counter;

    use super::*;

    fn ms(ms: i64) -> Timestamp {
        Timestamp::from_millis(ms)
    }

    fn cell(timers: &[(&str, i64)], waits: &[(&str, Option<i64>)]) -> AgentCell<Counter> {
        AgentCell {
            timers: timers
                .iter()
                .map(|(id, due)| ((*id).into(), ms(*due)))
                .collect(),
            waits: waits
                .iter()
                .map(|(wait, due)| (WaitId((*wait).into()), due.map(ms)))
                .collect(),
            ..AgentCell::default()
        }
    }

    fn id(agent: &str) -> AgentId {
        AgentId::from(agent)
    }

    /// `(agent, due, id)` of each firing.
    fn seen(firings: &[Firing]) -> Vec<(String, i64, String)> {
        firings
            .iter()
            .map(|f| {
                let what = match &f.what {
                    What::Timer(id) => format!("t:{id}"),
                    What::Wait(wait) => format!("w:{wait}"),
                };
                (f.agent_id.as_str().to_owned(), f.due.as_millis(), what)
            })
            .collect()
    }

    fn row(agent: &str, due: i64, what: &str) -> (String, i64, String) {
        (agent.to_owned(), due, what.to_owned())
    }

    #[test]
    fn wheel_returns_due_entries_in_order() {
        let mut wheel = Wheel::default();
        wheel.update(&id("b"), &cell(&[("x", 20), ("a", 20)], &[]), false);
        wheel.update(
            &id("a"),
            &cell(&[("late", 90)], &[("a:w1", Some(20)), ("a:w2", None)]),
            false,
        );
        wheel.update(&id("c"), &cell(&[("first", 10)], &[]), false);
        assert_eq!(wheel.next_due(), Some(ms(10)));
        let firings = wheel.take_due(ms(50), Duration::ZERO);
        assert_eq!(
            seen(&firings),
            [
                row("c", 10, "t:first"),
                row("a", 20, "w:a:w1"),
                row("b", 20, "t:a"),
                row("b", 20, "t:x"),
            ]
        );
        assert_eq!(wheel.next_due(), Some(ms(90)));
    }

    #[test]
    fn wheel_does_not_return_an_entry_twice_within_30s_and_does_after() {
        let mut wheel = Wheel::default();
        wheel.update(&id("a"), &cell(&[("t", 10)], &[]), false);
        let start = Duration::from_secs(100);
        assert_eq!(wheel.take_due(ms(10), start).len(), 1);
        assert_eq!(wheel.next_due(), None);
        assert_eq!(wheel.next_resend(), Some(start + RESEND_AFTER));
        let almost = start + RESEND_AFTER - Duration::from_millis(1);
        assert!(wheel.take_due(ms(100_000), almost).is_empty());
        let again = wheel.take_due(ms(100_000), start + RESEND_AFTER);
        assert_eq!(seen(&again), [row("a", 10, "t:t")]);
        // An update that keeps the entry keeps its mark.
        wheel.update(&id("a"), &cell(&[("t", 10)], &[]), false);
        assert!(wheel.take_due(ms(100_000), start + RESEND_AFTER).is_empty());
    }

    #[test]
    fn wheel_never_returns_an_entry_before_its_due_time() {
        let mut wheel = Wheel::default();
        wheel.update(
            &id("a"),
            &cell(&[("t", 1_000)], &[("a:w1", Some(2_000))]),
            false,
        );
        for now in [0, 500, 999] {
            assert!(wheel.take_due(ms(now), Duration::ZERO).is_empty(), "{now}");
        }
        assert_eq!(
            seen(&wheel.take_due(ms(1_000), Duration::ZERO)),
            [row("a", 1_000, "t:t")]
        );
        assert!(
            wheel
                .take_due(ms(1_999), Duration::from_secs(10))
                .is_empty()
        );
        assert_eq!(
            seen(&wheel.take_due(ms(2_000), Duration::from_secs(60))),
            [row("a", 1_000, "t:t"), row("a", 2_000, "w:a:w1")]
        );
    }

    #[test]
    fn wheel_skips_erased_and_quarantined() {
        let mut erased = cell(&[("t", 10)], &[]);
        erased.erased = true;
        let cells = HashMap::from([
            (id("ok"), cell(&[("t", 10)], &[])),
            (id("erased"), erased),
            (
                id("quarantined"),
                cell(&[("t", 10)], &[("quarantined:w1", Some(10))]),
            ),
        ]);
        let quarantined = HashSet::from([id("quarantined")]);
        let mut wheel = Wheel::rebuild(&cells, &quarantined);
        assert_eq!(
            seen(&wheel.take_due(ms(10), Duration::ZERO)),
            [row("ok", 10, "t:t")]
        );

        // An agent erased or quarantined later loses its entries.
        let mut later = Wheel::default();
        later.update(&id("a"), &cell(&[("t", 10)], &[]), false);
        later.update(&id("b"), &cell(&[("t", 10)], &[]), false);
        let mut gone = cell(&[], &[]);
        gone.erased = true;
        later.update(&id("a"), &gone, false);
        later.update(&id("b"), &cell(&[("t", 10)], &[]), true);
        assert!(later.take_due(ms(10), Duration::ZERO).is_empty());
        assert_eq!(later.next_due(), None);
        assert!(later.by_agent.is_empty());
    }

    #[test]
    fn update_drops_fired_and_cancelled_entries() {
        let mut wheel = Wheel::default();
        wheel.update(
            &id("a"),
            &cell(
                &[("fired", 10), ("cancelled", 20), ("kept", 30)],
                &[("a:w1", Some(10))],
            ),
            false,
        );
        assert_eq!(wheel.take_due(ms(10), Duration::ZERO).len(), 2);
        // The firing and the reply were consumed; one timer was cancelled,
        // one rescheduled.
        wheel.update(&id("a"), &cell(&[("kept", 40)], &[]), false);
        assert_eq!(wheel.next_due(), Some(ms(40)));
        assert_eq!(wheel.next_resend(), None);
        assert!(wheel.take_due(ms(39), Duration::from_secs(60)).is_empty());
        assert_eq!(
            seen(&wheel.take_due(ms(40), Duration::from_secs(60))),
            [row("a", 40, "t:kept")]
        );
        wheel.update(&id("a"), &cell(&[], &[]), false);
        assert!(wheel.entries.is_empty() && wheel.by_agent.is_empty());
    }

    #[test]
    fn rebuild_equals_updates() {
        let cells = HashMap::from([
            (
                id("a"),
                cell(
                    &[("t1", 30), ("t2", 10)],
                    &[("a:w1", Some(5)), ("a:w2", None)],
                ),
            ),
            (id("b"), cell(&[("t1", 10)], &[])),
            (id("c"), cell(&[], &[])),
        ]);
        let mut rebuilt = Wheel::rebuild(&cells, &HashSet::new());
        let mut updated = Wheel::default();
        updated.update(&id("c"), &cell(&[("old", 1)], &[]), false);
        updated.update(&id("b"), &cells[&id("b")], false);
        updated.update(&id("a"), &cell(&[("x", 99)], &[]), false);
        updated.update(&id("a"), &cells[&id("a")], false);
        updated.update(&id("c"), &cells[&id("c")], false);
        assert_eq!(rebuilt.entries, updated.entries);
        assert_eq!(
            rebuilt.take_due(ms(100), Duration::ZERO),
            updated.take_due(ms(100), Duration::ZERO)
        );
    }
}
