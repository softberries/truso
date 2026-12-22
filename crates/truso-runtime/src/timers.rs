//! The timer wheel of a partition: when its agents' timers and wait
//! timeouts come due.
//!
//! The wheel is a view of the partition's cells, never a source of truth: it
//! holds an entry for each timer a cell holds and each open wait with a
//! timeout, with its due time, and is rebuilt from the cells when the
//! partition is opened. An erased or quarantined agent holds no entry.
//!
//! Firing an entry queues a command to the agent's partition
//! ([`crate::dispatch::Dispatcher::fire`]); `step` consumes it only if the
//! cell still holds the timer or wait with that due time. An entry leaves
//! the wheel only when an update shows that the cell no longer holds it. A
//! firing that is lost, or not consumed, is returned again
//! [`RESEND_AFTER`] of the node's monotonic time after its send ended
//! ([`Sending`]), then after twice as long each time, up to
//! [`MAX_RESEND_AFTER`], because a firing whose step can never commit adds a
//! dead letter at each send. It is never returned while it is queued or
//! being sent: the queue holds each firing at most once, however slow the sends
//! are. A firing is never sent before its due time on the node's wall clock.
//!
//! The intervals are kept in the wheel only. A rebuilt wheel, and an entry
//! that left the wheel and came back, start again at [`RESEND_AFTER`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use truso_core::{Agent, AgentCell, AgentId, Timestamp, WaitId};

/// How long after the first send of a firing ended the wheel returns it
/// again if the cell has not consumed it, on the node's monotonic clock.
/// Each further resend waits twice as long as the one before, up to
/// [`MAX_RESEND_AFTER`].
pub(crate) const RESEND_AFTER: Duration = Duration::from_secs(30);

/// The longest the wheel waits after the end of a firing's send before it
/// returns the firing again.
pub(crate) const MAX_RESEND_AFTER: Duration = Duration::from_secs(600);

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
    /// Tells the wheel when this firing's send ended.
    pub sending: Sending,
}

/// When the send of one returned firing ended, as a success or not, in the
/// node's monotonic time; shared by the firing and its wheel entry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Sending(Arc<OnceLock<Duration>>);

impl Sending {
    /// Records that the send ended at `mono`; only the first call counts.
    pub fn end(&self, mono: Duration) {
        let _ = self.0.set(mono);
    }

    /// When the send ended; `None` while the firing is queued or being sent.
    fn ended(&self) -> Option<Duration> {
        self.0.get().copied()
    }
}

/// What the wheel knows of a firing it returned.
#[derive(Debug, PartialEq, Eq)]
struct Sent {
    /// The firing's send.
    sending: Sending,
    /// The monotonic time the wheel last found the send not ended.
    checked: Duration,
    /// How long after the end of this send the firing is returned again.
    resend_after: Duration,
}

impl Sent {
    /// When to look at the entry again: `resend_after` after its send
    /// ended, or, while it has not, after it was last checked.
    fn next(&self) -> Duration {
        self.sending.ended().unwrap_or(self.checked) + self.resend_after
    }
}

/// The due timers and wait timeouts of one partition's agents.
#[derive(Debug, Default)]
pub(crate) struct Wheel {
    /// Every entry by due time, agent and id, with its last firing if
    /// [`Wheel::take_due`] returned it.
    entries: BTreeMap<(Timestamp, AgentId, What), Option<Sent>>,
    /// Firings not sent yet whose entry has left the wheel, so that an
    /// entry coming back with the same key is not queued a second time.
    leaving: HashMap<(Timestamp, AgentId, What), Sent>,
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
    /// time keeps its last firing.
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
        let mut kept: HashMap<(Timestamp, What), Option<Sent>> = old
            .into_iter()
            .filter_map(|(due, what)| {
                let sent = self
                    .entries
                    .remove(&(due, agent_id.clone(), what.clone()))?;
                Some(((due, what), sent))
            })
            .collect();
        for (due, what) in &wanted {
            let key = (*due, agent_id.clone(), what.clone());
            let sent = match kept.remove(&(*due, what.clone())) {
                Some(sent) => sent,
                None => self
                    .leaving
                    .remove(&key)
                    .filter(|sent| sent.sending.ended().is_none()),
            };
            self.entries.insert(key, sent);
        }
        for ((due, what), sent) in kept {
            if let Some(sent) = sent.filter(|sent| sent.sending.ended().is_none()) {
                self.leaving.insert((due, agent_id.clone(), what), sent);
            }
        }
        if !wanted.is_empty() {
            self.by_agent.insert(agent_id.clone(), wanted);
        }
    }

    /// When to call [`Wheel::take_due`] next, in the node's monotonic time,
    /// at the wall-clock time `now` and the monotonic time `mono`; `None`
    /// if the wheel is empty. It is `mono` if an entry due was never
    /// returned, else the earliest of the next due time and the times at
    /// which the due entries already returned are to be looked at again.
    ///
    /// An entry not due at `now` counts by its due time only, also if it
    /// was returned before the wall clock was stepped back: `take_due` does
    /// not return it before that. So after a `take_due` that returned
    /// nothing, this is later than `mono`, and the runner does not spin.
    pub fn next_wake(&self, now: Timestamp, mono: Duration) -> Option<Duration> {
        let mut wake: Option<Duration> = None;
        for ((at, _, _), sent) in &self.entries {
            let due = *at <= now;
            let next = if due {
                sent.as_ref().map_or(mono, Sent::next)
            } else {
                let ahead = at.as_millis().saturating_sub(now.as_millis());
                mono + Duration::from_millis(u64::try_from(ahead).unwrap_or_default())
            };
            wake = Some(wake.map_or(next, |wake| wake.min(next)));
            if !due {
                break;
            }
        }
        wake
    }

    /// The entries due at or before the wall-clock time `now` that were
    /// never returned, or whose resend interval has passed since their last
    /// send ended, at the monotonic time `mono`; in due order, then agent
    /// id, then id. The interval is [`RESEND_AFTER`], doubled at each resend
    /// up to [`MAX_RESEND_AFTER`]. The caller ends each one's
    /// [`Firing::sending`]; until then the entry is not returned again. The
    /// entries stay in the wheel.
    pub fn take_due(&mut self, now: Timestamp, mono: Duration) -> Vec<Firing> {
        self.leaving
            .retain(|_, sent| sent.sending.ended().is_none());
        let mut due = Vec::new();
        for ((at, agent_id, what), sent) in &mut self.entries {
            if *at > now {
                break;
            }
            let resend_after = match sent {
                None => RESEND_AFTER,
                Some(sent) => {
                    if sent.sending.ended().is_none() {
                        sent.checked = mono;
                        continue;
                    }
                    if mono < sent.next() {
                        continue;
                    }
                    (sent.resend_after * 2).min(MAX_RESEND_AFTER)
                }
            };
            let sending = Sending::default();
            *sent = Some(Sent {
                sending: sending.clone(),
                checked: mono,
                resend_after,
            });
            due.push(Firing {
                agent_id: agent_id.clone(),
                due: *at,
                what: what.clone(),
                sending,
            });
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
        assert_eq!(
            wheel.next_wake(ms(4), Duration::from_secs(1)),
            Some(Duration::from_millis(1_006))
        );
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
        for firing in &firings {
            firing.sending.end(Duration::ZERO);
        }
        assert_eq!(
            wheel.next_wake(ms(50), Duration::ZERO),
            Some(Duration::from_millis(40))
        );
    }

    #[test]
    fn wheel_does_not_return_an_entry_twice_within_30s_and_does_after() {
        let mut wheel = Wheel::default();
        wheel.update(&id("a"), &cell(&[("t", 10)], &[]), false);
        let start = Duration::from_secs(100);
        let first = wheel.take_due(ms(10), start);
        assert_eq!(seen(&first), [row("a", 10, "t:t")]);
        first[0].sending.end(start);
        assert_eq!(wheel.next_wake(ms(10), start), Some(start + RESEND_AFTER));
        let almost = start + RESEND_AFTER - Duration::from_millis(1);
        assert!(wheel.take_due(ms(100_000), almost).is_empty());
        let again = wheel.take_due(ms(100_000), start + RESEND_AFTER);
        assert_eq!(seen(&again), [row("a", 10, "t:t")]);
        // An update that keeps the entry keeps its mark.
        wheel.update(&id("a"), &cell(&[("t", 10)], &[]), false);
        assert!(wheel.take_due(ms(100_000), start + RESEND_AFTER).is_empty());
    }

    /// A firing never consumed is returned less and less often, each
    /// interval counted from the end of the send before it.
    #[test]
    fn resends_of_an_unconsumed_entry_back_off_up_to_600s() {
        let held = cell(&[("t", 10)], &[]);
        let cells = HashMap::from([(id("a"), held.clone())]);
        let mut wheel = Wheel::rebuild(&cells, &HashSet::new());
        let late = ms(100_000_000);
        let mut mono = Duration::ZERO;
        let mut firing = wheel.take_due(late, mono).remove(0);
        for secs in [30, 60, 120, 240, 480, 600, 600, 600] {
            // The send takes a while; the interval starts at its end.
            mono += Duration::from_secs(7);
            firing.sending.end(mono);
            // An update that keeps the entry keeps its interval.
            wheel.update(&id("a"), &held, false);
            let resend = mono + Duration::from_secs(secs);
            assert_eq!(wheel.next_wake(late, mono), Some(resend), "{secs}");
            let almost = resend - Duration::from_millis(1);
            assert!(wheel.take_due(late, almost).is_empty(), "{secs}");
            let mut again = wheel.take_due(late, resend);
            assert_eq!(seen(&again), [row("a", 10, "t:t")], "{secs}");
            firing = again.remove(0);
            mono = resend;
        }

        // An entry that left the wheel after its send ended, and one of a
        // rebuilt wheel, start again at 30 s.
        firing.sending.end(mono);
        wheel.update(&id("a"), &cell(&[], &[]), false);
        wheel.update(&id("a"), &held, false);
        for mut wheel in [wheel, Wheel::rebuild(&cells, &HashSet::new())] {
            wheel.take_due(late, mono)[0].sending.end(mono);
            let resend = mono + Duration::from_secs(30);
            assert_eq!(wheel.next_wake(late, mono), Some(resend));
            assert_eq!(wheel.take_due(late, resend).len(), 1);
        }
    }

    #[test]
    fn wheel_does_not_return_an_entry_whose_send_has_not_ended() {
        let mut wheel = Wheel::default();
        let held = cell(&[("t", 10)], &[]);
        wheel.update(&id("a"), &held, false);
        let first = wheel.take_due(ms(10), Duration::ZERO);
        assert_eq!(first.len(), 1);
        let mono = Duration::from_secs(100);
        assert!(wheel.take_due(ms(10), mono).is_empty());
        assert_eq!(wheel.next_wake(ms(10), mono), Some(mono + RESEND_AFTER));
        // Nor if the entry leaves the wheel and comes back meanwhile.
        wheel.update(&id("a"), &cell(&[], &[]), false);
        assert_eq!(wheel.next_wake(ms(10), mono), None);
        assert!(wheel.take_due(ms(10), mono).is_empty());
        wheel.update(&id("a"), &held, false);
        assert_eq!(wheel.next_wake(ms(10), mono), Some(mono + RESEND_AFTER));
        assert!(wheel.take_due(ms(10), mono).is_empty());
        first[0].sending.end(mono);
        assert_eq!(wheel.next_wake(ms(10), mono), Some(mono + RESEND_AFTER));
        assert_eq!(wheel.take_due(ms(10), mono + RESEND_AFTER).len(), 1);
    }

    /// The record of a firing whose entry left the wheel goes once its send
    /// has ended; an entry coming back after that is new.
    #[test]
    fn firing_that_left_the_wheel_is_forgotten_once_sent() {
        let mut wheel = Wheel::default();
        let held = cell(&[("t", 10)], &[]);
        wheel.update(&id("a"), &held, false);
        let first = wheel.take_due(ms(10), Duration::ZERO);
        wheel.update(&id("a"), &cell(&[], &[]), false);
        assert_eq!(wheel.leaving.len(), 1);
        first[0].sending.end(Duration::ZERO);
        assert!(wheel.take_due(ms(10), Duration::ZERO).is_empty());
        assert!(wheel.leaving.is_empty());
        wheel.update(&id("a"), &held, false);
        assert_eq!(wheel.take_due(ms(10), Duration::ZERO).len(), 1);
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
        let first = wheel.take_due(ms(1_000), Duration::ZERO);
        assert_eq!(seen(&first), [row("a", 1_000, "t:t")]);
        first[0].sending.end(Duration::ZERO);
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

    /// The wall clock is stepped back past the due time of an entry already
    /// returned: the wheel returns nothing, and asks to be looked at when
    /// the entry is due again, not at once.
    #[test]
    fn next_wake_waits_for_the_due_time_after_the_wall_clock_steps_back() {
        for ended in [true, false] {
            let mut wheel = Wheel::default();
            wheel.update(&id("a"), &cell(&[("t", 10)], &[]), false);
            let first = wheel.take_due(ms(10), Duration::ZERO);
            assert_eq!(first.len(), 1);
            if ended {
                first[0].sending.end(Duration::ZERO);
            }
            let mono = Duration::from_secs(30);
            assert!(wheel.take_due(ms(5), mono).is_empty());
            assert_eq!(
                wheel.next_wake(ms(5), mono),
                Some(mono + Duration::from_millis(5)),
                "ended: {ended}"
            );
        }
    }

    /// Over generated histories (agents gaining and losing timers, sends
    /// ending or not, the wall clock stepped both ways): a wheel that
    /// returns nothing never asks to be looked at again at once, and one
    /// that asks for later has nothing to return.
    #[test]
    fn next_wake_agrees_with_take_due() {
        for seed in 0..200u64 {
            // A linear congruential generator: the same histories each run.
            let mut state = seed;
            let mut below = |n: u64| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) % n
            };
            let mut wheel = Wheel::default();
            let mut unended: Vec<Firing> = Vec::new();
            let (mut now, mut mono) = (0i64, Duration::ZERO);
            for step in 0..200 {
                match below(5) {
                    0 => {
                        let agent = ["a", "b", "c"][below(3) as usize];
                        let timers: Vec<(&str, i64)> = ["t1", "t2", "t3"][..below(4) as usize]
                            .iter()
                            .map(|t| (*t, below(20) as i64 * 5_000))
                            .collect();
                        wheel.update(&id(agent), &cell(&timers, &[]), false);
                    }
                    1 => {
                        let ahead = below(40_000);
                        now += ahead as i64;
                        mono += Duration::from_millis(ahead);
                    }
                    2 => now = below(100_000) as i64,
                    3 => mono += Duration::from_secs(below(700)),
                    _ => {
                        if !unended.is_empty() {
                            let at = below(unended.len() as u64) as usize;
                            unended.swap_remove(at).sending.end(mono);
                        }
                    }
                }
                let before = wheel.next_wake(ms(now), mono);
                let taken = wheel.take_due(ms(now), mono);
                if before.is_none_or(|wake| wake > mono) {
                    assert!(taken.is_empty(), "seed {seed}, step {step}: late");
                }
                if taken.is_empty() {
                    let wake = wheel.next_wake(ms(now), mono);
                    assert!(
                        wake.is_none_or(|wake| wake > mono),
                        "seed {seed}, step {step}: wake {wake:?} at {mono:?}"
                    );
                }
                unended.extend(taken);
            }
        }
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
        assert_eq!(later.next_wake(ms(10), Duration::ZERO), None);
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
        assert_eq!(
            wheel.next_wake(ms(10), Duration::ZERO),
            Some(Duration::from_millis(30))
        );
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
