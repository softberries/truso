//! The timer wheel of a partition: when its agents' timers and wait
//! timeouts come due.
//!
//! The wheel is a view of the partition's cells, never a source of truth: it
//! holds an entry for each timer a cell holds and each open wait with a
//! timeout, with its due time, if that is before its horizon. An erased or
//! quarantined agent holds no entry.
//!
//! The wheel is filled from the partition's store, which has a row for each
//! timer and wait of every agent, evicted ones included
//! ([`crate::store::PartitionStore::timer_window`]): when the partition is
//! opened, and again when the wheel asks for it ([`Wheel::refill_wanted`]).
//! A refill moves the horizon to [`WHEEL_WINDOW`] ahead, or less far if more
//! than [`WHEEL_MAX_AHEAD`] entries come due before that. The next one is
//! wanted halfway to the horizon, so an entry left out is in the wheel
//! before it is due.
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
//! The intervals are kept in the wheel only, so an entry returned stays in it
//! whatever the horizon. The wheel of a new owner, and an entry whose timer
//! was dropped by its cell and came back, start again at [`RESEND_AFTER`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use truso_core::{Agent, AgentCell, AgentId, Timestamp, WaitId};

use crate::store::{TimerRow, Window};

/// How far ahead a refill of the wheel reads the store.
pub(crate) const WHEEL_WINDOW: Duration = Duration::from_secs(60);

/// The most entries not yet due a refill of the wheel reads. Those already
/// due are always read.
pub(crate) const WHEEL_MAX_AHEAD: usize = 10_000;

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

/// How far a wheel reaches since its last refill.
#[derive(Debug)]
struct Reach {
    /// The wheel holds the entries due before this time.
    horizon: Timestamp,
    /// Whether the store may hold rows due at or after `horizon`.
    more: bool,
    /// When the next refill is wanted if there are `more`.
    refill_at: Timestamp,
    /// Whether the wheel has held an entry since the refill.
    filled: bool,
}

/// The timers and wait timeouts of one partition's agents that come due
/// soon.
#[derive(Debug, Default)]
pub(crate) struct Wheel {
    /// The entries by due time, agent and id, each with its last firing if
    /// [`Wheel::take_due`] returned it.
    entries: BTreeMap<(Timestamp, AgentId, What), Option<Sent>>,
    /// Firings not sent yet whose entry has left the wheel, so that an
    /// entry coming back with the same key is not queued a second time.
    leaving: HashMap<(Timestamp, AgentId, What), Sent>,
    /// The keys of each agent's entries.
    by_agent: HashMap<AgentId, BTreeSet<(Timestamp, What)>>,
    /// What the last refill read; `None` before the first, when the wheel
    /// holds every entry it is given.
    reach: Option<Reach>,
}

impl Wheel {
    /// Takes in what the store holds up to `window.horizon`, read at the
    /// wall-clock time `now`: adds the rows the wheel lacks, except those of
    /// the agents in `quarantined`, and drops the entries due at or after
    /// the horizon, which a later refill reads again. An entry already
    /// returned is neither dropped nor changed, so a refill resends nothing.
    pub fn refill(&mut self, window: Window, quarantined: &HashSet<AgentId>, now: Timestamp) {
        let Window {
            rows,
            horizon,
            more,
        } = window;
        let first = (horizon, AgentId::from(""), What::Timer(String::new()));
        for (key, sent) in self.entries.split_off(&first) {
            if sent.is_some() {
                self.entries.insert(key, sent);
                continue;
            }
            let (due, agent_id, what) = key;
            if let Some(held) = self.by_agent.get_mut(&agent_id) {
                held.remove(&(due, what));
                if held.is_empty() {
                    self.by_agent.remove(&agent_id);
                }
            }
        }
        for row in rows {
            let TimerRow {
                due,
                agent_id,
                what,
            } = row;
            if quarantined.contains(&agent_id) {
                continue;
            }
            let held = self.by_agent.entry(agent_id.clone()).or_default();
            if held.insert((due, what.clone())) {
                self.entries.insert((due, agent_id, what), None);
            }
        }
        // At least a millisecond on, however near the horizon is: a refill
        // never wants another at once.
        let ahead = horizon.as_millis().saturating_sub(now.as_millis());
        let refill_at = now.as_millis().saturating_add((ahead / 2).max(1));
        self.reach = Some(Reach {
            horizon,
            more,
            refill_at: Timestamp::from_millis(refill_at),
            filled: !self.entries.is_empty(),
        });
    }

    /// Whether to refill the wheel at the wall-clock time `now`: the store
    /// may hold rows beyond the horizon, and either half the time to it has
    /// passed or the wheel has run empty since the last refill.
    pub fn refill_wanted(&self, now: Timestamp) -> bool {
        self.reach.as_ref().is_some_and(|reach| {
            let ran_empty = reach.filled && self.entries.is_empty();
            reach.more && (now >= reach.refill_at || ran_empty)
        })
    }

    /// The number of entries in the wheel.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Makes the entries of `agent_id` those `cell` holds: its timers and
    /// its open waits with a timeout; none if the cell is erased or the
    /// agent `quarantined`. An entry the cell still holds with the same due
    /// time keeps its last firing. One due at or after the horizon is left
    /// out, for a refill to read, unless it was returned already.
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
        let mut held = BTreeSet::new();
        for (due, what) in wanted {
            let key = (due, agent_id.clone(), what.clone());
            let sent = match kept.remove(&(due, what.clone())) {
                Some(sent) => sent,
                None => self
                    .leaving
                    .remove(&key)
                    .filter(|sent| sent.sending.ended().is_none()),
            };
            if let Some(reach) = &mut self.reach {
                if sent.is_none() && due >= reach.horizon {
                    reach.more = true;
                    continue;
                }
                reach.filled = true;
            }
            self.entries.insert(key, sent);
            held.insert((due, what));
        }
        for ((due, what), sent) in kept {
            if let Some(sent) = sent.filter(|sent| sent.sending.ended().is_none()) {
                self.leaving.insert((due, agent_id.clone(), what), sent);
            }
        }
        if !held.is_empty() {
            self.by_agent.insert(agent_id.clone(), held);
        }
    }

    /// When to call [`Wheel::take_due`] next, in the node's monotonic time,
    /// at the wall-clock time `now` and the monotonic time `mono`; `None`
    /// if the wheel is empty and the store holds nothing beyond it. It is
    /// `mono` if an entry due was never returned, else the earliest of the
    /// next due time, the times at which the due entries already returned
    /// are to be looked at again and, while the store may hold more, the
    /// time of the next refill ([`Wheel::refill_wanted`]).
    ///
    /// An entry not due at `now` counts by its due time only, also if it
    /// was returned before the wall clock was stepped back: `take_due` does
    /// not return it before that. So after the refill, if one is wanted,
    /// and a `take_due` that returned nothing, this is later than `mono`,
    /// and the runner does not spin.
    pub fn next_wake(&self, now: Timestamp, mono: Duration) -> Option<Duration> {
        let until = |at: Timestamp| {
            let ahead = at.as_millis().saturating_sub(now.as_millis());
            mono + Duration::from_millis(u64::try_from(ahead).unwrap_or_default())
        };
        let refill = self.reach.as_ref().filter(|reach| reach.more);
        let mut wake = refill.map(|reach| until(reach.refill_at));
        for ((at, _, _), sent) in &self.entries {
            let due = *at <= now;
            let next = if due {
                sent.as_ref().map_or(mono, Sent::next)
            } else {
                until(*at)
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
    use crate::store::TimerRow;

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

    fn none() -> HashSet<AgentId> {
        HashSet::new()
    }

    /// What the store returns for the timers `rows`, `(agent, due, id)`.
    fn window(rows: &[(&str, i64, &str)], horizon: i64, more: bool) -> Window {
        let rows = rows.iter().map(|(agent, due, timer)| TimerRow {
            due: ms(*due),
            agent_id: id(agent),
            what: What::Timer((*timer).into()),
        });
        Window {
            rows: rows.collect(),
            horizon: ms(horizon),
            more,
        }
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
        let mut wheel = Wheel::default();
        wheel.update(&id("a"), &held, false);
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
        // new wheel, start again at 30 s.
        firing.sending.end(mono);
        wheel.update(&id("a"), &cell(&[], &[]), false);
        wheel.update(&id("a"), &held, false);
        let mut new = Wheel::default();
        new.refill(window(&[("a", 10, "t")], 60_000, false), &none(), ms(0));
        for mut wheel in [wheel, new] {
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
        let mut wheel = Wheel::default();
        wheel.update(&id("ok"), &cell(&[("t", 10)], &[]), false);
        wheel.update(&id("erased"), &erased, false);
        let held = cell(&[("t", 10)], &[("quarantined:w1", Some(10))]);
        wheel.update(&id("quarantined"), &held, true);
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
    fn refill_equals_updates() {
        let mut updated = Wheel::default();
        updated.update(&id("c"), &cell(&[("old", 1)], &[]), false);
        updated.update(&id("b"), &cell(&[("t1", 10)], &[]), false);
        updated.update(&id("a"), &cell(&[("x", 99)], &[]), false);
        let a = cell(
            &[("t1", 30), ("t2", 10)],
            &[("a:w1", Some(5)), ("a:w2", None)],
        );
        updated.update(&id("a"), &a, false);
        updated.update(&id("c"), &cell(&[], &[]), false);
        let mut rows = window(
            &[("a", 10, "t2"), ("b", 10, "t1"), ("a", 30, "t1")],
            60_000,
            false,
        );
        rows.rows.push(TimerRow {
            due: ms(5),
            agent_id: id("a"),
            what: What::Wait(WaitId("a:w1".into())),
        });
        let mut refilled = Wheel::default();
        refilled.refill(rows, &none(), ms(0));
        assert_eq!(refilled.entries, updated.entries);
        assert_eq!(refilled.by_agent, updated.by_agent);
        assert_eq!(
            refilled.take_due(ms(100), Duration::ZERO),
            updated.take_due(ms(100), Duration::ZERO)
        );
    }

    #[test]
    fn refilled_wheel_leaves_out_entries_at_or_after_the_horizon() {
        let mut wheel = Wheel::default();
        // Never refilled, it holds every entry.
        let held = cell(&[("near", 10), ("at", 60_000), ("far", 900_000)], &[]);
        wheel.update(&id("a"), &held, false);
        assert_eq!(wheel.len(), 3);
        wheel.refill(window(&[("a", 10, "near")], 60_000, true), &none(), ms(0));
        assert_eq!(wheel.len(), 1);
        wheel.update(&id("a"), &held, false);
        assert_eq!(wheel.len(), 1);
        assert_eq!(
            seen(&wheel.take_due(ms(10), Duration::ZERO)),
            [row("a", 10, "t:near")]
        );
        // One dropped by a refill leaves nothing behind.
        wheel.update(&id("a"), &cell(&[], &[]), false);
        wheel.update(&id("b"), &cell(&[("t", 50_000)], &[]), false);
        wheel.refill(window(&[], 40_000, true), &none(), ms(0));
        assert!(wheel.entries.is_empty() && wheel.by_agent.is_empty());
    }

    #[test]
    fn update_inside_the_window_enters_and_outside_asks_for_more() {
        let mut wheel = Wheel::default();
        wheel.refill(window(&[], 60_000, false), &none(), ms(0));
        wheel.update(&id("a"), &cell(&[("in", 59_999)], &[]), false);
        assert_eq!(wheel.len(), 1);
        assert!(!wheel.refill_wanted(ms(59_999)), "nothing is left out");
        let waits = [("b:w1", Some(60_000))];
        wheel.update(&id("b"), &cell(&[], &waits), false);
        assert_eq!(wheel.len(), 1);
        assert!(!wheel.refill_wanted(ms(29_999)));
        assert!(wheel.refill_wanted(ms(30_000)));
        // Moved to a due time inside the window, it enters.
        wheel.update(&id("b"), &cell(&[], &[("b:w1", Some(100))]), false);
        assert_eq!(
            seen(&wheel.take_due(ms(100), Duration::ZERO)),
            [row("b", 100, "w:b:w1")]
        );
    }

    #[test]
    fn refill_keeps_the_resend_state_of_entries_it_holds() {
        let mut wheel = Wheel::default();
        let rows = [("a", 10, "ended"), ("a", 20, "sending")];
        wheel.refill(window(&rows, 60_000, false), &none(), ms(0));
        let first = wheel.take_due(ms(20), Duration::ZERO);
        assert_eq!(first.len(), 2);
        first[0].sending.end(Duration::ZERO);
        wheel.refill(window(&rows, 90_000, false), &none(), ms(30_000));
        assert_eq!(wheel.len(), 2);
        let almost = RESEND_AFTER - Duration::from_millis(1);
        assert!(wheel.take_due(ms(30_000), almost).is_empty());
        assert_eq!(
            seen(&wheel.take_due(ms(30_000), RESEND_AFTER)),
            [row("a", 10, "t:ended")]
        );
    }

    /// The wall clock steps back so far that a firing already returned is
    /// due beyond the new horizon: neither a refill nor an update forgets
    /// that it was sent.
    #[test]
    fn returned_entry_beyond_the_horizon_keeps_its_resend_state() {
        let mut wheel = Wheel::default();
        let held = cell(&[("t", 100_000)], &[]);
        wheel.update(&id("a"), &held, false);
        let first = wheel.take_due(ms(100_000), Duration::ZERO);
        wheel.refill(window(&[], 60_000, true), &none(), ms(0));
        wheel.update(&id("a"), &held, false);
        // Cancelled and set again while still being sent.
        wheel.update(&id("a"), &cell(&[], &[]), false);
        wheel.update(&id("a"), &held, false);
        first[0].sending.end(Duration::ZERO);
        wheel.refill(
            window(&[("a", 100_000, "t")], 160_000, false),
            &none(),
            ms(100_000),
        );
        let almost = RESEND_AFTER - Duration::from_millis(1);
        assert!(wheel.take_due(ms(100_000), almost).is_empty());
        assert_eq!(wheel.take_due(ms(100_000), RESEND_AFTER).len(), 1);
    }

    #[test]
    fn refill_skips_quarantined_agents() {
        let mut wheel = Wheel::default();
        let rows = [("held", 10, "t"), ("ok", 10, "t")];
        let quarantined = HashSet::from([id("held")]);
        wheel.refill(window(&rows, 60_000, false), &quarantined, ms(0));
        assert_eq!(
            seen(&wheel.take_due(ms(10), Duration::ZERO)),
            [row("ok", 10, "t:t")]
        );
    }

    #[test]
    fn refill_is_wanted_at_half_the_window() {
        let mut wheel = Wheel::default();
        assert!(!wheel.refill_wanted(ms(i64::MAX)), "never refilled");
        let rows = [("a", 50_000, "t")];
        wheel.refill(window(&rows, 61_000, true), &none(), ms(1_000));
        assert!(!wheel.refill_wanted(ms(30_999)));
        assert!(wheel.refill_wanted(ms(31_000)));
        // Just before a horizon the next refill is still ahead.
        wheel.refill(window(&rows, 31_001, true), &none(), ms(31_000));
        assert!(!wheel.refill_wanted(ms(31_000)));
        assert!(wheel.refill_wanted(ms(31_001)));
    }

    #[test]
    fn refill_is_wanted_when_the_wheel_runs_empty() {
        let mut wheel = Wheel::default();
        wheel.refill(window(&[("a", 10, "t")], 60_000, true), &none(), ms(0));
        assert!(!wheel.refill_wanted(ms(10)));
        assert_eq!(wheel.take_due(ms(10), Duration::ZERO).len(), 1);
        assert!(!wheel.refill_wanted(ms(10)), "the firing is not consumed");
        wheel.update(&id("a"), &cell(&[], &[]), false);
        assert!(wheel.refill_wanted(ms(10)));
        wheel.refill(window(&[], 60_010, true), &none(), ms(10));
        assert!(!wheel.refill_wanted(ms(10)));
    }

    #[test]
    fn empty_refill_does_not_ask_again_before_half_the_window() {
        let mut wheel = Wheel::default();
        wheel.refill(window(&[], 60_000, true), &none(), ms(0));
        for now in [0, 1, 29_999] {
            assert!(!wheel.refill_wanted(ms(now)), "{now}");
        }
        assert!(wheel.refill_wanted(ms(30_000)));
        // The same if every row it read is a quarantined agent's.
        let quarantined = HashSet::from([id("a")]);
        wheel.refill(window(&[("a", 10, "t")], 60_000, true), &quarantined, ms(0));
        assert!(!wheel.refill_wanted(ms(29_999)));
    }

    #[test]
    fn no_refill_is_wanted_while_everything_is_in_the_wheel() {
        let mut wheel = Wheel::default();
        wheel.refill(window(&[("a", 10, "t")], 60_000, false), &none(), ms(0));
        assert!(!wheel.refill_wanted(ms(1_000_000)));
        wheel.update(&id("a"), &cell(&[], &[]), false);
        assert!(!wheel.refill_wanted(ms(1_000_000)));
        assert_eq!(wheel.next_wake(ms(1_000_000), Duration::ZERO), None);
    }

    #[test]
    fn next_wake_includes_the_refill_time() {
        let mut wheel = Wheel::default();
        let mono = Duration::from_secs(7);
        wheel.refill(window(&[], 60_000, true), &none(), ms(0));
        assert_eq!(
            wheel.next_wake(ms(0), mono),
            Some(mono + Duration::from_secs(30))
        );
        assert_eq!(wheel.next_wake(ms(40_000), mono), Some(mono));
        // The earlier of the refill and the next due time counts.
        for (due, wake) in [(10_000, 10_000), (50_000, 30_000)] {
            let rows = [("a", due, "t")];
            wheel = Wheel::default();
            wheel.refill(window(&rows, 60_000, true), &none(), ms(0));
            let wake = Duration::from_millis(wake);
            assert_eq!(wheel.next_wake(ms(0), Duration::ZERO), Some(wake));
        }
    }
}
