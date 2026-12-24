//! The agents of one partition that are held in memory, and the policy that
//! says which of them leave it (passivation).
//!
//! Pure: no clock, no store, no metrics, no logging. The caller gives each
//! method its time reading, the monotonic time of the runtime's clock.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use truso_core::{Agent, AgentCell, AgentId};

/// When a partition's agents leave memory. An evicted agent stays in the
/// node's local state store and is read from it again when something names
/// it: the policy changes nothing an agent can observe.
///
/// The limits apply to each agent type on its own. Bytes are the encoded
/// size of the cells, an estimate of the memory they use and not a
/// measurement of it. The policy is inactive with a store that keeps its
/// data in memory, where eviction would free nothing.
///
/// By default an agent leaves after 5 minutes without use, and there is no
/// limit on their number or size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Passivation {
    /// An agent not used for this long is evicted; `None` for no idle limit.
    pub idle_after: Option<Duration>,
    /// The most agents held in memory per partition; `None` for no limit.
    pub max_resident: Option<usize>,
    /// The most bytes of agents held in memory per node, split evenly over
    /// the partitions the node owns at the time; `None` for no limit.
    pub max_bytes: Option<u64>,
}

impl Default for Passivation {
    fn default() -> Self {
        Passivation {
            idle_after: Some(Duration::from_secs(5 * 60)),
            max_resident: None,
            max_bytes: None,
        }
    }
}

impl Passivation {
    /// No eviction: every agent stays in memory.
    pub const fn off() -> Self {
        Passivation {
            idle_after: None,
            max_resident: None,
            max_bytes: None,
        }
    }
}

/// Why an agent was evicted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    /// It was not used for [`Passivation::idle_after`].
    Idle,
    /// More agents were resident than [`Passivation::max_resident`].
    Count,
    /// The resident agents were larger than the partition's share of
    /// [`Passivation::max_bytes`].
    Bytes,
}

impl Reason {
    /// The value of the metrics' `reason` label.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Reason::Idle => "idle",
            Reason::Count => "count",
            Reason::Bytes => "bytes",
        }
    }

    /// The field of [`Passivation`] that evicts for this reason.
    pub(crate) fn limit(self) -> &'static str {
        match self {
            Reason::Idle => "idle_after",
            Reason::Count => "max_resident",
            Reason::Bytes => "max_bytes",
        }
    }
}

/// The agent is neither resident nor known absent: its cell has to be read
/// from the store before it can be stepped.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NotActivated;

/// A resident agent.
struct Entry<A: Agent> {
    cell: AgentCell<A>,
    /// Encoded size of the cell.
    bytes: u64,
    /// When the agent was last used.
    used: Duration,
}

/// The resident agents of one partition. Not `Debug`: it holds agent state.
///
/// An agent that is not resident is not a new agent: only one reported by
/// [`Resident::missing`] is (see [`Resident::current`]).
pub(crate) struct Resident<A: Agent> {
    policy: Passivation,
    cells: HashMap<AgentId, Entry<A>>,
    /// The resident agents, least recently used first, ties by id.
    order: BTreeSet<(Duration, AgentId)>,
    /// Agents the store does not hold, since the last [`Resident::begin`].
    absent: HashSet<AgentId>,
    /// Sum of the entries' sizes.
    bytes: u64,
}

impl<A: Agent> Resident<A> {
    /// An empty cache that evicts by `policy`.
    pub(crate) fn new(policy: Passivation) -> Self {
        Resident {
            policy,
            cells: HashMap::new(),
            order: BTreeSet::new(),
            absent: HashSet::new(),
            bytes: 0,
        }
    }

    /// The policy the cache evicts by.
    pub(crate) fn policy(&self) -> Passivation {
        self.policy
    }

    /// The number of resident agents.
    pub(crate) fn len(&self) -> usize {
        self.cells.len()
    }

    /// The encoded size of the resident cells.
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Whether the agent is resident.
    #[cfg(test)]
    pub(crate) fn contains(&self, id: &AgentId) -> bool {
        self.cells.contains_key(id)
    }

    /// Starts a unit of work that names `named`: forgets the agents known
    /// absent, marks each named resident agent used at `now`, and returns
    /// the named agents that are not resident, each once, in id order, for
    /// the caller to read from the store.
    pub(crate) fn begin(
        &mut self,
        named: impl IntoIterator<Item = AgentId>,
        now: Duration,
    ) -> Vec<AgentId> {
        self.absent.clear();
        let mut unloaded = BTreeSet::new();
        for id in named {
            if let Some(entry) = self.cells.get_mut(&id) {
                self.order.remove(&(entry.used, id.clone()));
                entry.used = now;
                self.order.insert((now, id));
            } else {
                unloaded.insert(id);
            }
        }
        unloaded.into_iter().collect()
    }

    /// The store holds `cell`, of `bytes` encoded bytes, for the agent: it
    /// is resident, used at `now`.
    pub(crate) fn loaded(&mut self, id: AgentId, cell: AgentCell<A>, bytes: usize, now: Duration) {
        self.absent.remove(&id);
        let bytes = bytes as u64;
        let entry = Entry {
            cell,
            bytes,
            used: now,
        };
        if let Some(old) = self.cells.insert(id.clone(), entry) {
            self.bytes -= old.bytes;
            self.order.remove(&(old.used, id.clone()));
        }
        self.bytes += bytes;
        self.order.insert((now, id));
    }

    /// The store holds no cell for the agent: it does not exist yet. It is
    /// known absent until the next [`Resident::begin`].
    pub(crate) fn missing(&mut self, id: AgentId) {
        // A resident agent exists; recording it here would make it look new
        // once it is evicted.
        if !self.cells.contains_key(&id) {
            self.absent.insert(id);
        }
    }

    /// The only lookup to step an agent from: `Ok(Some)` for a resident
    /// agent, `Ok(None)` for one known absent (a new agent), and
    /// [`NotActivated`] for any other.
    pub(crate) fn current(&self, id: &AgentId) -> Result<Option<&AgentCell<A>>, NotActivated> {
        match self.cells.get(id) {
            Some(entry) => Ok(Some(&entry.cell)),
            None if self.absent.contains(id) => Ok(None),
            None => Err(NotActivated),
        }
    }

    /// Takes the cells the store now holds, each with its encoded size: each
    /// is resident, used at `now`.
    pub(crate) fn written(
        &mut self,
        cells: impl IntoIterator<Item = (AgentId, AgentCell<A>, usize)>,
        now: Duration,
    ) {
        for (id, cell, bytes) in cells {
            self.loaded(id, cell, bytes, now);
        }
    }

    /// Evicts what the policy asks for at `now` and returns what it removed,
    /// in removal order. `bytes` is this partition's share of
    /// [`Passivation::max_bytes`], computed by the caller.
    ///
    /// Idle agents not in `keep` go first; then the least recently used while
    /// there are more than [`Passivation::max_resident`]; then the same
    /// while they are larger than `bytes`. An agent in `keep` is never
    /// evicted for idleness, and for a limit only when no other is left.
    pub(crate) fn evict(
        &mut self,
        now: Duration,
        keep: &HashSet<AgentId>,
        bytes: Option<u64>,
    ) -> Vec<(AgentId, Reason)> {
        let mut evicted = Vec::new();
        if let Some(idle_after) = self.policy.idle_after {
            let idle: Vec<AgentId> = self
                .order
                .iter()
                .take_while(|(used, _)| used.checked_add(idle_after).is_some_and(|at| at <= now))
                .filter(|(_, id)| !keep.contains(id))
                .map(|(_, id)| id.clone())
                .collect();
            for id in idle {
                self.remove(&id);
                evicted.push((id, Reason::Idle));
            }
        }
        if let Some(max) = self.policy.max_resident {
            while self.len() > max {
                let Some(id) = self.victim(keep) else { break };
                self.remove(&id);
                evicted.push((id, Reason::Count));
            }
        }
        if let Some(share) = bytes {
            while self.bytes > share {
                let Some(id) = self.victim(keep) else { break };
                self.remove(&id);
                evicted.push((id, Reason::Bytes));
            }
        }
        evicted
    }

    /// When the next resident agent becomes idle; `None` without
    /// [`Passivation::idle_after`] or with nothing resident.
    pub(crate) fn idle_deadline(&self) -> Option<Duration> {
        let idle_after = self.policy.idle_after?;
        let (used, _) = self.order.first()?;
        used.checked_add(idle_after)
    }

    /// The resident cell of the agent.
    #[cfg(test)]
    pub(crate) fn get(&self, id: &AgentId) -> Option<&AgentCell<A>> {
        self.cells.get(id).map(|entry| &entry.cell)
    }

    /// Every resident agent with its cell and size.
    #[cfg(test)]
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&AgentId, &AgentCell<A>, u64)> {
        self.cells
            .iter()
            .map(|(id, entry)| (id, &entry.cell, entry.bytes))
    }

    /// The resident cells.
    #[cfg(test)]
    pub(crate) fn into_cells(self) -> HashMap<AgentId, AgentCell<A>> {
        let cells = self.cells.into_iter();
        cells.map(|(id, entry)| (id, entry.cell)).collect()
    }

    /// The agent a limit evicts next: the least recently used one not in
    /// `keep`, else the least recently used one.
    fn victim(&self, keep: &HashSet<AgentId>) -> Option<AgentId> {
        self.order
            .iter()
            .find(|(_, id)| !keep.contains(id))
            .or_else(|| self.order.first())
            .map(|(_, id)| id.clone())
    }

    fn remove(&mut self, id: &AgentId) {
        if let Some(entry) = self.cells.remove(id) {
            self.bytes -= entry.bytes;
            self.order.remove(&(entry.used, id.clone()));
        }
    }
}

/// The cell of a resident agent; panics for any other.
#[cfg(test)]
impl<A: Agent> std::ops::Index<&AgentId> for Resident<A> {
    type Output = AgentCell<A>;

    fn index(&self, id: &AgentId) -> &AgentCell<A> {
        self.get(id).expect("the agent is resident")
    }
}

#[cfg(test)]
mod tests {
    use counter::{Counter, State};

    use super::*;
    use crate::clock::{Clock, TestClock};

    const MS: Duration = Duration::from_millis(1);
    const MINUTE: Duration = Duration::from_secs(60);

    fn id(name: &str) -> AgentId {
        AgentId::from(name)
    }

    fn ids(names: &[&str]) -> Vec<AgentId> {
        names.iter().map(|name| id(name)).collect()
    }

    fn cell(value: i64) -> AgentCell<Counter> {
        AgentCell {
            state: State { value },
            ..AgentCell::default()
        }
    }

    fn policy(
        idle_after: Option<Duration>,
        max_resident: Option<usize>,
        max_bytes: Option<u64>,
    ) -> Passivation {
        Passivation {
            idle_after,
            max_resident,
            max_bytes,
        }
    }

    /// A cache of `policy` and the clock its readings come from.
    fn resident(policy: Passivation) -> (Resident<Counter>, TestClock) {
        (Resident::new(policy), TestClock::default())
    }

    /// Loads each named cell, of size 1, one millisecond after the one before.
    fn load(cache: &mut Resident<Counter>, clock: &TestClock, names: &[&str]) {
        for name in names {
            clock.advance(MS);
            cache.loaded(id(name), cell(0), 1, clock.monotonic());
        }
    }

    fn pass(
        cache: &mut Resident<Counter>,
        clock: &TestClock,
        keep: &[&str],
        bytes: Option<u64>,
    ) -> Vec<(AgentId, Reason)> {
        let keep: HashSet<AgentId> = keep.iter().map(|name| id(name)).collect();
        cache.evict(clock.monotonic(), &keep, bytes)
    }

    fn gone(names: &[&str], reason: Reason) -> Vec<(AgentId, Reason)> {
        names.iter().map(|name| (id(name), reason)).collect()
    }

    #[test]
    fn default_policy_is_five_minutes_idle_and_no_limits() {
        assert_eq!(Passivation::default(), policy(Some(5 * MINUTE), None, None));
    }

    #[test]
    fn off_has_no_limit() {
        assert_eq!(Passivation::off(), policy(None, None, None));
    }

    #[test]
    fn reasons_have_their_metric_labels() {
        assert_eq!(Reason::Idle.as_str(), "idle");
        assert_eq!(Reason::Count.as_str(), "count");
        assert_eq!(Reason::Bytes.as_str(), "bytes");
        assert_eq!(Reason::Idle.limit(), "idle_after");
        assert_eq!(Reason::Count.limit(), "max_resident");
        assert_eq!(Reason::Bytes.limit(), "max_bytes");
    }

    #[test]
    fn loaded_and_written_cells_are_counted_with_their_sizes() {
        let (mut cache, clock) = resident(Passivation::default());
        assert_eq!(cache.policy(), Passivation::default());
        assert_eq!((cache.len(), cache.bytes()), (0, 0));

        cache.loaded(id("a"), cell(1), 10, clock.monotonic());
        cache.written([(id("b"), cell(2), 20)], clock.monotonic());
        assert_eq!((cache.len(), cache.bytes()), (2, 30));
        assert!(cache.contains(&id("a")) && cache.contains(&id("b")));
        assert!(!cache.contains(&id("c")));

        cache.written([(id("a"), cell(3), 7)], clock.monotonic());
        assert_eq!((cache.len(), cache.bytes()), (2, 27));
        assert_eq!(cache.get(&id("a")).map(|c| c.state.value), Some(3));

        cache.loaded(id("b"), cell(4), 5, clock.monotonic());
        assert_eq!((cache.len(), cache.bytes()), (2, 12));
    }

    #[test]
    fn written_marks_the_cell_used() {
        let (mut cache, clock) = resident(policy(Some(MINUTE), None, None));
        load(&mut cache, &clock, &["a", "b"]);
        clock.advance(MINUTE / 2);
        cache.written([(id("a"), cell(1), 1)], clock.monotonic());
        clock.advance(MINUTE / 2);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["b"], Reason::Idle)
        );
    }

    #[test]
    fn idle_cells_are_evicted_at_their_deadline_not_before() {
        let (mut cache, clock) = resident(policy(Some(MINUTE), None, None));
        cache.loaded(id("a"), cell(0), 8, clock.monotonic());
        clock.advance(MINUTE - MS);
        assert_eq!(pass(&mut cache, &clock, &[], None), []);
        clock.advance(MS);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["a"], Reason::Idle)
        );
        assert_eq!((cache.len(), cache.bytes()), (0, 0));
    }

    #[test]
    fn begin_marks_named_residents_used() {
        let (mut cache, clock) = resident(Passivation::default());
        load(&mut cache, &clock, &["a", "b"]);
        clock.advance(4 * MINUTE);
        assert_eq!(cache.begin([id("a")], clock.monotonic()), []);
        clock.advance(MINUTE);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["b"], Reason::Idle)
        );
        assert!(cache.contains(&id("a")));
    }

    #[test]
    fn idle_deadline_is_the_least_recently_used_cells() {
        let (mut cache, clock) = resident(policy(Some(MINUTE), None, None));
        assert_eq!(cache.idle_deadline(), None);
        load(&mut cache, &clock, &["b", "a"]);
        assert_eq!(cache.idle_deadline(), Some(MS + MINUTE));
        cache.begin([id("b")], 10 * MS);
        assert_eq!(cache.idle_deadline(), Some(2 * MS + MINUTE));
    }

    #[test]
    fn idle_deadline_is_none_without_idle_after() {
        let (mut cache, clock) = resident(policy(None, Some(1), Some(1)));
        load(&mut cache, &clock, &["a"]);
        assert_eq!(cache.idle_deadline(), None);
    }

    #[test]
    fn idle_after_past_the_end_of_time_never_expires() {
        let (mut cache, clock) = resident(policy(Some(Duration::MAX), None, None));
        load(&mut cache, &clock, &["a"]);
        clock.advance(MINUTE);
        assert_eq!(pass(&mut cache, &clock, &[], None), []);
        assert_eq!(cache.idle_deadline(), None);
    }

    #[test]
    fn count_limit_evicts_least_recently_used_first() {
        let (mut cache, clock) = resident(policy(None, Some(1), None));
        // "d" first; then "c" and "b" at one time, so their ids decide.
        load(&mut cache, &clock, &["d"]);
        clock.advance(MS);
        cache.loaded(id("c"), cell(0), 1, clock.monotonic());
        cache.loaded(id("b"), cell(0), 1, clock.monotonic());
        load(&mut cache, &clock, &["a"]);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["d", "b", "c"], Reason::Count)
        );
        assert_eq!(cache.len(), 1);
        assert!(cache.contains(&id("a")));
    }

    #[test]
    fn byte_limit_evicts_until_under_the_share() {
        let (mut cache, clock) = resident(policy(None, None, Some(1_000)));
        for name in ["a", "b", "c"] {
            clock.advance(MS);
            cache.loaded(id(name), cell(0), 40, clock.monotonic());
        }
        assert_eq!(
            pass(&mut cache, &clock, &[], Some(100)),
            gone(&["a"], Reason::Bytes)
        );
        assert_eq!(cache.bytes(), 80);
        // Exactly at the share is not over it.
        assert_eq!(pass(&mut cache, &clock, &[], Some(80)), []);
    }

    #[test]
    fn kept_cells_go_last() {
        let (mut cache, clock) = resident(policy(None, Some(2), None));
        load(&mut cache, &clock, &["a", "b", "c"]);
        assert_eq!(
            pass(&mut cache, &clock, &["a"], None),
            gone(&["b"], Reason::Count)
        );
    }

    #[test]
    fn kept_cells_go_when_the_limit_needs_them() {
        let (mut cache, clock) = resident(policy(None, Some(1), None));
        load(&mut cache, &clock, &["a", "b"]);
        assert_eq!(
            pass(&mut cache, &clock, &["a", "b"], None),
            gone(&["a"], Reason::Count)
        );
    }

    #[test]
    fn kept_cell_is_not_evicted_for_idleness() {
        let (mut cache, clock) = resident(policy(Some(Duration::ZERO), None, None));
        load(&mut cache, &clock, &["a"]);
        assert_eq!(pass(&mut cache, &clock, &["a"], None), []);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["a"], Reason::Idle)
        );
    }

    #[test]
    fn idle_eviction_runs_before_the_limits() {
        let (mut cache, clock) = resident(policy(Some(MINUTE), Some(1), None));
        load(&mut cache, &clock, &["a"]);
        clock.advance(MINUTE);
        load(&mut cache, &clock, &["b", "c"]);
        let mut expected = gone(&["a"], Reason::Idle);
        expected.extend(gone(&["b"], Reason::Count));
        assert_eq!(pass(&mut cache, &clock, &[], None), expected);
    }

    #[test]
    fn current_tells_resident_absent_and_not_activated_apart() {
        let (mut cache, clock) = resident(Passivation::default());
        assert_eq!(
            cache.begin(ids(&["a", "b"]), clock.monotonic()),
            ids(&["a", "b"])
        );
        cache.loaded(id("a"), cell(5), 1, clock.monotonic());
        cache.missing(id("b"));
        assert!(matches!(cache.current(&id("a")), Ok(Some(c)) if c.state.value == 5));
        assert!(matches!(cache.current(&id("b")), Ok(None)));
        assert!(matches!(cache.current(&id("c")), Err(NotActivated)));

        assert_eq!(cache.begin([], clock.monotonic()), []);
        assert!(matches!(cache.current(&id("a")), Ok(Some(_))));
        assert!(matches!(cache.current(&id("b")), Err(NotActivated)));
        assert_eq!(cache.begin([id("b")], clock.monotonic()), ids(&["b"]));
    }

    #[test]
    fn written_cell_is_no_longer_absent() {
        let (mut cache, clock) = resident(policy(None, Some(0), None));
        cache.begin([id("a")], clock.monotonic());
        cache.missing(id("a"));
        cache.written([(id("a"), cell(1), 1)], clock.monotonic());
        assert!(matches!(cache.current(&id("a")), Ok(Some(_))));
        pass(&mut cache, &clock, &[], None);
        assert!(matches!(cache.current(&id("a")), Err(NotActivated)));
    }

    #[test]
    fn missing_of_a_resident_agent_does_not_outlive_its_eviction() {
        let (mut cache, clock) = resident(policy(None, Some(0), None));
        load(&mut cache, &clock, &["a"]);
        cache.missing(id("a"));
        pass(&mut cache, &clock, &[], None);
        assert!(matches!(cache.current(&id("a")), Err(NotActivated)));
    }

    #[test]
    fn evicted_cell_is_not_activated() {
        let (mut cache, clock) = resident(policy(None, Some(0), None));
        load(&mut cache, &clock, &["a"]);
        assert_eq!(
            pass(&mut cache, &clock, &[], None),
            gone(&["a"], Reason::Count)
        );
        assert!(matches!(cache.current(&id("a")), Err(NotActivated)));
        assert!(cache.get(&id("a")).is_none());
    }

    #[test]
    fn begin_returns_each_missing_agent_once_in_order() {
        let (mut cache, clock) = resident(Passivation::default());
        load(&mut cache, &clock, &["b"]);
        assert_eq!(
            cache.begin(ids(&["c", "b", "a", "c", "a"]), clock.monotonic()),
            ids(&["a", "c"])
        );
    }

    #[test]
    fn off_policy_evicts_nothing() {
        let (mut cache, clock) = resident(Passivation::off());
        load(&mut cache, &clock, &["a", "b"]);
        clock.advance(24 * 60 * MINUTE);
        assert_eq!(pass(&mut cache, &clock, &[], None), []);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn count_limit_is_applied_before_the_byte_limit() {
        let (mut cache, clock) = resident(policy(None, Some(3), Some(1_000)));
        for name in ["a", "b", "c", "d"] {
            clock.advance(MS);
            cache.loaded(id(name), cell(0), 40, clock.monotonic());
        }
        let mut expected = gone(&["a"], Reason::Count);
        expected.extend(gone(&["b"], Reason::Bytes));
        assert_eq!(pass(&mut cache, &clock, &[], Some(80)), expected);
        assert_eq!((cache.len(), cache.bytes()), (2, 80));
    }
}
