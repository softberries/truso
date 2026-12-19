//! Snapshot bookkeeping of a partition: which agents have journal records
//! their latest snapshot does not cover (they are dirty), from which offset,
//! and the last watermark written.

use std::collections::{HashMap, HashSet};

use truso_core::AgentId;

/// A dirty agent: the journal offset of its oldest record its latest
/// snapshot does not cover, and how many such records it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Dirty {
    /// Journal offset of the agent's oldest uncovered record.
    pub offset: i64,
    /// Number of the agent's uncovered records, saturating.
    pub count: u32,
}

/// Counts the journal record at `offset` of `agent_id` in `dirty`: the first
/// record of a clean agent sets its dirty offset; each record increments its
/// count, saturating.
pub(crate) fn add_record(dirty: &mut HashMap<AgentId, Dirty>, agent_id: &AgentId, offset: i64) {
    let entry = dirty
        .entry(agent_id.clone())
        .or_insert(Dirty { offset, count: 0 });
    entry.count = entry.count.saturating_add(1);
}

/// The dirty agents of one partition, the next journal offset as of the last
/// commit, and the last written watermark.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tracker {
    dirty: HashMap<AgentId, Dirty>,
    head: i64,
    written: Option<i64>,
}

impl Tracker {
    /// A tracker of the agents `dirty`, with the next journal offset `head`
    /// and the last written watermark `written`.
    pub fn new(dirty: HashMap<AgentId, Dirty>, head: i64, written: Option<i64>) -> Tracker {
        Tracker {
            dirty,
            head,
            written,
        }
    }

    /// The dirty offset and count of `agent`; `None` if it is clean.
    pub fn dirty(&self, agent: &AgentId) -> Option<Dirty> {
        self.dirty.get(agent).copied()
    }

    /// After a commit: the unit's journal records in append order, the
    /// agents it snapshotted, the watermark it wrote.
    ///
    /// The records are counted first ([`add_record`]), then the covered
    /// agents become clean, so an agent with records in the unit that the
    /// unit also snapshotted ends clean. `head` moves past the last record,
    /// if there is one.
    pub fn committed(
        &mut self,
        records: &[(&AgentId, i64)],
        covered: &HashSet<AgentId>,
        watermark: Option<i64>,
    ) {
        for (agent_id, offset) in records {
            add_record(&mut self.dirty, agent_id, *offset);
        }
        self.dirty.retain(|agent_id, _| !covered.contains(agent_id));
        if let Some((_, offset)) = records.last() {
            self.head = offset + 1;
        }
        if watermark.is_some() {
            self.written = watermark;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(agent: &str) -> AgentId {
        AgentId::from(agent)
    }

    #[test]
    fn committed_adds_records_then_removes_covered_agents() {
        let (a, b) = (id("a"), id("b"));
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 3,
                    count: 2,
                },
            )]),
            5,
            None,
        );
        // Both agents have records in the unit; it snapshots a.
        tracker.committed(
            &[(&a, 5), (&b, 6), (&a, 7)],
            &HashSet::from([a.clone()]),
            None,
        );
        assert_eq!(tracker.dirty(&a), None);
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 6,
                count: 1
            })
        );
        // A covered agent with no record in the unit ends clean too.
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 3,
                    count: 2,
                },
            )]),
            5,
            None,
        );
        tracker.committed(&[(&b, 5)], &HashSet::from([a.clone()]), None);
        assert_eq!(tracker.dirty(&a), None);
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 5,
                count: 1
            })
        );
    }

    #[test]
    fn first_record_of_a_clean_agent_sets_its_dirty_offset_and_later_ones_only_count() {
        let (a, b) = (id("a"), id("b"));
        let mut tracker = Tracker::default();
        tracker.committed(&[(&a, 10), (&a, 11)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 10,
                count: 2
            })
        );
        tracker.committed(&[(&b, 13), (&a, 14)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 10,
                count: 3
            })
        );
        assert_eq!(
            tracker.dirty(&b),
            Some(Dirty {
                offset: 13,
                count: 1
            })
        );
        assert_eq!(tracker.head, 15);
        // The count saturates.
        let mut tracker = Tracker::new(
            HashMap::from([(
                a.clone(),
                Dirty {
                    offset: 1,
                    count: u32::MAX,
                },
            )]),
            2,
            None,
        );
        tracker.committed(&[(&a, 2)], &HashSet::new(), None);
        assert_eq!(
            tracker.dirty(&a),
            Some(Dirty {
                offset: 1,
                count: u32::MAX
            })
        );
    }

    #[test]
    fn committed_without_records_keeps_head_and_sets_the_watermark() {
        let a = id("a");
        let dirty = HashMap::from([(
            a.clone(),
            Dirty {
                offset: 4,
                count: 1,
            },
        )]);
        let mut tracker = Tracker::new(dirty.clone(), 9, Some(2));
        // A unit without records that writes no watermark changes nothing.
        tracker.committed(&[], &HashSet::new(), None);
        assert_eq!(tracker, Tracker::new(dirty.clone(), 9, Some(2)));
        // One that writes a watermark records it; head stays.
        tracker.committed(&[], &HashSet::new(), Some(4));
        assert_eq!(tracker, Tracker::new(dirty, 9, Some(4)));
        // One that snapshots the agent leaves it clean.
        tracker.committed(&[], &HashSet::from([a.clone()]), Some(9));
        assert_eq!(tracker, Tracker::new(HashMap::new(), 9, Some(9)));
    }
}
