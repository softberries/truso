//! Membership: which command sources of an agent type are alive, and which
//! partitions each holds. Liveness only: fencing is the writer row's epoch
//! ([`crate::writer`]), never membership.
//!
//! Each source is a row of `members`, created by [`Membership::join`] with
//! a random id. A background task heartbeats every heartbeat interval with
//! one statement (`HEARTBEAT` in [`crate::schema`]): it upserts the row with
//! `heartbeat_at = now()` and the partitions the member holds, and returns
//! every member whose heartbeat is within the liveness timeout on the
//! database clock, with the partitions each holds.
//!
//! Assignment: the live member ids, sorted bytewise; partition `p` belongs
//! to `ids[p mod n]`. A partition no longer assigned is revoked at once. A
//! partition newly assigned is gained only once no other live member holds
//! it, so the previous holder revokes it before the new one is told of it.
//! Changes are queued as [`ConsumerEvent::Revoked`] then
//! [`ConsumerEvent::Assigned`], naming only lost and gained partitions.
//!
//! The task leaves (deletes the row and revokes every partition) when
//! [`truso_storage::CommandSource::next`] has not been called for the
//! maximum poll gap, and joins again when it is. It deletes the row and
//! stops when the [`Membership`] is dropped, which happens once the source
//! and every writer opened from it are gone.

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use sqlx::Row;
use tokio::sync::Notify;
use truso_storage::{ConsumerEvent, StorageError};

use crate::Db;
use crate::error::sql;

/// One source's membership. Shared by the source and its writers; when the
/// last of them is dropped, the background task deletes the member row and
/// stops.
pub(crate) struct Membership {
    shared: Arc<Shared>,
}

/// What the source, its writers and the background task share.
struct Shared {
    db: Arc<Db>,
    agent_type: String,
    member_id: String,
    partitions: i32,
    state: Mutex<State>,
    /// Signalled when an assignment change is queued.
    changed: Notify,
    /// Signalled when `next` is called and when the membership ends.
    poke: Notify,
}

/// The membership's mutable state.
struct State {
    /// Assignment changes not yet yielded, in order.
    events: VecDeque<ConsumerEvent>,
    /// The partitions held: every partition assigned and not revoked, as
    /// of the queued events.
    held: BTreeSet<i32>,
    /// When `next` was last entered or left.
    last_next: Instant,
    /// How many calls of `next` are running.
    in_next: usize,
    /// The membership ended: the task deletes the row and stops.
    stopped: bool,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // Every critical section leaves the state whole; a panic in one
        // cannot leave it half-changed.
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether `next` has not been called for the maximum poll gap.
    fn poll_gap_exceeded(&self) -> bool {
        let st = self.state();
        st.in_next == 0 && st.last_next.elapsed() >= self.db.max_poll_gap
    }

    /// Queues `Revoked(lost)` and `Assigned(gained)` (each only if not
    /// empty) and updates what is held. Returns whether anything changed.
    fn queue(&self, lost: Vec<i32>, gained: Vec<i32>) -> bool {
        if lost.is_empty() && gained.is_empty() {
            return false;
        }
        let mut st = self.state();
        for p in &lost {
            st.held.remove(p);
        }
        st.held.extend(gained.iter().copied());
        if !lost.is_empty() {
            st.events.push_back(ConsumerEvent::Revoked(lost));
        }
        if !gained.is_empty() {
            st.events.push_back(ConsumerEvent::Assigned(gained));
        }
        drop(st);
        self.changed.notify_one();
        true
    }

    /// Revokes every partition held.
    fn revoke_all(&self) -> bool {
        let lost: Vec<i32> = self.state().held.iter().copied().collect();
        self.queue(lost, Vec::new())
    }

    /// Deletes the member row. An error is ignored: the row then ages out
    /// after the liveness timeout.
    async fn leave(&self) {
        let _ = sqlx::query(self.db.stmts.leave.sql())
            .bind(&self.agent_type)
            .bind(&self.member_id)
            .execute(&self.db.pool)
            .await;
    }

    /// One heartbeat, holding `held`: the live members (this one included)
    /// and the partitions each holds.
    async fn heartbeat(&self, held: &[i32]) -> Result<Vec<(String, Vec<i32>)>, StorageError> {
        let ms = i64::try_from(self.db.liveness_timeout.as_millis()).unwrap_or(i64::MAX);
        let rows = sqlx::query(self.db.stmts.heartbeat.sql())
            .bind(&self.agent_type)
            .bind(&self.member_id)
            .bind(held)
            .bind(ms)
            .fetch_all(&self.db.pool)
            .await
            .map_err(sql)?;
        rows.iter()
            .map(|row| Ok((row.try_get(0).map_err(sql)?, row.try_get(1).map_err(sql)?)))
            .collect()
    }
}

impl Membership {
    /// Inserts a member of `agent_type`, which has `partitions` partitions,
    /// and starts its background task.
    pub(crate) async fn join(
        db: Arc<Db>,
        agent_type: &str,
        partitions: i32,
    ) -> Result<Arc<Membership>, StorageError> {
        let member_id: String = sqlx::query(db.stmts.join.sql())
            .bind(agent_type)
            .fetch_one(&db.pool)
            .await
            .and_then(|row| row.try_get(0))
            .map_err(sql)?;
        let shared = Arc::new(Shared {
            db,
            agent_type: agent_type.to_owned(),
            member_id,
            partitions,
            state: Mutex::new(State {
                events: VecDeque::new(),
                held: BTreeSet::new(),
                last_next: Instant::now(),
                in_next: 0,
                stopped: false,
            }),
            changed: Notify::new(),
            poke: Notify::new(),
        });
        tokio::spawn(run(Arc::clone(&shared)));
        Ok(Arc::new(Membership { shared }))
    }

    /// The oldest assignment change not yet yielded.
    pub(crate) fn pop_event(&self) -> Option<ConsumerEvent> {
        self.shared.state().events.pop_front()
    }

    /// Signalled when an assignment change is queued.
    pub(crate) fn changed(&self) -> &Notify {
        &self.shared.changed
    }

    /// Marks a call of `next` as running until the guard is dropped; the
    /// member stays alive meanwhile, and joins again if it had left.
    pub(crate) fn polling(&self) -> PollGuard<'_> {
        {
            let mut st = self.shared.state();
            st.in_next += 1;
            st.last_next = Instant::now();
        }
        self.shared.poke.notify_one();
        PollGuard {
            shared: &self.shared,
        }
    }
}

impl Drop for Membership {
    fn drop(&mut self) {
        self.shared.state().stopped = true;
        self.shared.poke.notify_one();
    }
}

/// A running call of `next` ([`Membership::polling`]).
pub(crate) struct PollGuard<'a> {
    shared: &'a Shared,
}

impl Drop for PollGuard<'_> {
    fn drop(&mut self) {
        let mut st = self.shared.state();
        st.in_next -= 1;
        st.last_next = Instant::now();
    }
}

/// The partitions to revoke and to gain, given the live `members` (this
/// one, `me`, included), each with the partitions it holds, and what this
/// member holds.
///
/// The target of `me` is every partition `p` with `ids[p mod n] == me`,
/// `ids` the sorted live ids. Lost: held, not in the target. Gained: in the
/// target, not held, and not held by another live member.
fn plan(
    me: &str,
    members: &[(String, Vec<i32>)],
    held: &BTreeSet<i32>,
    partitions: i32,
) -> (Vec<i32>, Vec<i32>) {
    let mut ids: Vec<&str> = members.iter().map(|(id, _)| id.as_str()).collect();
    if !ids.contains(&me) {
        ids.push(me);
    }
    ids.sort_unstable();
    ids.dedup();
    let n = i32::try_from(ids.len()).unwrap_or(i32::MAX);
    let index = ids
        .iter()
        .position(|id| *id == me)
        .and_then(|i| i32::try_from(i).ok())
        .unwrap_or(0);
    let target: BTreeSet<i32> = (0..partitions).filter(|p| p % n == index).collect();
    let others: BTreeSet<i32> = members
        .iter()
        .filter(|(id, _)| id != me)
        .flat_map(|(_, held)| held.iter().copied())
        .collect();
    let lost = held.difference(&target).copied().collect();
    let gained = target
        .iter()
        .filter(|p| !held.contains(p) && !others.contains(p))
        .copied()
        .collect();
    (lost, gained)
}

/// The background task of one membership.
async fn run(s: Arc<Shared>) {
    // When the last successful heartbeat started.
    let mut last_ok: Option<Instant> = None;
    loop {
        if s.state().stopped {
            s.leave().await;
            return;
        }
        if s.poll_gap_exceeded() {
            s.leave().await;
            s.revoke_all();
            last_ok = None;
            // Wait for `next` (or the end of the membership), then join again.
            loop {
                let poked = s.poke.notified();
                if s.state().stopped || !s.poll_gap_exceeded() {
                    break;
                }
                poked.await;
            }
            continue;
        }
        let started = Instant::now();
        let held: Vec<i32> = s.state().held.iter().copied().collect();
        if let Ok(members) = s.heartbeat(&held).await {
            let mut changed = false;
            // Heartbeats further apart than the liveness timeout: the other
            // members took this one for gone meanwhile, and may hold its
            // partitions now.
            if last_ok.is_some_and(|t| started.duration_since(t) > s.db.liveness_timeout) {
                changed |= s.revoke_all();
            }
            last_ok = Some(started);
            let held = s.state().held.clone();
            let (lost, gained) = plan(&s.member_id, &members, &held, s.partitions);
            changed |= s.queue(lost, gained);
            if changed {
                // Publish what is held now at once, so that a partition
                // released here is gained elsewhere without a heartbeat's delay.
                continue;
            }
        }
        let poked = s.poke.notified();
        tokio::select! {
            () = tokio::time::sleep(s.db.heartbeat_interval) => {}
            () = poked => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(p: &[i32]) -> BTreeSet<i32> {
        p.iter().copied().collect()
    }

    fn m(id: &str, held: &[i32]) -> (String, Vec<i32>) {
        (id.to_owned(), held.to_vec())
    }

    #[test]
    fn a_single_member_gains_every_partition() {
        let (lost, gained) = plan("a", &[m("a", &[])], &set(&[]), 4);
        assert_eq!((lost, gained), (vec![], vec![0, 1, 2, 3]));
    }

    #[test]
    fn partitions_go_round_robin_over_sorted_ids() {
        let members = [m("b", &[]), m("a", &[]), m("c", &[])];
        assert_eq!(plan("a", &members, &set(&[]), 6).1, [0, 3]);
        assert_eq!(plan("b", &members, &set(&[]), 6).1, [1, 4]);
        assert_eq!(plan("c", &members, &set(&[]), 6).1, [2, 5]);
    }

    #[test]
    fn a_partition_held_elsewhere_is_gained_only_once_released() {
        // "a" holds everything; "b" joined.
        let before = [m("a", &[0, 1, 2, 3]), m("b", &[])];
        assert_eq!(plan("b", &before, &set(&[]), 4), (vec![], vec![]));
        assert_eq!(
            plan("a", &before, &set(&[0, 1, 2, 3]), 4),
            (vec![1, 3], vec![])
        );
        let after = [m("a", &[0, 2]), m("b", &[])];
        assert_eq!(plan("b", &after, &set(&[]), 4), (vec![], vec![1, 3]));
    }

    #[test]
    fn a_member_that_is_gone_releases_nothing_it_held() {
        // "b" is not among the live members: its rows' holdings do not count.
        let members = [m("a", &[0, 2])];
        assert_eq!(plan("a", &members, &set(&[0, 2]), 4), (vec![], vec![1, 3]));
    }
}
