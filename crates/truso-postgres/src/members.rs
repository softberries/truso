//! Membership: which command sources of an agent type are alive, and which
//! partitions each holds. Liveness only: fencing is the writer row's epoch
//! ([`crate::writer`]), never membership.
//!
//! Each source is a row of `members`, created by [`Membership::join`] with
//! a random id; each partition has a row of `claims` naming the member that
//! holds it, if any. A background task heartbeats every heartbeat interval
//! with one statement (`HEARTBEAT` in [`crate::schema`]): it refreshes the
//! member's `heartbeat_at`, frees the claims of the partitions it no longer
//! holds, takes free claims of the partitions it wants, and returns whether
//! its own row was stale, the live members and the claims it holds now, all
//! on the database clock.
//!
//! Assignment: the live member ids, sorted bytewise; partition `p` is the
//! target of `ids[p mod n]`. A partition held and no longer the target is
//! revoked at once, and its claim freed by the next heartbeat. A partition
//! in the target and not held is wanted: the next heartbeat claims it if no
//! member that looks alive in that statement's snapshot holds its claim (a
//! live member can look dead there; see `HEARTBEAT` in [`crate::schema`]).
//! Taking a claim is atomic in that statement,
//! so two members never both gain a partition from one free claim. The
//! member holds exactly the partitions whose claims the heartbeat returned:
//! one it believed held and no longer has a claim on is revoked.
//!
//! The member revokes everything when a heartbeat reports its row stale
//! (others may have taken its claims), when two successful heartbeats
//! started further apart than the liveness timeout, and when heartbeats
//! have failed for the liveness timeout; in the last case `next` returns the
//! last error once. A writer that finds itself fenced revokes its partition
//! ([`Membership::fenced`]); the partition is gained again once its claim
//! is free.
//!
//! Changes are queued as [`ConsumerEvent::Revoked`] then
//! [`ConsumerEvent::Assigned`], naming only lost and gained partitions.
//!
//! The task leaves (frees its claims, deletes its row and revokes every
//! partition) when [`truso_storage::CommandSource::next`] has not been
//! called for the maximum poll gap, and joins again when it is. It leaves
//! and stops when [`Membership::close`] is called (a graceful stop, which
//! waits for the leave) or, failing that, when the [`Membership`] is
//! dropped, which happens once the source and every writer opened from it
//! are gone. A leave on drop is not waited for: if the process exits first,
//! the row ages out after the liveness timeout.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use sqlx::Row;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use truso_storage::{ConsumerEvent, StorageError};

use crate::Db;
use crate::error::sql;

/// One source's membership. Shared by the source and its writers; when the
/// last of them is dropped, the background task deletes the member row and
/// stops.
pub(crate) struct Membership {
    shared: Arc<Shared>,
    /// The background task, until [`Membership::close`] waits for it.
    task: Mutex<Option<JoinHandle<()>>>,
}

/// What the source, its writers and the background task share.
struct Shared {
    db: Arc<Db>,
    agent_type: String,
    member_id: String,
    partitions: i32,
    state: Mutex<State>,
    /// Signalled when an assignment change or an error is queued.
    changed: Notify,
    /// Signalled when `next` is called after the member left, when a writer
    /// was fenced and when the membership ends.
    poke: Notify,
}

/// The membership's mutable state.
struct State {
    /// Assignment changes not yet yielded, in order.
    events: VecDeque<ConsumerEvent>,
    /// The partitions held: every partition assigned and not revoked, as
    /// of the queued events, each with the number of its assignment.
    held: BTreeMap<i32, u64>,
    /// Source of assignment numbers.
    assignments: u64,
    /// An error for `next` to return, after the events queued before it.
    error: Option<StorageError>,
    /// When `next` was last entered or left.
    last_next: Instant,
    /// How many calls of `next` are running.
    in_next: usize,
    /// The member left after the maximum poll gap and waits for `next`.
    left: bool,
    /// The membership ended: the task deletes the row and stops.
    stopped: bool,
}

/// What one heartbeat returned.
struct Beat {
    /// The member's row was missing or older than the liveness timeout.
    stale: bool,
    /// The live members' ids, this one included.
    live: Vec<String>,
    /// The partitions this member holds a claim on.
    mine: BTreeSet<i32>,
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

    /// The partitions held.
    fn held(&self) -> BTreeSet<i32> {
        self.state().held.keys().copied().collect()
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
        for p in &gained {
            st.assignments += 1;
            let n = st.assignments;
            st.held.insert(*p, n);
        }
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
        let lost: Vec<i32> = self.held().into_iter().collect();
        self.queue(lost, Vec::new())
    }

    /// Frees the member's claims and deletes its row. On an error the
    /// claims are free to take and the row is deleted once the liveness
    /// timeout has passed.
    ///
    /// Bounded on the client's clock by the liveness timeout, as a
    /// heartbeat is: with the database down or black-holed, a graceful
    /// stop waits no longer than that for the leave. Running out is a
    /// failed leave; whether the server ran it is unknown, and the row
    /// ages out if it did not.
    async fn leave(&self) {
        let statement = sqlx::query(self.db.stmts.leave.sql())
            .bind(&self.agent_type)
            .bind(&self.member_id)
            .execute(&self.db.pool);
        let error = match tokio::time::timeout(self.db.liveness_timeout, statement).await {
            Ok(Ok(_)) => return,
            Ok(Err(e)) => sql(e),
            Err(_) => StorageError::Fatal(format!(
                "leave got no answer within the liveness timeout ({:?})",
                self.db.liveness_timeout
            )),
        };
        tracing::warn!(
            agent_type = self.agent_type,
            member_id = self.member_id,
            error = %error,
            "leaving the membership failed; its row ages out"
        );
    }

    /// One heartbeat, keeping `keep` and claiming what it can of `want`.
    ///
    /// Bounded on the client's clock by the liveness timeout too: on a
    /// connection that stopped answering (a black-holed network) the
    /// server's timeouts never fire, and the heartbeat would otherwise wait
    /// until the operating system gives the connection up. A heartbeat that
    /// runs out is a failed one ([`StorageError::Fatal`]); whether the
    /// server ran it is unknown, which a failed heartbeat allows (the
    /// member revokes everything once heartbeats have failed for the
    /// liveness timeout).
    async fn heartbeat(&self, keep: &[i32], want: &[i32]) -> Result<Beat, StorageError> {
        let ms = i64::try_from(self.db.liveness_timeout.as_millis()).unwrap_or(i64::MAX);
        let statement = sqlx::query(self.db.stmts.heartbeat.sql())
            .bind(&self.agent_type)
            .bind(&self.member_id)
            .bind(keep)
            .bind(ms)
            .bind(want)
            .fetch_one(&self.db.pool);
        let row = tokio::time::timeout(self.db.liveness_timeout, statement)
            .await
            .map_err(|_| {
                StorageError::Fatal(format!(
                    "heartbeat got no answer within the liveness timeout ({:?})",
                    self.db.liveness_timeout
                ))
            })?
            .map_err(sql)?;
        let mine: Vec<i32> = row.try_get(2).map_err(sql)?;
        Ok(Beat {
            stale: row.try_get(0).map_err(sql)?,
            live: row.try_get(1).map_err(sql)?,
            mine: mine.into_iter().collect(),
        })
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
                held: BTreeMap::new(),
                assignments: 0,
                error: None,
                last_next: Instant::now(),
                in_next: 0,
                left: false,
                stopped: false,
            }),
            changed: Notify::new(),
            poke: Notify::new(),
        });
        let task = tokio::spawn(run(Arc::clone(&shared)));
        Ok(Arc::new(Membership {
            shared,
            task: Mutex::new(Some(task)),
        }))
    }

    /// Ends the membership now and waits until the background task has
    /// left (the `LEAVE` statement: claims freed, row deleted) and
    /// stopped. A heartbeat the task is running finishes first, so the
    /// task's own heartbeats cannot re-create the row after its `LEAVE`.
    /// One exception: a heartbeat the task gave up on at its client-side
    /// bound (the liveness timeout) may still reach the server after the
    /// `LEAVE` and re-create the row; that row then ages out after the
    /// liveness timeout, as after a failed leave. A failed leave is logged
    /// and the row then ages out. Bounded: the heartbeat in flight and the
    /// `LEAVE` are each bounded by the liveness timeout on the client's
    /// clock, so this returns within about twice the liveness timeout even
    /// with the database down. Later calls return at once.
    pub(crate) async fn close(&self) {
        self.shared.state().stopped = true;
        self.shared.poke.notify_one();
        let task = self
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(task) = task
            && let Err(e) = task.await
        {
            tracing::warn!(
                agent_type = self.shared.agent_type,
                member_id = self.shared.member_id,
                error = %e,
                "membership task ended abnormally; its row ages out"
            );
        }
    }

    /// The oldest assignment change not yet yielded.
    pub(crate) fn pop_event(&self) -> Option<ConsumerEvent> {
        self.shared.state().events.pop_front()
    }

    /// The error queued for `next`, once all events queued before it have
    /// been taken.
    pub(crate) fn take_error(&self) -> Option<StorageError> {
        let mut st = self.shared.state();
        if st.events.is_empty() {
            st.error.take()
        } else {
            None
        }
    }

    /// Signalled when an assignment change or an error is queued.
    pub(crate) fn changed(&self) -> &Notify {
        &self.shared.changed
    }

    /// The number of the current assignment of `partition`, if held; a
    /// writer opened now belongs to it.
    pub(crate) fn assignment(&self, partition: i32) -> Option<u64> {
        self.shared.state().held.get(&partition).copied()
    }

    /// A writer of `partition` opened in assignment `assignment` was
    /// fenced: if that assignment is still current, the partition is
    /// revoked and its claim freed, to be gained again once free.
    pub(crate) fn fenced(&self, partition: i32, assignment: Option<u64>) {
        if assignment.is_none() || self.assignment(partition) != assignment {
            return;
        }
        self.shared.queue(vec![partition], Vec::new());
        self.shared.poke.notify_one();
    }

    /// Marks a call of `next` as running until the guard is dropped; the
    /// member stays alive meanwhile, and joins again if it had left.
    pub(crate) fn polling(&self) -> PollGuard<'_> {
        let left = {
            let mut st = self.shared.state();
            st.in_next += 1;
            st.last_next = Instant::now();
            st.left
        };
        if left {
            self.shared.poke.notify_one();
        }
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

/// The partitions targeted at `me` among the `live` member ids: every
/// partition `p` with `ids[p mod n] == me`, `ids` the live ids (`me`
/// included) sorted bytewise.
fn target(me: &str, live: &[String], partitions: i32) -> BTreeSet<i32> {
    let mut ids: Vec<&str> = live.iter().map(String::as_str).collect();
    ids.push(me);
    ids.sort_unstable();
    ids.dedup();
    let n = i32::try_from(ids.len()).unwrap_or(i32::MAX);
    let index = ids
        .iter()
        .position(|id| *id == me)
        .and_then(|i| i32::try_from(i).ok())
        .unwrap_or(0);
    (0..partitions).filter(|p| p % n == index).collect()
}

/// The background task of one membership.
async fn run(s: Arc<Shared>) {
    // When the last successful heartbeat started.
    let mut last_ok: Option<Instant> = None;
    // When the heartbeats began failing, and whether that was reported.
    let mut failing_since: Option<Instant> = None;
    let mut reported = false;
    // The partitions to claim in the next heartbeat.
    let mut want: Vec<i32> = Vec::new();
    loop {
        if s.state().stopped {
            s.leave().await;
            return;
        }
        if s.poll_gap_exceeded() {
            s.leave().await;
            s.revoke_all();
            s.state().left = true;
            last_ok = None;
            want.clear();
            // Wait for `next` (or the end of the membership), then join again.
            loop {
                let poked = s.poke.notified();
                if s.state().stopped || !s.poll_gap_exceeded() {
                    break;
                }
                poked.await;
            }
            s.state().left = false;
            continue;
        }
        let started = Instant::now();
        let keep: Vec<i32> = s.held().into_iter().collect();
        want.retain(|p| !keep.contains(p));
        let mut changed = false;
        match s.heartbeat(&keep, &want).await {
            Ok(beat) => {
                failing_since = None;
                reported = false;
                // Heartbeats further apart than the liveness timeout, or a
                // row the others took for dead: they may hold this
                // member's partitions now.
                let gap =
                    last_ok.is_some_and(|t| started.duration_since(t) > s.db.liveness_timeout);
                if beat.stale || gap {
                    changed |= s.revoke_all();
                }
                last_ok = Some(started);
                // Hold only what the claims say: lose what was taken, gain
                // what was just claimed. A partition kept but revoked
                // meanwhile (fenced, or stale above) is not gained back:
                // the next heartbeat frees its claim.
                let held = s.held();
                let lost: Vec<i32> = held.difference(&beat.mine).copied().collect();
                let gained: Vec<i32> = beat
                    .mine
                    .iter()
                    .filter(|p| !held.contains(p) && want.contains(p))
                    .copied()
                    .collect();
                changed |= s.queue(lost, gained);
                // Then move towards the target.
                let target = target(&s.member_id, &beat.live, s.partitions);
                let held = s.held();
                let lost: Vec<i32> = held.difference(&target).copied().collect();
                changed |= s.queue(lost, Vec::new());
                let wanted =
                    std::mem::replace(&mut want, target.difference(&held).copied().collect());
                // Claim what is newly wanted at once; what stays wanted
                // and unclaimable is tried again after the interval.
                changed |= want.iter().any(|p| !wanted.contains(p));
            }
            Err(e) => {
                let since = *failing_since.get_or_insert(started);
                let over = since.elapsed() >= s.db.liveness_timeout;
                tracing::warn!(
                    agent_type = s.agent_type,
                    member_id = s.member_id,
                    error = %e,
                    "membership heartbeat failed; retrying"
                );
                if over && !reported {
                    reported = true;
                    changed |= s.revoke_all();
                    s.state().error = Some(e);
                    s.changed.notify_one();
                }
            }
        }
        if changed {
            // Publish what is held now at once, so that a partition
            // released here is gained elsewhere without a heartbeat's delay.
            continue;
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

    fn ids(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| (*id).to_owned()).collect()
    }

    fn set(p: &[i32]) -> BTreeSet<i32> {
        p.iter().copied().collect()
    }

    #[test]
    fn a_single_member_targets_every_partition() {
        assert_eq!(target("a", &ids(&["a"]), 4), set(&[0, 1, 2, 3]));
        assert_eq!(target("a", &[], 4), set(&[0, 1, 2, 3]));
    }

    #[test]
    fn partitions_go_round_robin_over_sorted_ids() {
        let live = ids(&["b", "a", "c"]);
        assert_eq!(target("a", &live, 6), set(&[0, 3]));
        assert_eq!(target("b", &live, 6), set(&[1, 4]));
        assert_eq!(target("c", &live, 6), set(&[2, 5]));
    }

    #[test]
    fn ids_sort_bytewise() {
        let live = ids(&["a", "B"]);
        assert_eq!(target("B", &live, 2), set(&[0]));
    }
}
