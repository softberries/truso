//! The load driver. It is open-loop: at a rate, command `n` is due `n / rate`
//! after the start whether or not earlier ones completed, and its latency
//! counts from when it was due, so that a target which falls behind is not
//! measured as if it had been asked later.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::target::{Done, Kind, Target};

/// Longest wait for the next completion before a run fails.
const COMPLETION_TIMEOUT: Duration = Duration::from_secs(120);
/// A send that starts more than this after it was due is late.
const LATE: Duration = Duration::from_millis(10);

/// The load of one run.
#[derive(Clone, Debug)]
pub struct Plan {
    /// The work every command asks for.
    pub kind: Kind,
    /// Agents the commands go to in turn: command `n` to `load-<n % agents>`.
    pub agents: u64,
    /// Commands to send.
    pub commands: u64,
    /// Commands per second; 0 sends as fast as `in_flight` allows.
    pub rate: u64,
    /// Most sends unfinished at once. A send to Truso finishes when the
    /// command is stored, one to the baseline when it is carried out.
    pub in_flight: usize,
    /// Command `n` has the marker `<marker_prefix>-<n>`. Use a new prefix for
    /// every plan on one target.
    pub marker_prefix: String,
}

impl Plan {
    fn check(&self) -> anyhow::Result<()> {
        ensure!(self.agents > 0, "a load needs at least one agent");
        ensure!(self.commands > 0, "a load needs at least one command");
        ensure!(
            (1..=Semaphore::MAX_PERMITS).contains(&self.in_flight),
            "the in-flight cap is out of range"
        );
        ensure!(
            !self.marker_prefix.is_empty() && !self.marker_prefix.contains(char::is_whitespace),
            "the marker prefix is empty or holds whitespace"
        );
        Ok(())
    }

    fn marker(&self, n: u64) -> String {
        format!("{}-{n}", self.marker_prefix)
    }

    /// The number of the command `marker`, if it is one of this plan's.
    fn number(&self, marker: &str) -> Option<u64> {
        let n = marker
            .strip_prefix(&self.marker_prefix)?
            .strip_prefix('-')?
            .parse()
            .ok()?;
        // Other spellings of a number, such as `04`, are not ours.
        (self.marker(n) == marker).then_some(n)
    }
}

/// What a load measured.
#[derive(Clone, Debug)]
pub struct Outcome {
    /// Commands sent; a command sent again counts once.
    pub sent: u64,
    /// Commands with at least one completion.
    pub completed: u64,
    /// From the start to the last completion.
    pub elapsed: Duration,
    /// Time to the first completion of each completed command, sorted: from
    /// when it was due if paced, from its send if not.
    pub latencies: Vec<Duration>,
    /// Sends that started more than 10 ms after they were due.
    pub late_sends: u64,
    /// Every completion of the load's commands, in order of arrival,
    /// repeated ones included. A run ends with its last command's first
    /// completion and does not wait for repeats.
    pub completions: Vec<Done>,
    /// What the target reported ([`Target::notes`]).
    pub notes: Vec<String>,
}

/// A command sent.
struct Sent {
    since: Instant,
    latency: Option<Duration>,
}

/// The state of a load.
struct Book {
    /// By command number.
    sent: Vec<Sent>,
    paused: bool,
    /// Command `epoch_first` is due at `epoch`; a pause starts a new epoch.
    epoch: Instant,
    epoch_first: usize,
    late_sends: u64,
    completions: Vec<Done>,
    latencies: Vec<Duration>,
    last_completion: Option<Instant>,
    failed_sends: u64,
    first_failure: Option<String>,
    /// The target reports no more completions.
    ended: bool,
}

/// What a load's tasks share.
struct Shared {
    target: Arc<dyn Target>,
    plan: Plan,
    slots: Arc<Semaphore>,
    book: Mutex<Book>,
    started: Instant,
    /// The load was resumed.
    resumed: Notify,
    /// The book changed in a way someone may wait for.
    changed: Notify,
}

impl Shared {
    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// When the next command is due; `None` while paused.
    fn next_due(&self, book: &Book) -> Option<Instant> {
        if book.paused {
            return None;
        }
        if self.plan.rate == 0 {
            return Some(book.epoch);
        }
        let n = book.sent.len() - book.epoch_first;
        Some(book.epoch + Duration::from_secs_f64(n as f64 / self.plan.rate as f64))
    }

    /// Enters the next command as sent now and returns its number; `None` if
    /// none is due, because the load was paused in the meantime.
    fn begin(&self) -> Option<u64> {
        let mut book = self.book();
        let (now, due) = (Instant::now(), self.next_due(&book)?);
        if due > now {
            return None;
        }
        let paced = self.plan.rate > 0;
        if paced && now - due > LATE {
            book.late_sends += 1;
        }
        book.sent.push(Sent {
            since: if paced { due } else { now },
            latency: None,
        });
        Some(book.sent.len() as u64 - 1)
    }

    /// Sends command `n`, also again, and enters a failure.
    async fn send(&self, n: u64) -> bool {
        let agent = format!("load-{}", n % self.plan.agents);
        let marker = self.plan.marker(n);
        let sent = self.target.send(&agent, self.plan.kind, &marker).await;
        if let Err(e) = &sent {
            let mut book = self.book();
            book.failed_sends += 1;
            book.first_failure.get_or_insert_with(|| format!("{e:#}"));
            drop(book);
            self.changed.notify_waiters();
        }
        sent.is_ok()
    }

    /// Sends the plan's commands, each when it is due.
    async fn send_all(self: Arc<Self>) {
        let mut sends = JoinSet::new();
        loop {
            let due = {
                let book = self.book();
                if book.sent.len() as u64 >= self.plan.commands {
                    break;
                }
                self.next_due(&book)
            };
            let Some(due) = due else {
                self.resumed.notified().await;
                continue;
            };
            tokio::time::sleep_until(due).await;
            // Never closed, so never refused.
            let Ok(slot) = Arc::clone(&self.slots).acquire_owned().await else {
                break;
            };
            let Some(n) = self.begin() else { continue };
            let shared = Arc::clone(&self);
            sends.spawn(async move {
                shared.send(n).await;
                drop(slot);
            });
            while sends.try_join_next().is_some() {}
        }
        self.changed.notify_waiters();
        while sends.join_next().await.is_some() {}
    }

    fn complete(&self, done: Done) {
        let now = Instant::now();
        let number = self.plan.number(&done.marker);
        let mut book = self.book();
        let sent = number
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|n| book.sent.get_mut(n));
        // An earlier load's.
        let Some(sent) = sent else { return };
        if sent.latency.is_none() {
            let latency = now - sent.since;
            sent.latency = Some(latency);
            book.latencies.push(latency);
        }
        book.completions.push(done);
        book.last_completion = Some(now);
        drop(book);
        self.changed.notify_waiters();
    }

    /// Waits until `ready` of the book gives something, checking it again
    /// after every change.
    async fn wait<T>(&self, mut ready: impl FnMut(&Book) -> Option<T>) -> T {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            // Before the look at the book, so that no change is missed.
            changed.as_mut().enable();
            if let Some(found) = ready(&self.book()) {
                return found;
            }
            changed.await;
        }
    }

    /// How many commands completed, and what the target reported, for an error.
    fn progress(&self) -> String {
        let (completed, sent) = {
            let book = self.book();
            (book.latencies.len(), book.sent.len())
        };
        let mut text = format!("{completed} of {sent} commands sent have completed");
        for note in self.target.notes() {
            text = format!("{text}; {note}");
        }
        text
    }
}

/// A load that goes on in the background, for a target that is killed under
/// it: a failed send is counted, not fatal, and commands without a
/// completion can be sent again. Dropping it stops the load.
pub struct Session {
    shared: Arc<Shared>,
    /// The sender and the reader; aborted when dropped.
    _tasks: JoinSet<()>,
}

impl Session {
    /// Starts sending `plan` to `target`. The first command is due now.
    ///
    /// # Errors
    ///
    /// If the plan holds no load, or the completions cannot be followed.
    pub async fn start(target: Arc<dyn Target>, plan: &Plan) -> anyhow::Result<Session> {
        plan.check()?;
        let mut completions = target
            .completions()
            .await
            .context("cannot follow the completions")?;
        let started = Instant::now();
        let shared = Arc::new(Shared {
            target,
            plan: plan.clone(),
            slots: Arc::new(Semaphore::new(plan.in_flight)),
            book: Mutex::new(Book {
                sent: Vec::new(),
                paused: false,
                epoch: started,
                epoch_first: 0,
                late_sends: 0,
                completions: Vec::new(),
                latencies: Vec::new(),
                last_completion: None,
                failed_sends: 0,
                first_failure: None,
                ended: false,
            }),
            started,
            resumed: Notify::new(),
            changed: Notify::new(),
        });
        let mut tasks = JoinSet::new();
        tasks.spawn(Arc::clone(&shared).send_all());
        let reader = Arc::clone(&shared);
        tasks.spawn(async move {
            while let Some(done) = completions.recv().await {
                reader.complete(done);
            }
            reader.book().ended = true;
            reader.changed.notify_waiters();
        });
        Ok(Session {
            shared,
            _tasks: tasks,
        })
    }

    /// Starts no further send until [`Session::resume`]; those started go on.
    pub fn pause(&self) {
        self.shared.book().paused = true;
    }

    /// Goes on with the next command, which is due now: what would have been
    /// sent during the pause is not made up for.
    pub fn resume(&self) {
        let mut book = self.shared.book();
        if book.paused {
            book.paused = false;
            book.epoch = Instant::now();
            book.epoch_first = book.sent.len();
            self.shared.resumed.notify_one();
        }
    }

    /// Waits until every command of the plan has been sent once.
    pub async fn all_sent(&self) {
        let commands = self.shared.plan.commands;
        self.shared
            .wait(|book| (book.sent.len() as u64 >= commands).then_some(()))
            .await;
    }

    /// The markers sent so far, in order.
    pub fn markers_sent(&self) -> Vec<String> {
        let sent = self.shared.book().sent.len() as u64;
        (0..sent).map(|n| self.shared.plan.marker(n)).collect()
    }

    /// How many commands sent have no completion yet.
    pub fn unanswered(&self) -> u64 {
        let book = self.shared.book();
        (book.sent.len() - book.latencies.len()) as u64
    }

    /// Sends that failed so far, resent ones included.
    pub fn failed_sends(&self) -> u64 {
        self.shared.book().failed_sends
    }

    /// Sends every command that has no completion yet again, with the same
    /// marker, and returns how many those were. The sends count against the
    /// in-flight cap; their latency still counts from the first send.
    ///
    /// # Errors
    ///
    /// If one of the sends failed; all were tried.
    pub async fn resend_unanswered(&self) -> anyhow::Result<u64> {
        let unanswered: Vec<u64> = {
            let book = self.shared.book();
            let numbered = (0..).zip(&book.sent);
            numbered
                .filter(|(_, sent)| sent.latency.is_none())
                .map(|(n, _)| n)
                .collect()
        };
        let count = unanswered.len() as u64;
        let mut sends = JoinSet::new();
        for n in unanswered {
            let slot = Arc::clone(&self.shared.slots).acquire_owned().await?;
            let shared = Arc::clone(&self.shared);
            sends.spawn(async move {
                let sent = shared.send(n).await;
                drop(slot);
                sent
            });
        }
        let failed = sends.join_all().await.iter().filter(|sent| !**sent).count();
        ensure!(
            failed == 0,
            "{failed} of {count} commands sent again failed"
        );
        Ok(count)
    }

    /// Waits until every command sent has a completion.
    ///
    /// # Errors
    ///
    /// If that takes longer than `timeout`, or the target reports no more
    /// completions. The session stays usable.
    pub async fn drain(&self, timeout: Duration) -> anyhow::Result<()> {
        let answered = self.shared.wait(|book| {
            let answered = book.latencies.len() == book.sent.len();
            (answered || book.ended).then_some(answered)
        });
        match tokio::time::timeout(timeout, answered).await {
            Ok(true) => Ok(()),
            Ok(false) => bail!("the completions ended: {}", self.shared.progress()),
            Err(_) => bail!("not drained within {timeout:?}: {}", self.shared.progress()),
        }
    }

    /// Ends the load and returns what it measured so far.
    pub fn finish(self) -> Outcome {
        let mut book = self.shared.book();
        let mut latencies = std::mem::take(&mut book.latencies);
        latencies.sort_unstable();
        Outcome {
            sent: book.sent.len() as u64,
            completed: latencies.len() as u64,
            elapsed: book
                .last_completion
                .map_or(Duration::ZERO, |last| last - self.shared.started),
            latencies,
            late_sends: book.late_sends,
            completions: std::mem::take(&mut book.completions),
            notes: self.shared.target.notes(),
        }
    }
}

/// How a run stands.
enum Run {
    Completed,
    SendFailed(String),
    Ended,
}

/// Sends `plan` to `target` and waits until every command has completed.
///
/// Completions of markers that are not the plan's are ignored: a target may
/// still report those of an earlier load.
///
/// # Errors
///
/// If the plan holds no load, a send fails, the target reports no more
/// completions, or none arrives for 120 s. No error names a marker.
pub async fn run(target: Arc<dyn Target>, plan: &Plan) -> anyhow::Result<Outcome> {
    let session = Session::start(target, plan).await?;
    let shared = &session.shared;
    loop {
        let last = shared.book().last_completion.unwrap_or(shared.started);
        let settled = shared.wait(|book| {
            if let Some(failure) = &book.first_failure {
                Some(Run::SendFailed(failure.clone()))
            } else if book.latencies.len() as u64 >= plan.commands {
                Some(Run::Completed)
            } else {
                book.ended.then_some(Run::Ended)
            }
        });
        match tokio::time::timeout_at(last + COMPLETION_TIMEOUT, settled).await {
            Ok(Run::Completed) => return Ok(session.finish()),
            Ok(Run::SendFailed(failure)) => {
                bail!("a send failed: {failure} ({})", shared.progress())
            }
            Ok(Run::Ended) => bail!("the completions ended: {}", shared.progress()),
            // Completions may have arrived since `last` was read.
            Err(_) if shared.book().last_completion.is_some_and(|now| now > last) => {}
            Err(_) => bail!(
                "no completion for {COMPLETION_TIMEOUT:?}: {}",
                shared.progress()
            ),
        }
    }
}
