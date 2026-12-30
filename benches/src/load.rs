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

use crate::stats::percentile_ms;
use crate::target::{Done, Kind, Target};

/// Most sends unfinished at once in every benchmark.
pub const IN_FLIGHT: usize = 1000;
/// Longest wait for the next completion before a run fails.
const COMPLETION_TIMEOUT: Duration = Duration::from_secs(120);
/// A send that starts more than this after it was due is late.
const LATE: Duration = Duration::from_millis(10);
/// How long before a command is due the sender wakes. The timer fires up to
/// some milliseconds late, which would be measured as latency of the target;
/// what remains until the due time is spent yielding.
const WAKE_EARLY: Duration = Duration::from_millis(3);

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

    /// The agent command `n` goes to.
    pub(crate) fn agent(&self, n: u64) -> String {
        format!("load-{}", n % self.agents)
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
    /// The driver's own error if paced: the median, in milliseconds, of how
    /// long after it was due each send started. It is part of the latencies.
    /// 0 if not paced.
    pub send_lag_p50_ms: f64,
    /// The 99th percentile of the same.
    pub send_lag_p99_ms: f64,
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
    /// A send of it has not ended yet.
    sending: bool,
    /// A send of it succeeded.
    accepted: bool,
    /// It was sent again after a send of it had succeeded.
    copied: bool,
}

/// Which of the commands without a completion to send again.
#[derive(Clone, Copy)]
enum Again {
    /// Those of which no send succeeded.
    Failed,
    /// Those the target acknowledged and has not completed.
    Acknowledged,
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
    /// How long after it was due each send started, if paced.
    lags: Vec<Duration>,
    completions: Vec<Done>,
    latencies: Vec<Duration>,
    last_completion: Option<Instant>,
    failed_sends: u64,
    sent_again: u64,
    /// Commands whose first completion came after they were `copied`.
    completed_after_copy: u64,
    first_failure: Option<String>,
    /// The target reports no more completions.
    ended: bool,
}

/// A send in progress; it ends when dropped, also when it is cancelled.
struct Sending<'a> {
    shared: &'a Shared,
    n: usize,
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        self.shared.book().sent[self.n].sending = false;
    }
}

/// Waits until `due` more exactly than the timer does: it sleeps until
/// shortly before, then yields to other tasks until the time has come.
async fn until(due: Instant) {
    let left = due.saturating_duration_since(Instant::now());
    if left > WAKE_EARLY {
        tokio::time::sleep_until(due - WAKE_EARLY).await;
    }
    // Measured on the system's clock: tokio's stands still while a test that
    // paused it does not sleep, and this loop would not end.
    let left = due.saturating_duration_since(Instant::now());
    let yielding = std::time::Instant::now();
    while yielding.elapsed() < left {
        tokio::task::yield_now().await;
    }
    if Instant::now() < due {
        tokio::time::sleep_until(due).await;
    }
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
    fn begin(&self) -> Option<usize> {
        let mut book = self.book();
        let (now, due) = (Instant::now(), self.next_due(&book)?);
        if due > now {
            return None;
        }
        book.sent.push(Sent {
            since: if self.plan.rate > 0 { due } else { now },
            latency: None,
            sending: true,
            accepted: false,
            copied: false,
        });
        Some(book.sent.len() - 1)
    }

    /// Whether a command is one of `which`, and may be sent again: it has no
    /// completion, and no send of it is in progress. A send that succeeded
    /// on a target that completes on send already means completion.
    fn missing(&self, sent: &Sent, which: Again) -> bool {
        let wanted = match which {
            Again::Failed => !sent.accepted,
            Again::Acknowledged => sent.accepted && !self.target.completes_on_send(),
        };
        sent.latency.is_none() && !sent.sending && wanted
    }

    /// Enters command `n` as being sent again, if it may be.
    fn begin_again(&self, n: usize, which: Again) -> bool {
        let mut book = self.book();
        let missing = self.missing(&book.sent[n], which);
        if missing {
            book.sent[n].sending = true;
            book.sent[n].copied |= matches!(which, Again::Acknowledged);
            book.sent_again += 1;
        }
        missing
    }

    /// Enters how late the first send of command `n` starts, if paced.
    fn enter_lag(&self, n: usize) {
        if self.plan.rate == 0 {
            return;
        }
        let mut book = self.book();
        let lag = Instant::now() - book.sent[n].since;
        book.lags.push(lag);
        if lag > LATE {
            book.late_sends += 1;
        }
    }

    /// Sends command `n`, which is entered as being sent, and enters how
    /// that ended.
    async fn send(&self, n: usize) -> bool {
        let sending = Sending { shared: self, n };
        let agent = self.plan.agent(n as u64);
        let marker = self.plan.marker(n as u64);
        let sent = self.target.send(&agent, self.plan.kind, &marker).await;
        {
            let mut book = self.book();
            match &sent {
                Ok(()) => book.sent[n].accepted = true,
                Err(e) => {
                    book.failed_sends += 1;
                    book.first_failure.get_or_insert_with(|| format!("{e:#}"));
                }
            }
        }
        drop(sending);
        if sent.is_err() {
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
            until(due).await;
            // Never closed, so never refused.
            let Ok(slot) = Arc::clone(&self.slots).acquire_owned().await else {
                break;
            };
            let Some(n) = self.begin() else { continue };
            let shared = Arc::clone(&self);
            sends.spawn(async move {
                shared.enter_lag(n);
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
            let copied = sent.copied;
            book.latencies.push(latency);
            book.completed_after_copy += u64::from(copied);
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
                lags: Vec::new(),
                completions: Vec::new(),
                latencies: Vec::new(),
                last_completion: None,
                failed_sends: 0,
                sent_again: 0,
                completed_after_copy: 0,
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

    /// How many commands were sent so far; one sent again counts once.
    pub fn sent(&self) -> u64 {
        self.shared.book().sent.len() as u64
    }

    /// The markers sent so far, in order.
    pub fn markers_sent(&self) -> Vec<String> {
        (0..self.sent())
            .map(|n| self.shared.plan.marker(n))
            .collect()
    }

    /// How many commands sent have no completion yet.
    pub fn unanswered(&self) -> u64 {
        let book = self.shared.book();
        (book.sent.len() - book.latencies.len()) as u64
    }

    /// How many of the first `count` commands sent have no completion yet.
    pub fn unanswered_of_first(&self, count: u64) -> u64 {
        let book = self.shared.book();
        let first = book.sent.iter().take(count as usize);
        first.filter(|sent| sent.latency.is_none()).count() as u64
    }

    /// How many commands the target has in hand as far as the driver knows:
    /// a send of it is in progress, or was acknowledged (by Truso, whose
    /// sends end before the command completes) and it has no completion yet.
    /// One whose send failed is not among them.
    pub fn in_flight(&self) -> u64 {
        let queued = !self.shared.target.completes_on_send();
        let book = self.shared.book();
        let in_hand =
            |sent: &&Sent| sent.latency.is_none() && (sent.sending || (sent.accepted && queued));
        book.sent.iter().filter(in_hand).count() as u64
    }

    /// Whether the target reports no more completions, so that a command
    /// without one says nothing about the target.
    pub fn completions_ended(&self) -> bool {
        self.shared.book().ended
    }

    /// Sends that failed so far, resent ones included.
    pub fn failed_sends(&self) -> u64 {
        self.shared.book().failed_sends
    }

    /// Sends of a command after its first, failed ones included.
    pub fn sent_again(&self) -> u64 {
        self.shared.book().sent_again
    }

    /// Commands the target had acknowledged and that completed only after
    /// [`Session::resend_acknowledged`] had sent them once more. Whether the
    /// copy or the original completed cannot be told.
    pub fn completed_only_after_resend(&self) -> u64 {
        self.shared.book().completed_after_copy
    }

    /// When the last completion of a command of the load arrived.
    pub fn last_completion(&self) -> Option<Instant> {
        self.shared.book().last_completion
    }

    /// Sends again, with the same marker, every command of which no send
    /// succeeded, as a client does: a request to the baseline that was
    /// refused or whose connection died, or a command Truso's storage did not
    /// acknowledge. One still waiting for its answer is in progress and is not
    /// sent again. Returns how many it sent.
    ///
    /// Each command is checked again just before it is sent, once the
    /// in-flight cap allows. A send in progress that fails later is left to
    /// the next call. Latency still counts from the first send.
    ///
    /// # Errors
    ///
    /// If one of the sends failed; all were tried.
    pub async fn resend_failed(&self) -> anyhow::Result<u64> {
        self.resend(Again::Failed).await
    }

    /// Sends again, with the same marker, every command the target
    /// acknowledged and has not completed; none on a target that completes on
    /// send. The marker is the command id, by which Truso drops repeats, so
    /// this does no harm, but it hides that a command was skipped: what
    /// completes after it is counted
    /// ([`Session::completed_only_after_resend`]). Otherwise as
    /// [`Session::resend_failed`].
    ///
    /// # Errors
    ///
    /// If one of the sends failed; all were tried.
    pub async fn resend_acknowledged(&self) -> anyhow::Result<u64> {
        self.resend(Again::Acknowledged).await
    }

    async fn resend(&self, which: Again) -> anyhow::Result<u64> {
        let missing: Vec<usize> = {
            let book = self.shared.book();
            let sent = book.sent.iter().enumerate();
            sent.filter(|(_, sent)| self.shared.missing(sent, which))
                .map(|(n, _)| n)
                .collect()
        };
        let mut count = 0;
        let mut sends = JoinSet::new();
        for n in missing {
            let slot = Arc::clone(&self.shared.slots).acquire_owned().await?;
            let shared = Arc::clone(&self.shared);
            sends.spawn(async move {
                let sent = if shared.begin_again(n, which) {
                    Some(shared.send(n).await)
                } else {
                    None
                };
                drop(slot);
                sent
            });
        }
        let mut failed = 0;
        for sent in sends.join_all().await.into_iter().flatten() {
            count += 1;
            failed += u64::from(!sent);
        }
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
        book.lags.sort_unstable();
        let lag = |p| match book.lags.as_slice() {
            [] => 0.0,
            lags => percentile_ms(lags, p),
        };
        let (send_lag_p50_ms, send_lag_p99_ms) = (lag(50), lag(99));
        Outcome {
            sent: book.sent.len() as u64,
            completed: latencies.len() as u64,
            elapsed: book
                .last_completion
                .map_or(Duration::ZERO, |last| last - self.shared.started),
            latencies,
            late_sends: book.late_sends,
            send_lag_p50_ms,
            send_lag_p99_ms,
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
