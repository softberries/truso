//! The load driver against a target in memory, on paused time; the child
//! processes; and a stack of each variant under load (which needs Docker).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{OnceCell, mpsc};
use truso_bench::load::{self, Outcome, Plan, Session};
use truso_bench::procs::{self, Proc, Stack, StackOpts};
use truso_bench::result::Variant;
use truso_bench::servers::Servers;
use truso_bench::target::{Done, Kind, Target};
use truso_storage::BoxFuture;
use truso_testkit::{Backend, PostgresFixture, StorageFixture};

/// Upper bound on any wait for a process.
const T: Duration = Duration::from_secs(30);

type Answers = Box<dyn Fn(u64) -> bool + Send + Sync>;

/// A target in memory: a send takes `delay`, then completes if `answers`
/// says so of the send's number, counted from 0.
struct Fake {
    delay: Duration,
    answers: Answers,
    completes_on_send: bool,
    completions: Mutex<Option<mpsc::Sender<Done>>>,
    sends: Mutex<Vec<(String, String)>>,
    busy: AtomicUsize,
    most_busy: AtomicUsize,
}

impl Fake {
    fn new(delay: Duration, answers: impl Fn(u64) -> bool + Send + Sync + 'static) -> Arc<Fake> {
        Arc::new(Fake::with(delay, answers))
    }

    fn with(delay: Duration, answers: impl Fn(u64) -> bool + Send + Sync + 'static) -> Fake {
        Fake {
            delay,
            answers: Box::new(answers),
            completes_on_send: false,
            completions: Mutex::default(),
            sends: Mutex::default(),
            busy: AtomicUsize::new(0),
            most_busy: AtomicUsize::new(0),
        }
    }

    fn markers(&self) -> Vec<String> {
        let sends = self.sends.lock().unwrap();
        sends.iter().map(|(_, marker)| marker.clone()).collect()
    }

    /// Completes `marker` from outside of any send.
    async fn complete(&self, marker: &str) {
        let tx = self.completions.lock().unwrap().clone().unwrap();
        let marker = marker.to_owned();
        tx.send(Done { marker, value: 0 }).await.unwrap();
    }
}

impl Target for Fake {
    fn send(&self, agent: &str, _: Kind, marker: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        let (agent, marker) = (agent.to_owned(), marker.to_owned());
        Box::pin(async move {
            let n = {
                let mut sends = self.sends.lock().unwrap();
                sends.push((agent, marker.clone()));
                sends.len() as u64 - 1
            };
            let busy = self.busy.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_busy.fetch_max(busy, Ordering::SeqCst);
            // Even a sleep of zero waits for the next timer tick.
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.busy.fetch_sub(1, Ordering::SeqCst);
            if (self.answers)(n) {
                self.complete(&marker).await;
            }
            Ok(())
        })
    }

    fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
        let (tx, rx) = mpsc::channel(16);
        *self.completions.lock().unwrap() = Some(tx);
        Box::pin(async move { Ok(rx) })
    }

    fn completes_on_send(&self) -> bool {
        self.completes_on_send
    }

    fn value(&self, _: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
        Box::pin(async { Ok(None) })
    }
}

fn plan(commands: u64, rate: u64, in_flight: usize) -> Plan {
    Plan {
        kind: Kind::Step,
        agents: 7,
        commands,
        rate,
        in_flight,
        marker_prefix: "m".to_owned(),
    }
}

fn markers(numbers: impl IntoIterator<Item = u64>) -> Vec<String> {
    numbers.into_iter().map(|n| format!("m-{n}")).collect()
}

#[tokio::test(start_paused = true)]
async fn a_paced_run_sends_each_command_at_its_time() {
    let fake = Fake::new(Duration::ZERO, |_| true);
    let outcome = load::run(fake.clone(), &plan(100, 1000, 1000))
        .await
        .unwrap();
    assert_eq!((outcome.sent, outcome.completed), (100, 100));
    assert_eq!(outcome.latencies.len(), 100);
    assert_eq!(outcome.completions.len(), 100);
    assert_eq!(outcome.late_sends, 0);
    assert!(outcome.notes.is_empty());
    // The last command is due 99 ms after the first.
    let elapsed = outcome.elapsed.as_millis();
    assert!((99..=105).contains(&elapsed), "{elapsed} ms");
    let sends = fake.sends.lock().unwrap();
    for (n, (agent, marker)) in sends.iter().enumerate() {
        assert_eq!(*agent, format!("load-{}", n % 7));
        assert_eq!(*marker, format!("m-{n}"));
    }
}

#[tokio::test(start_paused = true)]
async fn late_sends_are_counted_and_timed_from_when_they_were_due() {
    // One send of 50 ms at a time: command 99 is due after 99 ms, starts
    // after 4950 ms and completes after 5000 ms.
    let fake = Fake::new(Duration::from_millis(50), |_| true);
    let outcome = load::run(fake, &plan(100, 1000, 1)).await.unwrap();
    // Command 0 is on time; command 1 already starts 49 ms late.
    assert_eq!(outcome.late_sends, 99);
    // Command 98 starts about 98 * 49 ms after it was due.
    let lag = outcome.send_lag_p99_ms;
    assert!((4790.0..=4910.0).contains(&lag), "{lag}");
    assert!(outcome.latencies.is_sorted());
    let (first, last) = (outcome.latencies[0], outcome.latencies[99]);
    assert!((50..=55).contains(&first.as_millis()), "{first:?}");
    assert!((4890..=5110).contains(&last.as_millis()), "{last:?}");
}

#[tokio::test(start_paused = true)]
async fn an_unpaced_run_respects_the_in_flight_cap_and_times_from_the_send() {
    let fake = Fake::new(Duration::from_millis(50), |_| true);
    let outcome = load::run(fake.clone(), &plan(50, 0, 8)).await.unwrap();
    assert_eq!(outcome.completed, 50);
    assert_eq!(fake.most_busy.load(Ordering::SeqCst), 8);
    assert_eq!(outcome.late_sends, 0);
    let slowest = outcome.latencies[49].as_millis();
    assert!((50..=60).contains(&slowest), "{slowest} ms");
}

#[tokio::test(start_paused = true)]
async fn a_run_without_a_completion_for_120_s_fails_with_the_count() {
    let fake = Fake::new(Duration::ZERO, |n| n < 3);
    let started = tokio::time::Instant::now();
    let error = load::run(fake, &plan(10, 0, 100)).await.unwrap_err();
    let error = format!("{error:#}");
    assert!(error.contains("3 of 10"), "{error}");
    let waited = started.elapsed().as_secs();
    assert!((120..=121).contains(&waited), "{waited} s");
}

/// A target whose sends fail.
struct Refusing;

impl Target for Refusing {
    fn send(&self, _: &str, _: Kind, _: &str) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async { anyhow::bail!("refused") })
    }

    fn completions(&self) -> BoxFuture<'_, anyhow::Result<mpsc::Receiver<Done>>> {
        Box::pin(async {
            let (tx, rx) = mpsc::channel(1);
            // Keeps the channel open: only the sends fail.
            tokio::spawn(async move { tx.closed().await });
            Ok(rx)
        })
    }

    fn value(&self, _: &str) -> BoxFuture<'_, anyhow::Result<Option<i64>>> {
        Box::pin(async { Ok(None) })
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_send_fails_a_run_at_once_but_not_a_session() {
    let started = tokio::time::Instant::now();
    let error = load::run(Arc::new(Refusing), &plan(10, 0, 100))
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("refused"), "{error:#}");
    assert!(started.elapsed() < Duration::from_secs(1));

    let session = Session::start(Arc::new(Refusing), &plan(10, 0, 100))
        .await
        .unwrap();
    session.all_sent().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(session.failed_sends(), 10);
    assert_eq!(session.unanswered(), 10);
    assert_eq!(session.in_flight(), 0);
    assert_eq!(session.resend_acknowledged().await.unwrap(), 0);
    assert!(session.resend_failed().await.is_err());
    assert_eq!((session.failed_sends(), session.sent_again()), (20, 10));
}

#[tokio::test]
async fn a_plan_that_cannot_run_is_refused() {
    for change in [
        (|p| p.agents = 0) as fn(&mut Plan),
        |p| p.commands = 0,
        |p| p.in_flight = 0,
        |p| p.marker_prefix = "a b".to_owned(),
        |p| p.marker_prefix.clear(),
    ] {
        let mut plan = plan(1, 0, 1);
        change(&mut plan);
        let fake = Fake::new(Duration::ZERO, |_| true);
        assert!(load::run(fake, &plan).await.is_err(), "{plan:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_session_resends_exactly_the_unanswered_markers() {
    // The first ten sends are answered unless their number divides by 3.
    let fake = Fake::new(Duration::ZERO, |n| n >= 10 || n % 3 != 0);
    let session = Session::start(fake.clone(), &plan(10, 0, 100))
        .await
        .unwrap();
    session.all_sent().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(session.markers_sent(), markers(0..10));
    assert_eq!(session.unanswered(), 4);
    // Those are 0, 3, 6 and 9.
    assert_eq!(session.unanswered_of_first(6), 2);
    assert_eq!(session.unanswered_of_first(100), 4);
    // Acknowledged without a completion: still in the target's hands.
    assert_eq!(session.in_flight(), 4);
    assert!(!session.completions_ended());

    // Nothing failed; an acknowledged command is sent again only if asked.
    assert_eq!(session.resend_failed().await.unwrap(), 0);
    assert_eq!(fake.markers().len(), 10);
    assert_eq!(session.resend_acknowledged().await.unwrap(), 4);
    let mut resent = fake.markers().split_off(10);
    resent.sort();
    assert_eq!(resent, markers([0, 3, 6, 9]));
    session.drain(Duration::from_secs(1)).await.unwrap();
    assert_eq!(session.resend_acknowledged().await.unwrap(), 0);
    assert_eq!(session.sent_again(), 4);
    assert_eq!(session.completed_only_after_resend(), 4);
    // A resent marker is not a new command.
    assert_eq!(session.markers_sent(), markers(0..10));

    // A second completion is kept as evidence, but counted once.
    fake.complete("m-4").await;
    fake.complete("not-ours-1").await;
    fake.complete("m-04").await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let outcome = session.finish();
    assert_eq!((outcome.sent, outcome.completed), (10, 10));
    assert_eq!(outcome.latencies.len(), 10);
    assert_eq!(outcome.completions.len(), 11);
}

#[tokio::test(start_paused = true)]
async fn a_command_whose_send_is_in_progress_is_not_sent_again() {
    let fake = Fake::new(Duration::from_secs(1), |_| true);
    let session = Session::start(fake.clone(), &plan(5, 0, 100))
        .await
        .unwrap();
    session.all_sent().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(session.unanswered(), 5);
    assert_eq!(session.in_flight(), 5);
    assert_eq!(session.resend_failed().await.unwrap(), 0);
    assert_eq!(session.resend_acknowledged().await.unwrap(), 0);
    session.drain(Duration::from_secs(2)).await.unwrap();
    assert_eq!(fake.markers(), markers(0..5));
    assert_eq!(session.finish().completions.len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_command_that_completes_while_its_resend_waits_is_not_sent_again() {
    // One send at a time; the first three are never answered.
    let fake = Fake::new(Duration::from_millis(50), |n| n >= 3);
    let session = Session::start(fake.clone(), &plan(3, 0, 1)).await.unwrap();
    session.all_sent().await;
    tokio::time::sleep(Duration::from_millis(60)).await;
    let (resent, ()) = tokio::join!(session.resend_acknowledged(), async {
        // Command 0 is being sent again; 1 and 2 wait for its slot.
        tokio::time::sleep(Duration::from_millis(10)).await;
        fake.complete("m-1").await;
    });
    assert_eq!(resent.unwrap(), 2);
    assert_eq!(fake.markers().split_off(3), markers([0, 2]));
    // Command 1 completed without a copy.
    session.drain(Duration::from_secs(1)).await.unwrap();
    assert_eq!(session.completed_only_after_resend(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_paused_session_sends_nothing_and_resumes_at_its_rate() {
    let fake = Fake::new(Duration::ZERO, |_| true);
    let session = Session::start(fake.clone(), &plan(1000, 100, 100))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1005)).await;
    session.pause();
    let sent = session.markers_sent().len();
    assert!((100..=101).contains(&sent), "{sent}");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(session.markers_sent().len(), sent);

    session.resume();
    tokio::time::sleep(Duration::from_millis(1005)).await;
    session.pause();
    let more = session.markers_sent().len() - sent;
    // What was not sent during the pause is not made up for.
    assert!((100..=101).contains(&more), "{more}");
    session.drain(Duration::from_secs(1)).await.unwrap();
    let outcome = session.finish();
    assert_eq!(outcome.late_sends, 0);
    assert_eq!(outcome.completed, (sent + more) as u64);
}

#[tokio::test(start_paused = true)]
async fn an_answered_request_is_not_sent_again_before_its_completion_is_read() {
    // Its completions never arrive: as if they stayed in the channel.
    let fake = Arc::new(Fake {
        completes_on_send: true,
        ..Fake::with(Duration::ZERO, |_| false)
    });
    let session = Session::start(fake.clone(), &plan(5, 0, 100))
        .await
        .unwrap();
    session.all_sent().await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(session.unanswered(), 5);
    assert_eq!(session.in_flight(), 0);
    assert_eq!(session.resend_failed().await.unwrap(), 0);
    assert_eq!(session.resend_acknowledged().await.unwrap(), 0);
    assert_eq!(fake.markers().len(), 5);
}

/// On real time: the paused clock has no error to measure. A timer tick in
/// the latency would add about half a millisecond to the median of every
/// repetition, while a busy machine has quiet moments: the best repetition
/// counts.
#[tokio::test(flavor = "multi_thread")]
async fn the_timer_of_the_driver_is_not_part_of_the_latency() {
    let (mut median, mut lag) = (Duration::MAX, f64::MAX);
    for _ in 0..10 {
        let fake = Fake::new(Duration::ZERO, |_| true);
        let outcome = load::run(fake, &plan(100, 200, 1000)).await.unwrap();
        let (p50, p99) = (outcome.send_lag_p50_ms, outcome.send_lag_p99_ms);
        assert!(p50 > 0.0 && p50 <= p99, "{p50} {p99}");
        median = median.min(outcome.latencies[50]);
        lag = lag.min(p50);
        if median < Duration::from_micros(300) && lag < 0.3 {
            return;
        }
    }
    panic!("in the best of 10 repetitions: latency p50 {median:?}, send lag p50 {lag} ms");
}

/// Whether process `pid` exists (a reaped process does not).
fn exists(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success()
}

/// Waits until process `pid` is gone.
fn wait_gone(pid: u32) {
    let deadline = Instant::now() + T;
    while exists(pid) {
        assert!(Instant::now() < deadline, "the process is still there");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn spawn_stub(dir: &Path) -> Proc {
    spawn_listening(
        "bench-stub",
        &["--llm-delay-ms", "0"],
        &dir.join("stub.log"),
    )
}

fn spawn_listening(name: &str, args: &[&str], log: &Path) -> Proc {
    let args: Vec<String> = ["--listen", "127.0.0.1:0"]
        .iter()
        .chain(args)
        .map(|arg| (*arg).to_owned())
        .collect();
    let proc = Proc::spawn(&procs::bin(name).unwrap(), &args, &[], log).unwrap();
    proc.wait_line("listening", T).unwrap();
    proc
}

#[test]
fn a_process_is_measured_killed_and_reaped() {
    let dir = tempfile::tempdir().unwrap();
    let mut stub = spawn_stub(dir.path());
    let pid = stub.pid();
    assert!(exists(pid));
    assert!(stub.rss_bytes().unwrap() > 0);
    let deadline = Instant::now() + T;
    while stub.peak_rss() == 0 {
        assert!(Instant::now() < deadline, "nothing sampled");
        std::thread::sleep(Duration::from_millis(10));
    }
    stub.kill9();
    assert!(!exists(pid));
    assert!(stub.rss_bytes().is_err());
    assert!(stub.peak_rss() > 0);
    // Killing again is harmless.
    stub.kill9();

    std::fs::remove_file(dir.path().join("stub.log")).unwrap();
    let stub = spawn_stub(dir.path());
    let pid = stub.pid();
    drop(stub);
    assert!(!exists(pid));
}

#[test]
fn waiting_for_a_line_reports_a_death_and_a_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let sh = |script: &str, log: &str| {
        let args = ["-c".to_owned(), script.to_owned()];
        Proc::spawn(Path::new("/bin/sh"), &args, &[], &dir.path().join(log)).unwrap()
    };
    let started = Instant::now();
    let dead = sh("echo hello; exit 3", "dead.log");
    let error = dead.wait_line("ready", T).unwrap_err().to_string();
    assert!(error.contains("exit status: 3"), "{error}");
    assert!(started.elapsed() < T / 2);
    // What it wrote before it ended is still found.
    assert_eq!(dead.wait_line("hel", T).unwrap(), "hello");
    // An existing log is not overwritten.
    let again = Proc::spawn(Path::new("/bin/sh"), &[], &[], &dir.path().join("dead.log"));
    assert!(again.is_err());

    let silent = sh("exec sleep 600", "silent.log");
    let error = silent.wait_line("ready", Duration::from_millis(50));
    let error = error.unwrap_err().to_string();
    assert!(error.contains("50ms"), "{error}");
}

/// Set for the process [`the_driver_that_is_killed`] runs in.
const DRIVER_DIR: &str = "LOAD_TEST_DRIVER_DIR";

/// Not a test by itself: the driver process of the next one.
#[test]
#[ignore = "run by a_driver_that_is_killed_leaves_no_child"]
fn the_driver_that_is_killed() {
    let Ok(dir) = std::env::var(DRIVER_DIR) else {
        return;
    };
    let dir = Path::new(&dir);
    let stub = spawn_stub(dir);
    let naive = spawn_listening(
        "bench-naive",
        &["--state", "memory"],
        &dir.join("naive.log"),
    );
    println!("\nchildren {} {}", stub.pid(), naive.pid());
    std::thread::sleep(Duration::from_secs(600));
}

#[test]
fn a_driver_that_is_killed_leaves_no_child() {
    for signal in ["INT", "TERM", "KILL"] {
        let dir = tempfile::tempdir().unwrap();
        let mut driver = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "the_driver_that_is_killed", "--ignored"])
            .arg("--nocapture")
            .env(DRIVER_DIR, dir.path())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let children: Vec<u32> = BufReader::new(driver.stdout.take().unwrap())
            .lines()
            .find_map(|line| Some(line.unwrap().strip_prefix("children ")?.to_owned()))
            .expect("the driver starts its children")
            .split(' ')
            .map(|pid| pid.parse().unwrap())
            .collect();
        assert_eq!(children.len(), 2);
        assert!(children.iter().all(|pid| exists(*pid)));
        // To the driver alone, not to its process group as a terminal would.
        let sent = Command::new("kill")
            .args([format!("-{signal}"), driver.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
        driver.wait().unwrap();
        children.into_iter().for_each(wait_gone);
    }
}

static STORAGE: OnceCell<StorageFixture> = OnceCell::const_new();
static POSTGRES: OnceCell<PostgresFixture> = OnceCell::const_new();

/// The servers of the fixtures and the Truso variant they can run. The
/// baseline shares PostgreSQL with a fixture that has it.
async fn servers() -> (Servers, Variant) {
    let storage = STORAGE.get_or_init(StorageFixture::start).await;
    let postgres = match storage.postgres() {
        Some(postgres) => postgres,
        None => POSTGRES.get_or_init(PostgresFixture::start).await,
    };
    let kafka = storage.kafka().map(|k| k.config().bootstrap_servers);
    let variant = match storage.backend() {
        Backend::Kafka => Variant::TrusoKafka,
        Backend::Postgres => Variant::TrusoPostgres,
    };
    let servers = Servers {
        kafka_bootstrap: kafka.unwrap_or_else(|| "127.0.0.1:1".to_owned()),
        postgres_url: postgres.url().to_owned(),
    };
    (servers, variant)
}

fn opts(work_dir: PathBuf) -> StackOpts {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    StackOpts {
        run_id: format!(
            "{}_{}",
            now.as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ),
        llm_delay: Duration::ZERO,
        work_dir,
        state_dir: None,
        liveness_timeout: None,
        max_concurrent_effects: None,
    }
}

fn flows(prefix: &str) -> Plan {
    Plan {
        kind: Kind::Flow,
        agents: 5,
        commands: 50,
        rate: 0,
        in_flight: 1000,
        marker_prefix: prefix.to_owned(),
    }
}

/// Every command completed once, and each agent counted up to 10 by `round`.
fn assert_each_completed_once(outcome: &Outcome, prefix: &str, round: i64) {
    assert_eq!((outcome.sent, outcome.completed), (50, 50));
    assert_eq!(outcome.completions.len(), 50);
    let markers: HashSet<_> = outcome.completions.iter().map(|d| &d.marker).collect();
    assert_eq!(markers.len(), 50);
    let mut values: HashMap<u64, Vec<i64>> = HashMap::new();
    for done in &outcome.completions {
        let n = done.marker.strip_prefix(&format!("{prefix}-")).unwrap();
        let agent = n.parse::<u64>().unwrap() % 5;
        values.entry(agent).or_default().push(done.value);
    }
    for values in values.values_mut() {
        values.sort_unstable();
        let expected: Vec<i64> = (10 * (round - 1) + 1..=10 * round).collect();
        assert_eq!(*values, expected);
    }
    assert!(outcome.notes.is_empty(), "{:?}", outcome.notes);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_variant_completes_a_flow_load_also_after_a_restart() {
    let (servers, truso) = servers().await;
    for variant in [truso, Variant::Naive, Variant::Floor] {
        let dir = tempfile::tempdir().unwrap();
        let opts = opts(dir.path().to_owned());
        let mut stack = Stack::start(variant, &servers, &opts).await.unwrap();
        let target = stack.target().unwrap();
        let outcome = load::run(target.clone(), &flows("a")).await.unwrap();
        assert_each_completed_once(&outcome, "a", 1);

        let ledger = stack.ledger().await.unwrap();
        let once = |keys: &[&str]| -> BTreeMap<String, u64> {
            let keys = keys.iter();
            keys.flat_map(|key| (0..50).map(move |n| (key.replace('N', &n.to_string()), 1)))
                .collect()
        };
        assert_eq!(ledger.llm.len(), 100);
        assert_eq!(ledger.llm, once(&["a-N 1", "a-N 2"]));
        assert_eq!(ledger.tool_effects, once(&["a-N"]));
        assert_eq!(ledger.tool_requests, once(&["a-N"]));

        let is_truso = variant == truso;
        let partitions = |stack: &Stack| {
            let lines = stack.recovered_lines();
            assert!(lines.iter().all(|r| r.took_ms >= 0.0));
            let partitions: HashSet<i32> = lines.iter().map(|r| r.partition).collect();
            partitions.len()
        };
        assert_eq!(partitions(&stack), if is_truso { 8 } else { 0 });
        let value = target.value("load-0").await.unwrap();
        assert_eq!(value, (!is_truso).then_some(10));

        // The second start of a name is a restart, not a collision, and the
        // target the caller holds reaches the new process.
        let pid = stack.subject().pid();
        stack.kill_subject();
        assert!(!exists(pid));
        stack.restart_subject(None).await.unwrap();
        stack.wait_ready().await.unwrap();
        assert_ne!(stack.subject().pid(), pid);
        assert_eq!(partitions(&stack), if is_truso { 8 } else { 0 });
        let outcome = load::run(target, &flows("b")).await.unwrap();
        // The floor starts over; the others go on counting.
        let round = if variant == Variant::Floor { 1 } else { 2 };
        assert_each_completed_once(&outcome, "b", round);

        // A second stack of the same names is refused, whichever directory
        // it works in.
        drop(stack);
        let other = tempfile::tempdir().unwrap();
        for work_dir in [dir.path(), other.path()] {
            // The floor keeps nothing outside its directory.
            if variant == Variant::Floor && work_dir == other.path() {
                continue;
            }
            let opts = StackOpts {
                work_dir: work_dir.to_owned(),
                ..opts.clone()
            };
            let error = failure(Stack::start(variant, &servers, &opts).await);
            assert!(error.contains(variant.name()), "{error}");
            assert!(error.contains("already exists"), "{error}");
        }
    }
}

/// The whole message of a stack that must not have started.
fn failure(started: anyhow::Result<Stack>) -> String {
    match started {
        Ok(_) => panic!("the stack started"),
        Err(error) => format!("{error:#}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stack_that_cannot_start_names_the_variant_and_not_the_password() {
    let dead = Servers {
        kafka_bootstrap: "127.0.0.1:1".to_owned(),
        postgres_url: "postgres://user:hunter2@127.0.0.1:1/db".to_owned(),
    };
    for variant in [Variant::TrusoKafka, Variant::TrusoPostgres, Variant::Naive] {
        let dir = tempfile::tempdir().unwrap();
        let opts = opts(dir.path().to_owned());
        let error = failure(Stack::start(variant, &dead, &opts).await);
        assert!(error.contains(variant.name()), "{error}");
        assert!(error.contains("checking that the names are new"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
        // Nothing is left that would hide the cause from a retry.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
    let dir = tempfile::tempdir().unwrap();
    for run_id in ["", "a-b", "A", "a;b", &"a".repeat(58)] {
        let opts = StackOpts {
            run_id: run_id.to_owned(),
            ..opts(dir.path().to_owned())
        };
        assert!(
            Stack::start(Variant::Floor, &dead, &opts).await.is_err(),
            "{run_id:?}"
        );
    }
}
