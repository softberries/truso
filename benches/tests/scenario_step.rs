//! `truso-bench step --quick`, through the library against the fixtures'
//! servers (needs Docker), and as the built binary.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Command, Output};

use tokio::sync::Mutex;
use truso_bench::result::{self, RunResult, Variant};
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::Servers;
use truso_testkit::{Backend, PostgresFixture, StorageFixture};

/// One paced load at a time: two would distort each other's timing.
static LOAD: Mutex<()> = Mutex::const_new(());

const CELLS: [&str; 6] = [
    "step-paced",
    "step-peak",
    "ask100-paced",
    "ask100-peak",
    "ask0-paced",
    "ask0-peak",
];

/// Each cell of `variants` has exactly one complete quick result.
fn assert_one_result_each(results: &[RunResult], variants: &[Variant]) {
    let got: BTreeSet<(&str, &str)> = results
        .iter()
        .map(|r| (r.cell.as_str(), r.variant.name()))
        .collect();
    let expected: BTreeSet<(&str, &str)> = CELLS
        .iter()
        .flat_map(|cell| variants.iter().map(move |v| (*cell, v.name())))
        .collect();
    assert_eq!(got, expected);
    assert_eq!(results.len(), expected.len());
    for r in results {
        let at = format!("{} {}", r.cell, r.variant.name());
        let metric = |name: &str| {
            let value = r.metrics.get(name);
            *value.unwrap_or_else(|| panic!("{at}: no metric {name}"))
        };
        assert_eq!((r.scenario.as_str(), r.run), ("step", 1), "{at}");
        assert!(r.quick && !r.warmup, "{at}");
        assert!(r.started_utc.ends_with('Z'), "{at}");
        let paced = r.cell.ends_with("-paced");
        let sent = if paced { 1000.0 } else { 2000.0 };
        assert_eq!(metric("sent"), sent, "{at}");
        assert_eq!(metric("completed"), sent, "{at}");
        assert_eq!(metric("rate"), if paced { 200.0 } else { 0.0 }, "{at}");
        assert!(metric("elapsed_s") > 0.0, "{at}");
        assert!(metric("commands_per_s") > 0.0, "{at}");
        assert!(metric("p50_ms") > 0.0, "{at}");
        assert!(metric("p50_ms") <= metric("p99_ms"), "{at}");
        assert!(metric("p99_ms") <= metric("max_ms"), "{at}");
        assert!(metric("late_sends") >= 0.0, "{at}");
        assert!(
            metric("send_lag_p50_ms") <= metric("send_lag_p99_ms"),
            "{at}"
        );
        assert_eq!(metric("send_lag_p99_ms") > 0.0, paced, "{at}");
        let delay = if r.cell.starts_with("ask100-") {
            100.0
        } else {
            0.0
        };
        assert_eq!(metric("llm_delay_ms"), delay, "{at}");
        // One command to each of the 200 agents, outside every other metric.
        assert_eq!(metric("priming_commands"), 200.0, "{at}");
        let note = "a priming load of 200 commands preceded the measurement";
        assert!(r.notes.iter().any(|n| n == note), "{at}: {:?}", r.notes);
        assert!(metric("p50_ms") >= delay, "{at}: {}", metric("p50_ms"));
        if r.cell.starts_with("ask") {
            assert_eq!(metric("p50_minus_delay_ms"), metric("p50_ms") - delay);
            assert_eq!(metric("p99_minus_delay_ms"), metric("p99_ms") - delay);
        } else {
            assert!(!r.metrics.contains_key("p50_minus_delay_ms"), "{at}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_cell_of_every_variant_gets_one_quick_result() {
    let _load = LOAD.lock().await;
    let storage = StorageFixture::start().await;
    let other;
    let postgres = match storage.postgres() {
        Some(postgres) => postgres,
        None => {
            other = PostgresFixture::start().await;
            &other
        }
    };
    let kafka = storage.kafka().map(|k| k.config().bootstrap_servers);
    let truso = match storage.backend() {
        Backend::Kafka => Variant::TrusoKafka,
        Backend::Postgres => Variant::TrusoPostgres,
    };
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers: Servers {
            kafka_bootstrap: kafka.unwrap_or_else(|| "127.0.0.1:1".to_owned()),
            postgres_url: postgres.url().to_owned(),
        },
        out: out.path().to_owned(),
        quick: true,
        no_settle: false,
        max_concurrent_effects: None,
        variants: vec![truso, Variant::Naive, Variant::Floor],
        command_line: vec!["truso-bench".to_owned(), "step".to_owned()],
        kafka_container: None,
    };
    scenario::step::run(&ctx).await.unwrap();
    assert_one_result_each(&result::read_dir(out.path()).unwrap(), &ctx.variants);

    // Results of an earlier run are not mixed with new ones.
    let error = scenario::step::run(&ctx).await.unwrap_err();
    assert!(format!("{error:#}").contains("already"), "{error:#}");
}

/// The built binary under `ulimit` settings, without the caller's variables.
fn truso_bench(ulimit: &str, args: &[&str], out: &Path) -> Output {
    Command::new("/bin/sh")
        .args(["-c", &format!("{ulimit}; exec \"$0\" \"$@\"")])
        .arg(env!("CARGO_BIN_EXE_truso-bench"))
        .args(args)
        .arg("--out")
        .arg(out)
        .env_remove("BENCH_POSTGRES_URL")
        .output()
        .unwrap()
}

/// A variant whose server is not there leaves no result and fails the
/// process; the others are measured. The driver raises a low open-file
/// limit, and the password of the URL is not stored or printed.
#[tokio::test]
async fn a_variant_that_fails_has_no_result_and_fails_the_process() {
    let _load = LOAD.lock().await;
    let url = "postgres://user:hunter2@127.0.0.1:1/db";
    for form in [
        vec!["--postgres-url".to_owned(), url.to_owned()],
        vec![format!("--postgres-url={url}")],
    ] {
        let out = tempfile::tempdir().unwrap();
        let mut args = vec!["--quick", "step", "--variants", "naive,floor"];
        args.extend(form.iter().map(String::as_str));
        let output = truso_bench("ulimit -S -n 256", &args, out.path());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("naive: checking"), "{stderr}");
        assert!(stderr.contains("step-paced"), "{stderr}");
        assert!(!stderr.contains("hunter2"), "{stderr}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("hunter2"));
        let results = result::read_dir(out.path()).unwrap();
        assert_one_result_each(&results, &[Variant::Floor]);
        for r in &results {
            let line = r.command_line.join(" ");
            assert!(line.contains("--postgres-url"), "{line}");
            assert!(line.contains("<redacted>"), "{line}");
            assert!(!line.contains("hunter2"), "{line}");
        }
    }
}

#[test]
fn an_open_file_limit_that_cannot_be_raised_is_an_error() {
    let out = tempfile::tempdir().unwrap();
    let args = ["--quick", "step", "--variants", "floor"];
    let output = truso_bench("ulimit -S -n 256; ulimit -H -n 1024", &args, out.path());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("open-file limit"), "{stderr}");
    assert!(stderr.contains("4096"), "{stderr}");
    assert_eq!(std::fs::read_dir(out.path()).unwrap().count(), 0);
}
