//! A crash run that breaks off after its first kill keeps what it counted
//! (needs Docker). Alone in its binary: it takes the database away.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use truso_bench::result::{self, Variant};
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::Servers;
use truso_testkit::PostgresFixture;

/// Something once the service that replaced the first one in the crash part is
/// ready. The runs before it are those of the times.
fn replacement(work: &Path, crash_part: usize) -> Option<()> {
    let mut runs: Vec<PathBuf> = fs::read_dir(work)
        .ok()?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .collect();
    runs.sort();
    let log = runs.get(crash_part)?.join("subject-2.log");
    let ready = fs::read_to_string(log).ok()?.contains("listening ");
    ready.then_some(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_breaks_off_keeps_what_the_kills_before_showed() {
    let fixture = PostgresFixture::start().await;
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers: Servers {
            kafka_bootstrap: "127.0.0.1:1".to_owned(),
            postgres_url: fixture.url().to_owned(),
        },
        out: out.path().to_owned(),
        quick: true,
        no_settle: false,
        max_concurrent_effects: None,
        variants: vec![Variant::Naive],
        command_line: vec!["truso-bench".to_owned()],
        kafka_container: None,
    };
    // One run for the time of the restart, then the crash part.
    let work = out.path().join("work");
    let taken_away = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while replacement(&work, 1).is_none() {
            assert!(tokio::time::Instant::now() < deadline, "no replacement");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The backlog is worked off by then, and the next kill comes at least
        // 4 s after that. Its replacement does not find the database.
        tokio::time::sleep(Duration::from_secs(2)).await;
        fixture.refuse_connections()
    };
    let (ended, _refused) = tokio::join!(scenario::recovery::run(&ctx, Some(7)), taken_away);
    let error = format!("{:#}", ended.unwrap_err());
    assert_eq!(error, "1 runs of scenario recovery failed");

    let results = result::read_dir(out.path()).unwrap();
    let crash = results.iter().find(|r| r.cell == "crash-flow").unwrap();
    let shown = format!("{:?} {:?}", crash.metrics, crash.notes);
    assert_eq!(crash.metrics["kills"], 1.0, "{shown}");
    assert_eq!(crash.metrics["stopped_early"], 1.0, "{shown}");
    assert!(crash.metrics["commands"] > 100.0, "{shown}");
    assert!(crash.metrics.contains_key("side_effects_repeated"));
    // Nobody could be asked for the values.
    assert!(!crash.metrics.contains_key("lost"), "{shown}");
    assert!(!crash.metrics.contains_key("applied_twice"), "{shown}");
    let why = crash.notes.iter().find(|n| n.starts_with("stopped after"));
    assert!(why.is_some_and(|n| n.contains("1 of 3 kills")), "{shown}");

    let failures = result::read_failures(out.path()).unwrap();
    assert_eq!(failures.len(), 1, "{failures:?}");
    let logged = &failures[0];
    assert!(logged.contains(" recovery crash-flow naive run 1: "));
    for private in ["postgres://", "/Users/", "/home/"] {
        assert!(!logged.contains(private), "{logged}");
    }
}
