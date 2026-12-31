//! A probe whose node cannot go on after the first kill keeps its result and
//! does not say that nothing was lost (needs Docker). Alone in its binary: it
//! takes the database away.

use std::fs;
use std::path::Path;
use std::time::Duration;

use truso_bench::result::{self, Variant};
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::Servers;
use truso_testkit::PostgresFixture;

/// Whether the node that replaced the first one has recovered its 8
/// partitions. A probe has one run in its work directory.
fn replaced(work: &Path) -> bool {
    let run = fs::read_dir(work).ok().and_then(|mut runs| runs.next());
    let log = run.and_then(|run| fs::read_to_string(run.ok()?.path().join("subject-2.log")).ok());
    log.is_some_and(|log| log.matches("partition recovered").count() == 8)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_that_breaks_off_does_not_say_that_nothing_was_lost() {
    let fixture = PostgresFixture::start().await;
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers: Servers {
            kafka_bootstrap: "127.0.0.1:1".to_owned(),
            postgres_url: fixture.url().to_owned(),
        },
        out: out.path().to_owned(),
        quick: true,
        no_settle: true,
        max_concurrent_effects: None,
        variants: vec![Variant::TrusoPostgres],
        command_line: vec!["truso-bench".to_owned()],
        kafka_container: None,
    };
    let work = out.path().join("work");
    let taken_away = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while !replaced(&work) {
            assert!(tokio::time::Instant::now() < deadline, "no replacement");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // The next kill comes 5 s after the replacement was ready.
        tokio::time::sleep(Duration::from_secs(1)).await;
        fixture.refuse_connections()
    };
    let (ended, _refused) = tokio::join!(scenario::recovery::run(&ctx, None), taken_away);
    let error = format!("{:#}", ended.unwrap_err());
    assert_eq!(error, "1 runs of scenario recovery failed");

    let results = result::read_dir(out.path()).unwrap();
    assert_eq!(results.len(), 1);
    let crash = &results[0];
    let shown = format!("{:?} {:?}", crash.metrics, crash.notes);
    assert!(crash.probe, "{shown}");
    assert_eq!(crash.metrics["kills"], 1.0, "{shown}");
    assert_eq!(crash.metrics["stopped_early"], 1.0, "{shown}");
    assert!(crash.metrics["commands"] > 100.0, "{shown}");
    assert!(crash.metrics.contains_key("side_effects_repeated"));
    // Commands were waiting, and nothing was waited for.
    assert!(!crash.metrics.contains_key("lost"), "{shown}");
    let why = crash.notes.iter().find(|n| n.starts_with("stopped after"));
    let why = why.unwrap_or_else(|| panic!("{shown}"));
    assert!(why.contains("1 of 3 kills"), "{why}");
    assert!(why.contains("nothing was waited for"), "{why}");
    assert!(why.contains("had no completion"), "{why}");

    let failures = result::read_failures(out.path()).unwrap();
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains(" recovery crash-flow truso-postgres run 1: "));
    for private in ["postgres://", "/Users/", "/home/"] {
        assert!(!failures[0].contains(private), "{failures:?}");
        assert!(!shown.contains(private), "{shown}");
    }
}
