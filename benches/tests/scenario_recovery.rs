//! `truso-bench recovery --quick`, through the library against the fixtures'
//! servers (needs Docker).

use std::collections::BTreeSet;

use truso_bench::result::{self, RunResult, Variant};
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::Servers;
use truso_testkit::{Backend, PostgresFixture, StorageFixture};

const SEED: u64 = 7;

fn assert_time(r: &RunResult) {
    let at = format!("{} {}", r.cell, r.variant.name());
    let metric = |name: &str| {
        let value = r.metrics.get(name);
        *value.unwrap_or_else(|| panic!("{at}: no metric {name}"))
    };
    assert!(metric("kill_to_first_output_ms") > 0.0, "{at}");
    assert_eq!(metric("journal_records"), 3000.0, "{at}");
    let baseline = matches!(r.variant, Variant::Naive | Variant::Floor);
    for name in [
        "wait_for_ownership_ms",
        "recovery_max_took_ms",
        "from_snapshots",
        "replayed",
    ] {
        assert_eq!(r.metrics.contains_key(name), !baseline, "{at}: {name}");
    }
    let liveness = r.notes.iter().any(|n| n.contains("liveness timeout"));
    assert_eq!(liveness, !baseline, "{at}: {:?}", r.notes);
    if baseline {
        return;
    }
    assert!(metric("recovery_max_took_ms") >= 0.0, "{at}");
    let owned = metric("wait_for_ownership_ms");
    assert!(owned >= 0.0, "{at}");
    assert!(owned < metric("kill_to_first_output_ms"), "{at}: {owned}");
    let restored = metric("replayed") + metric("from_snapshots");
    if r.cell.ends_with("-empty-dir") {
        // 30 records of each agent: too few for a snapshot, all replayed.
        assert!(restored >= 3000.0, "{at}: {restored}");
    }
}

fn assert_crash(r: &RunResult) {
    let at = r.variant.name();
    let metric = |name: &str| {
        let value = r.metrics.get(name);
        *value.unwrap_or_else(|| panic!("{at}: no metric {name}"))
    };
    let shown = format!("{at}: {:?} {:?}", r.metrics, r.notes);
    assert_eq!(metric("kills"), 3.0, "{at}");
    assert_eq!(metric("seed"), SEED as f64, "{at}");
    // At least 3 times 4 s at 50/s, and a command to each of 200 agents.
    assert!(metric("commands") > 700.0, "{shown}");
    assert_eq!(metric("priming_commands"), 200.0, "{at}");
    assert_eq!(metric("failed_outputs"), 0.0, "{shown}");
    assert_eq!(metric("stopped_early"), 0.0, "{shown}");
    // Each failed send of a command that completed was made again.
    let again = metric("commands_sent_again");
    assert!(again >= metric("failed_sends"), "{shown}");
    let all_idle = metric("kills_with_nothing_in_flight") == metric("kills");
    match r.variant {
        Variant::TrusoKafka | Variant::TrusoPostgres => {
            assert_eq!(metric("lost"), 0.0, "{shown}");
            assert_eq!(metric("applied_twice"), 0.0, "{shown}");
            assert_eq!(metric("side_effects_repeated"), 0.0, "{shown}");
            assert_eq!(metric("state_regressions"), 0.0, "{shown}");
            assert_eq!(metric("value_gaps"), 0.0, "{shown}");
            assert_eq!(metric("unreadable_outputs"), 0.0, "{shown}");
            let after_resend = metric("acked_completed_only_after_resend");
            assert_eq!(after_resend, 0.0, "{shown}");
        }
        Variant::Naive => {
            // It keeps what it committed, and everything was sent again.
            assert_eq!(metric("lost"), 0.0, "{shown}");
            let repeated = metric("side_effects_repeated") + metric("llm_calls_repeated");
            assert!(repeated > 0.0 || all_idle, "{shown}");
        }
        // Everything before the last kill is gone.
        Variant::Floor => assert!(metric("lost") > 300.0, "{shown}"),
    }
}

/// The servers of the fixtures, and the Truso variant of `TRUSO_TEST_STORAGE`.
/// They run as long as the fixtures are held.
async fn servers() -> (Servers, Variant, (StorageFixture, Option<PostgresFixture>)) {
    let storage = StorageFixture::start().await;
    let other = match storage.postgres() {
        Some(_) => None,
        None => Some(PostgresFixture::start().await),
    };
    let postgres = storage.postgres().or(other.as_ref()).unwrap();
    let kafka = storage.kafka().map(|k| k.config().bootstrap_servers);
    let servers = Servers {
        kafka_bootstrap: kafka.unwrap_or_else(|| "127.0.0.1:1".to_owned()),
        postgres_url: postgres.url().to_owned(),
    };
    let truso = match storage.backend() {
        Backend::Kafka => Variant::TrusoKafka,
        Backend::Postgres => Variant::TrusoPostgres,
    };
    (servers, truso, (storage, other))
}

#[tokio::test(flavor = "multi_thread")]
async fn every_variant_gets_its_quick_results() {
    let (servers, truso, _fixtures) = servers().await;
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers,
        out: out.path().to_owned(),
        quick: true,
        no_settle: false,
        max_concurrent_effects: None,
        variants: vec![truso, Variant::Naive, Variant::Floor],
        command_line: vec!["truso-bench".to_owned(), "recovery".to_owned()],
        kafka_container: None,
    };
    scenario::recovery::run(&ctx, Some(SEED)).await.unwrap();
    let results = result::read_dir(out.path()).unwrap();
    let got: BTreeSet<(&str, &str)> = results
        .iter()
        .map(|r| (r.cell.as_str(), r.variant.name()))
        .collect();
    let expected = BTreeSet::from([
        ("recover-3000-same-dir", truso.name()),
        ("recover-3000-empty-dir", truso.name()),
        ("recover-3000", "naive"),
        ("recover-3000", "floor"),
        ("crash-flow", truso.name()),
        ("crash-flow", "naive"),
        ("crash-flow", "floor"),
    ]);
    assert_eq!(got, expected);
    assert_eq!(results.len(), expected.len());
    for r in &results {
        assert_eq!((r.scenario.as_str(), r.run), ("recovery", 1));
        assert!(r.quick && !r.warmup && !r.probe);
        // Every result of Truso says how many effects may run at once.
        let limit = r.notes.iter().any(|n| n.starts_with("at most 256 effects"));
        assert_eq!(limit, r.variant == truso, "{:?}", r.notes);
        if r.cell == "crash-flow" {
            assert_crash(r);
        } else {
            assert_time(r);
        }
    }

    assert_eq!(
        result::read_failures(out.path()).unwrap(),
        Vec::<String>::new()
    );

    // Results of an earlier run are not mixed with new ones.
    let error = scenario::recovery::run(&ctx, None).await.unwrap_err();
    assert!(format!("{error:#}").contains("already"), "{error:#}");
}

/// Whether Truso keeps up without the wait between the kills is what the probe
/// is there to find out; here it is only that the run ends and says so.
#[tokio::test(flavor = "multi_thread")]
async fn a_probe_is_the_crash_part_with_kills_5_s_after_each_replacement() {
    let (servers, truso, _fixtures) = servers().await;
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers,
        out: out.path().to_owned(),
        quick: true,
        no_settle: true,
        max_concurrent_effects: Some(8),
        variants: vec![truso],
        command_line: vec!["truso-bench".to_owned(), "recovery".to_owned()],
        kafka_container: None,
    };
    let ended = scenario::recovery::run(&ctx, Some(SEED)).await;
    let results = result::read_dir(out.path()).unwrap();
    assert_eq!(results.len(), 1, "{ended:?}");
    let r = &results[0];
    let shown = format!("{ended:?} {:?} {:?}", r.metrics, r.notes);
    assert_eq!((r.cell.as_str(), r.variant), ("crash-flow", truso));
    assert!(r.probe && r.quick, "{shown}");
    assert_eq!(r.metrics["kills"], 3.0, "{shown}");
    let has = |text: &str| r.notes.iter().any(|note| note.contains(text));
    assert!(has("5000 ms after the replacement"), "{shown}");
    assert!(has("at most 8 effects at once"), "{shown}");
    assert!(!has("until the backlog was worked off"), "{shown}");
    assert!(!has("after the load had settled"), "{shown}");
}
