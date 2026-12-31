//! `truso-bench agents --quick`, through the library against the fixtures'
//! servers, and the size of what PostgreSQL holds (needs Docker).

use std::collections::BTreeSet;

use sqlx::{Connection, PgConnection};
use truso_bench::result::{self, RunResult, Variant};
use truso_bench::scenario::{self, Ctx};
use truso_bench::servers::Servers;
use truso_bench::sizes::{self, PgScope};
use truso_testkit::{Backend, KafkaFixture, PostgresFixture, StorageFixture};

#[tokio::test(flavor = "multi_thread")]
async fn the_size_of_a_schema_and_of_a_table_grows_with_their_rows() {
    let postgres = PostgresFixture::start().await;
    let url = postgres.url();
    let mut connection = PgConnection::connect(url).await.unwrap();
    for statement in [
        "CREATE SCHEMA sized",
        "CREATE TABLE sized.one (id int primary key, t text)",
        "CREATE TABLE sized.two (id int primary key, t text)",
    ] {
        sqlx::raw_sql(statement)
            .execute(&mut connection)
            .await
            .unwrap();
    }
    let schema = || sizes::postgres_bytes(url, PgScope::Schema("sized".to_owned()));
    let table = |name: &str| sizes::postgres_bytes(url, PgScope::Table(name.to_owned()));
    let (empty, one, two) = (
        schema().await.unwrap(),
        table("sized.one").await.unwrap(),
        table("sized.two").await.unwrap(),
    );
    assert_eq!(empty, one + two);
    sqlx::raw_sql(
        "INSERT INTO sized.one SELECT n, repeat('x', 100) FROM generate_series(1, 1000) n",
    )
    .execute(&mut connection)
    .await
    .unwrap();
    assert!(table("sized.one").await.unwrap() > one + 100_000);
    assert!(schema().await.unwrap() > empty + 100_000);
    assert_eq!(table("sized.two").await.unwrap(), two);

    // What the server says of a refusal names the user: only its code is told.
    let wrong = url.replacen('@', "x@", 1);
    let refused = sizes::postgres_bytes(&wrong, PgScope::Table("sized.one".to_owned())).await;
    assert_eq!(
        format!("{:#}", refused.unwrap_err()),
        "cannot connect to PostgreSQL: the server refused (SQLSTATE 28P01)"
    );

    // What is not there is not 0 bytes.
    assert!(table("sized.three").await.is_err());
    let missing = sizes::postgres_bytes(url, PgScope::Schema("missing".to_owned()));
    assert!(missing.await.is_err());
}

fn assert_result(r: &RunResult) {
    let at = r.variant.name();
    let metric = |name: &str| {
        let value = r.metrics.get(name);
        *value.unwrap_or_else(|| panic!("{at}: no metric {name}"))
    };
    let got = (r.scenario.as_str(), r.cell.as_str(), r.run);
    assert_eq!(got, ("agents", "agents-1000", 1), "{at}");
    assert!(r.quick && !r.warmup, "{at}");
    assert_eq!(metric("agents"), 1000.0, "{at}");
    assert_eq!(metric("priming_commands"), 1000.0, "{at}");
    let note = "pass 1 sent 1000 commands, one to each agent, creating them on a fresh \
                    stack; it is measured (create_commands_per_s) and is the only load before \
                    pass 2";
    assert!(r.notes.iter().any(|n| n == note), "{at}: {:?}", r.notes);
    assert!(metric("create_commands_per_s") > 0.0, "{at}");
    assert!(metric("commands_per_s") > 0.0, "{at}");
    assert!(metric("rss_after_bytes") > 0.0, "{at}");
    assert!(
        metric("peak_rss_bytes") >= metric("rss_after_bytes"),
        "{at}"
    );

    let truso = matches!(r.variant, Variant::TrusoKafka | Variant::TrusoPostgres);
    assert_eq!(r.metrics.contains_key("state_dir_bytes"), truso, "{at}");
    if truso {
        assert!(metric("state_dir_bytes") > 0.0, "{at}");
    }
    let server = matches!(r.variant, Variant::TrusoPostgres | Variant::Naive);
    for name in ["server_bytes", "bytes_per_agent", "bytes_per_step"] {
        assert_eq!(r.metrics.contains_key(name), server, "{at}: {name}");
    }
    if server {
        let bytes = metric("server_bytes");
        assert!(bytes > 0.0, "{at}");
        assert_eq!(metric("bytes_per_agent"), bytes / 1000.0, "{at}");
        assert_eq!(metric("bytes_per_step"), bytes / 2000.0, "{at}");
    }
    // The fixtures' broker has no container the harness knows.
    let unmeasured = r.notes.iter().any(|n| n.contains("not measured"));
    assert_eq!(unmeasured, r.variant == Variant::TrusoKafka, "{at}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_variant_gets_one_quick_result() {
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
        command_line: vec!["truso-bench".to_owned(), "agents".to_owned()],
        kafka_container: None,
    };
    scenario::agents::run(&ctx).await.unwrap();
    let results = result::read_dir(out.path()).unwrap();
    let got: BTreeSet<&str> = results.iter().map(|r| r.variant.name()).collect();
    assert_eq!(got, ctx.variants.iter().map(|v| v.name()).collect());
    assert_eq!(results.len(), 3);
    results.iter().for_each(assert_result);

    // Results of an earlier run are not mixed with new ones.
    let error = scenario::agents::run(&ctx).await.unwrap_err();
    assert!(format!("{error:#}").contains("already"), "{error:#}");
}

/// The run is measured already when the sizes are read.
#[tokio::test(flavor = "multi_thread")]
async fn a_size_that_cannot_be_read_does_not_lose_the_run() {
    let kafka = KafkaFixture::start().await;
    let out = tempfile::tempdir().unwrap();
    let ctx = Ctx {
        servers: Servers {
            kafka_bootstrap: kafka.config().bootstrap_servers,
            postgres_url: "postgres://127.0.0.1:1/unused".to_owned(),
        },
        out: out.path().to_owned(),
        quick: true,
        no_settle: false,
        max_concurrent_effects: None,
        variants: vec![Variant::TrusoKafka],
        command_line: vec!["truso-bench".to_owned(), "agents".to_owned()],
        kafka_container: Some("truso-bench-no-such-container".to_owned()),
    };
    // No failed run, so the variant was not taken out of the cell.
    scenario::agents::run(&ctx).await.unwrap();
    let results = result::read_dir(out.path()).unwrap();
    assert_eq!(results.len(), 1);
    let r = &results[0];
    for name in ["server_bytes", "bytes_per_agent", "bytes_per_step"] {
        assert!(!r.metrics.contains_key(name), "{name}");
    }
    assert!(r.metrics["commands_per_s"] > 0.0);
    assert!(r.metrics["state_dir_bytes"] > 0.0);
    let note = r.notes.iter().find(|n| n.starts_with("server_bytes"));
    let note = note.unwrap();
    assert!(note.starts_with("server_bytes not measured: "), "{note}");
    assert!(note.contains("No such container"), "{note}");
}
