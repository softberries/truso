//! Integration tests of the PostgreSQL backend against a real server:
//! schema creation, the send statement, readers, the owner map, the
//! outputs source, and what only this backend can break: the
//! single-statement commit and fencing, membership on the database clock,
//! and command delivery through notifications and polling. The
//! backend-independent contract is tested by the conformance suite
//! (`tests/conformance.rs`).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sqlx::postgres::{PgConnection, PgListener, PgPool};
use sqlx::{AssertSqlSafe, Connection};
use tokio::sync::OnceCell;
use tokio::time::timeout;
use truso_core::{Envelope, Kind, OutputRecord};
use truso_postgres::{
    COMMANDS_CHANNEL, OUTPUTS_CHANNEL, POLL_BATCH, PostgresConfig, PostgresStorage,
};
use truso_storage::{
    CommandSource, ConsumerEvent, DeadReason, DeadRecord, FollowFrom, NewCommand, OutputMessage,
    Owner, Storage, StorageError, headers, partition_for,
};
use truso_testkit::PostgresFixture;

static PG: OnceCell<PostgresFixture> = OnceCell::const_new();

const WAIT: Duration = Duration::from_secs(30);

async fn pg() -> &'static PostgresFixture {
    PG.get_or_init(PostgresFixture::start).await
}

/// Connections of each storage pool a test opens: the tests run at once
/// against one server (`max_connections` 100), and none depends on more.
const POOL_CONNECTIONS: u32 = 2;

/// The fixture's configuration, with a pool of [`POOL_CONNECTIONS`].
async fn config() -> PostgresConfig {
    PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        ..pg().await.config()
    }
}

/// A storage instance on the shared server, default schema.
async fn storage() -> PostgresStorage {
    PostgresStorage::connect(config().await).await.unwrap()
}

/// A pool of the test's own, for statements the backend does not offer.
async fn admin() -> PgPool {
    PgPool::connect(pg().await.url()).await.unwrap()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap())
        .unwrap()
}

#[tokio::test]
async fn fixture_connects_and_selects_one() {
    let one: i32 = sqlx::query_scalar("SELECT 1")
        .fetch_one(&admin().await)
        .await
        .unwrap();
    assert_eq!(one, 1);
}

#[tokio::test]
async fn ensure_creates_the_tables_and_is_idempotent_under_8_concurrent_callers() {
    let p = pg().await;
    // A schema of its own, so that the callers race on creating it too.
    let schema = p.unique_name("ensure");
    let name = p.unique_name("t");
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let cfg = PostgresConfig {
            schema: schema.clone(),
            ..config().await
        };
        let name = name.clone();
        tasks.push(tokio::spawn(async move {
            let s = PostgresStorage::connect(cfg).await?;
            s.ensure(&name, 4).await
        }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }

    let db = admin().await;
    let mut tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.tables WHERE table_schema = $1",
    )
    .bind(&schema)
    .fetch_all(&db)
    .await
    .unwrap();
    tables.sort();
    assert_eq!(
        tables,
        [
            "agent_types",
            "claims",
            "command_heads",
            "commands",
            "dead",
            "journal",
            "keys",
            "layout",
            "members",
            "outputs",
            "owners",
            "partitions",
            "snapshots"
        ]
    );
    let count = |table: &str| {
        let q = format!("SELECT count(*) FROM \"{schema}\".{table} WHERE agent_type = $1");
        let db = db.clone();
        let name = name.clone();
        async move {
            sqlx::query_scalar::<_, i64>(AssertSqlSafe(q))
                .bind(name)
                .fetch_one(&db)
                .await
                .unwrap()
        }
    };
    assert_eq!(count("partitions").await, 4);
    assert_eq!(count("command_heads").await, 4);
    assert_eq!(count("claims").await, 4);
    let s = PostgresStorage::connect(PostgresConfig {
        schema: schema.clone(),
        ..config().await
    })
    .await
    .unwrap();
    assert_eq!(s.partition_count(&name).await.unwrap(), 4);
    // Once more, sequentially: still nothing new.
    s.ensure(&name, 4).await.unwrap();
    assert_eq!(count("partitions").await, 4);
}

/// Table-level lock modes a plain row insert takes, or weaker.
const ROW_LOCK_MODES: [&str; 3] = ["AccessShareLock", "RowShareLock", "RowExclusiveLock"];

/// An `ensure` on a schema that is already set up takes no table-level lock
/// stronger than a row insert's: held open in the middle (blocked on an
/// agent-type row another session inserted), it lets a writer insert an
/// output at once.
#[tokio::test]
async fn ensure_on_an_existing_schema_blocks_no_writer() {
    let p = pg().await;
    let schema = p.unique_name("nolock");
    let cfg = PostgresConfig {
        schema: schema.clone(),
        ..config().await
    };
    let s = PostgresStorage::connect(cfg.clone()).await.unwrap();
    s.ensure(&p.unique_name("t"), 2).await.unwrap();

    // Another session's uncommitted row for the next agent type holds the
    // next `ensure` inside its transaction, after any schema statement.
    let second = p.unique_name("t");
    let mut holder = PgConnection::connect(p.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".agent_types (name, partitions) VALUES ($1, 2)"
    )))
    .bind(&second)
    .execute(&mut holder)
    .await
    .unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .unwrap();
    let ensuring = {
        let cfg = cfg.clone();
        let second = second.clone();
        tokio::spawn(async move {
            PostgresStorage::connect(cfg)
                .await?
                .ensure(&second, 2)
                .await
        })
    };

    let db = admin().await;
    let ensure_pid: i32 = timeout(WAIT, async {
        loop {
            let pid = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(holder_pid)
            .fetch_optional(&db)
            .await
            .unwrap();
            if let Some(pid) = pid {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("ensure never waited on the held row");

    let locks: Vec<(String, String)> = sqlx::query_as(
        "SELECT c.relname::text, l.mode FROM pg_locks l \
         JOIN pg_class c ON c.oid = l.relation \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE l.pid = $1 AND n.nspname = $2",
    )
    .bind(ensure_pid)
    .bind(&schema)
    .fetch_all(&db)
    .await
    .unwrap();
    let strong: Vec<_> = locks
        .iter()
        .filter(|(_, mode)| !ROW_LOCK_MODES.contains(&mode.as_str()))
        .collect();
    assert!(
        strong.is_empty(),
        "ensure holds {strong:?} (all: {locks:?})"
    );

    // A writer of outputs is not blocked.
    let mut writer = PgConnection::connect(p.url()).await.unwrap();
    sqlx::raw_sql("SET lock_timeout = '2s'")
        .execute(&mut writer)
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO \"{schema}\".outputs (agent_type, partition, \"offset\", agent_id, seq, codec, payload) \
         VALUES ('w', 0, 0, 'a', 1, 'json', '')"
    )))
    .execute(&mut writer)
    .await
    .expect("output insert blocked by ensure");

    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
    timeout(WAIT, ensuring).await.unwrap().unwrap().unwrap();
    assert_eq!(s.partition_count(&second).await.unwrap(), 2);
}

/// An `ensure` behind another one that stalls holding the schema's lock
/// gives up after its lock timeout instead of waiting for the statement
/// timeout.
#[tokio::test]
async fn ensure_behind_a_stalled_ensure_times_out() {
    let p = pg().await;
    let schema = p.unique_name("stalled");
    let cfg = PostgresConfig {
        schema: schema.clone(),
        liveness_timeout: Duration::from_secs(1),
        heartbeat_interval: Duration::from_millis(300),
        ..config().await
    };
    let s = PostgresStorage::connect(cfg).await.unwrap();
    s.ensure(&p.unique_name("t"), 1).await.unwrap();
    let mut holder = PgConnection::connect(p.url()).await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, 0))")
        .bind(format!("truso.ensure.{schema}"))
        .execute(&mut holder)
        .await
        .unwrap();
    let res = timeout(Duration::from_secs(10), s.ensure(&p.unique_name("t"), 1))
        .await
        .expect("ensure waited past its lock timeout");
    assert!(
        matches!(&res, Err(StorageError::Fatal(m)) if m.contains("55P03")),
        "{res:?}"
    );
}

/// A schema whose stored layout version is not this build's is a layout
/// mismatch: one of layout 2 (before snapshots), one of layout 1 (no `keys` table or `commands_key` index, as
/// layout 1 made it), one of another version, and one with tables but no
/// version (made before versioning); nothing is migrated.
#[tokio::test]
async fn ensure_on_a_schema_of_another_layout_version_is_a_layout_mismatch() {
    let p = pg().await;
    let schema = p.unique_name("version");
    let s = PostgresStorage::connect(PostgresConfig {
        schema: schema.clone(),
        ..config().await
    })
    .await
    .unwrap();
    s.ensure(&p.unique_name("t"), 1).await.unwrap();
    let db = admin().await;
    let expect = |res: Result<(), StorageError>, found: &str| match res {
        Err(StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found: f,
        }) => {
            assert_eq!(object, format!("schema {schema}"));
            assert_eq!(setting, "version");
            assert_eq!((expected.as_str(), f.as_str()), ("3", found));
        }
        other => panic!("expected a version mismatch, got {other:?}"),
    };
    // Layout 2 (no `snapshots` table, no watermark): not migrated.
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP TABLE \"{schema}\".snapshots; \
         ALTER TABLE \"{schema}\".partitions DROP COLUMN watermark; \
         UPDATE \"{schema}\".layout SET version = 2"
    )))
    .execute(&db)
    .await
    .unwrap();
    expect(s.ensure(&p.unique_name("t"), 1).await, "2");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP TABLE \"{schema}\".keys; DROP INDEX \"{schema}\".commands_key; \
         UPDATE \"{schema}\".layout SET version = 1"
    )))
    .execute(&db)
    .await
    .unwrap();
    expect(s.ensure(&p.unique_name("t"), 1).await, "1");
    // Layout 1 with this build's relations added by hand: still version 1.
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TABLE \"{schema}\".keys (x integer); \
         CREATE INDEX commands_key ON \"{schema}\".commands (key)"
    )))
    .execute(&db)
    .await
    .unwrap();
    expect(s.ensure(&p.unique_name("t"), 1).await, "1");
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE \"{schema}\".layout SET version = 99"
    )))
    .execute(&db)
    .await
    .unwrap();
    expect(s.ensure(&p.unique_name("t"), 1).await, "99");
    sqlx::query(AssertSqlSafe(format!("DROP TABLE \"{schema}\".layout")))
        .execute(&db)
        .await
        .unwrap();
    expect(s.ensure(&p.unique_name("t"), 1).await, "none");
}

#[tokio::test]
async fn ensure_with_another_partition_count_is_a_layout_mismatch() {
    let s = storage().await;
    let name = pg().await.unique_name("layout");
    s.ensure(&name, 2).await.unwrap();
    match s.ensure(&name, 3).await {
        Err(StorageError::LayoutMismatch {
            object,
            setting,
            expected,
            found,
        }) => {
            assert_eq!(object, format!("agent type {name}"));
            assert_eq!(setting, "partitions");
            assert_eq!((expected.as_str(), found.as_str()), ("3", "2"));
        }
        other => panic!("expected a layout mismatch, got {other:?}"),
    }
    assert_eq!(s.partition_count(&name).await.unwrap(), 2);
    assert!(matches!(
        s.ensure(&name, 0).await,
        Err(StorageError::Config(_))
    ));
    assert!(matches!(
        s.partition_count("never-set-up").await,
        Err(StorageError::Config(_))
    ));
}

#[tokio::test]
async fn schema_name_with_a_quote_is_rejected() {
    for schema in ["tru\"so", "truso\"; DROP SCHEMA truso; --", "Truso", ""] {
        let cfg = PostgresConfig {
            schema: schema.into(),
            ..config().await
        };
        let res = PostgresStorage::connect(cfg).await;
        assert!(
            matches!(res, Err(StorageError::Config(_))),
            "{schema:?} accepted"
        );
    }
}

#[tokio::test]
async fn send_assigns_increasing_offsets_per_partition() {
    let s = storage().await;
    let name = pg().await.unique_name("offsets");
    s.ensure(&name, 2).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    for want in 0..3 {
        assert_eq!(
            sink.send_to_partition(0, "a", b"x", &[]).await.unwrap(),
            (0, want)
        );
    }
    assert_eq!(
        sink.send_to_partition(1, "a", b"x", &[]).await.unwrap(),
        (1, 0)
    );
    let p = partition_for("agent-7", 2);
    let (partition, offset) = sink.send("agent-7", b"x", &[]).await.unwrap();
    assert_eq!(partition, p);
    assert_eq!(offset, if p == 0 { 3 } else { 1 });

    // Concurrent senders of one partition: every offset once, none skipped.
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let sink = Arc::clone(&sink);
        tasks.push(tokio::spawn(async move {
            let mut got = Vec::new();
            for _ in 0..25 {
                got.push(sink.send_to_partition(1, "b", b"y", &[]).await.unwrap().1);
            }
            got
        }));
    }
    let mut offsets = Vec::new();
    for t in tasks {
        let got = t.await.unwrap();
        assert!(got.windows(2).all(|w| w[0] < w[1]), "{got:?}");
        offsets.extend(got);
    }
    offsets.sort();
    let first = if p == 1 { 2 } else { 1 };
    assert_eq!(offsets, (first..first + 200).collect::<Vec<i64>>());
    let read = s.reader().read_commands(&name, 1).await.unwrap();
    let read: Vec<i64> = read.iter().map(|r| r.as_ref().unwrap().offset).collect();
    assert_eq!(read, (0..first + 200).collect::<Vec<i64>>());
}

#[tokio::test]
async fn send_to_an_unknown_agent_type_is_a_config_error() {
    let s = storage().await;
    let name = pg().await.unique_name("known");
    s.ensure(&name, 1).await.unwrap();
    let unknown = s.command_sink(&format!("{name}-unknown")).unwrap();
    assert!(matches!(
        unknown.send("a", b"x", &[]).await,
        Err(StorageError::Config(_))
    ));
    assert!(matches!(
        unknown.send_to_partition(0, "a", b"x", &[]).await,
        Err(StorageError::Config(_))
    ));
    let sink = s.command_sink(&name).unwrap();
    assert!(matches!(
        sink.send_to_partition(1, "a", b"x", &[]).await,
        Err(StorageError::Config(_))
    ));
    assert!(matches!(
        sink.send_raw(-1, None, b"x", &[]).await,
        Err(StorageError::Config(_))
    ));
    let stored: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM truso.commands WHERE agent_type IN ($1, $1 || '-unknown')",
    )
    .bind(&name)
    .fetch_one(&admin().await)
    .await
    .unwrap();
    assert_eq!(stored, 0);
}

/// `text` cannot hold U+0000: an agent id, header name or agent type
/// holding it is refused as [`StorageError::Config`] (the rule every
/// backend applies, `truso_storage::check_*`, before any statement), and
/// nothing is stored. A raw key holding it (`send_raw`, not an agent id) is stored
/// (`bytea`) and read back as dead with reason `bad_key`: the defence for
/// such rows already stored.
#[tokio::test]
async fn nul_in_an_agent_id_header_name_or_agent_type_is_a_config_error() {
    let s = storage().await;
    let name = pg().await.unique_name("nul_names");
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    let res = sink.send("nul\0id", b"x", &[]).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = sink.send_to_partition(0, "nul\0id", b"x", &[]).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = sink.send("a", b"x", &[("x-\0-name", "v")]).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = sink.send_raw(0, Some(b"a"), b"x", &[("x-\0", b"v")]).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    assert!(s.reader().read_commands(&name, 0).await.unwrap().is_empty());

    let nul_type = format!("{name}\0type");
    let res = s.ensure(&nul_type, 1).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = s.partition_count(&nul_type).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    let res = s.command_sink(&nul_type).map(|_| ());
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
    // The same sink still sends.
    assert_eq!(sink.send("a", b"x", &[]).await.unwrap(), (0, 0));

    // A raw key holding NUL is stored, and read back as dead.
    let (_, at) = sink.send_raw(0, Some(b"nul\0id"), b"x", &[]).await.unwrap();
    let read = s.reader().read_commands(&name, 0).await.unwrap();
    assert_eq!(read.len(), 2);
    let dead = read[1].as_ref().unwrap_err();
    assert_eq!((dead.reason, dead.offset), (DeadReason::BadKey, at));
    assert_eq!(dead.key.as_deref(), Some(&b"nul\0id"[..]));
}

/// An agent type name holding a quote, a semicolon, `%`, `_`, a colon and
/// non-ASCII characters is only ever bound, never formatted into SQL: set
/// up, sent to, delivered (the notification payload's colon included),
/// committed to and read back under that exact name, and no other.
#[tokio::test]
async fn hostile_agent_type_name_round_trips() {
    let s = storage().await;
    let plain = pg().await.unique_name("hostile_type");
    let name = format!("{plain}: it's \"q\"; DROP TABLE t; -- 100% _% zażółć");
    s.ensure(&name, 2).await.unwrap();
    s.ensure(&name, 2).await.unwrap();
    assert_eq!(s.partition_count(&name).await.unwrap(), 2);
    // Its prefix is another, unknown agent type: `%` and `_` match nothing.
    let res = s.partition_count(&plain).await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");

    let source = s.commands(&name).await.unwrap();
    let mut owned = BTreeSet::new();
    let all: BTreeSet<i32> = (0..2).collect();
    wait_owned(source.as_ref(), &mut owned, &all).await;
    let p = partition_for("acct", 2);
    let w = source.open_partition(p).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    let (partition, offset) = sink.send("acct", b"cmd", &[]).await.unwrap();
    assert_eq!(partition, p);
    let cmd = match timeout(WAIT, source.next()).await.unwrap().unwrap() {
        ConsumerEvent::Command(c) => c,
        other => panic!("expected the command, got {other:?}"),
    };
    assert_eq!(
        (cmd.partition, cmd.offset, cmd.agent_id.as_str()),
        (p, offset, "acct")
    );

    let mut journal = env(1, 8);
    journal.agent_id = "acct".into();
    w.begin().unwrap();
    w.append_journal(&journal).unwrap();
    w.append_output("acct", &out(1)).unwrap();
    w.append_dead(&cmd.clone().into_dead(DeadReason::Misplaced))
        .unwrap();
    w.commit(offset + 1).await.unwrap();

    let reader = storage().await.reader();
    assert_eq!(
        reader.read_partition(&name, p, 0).await.unwrap()[0].1,
        journal
    );
    assert_eq!(reader.read_outputs(&name, p).await.unwrap().len(), 1);
    let dead = reader.read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 1);
    let source_header = dead[0]
        .headers
        .iter()
        .find(|(k, _)| k == headers::DEAD_SOURCE)
        .map(|(_, v)| String::from_utf8(v.clone()).unwrap());
    assert_eq!(
        source_header,
        Some(format!("truso.{name}.commands:{p}:{offset}"))
    );
    assert_eq!(reader.read_commands(&name, p).await.unwrap().len(), 1);
    let mut committed = vec![None, None];
    committed[usize::try_from(p).unwrap()] = Some(offset + 1);
    assert_eq!(reader.committed_offsets(&name, 2).await.unwrap(), committed);

    let owner = Owner {
        node_id: "n".into(),
        address: "a".into(),
        since_ms: 1,
    };
    s.owners().publish(&name, p, &owner).await.unwrap();
    let owners = s.owners().load().await.unwrap();
    assert_eq!(owners.get(&(name.clone(), p)), Some(&owner));
    assert!(!owners.keys().any(|(t, _)| t == &plain));
}

#[tokio::test]
async fn oversized_send_stores_nothing() {
    const LIMIT: usize = 1000;
    let s = PostgresStorage::connect(PostgresConfig {
        max_record_bytes: LIMIT,
        ..config().await
    })
    .await
    .unwrap();
    assert_eq!(s.max_record_bytes(), LIMIT);
    let name = pg().await.unique_name("oversized");
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    // Key 1 + payload 990 + header 5 + 5 = 1001 bytes.
    let payload = vec![b'x'; 990];
    let header = [("hhhhh", "vvvvv")];
    assert!(matches!(
        sink.send("k", &payload, &header).await,
        Err(StorageError::RecordTooLarge)
    ));
    assert!(matches!(
        sink.send_raw(0, None, &vec![b'x'; LIMIT + 1], &[]).await,
        Err(StorageError::RecordTooLarge)
    ));
    // Refused before any statement: also to an agent type never set up.
    let unknown = s.command_sink(&format!("{name}-unknown")).unwrap();
    assert!(matches!(
        unknown.send("k", &payload, &header).await,
        Err(StorageError::RecordTooLarge)
    ));
    assert!(s.reader().read_commands(&name, 0).await.unwrap().is_empty());
    // At the limit: stored, at the first offset (the refused sends took none).
    assert_eq!(
        sink.send("k", &payload[1..], &header).await.unwrap(),
        (0, 0)
    );
}

#[tokio::test]
async fn read_commands_returns_headers_key_and_timestamp() {
    const HOSTILE: &str = "it's \"q\"; DROP TABLE t; -- 100% \\ zażółć";
    let s = storage().await;
    let name = pg().await.unique_name("read");
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    let sent = [
        (headers::KIND, "llm_result"),
        (headers::CODEC, "text"),
        (headers::CALL_ID, "c-1"),
        (headers::COMMAND_ID, HOSTILE),
        ("x-empty", ""),
        (headers::CODEC, "bytes"),
    ];
    let before = now_ms();
    sink.send_to_partition(0, HOSTILE, b"payload", &sent)
        .await
        .unwrap();
    let after = now_ms();

    let read = s.reader().read_commands(&name, 0).await.unwrap();
    assert_eq!(read.len(), 1);
    let c = read[0].as_ref().unwrap();
    assert_eq!(c.agent_id, HOSTILE);
    assert_eq!(c.payload, b"payload");
    assert_eq!((c.partition, c.offset), (0, 0));
    assert_eq!(c.kind, "llm_result");
    // The last of two headers of one name wins, as on Kafka.
    assert_eq!(c.codec, "bytes");
    assert_eq!(c.call_id.as_deref(), Some("c-1"));
    assert_eq!(c.command_id.as_deref(), Some(HOSTILE));
    assert_eq!(c.reason, None);
    let want: Vec<(String, Vec<u8>)> = sent
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.as_bytes().to_vec()))
        .collect();
    assert_eq!(c.headers, want);
    // The database's clock, close to this host's (same machine).
    assert!(
        c.timestamp_ms >= before - 1000 && c.timestamp_ms <= after + 1000,
        "{before} <= {} <= {after}",
        c.timestamp_ms
    );
    // Stable: read again, the same.
    let again = s.reader().read_commands(&name, 0).await.unwrap();
    assert_eq!(again[0].as_ref().unwrap(), c);
}

#[tokio::test]
async fn keyless_record_reads_back_as_dead() {
    let s = storage().await;
    let name = pg().await.unique_name("keyless");
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    let raw: [(&str, &[u8]); 1] = [("x-h", b"\xff")];
    sink.send_raw(0, None, b"no key", &raw).await.unwrap();
    sink.send_raw(0, Some(b"\xff\xfe"), b"bad key", &[])
        .await
        .unwrap();
    sink.send_raw(0, Some(b"a"), b"bad header", &[(headers::KIND, b"\xff")])
        .await
        .unwrap();
    sink.send_raw(0, Some(b"a"), b"fine", &raw).await.unwrap();

    let read = s.reader().read_commands(&name, 0).await.unwrap();
    assert_eq!(read.len(), 4);
    let dead = |i: usize| read[i].as_ref().unwrap_err();
    assert_eq!(dead(0).reason, DeadReason::NoKey);
    assert_eq!(dead(0).key, None);
    assert_eq!(dead(0).payload, b"no key");
    assert_eq!(dead(0).headers, [("x-h".to_owned(), b"\xff".to_vec())]);
    assert_eq!((dead(0).partition, dead(0).offset), (0, 0));
    assert_eq!(dead(1).reason, DeadReason::BadKey);
    assert_eq!(dead(1).key.as_deref(), Some(&b"\xff\xfe"[..]));
    assert_eq!(dead(2).reason, DeadReason::BadHeader);
    assert_eq!(dead(2).offset, 2);
    // A header that is not UTF-8 but not `truso-*` is fine.
    let fine = read[3].as_ref().unwrap();
    assert_eq!(fine.agent_id, "a");
    assert_eq!(fine.headers, [("x-h".to_owned(), b"\xff".to_vec())]);
}

#[tokio::test]
async fn send_notifies_the_commands_channel() {
    let s = storage().await;
    let name = pg().await.unique_name("notify");
    s.ensure(&name, 3).await.unwrap();
    let mut listener = PgListener::connect(pg().await.url()).await.unwrap();
    listener.listen(COMMANDS_CHANNEL).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    sink.send_to_partition(2, "a", b"x", &[]).await.unwrap();
    let want = format!("{name}:2");
    timeout(WAIT, async {
        loop {
            let n = listener.recv().await.unwrap();
            // Other tests send concurrently on the same channel.
            if n.payload() == want {
                return;
            }
        }
    })
    .await
    .expect("no notification on truso_commands");
}

#[tokio::test]
async fn owner_round_trips() {
    let name = pg().await.unique_name("owners");
    let s = storage().await;
    s.ensure(&name, 2).await.unwrap();
    let owner = |node: &str, since_ms| Owner {
        node_id: node.into(),
        address: format!("{node}:7000"),
        since_ms,
    };
    let owners = s.owners();
    owners.publish(&name, 0, &owner("a", 1)).await.unwrap();
    owners.publish(&name, 1, &owner("b", 2)).await.unwrap();
    owners.publish(&name, 0, &owner("c", 3)).await.unwrap();
    for map in [owners, storage().await.owners()] {
        let loaded = map.load().await.unwrap();
        assert_eq!(loaded.get(&(name.clone(), 0)), Some(&owner("c", 3)));
        assert_eq!(loaded.get(&(name.clone(), 1)), Some(&owner("b", 2)));
        assert_eq!(loaded.keys().filter(|(t, _)| *t == name).count(), 2);
    }
}

/// Inserts an output row as a writer would.
async fn insert_output(db: &PgPool, name: &str, partition: i32, offset: i64, seq: i64) {
    sqlx::query(
        r#"INSERT INTO truso.outputs (agent_type, partition, "offset", agent_id, seq, codec, payload)
           VALUES ($1, $2, $3, 'agent', $4, 'json', $5)"#,
    )
    .bind(name)
    .bind(partition)
    .bind(offset)
    .bind(seq)
    .bind(format!("out-{partition}-{offset}").into_bytes())
    .execute(db)
    .await
    .unwrap();
}

#[tokio::test]
async fn outputs_source_starts_from_the_first_output() {
    let s = storage().await;
    let name = pg().await.unique_name("outputs");
    s.ensure(&name, 2).await.unwrap();
    let db = admin().await;
    for offset in 0..3 {
        insert_output(&db, &name, 0, offset, offset + 1).await;
    }
    insert_output(&db, &name, 1, 0, 7).await;

    let mut source = s.outputs(&name).await.unwrap();
    let mut got: Vec<OutputMessage> = Vec::new();
    for _ in 0..4 {
        got.push(timeout(WAIT, source.next()).await.unwrap().unwrap());
    }
    let of = |p: i32| -> Vec<(i64, u64)> {
        got.iter()
            .filter(|m| m.partition == p)
            .map(|m| (m.offset, m.seq))
            .collect()
    };
    assert_eq!(of(0), [(0, 1), (1, 2), (2, 3)]);
    assert_eq!(of(1), [(0, 7)]);
    assert_eq!(got[0].agent_id, "agent");
    assert_eq!(got[0].codec, "json");
    let first = got.iter().find(|m| m.partition == 0).unwrap();
    assert_eq!(first.payload, b"out-0-0");

    // A later output, with a notification, arrives; nothing is repeated.
    insert_output(&db, &name, 1, 1, 8).await;
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(OUTPUTS_CHANNEL)
        .bind(format!("{name}:1"))
        .execute(&db)
        .await
        .unwrap();
    let next = timeout(WAIT, source.next()).await.unwrap().unwrap();
    assert_eq!((next.partition, next.offset, next.seq), (1, 1, 8));

    // Another source starts from the first output again.
    let mut again = s.outputs(&name).await.unwrap();
    let first_again = timeout(WAIT, again.next()).await.unwrap().unwrap();
    assert_eq!(first_again.offset, 0);
    assert!(matches!(
        s.outputs("never-set-up").await.map(|_| ()),
        Err(StorageError::Config(_))
    ));
}

/// The journal's start is the first offset still stored: rows deleted
/// from the front of a partition (by an operator; the backend never
/// deletes them) move it, so recovery that needs them fails closed
/// instead of reading past the gap. With no row left, it is the end.
#[tokio::test]
async fn offsets_start_at_the_first_stored_journal_row() {
    let s = storage().await;
    let name = pg().await.unique_name("journal_start");
    s.ensure(&name, 2).await.unwrap();
    let r = s.reader();
    let db = admin().await;
    for seq in 1..=5_u64 {
        let env = Envelope {
            schema_version: 1,
            agent_id: "agent".into(),
            seq,
            kind: Kind::Event as i32,
            payload: b"{}".to_vec(),
            payload_codec: "json".into(),
            ..Default::default()
        };
        sqlx::query(
            r#"INSERT INTO truso.journal (agent_type, partition, "offset", agent_id, envelope)
               VALUES ($1, 1, $2, 'agent', $3)"#,
        )
        .bind(&name)
        .bind(i64::try_from(seq).unwrap() - 1)
        .bind(env.encode_to_vec())
        .execute(&db)
        .await
        .unwrap();
    }
    sqlx::query(
        "UPDATE truso.partitions SET journal_next = 5 WHERE agent_type = $1 AND partition = 1",
    )
    .bind(&name)
    .execute(&db)
    .await
    .unwrap();
    assert_eq!(r.offsets(&name, 1).await.unwrap(), (0, 5));
    // The other partition holds no row: its start is its end.
    assert_eq!(r.offsets(&name, 0).await.unwrap(), (0, 0));
    // A journal never truncated reads from 0, also an empty one.
    assert_eq!(r.read_partition(&name, 1, 0).await.unwrap().len(), 5);
    assert!(r.read_partition(&name, 0, 0).await.unwrap().is_empty());

    let delete_below = |offset: i64| {
        let (db, name) = (db.clone(), name.clone());
        async move {
            sqlx::query(
                r#"DELETE FROM truso.journal WHERE agent_type = $1 AND partition = 1 AND "offset" < $2"#,
            )
            .bind(&name)
            .bind(offset)
            .execute(&db)
            .await
            .unwrap();
        }
    };
    // `read_partition` fails below the start, as on Kafka, and reads from
    // the start on.
    let offsets_from = |from: i64| {
        let r = &r;
        let name = name.clone();
        async move {
            r.read_partition(&name, 1, from)
                .await
                .map(|records| records.iter().map(|(o, _)| *o).collect::<Vec<_>>())
        }
    };
    delete_below(2).await;
    assert_eq!(r.offsets(&name, 1).await.unwrap(), (2, 5));
    for below in [0, 1] {
        match offsets_from(below).await {
            Err(StorageError::Config(msg)) => assert!(msg.contains("below"), "{msg}"),
            other => panic!("read from {below} below the start 2: {other:?}"),
        }
        match r.read_chunk(&name, 1, below, 1).await {
            Err(StorageError::Config(msg)) => assert!(msg.contains("below"), "{msg}"),
            other => panic!("chunk from {below} below the start 2: {other:?}"),
        }
    }
    // A follower opened after a deleted record starts at the first stored.
    let from = FollowFrom::After(0);
    let mut follower = s.follow_journal(&name, 1, from).await.unwrap();
    let records = timeout(WAIT, follower.next(10)).await.unwrap().unwrap();
    let offsets: Vec<i64> = records.iter().map(|(offset, _)| *offset).collect();
    assert_eq!(offsets, [2, 3, 4]);
    assert_eq!(offsets_from(2).await.unwrap(), [2, 3, 4]);
    assert_eq!(offsets_from(3).await.unwrap(), [3, 4]);
    delete_below(5).await;
    assert_eq!(r.offsets(&name, 1).await.unwrap(), (5, 5));
    assert!(matches!(
        offsets_from(0).await,
        Err(StorageError::Config(_))
    ));
    assert!(offsets_from(5).await.unwrap().is_empty());
    assert!(matches!(
        r.offsets("never-set-up", 0).await,
        Err(StorageError::Config(_))
    ));
}

#[tokio::test]
async fn reader_reads_rows_a_writer_stored() {
    let s = storage().await;
    let name = pg().await.unique_name("reader");
    s.ensure(&name, 2).await.unwrap();
    let r = s.reader();
    assert_eq!(r.offsets(&name, 1).await.unwrap(), (0, 0));
    assert_eq!(r.committed_offsets(&name, 2).await.unwrap(), [None, None]);
    assert!(r.read_partition(&name, 1, 0).await.unwrap().is_empty());
    assert!(r.read_dead(&name).await.unwrap().is_empty());
    assert!(matches!(
        r.read_dead("never-set-up").await,
        Err(StorageError::Config(_))
    ));

    let db = admin().await;
    let envs: Vec<Envelope> = (1..=2)
        .map(|seq| Envelope {
            schema_version: 1,
            agent_id: "agent".into(),
            seq,
            kind: Kind::Event as i32,
            payload: format!("{{\"n\":{seq}}}").into_bytes(),
            payload_codec: "json".into(),
            ..Default::default()
        })
        .collect();
    for (offset, env) in envs.iter().enumerate() {
        sqlx::query(
            r#"INSERT INTO truso.journal (agent_type, partition, "offset", agent_id, envelope)
               VALUES ($1, 1, $2, 'agent', $3)"#,
        )
        .bind(&name)
        .bind(i64::try_from(offset).unwrap())
        .bind(env.encode_to_vec())
        .execute(&db)
        .await
        .unwrap();
    }
    // The counters move with the rows, as the commit statement moves them:
    // readers stop at them.
    sqlx::query(
        "UPDATE truso.partitions SET journal_next = 2, output_next = 1, dead_next = 1, \
         committed = 5 WHERE agent_type = $1 AND partition = 1",
    )
    .bind(&name)
    .execute(&db)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO truso.dead (agent_type, partition, dead_offset, source_offset, key, \
         payload, header_names, header_values, reason, truncated) \
         VALUES ($1, 1, 0, 4, 'k', '', ARRAY['x-h'], ARRAY['v'::bytea], 'too_large', 9)",
    )
    .bind(&name)
    .execute(&db)
    .await
    .unwrap();
    insert_output(&db, &name, 1, 0, 1).await;

    assert_eq!(r.offsets(&name, 1).await.unwrap(), (0, 2));
    assert_eq!(
        r.committed_offsets(&name, 2).await.unwrap(),
        [None, Some(5)]
    );
    let journal = r.read_partition(&name, 1, 0).await.unwrap();
    assert_eq!(journal, [(0, envs[0].clone()), (1, envs[1].clone())]);
    assert_eq!(r.read_partition(&name, 1, 1).await.unwrap().len(), 1);
    assert!(r.read_partition(&name, 1, -1).await.is_err());
    let outputs = r.read_outputs(&name, 1).await.unwrap();
    assert_eq!((outputs.len(), outputs[0].seq), (1, 1));

    let dead = r.read_dead(&name).await.unwrap();
    assert_eq!(dead.len(), 1);
    let d = &dead[0];
    assert_eq!((d.partition, d.offset), (1, 4));
    assert_eq!(d.reason, DeadReason::TooLarge);
    assert_eq!(d.truncated, Some(9));
    assert_eq!(d.key.as_deref(), Some(&b"k"[..]));
    let source = format!("{}:1:4", truso_storage::commands_store(&name));
    let want: Vec<(String, Vec<u8>)> = vec![
        ("x-h".into(), b"v".to_vec()),
        (headers::DEAD_REASON.into(), b"too_large".to_vec()),
        (headers::DEAD_SOURCE.into(), source.into_bytes()),
        (headers::DEAD_TRUNCATED.into(), b"9".to_vec()),
    ];
    assert_eq!(d.headers, want);
}

#[tokio::test]
async fn debug_and_errors_hide_the_password() {
    const MARKER: &str = "Marker-Pa55word-7f3a";
    // Port 1: nothing listens, so the connection is refused.
    let cfg = PostgresConfig {
        liveness_timeout: Duration::from_secs(1),
        heartbeat_interval: Duration::from_millis(300),
        ..PostgresConfig::new(format!("postgres://truso:{MARKER}@127.0.0.1:1/truso"))
    };
    let err = match PostgresStorage::connect(cfg.clone()).await {
        Ok(_) => panic!("connected to a refused port"),
        Err(e) => e,
    };
    assert!(matches!(err, StorageError::Fatal(_)), "{err:?}");
    for text in [
        err.to_string(),
        format!("{err:?}"),
        format!("{cfg:?}"),
        format!("{cfg:#?}"),
    ] {
        assert!(!text.contains(MARKER), "password shown: {text}");
        assert!(!text.contains("127.0.0.1:1"), "URL shown: {text}");
    }
    // An unparseable URL holding the marker: refused without echoing it.
    let bad = PostgresConfig::new(format!("postgres://truso:{MARKER}@[bad/truso"));
    let err = match PostgresStorage::connect(bad).await {
        Ok(_) => panic!("connected with a bad URL"),
        Err(e) => e,
    };
    assert!(matches!(err, StorageError::Config(_)), "{err:?}");
    assert!(!format!("{err} {err:?}").contains(MARKER));
}

/// Journal record number `seq`, of `size` payload bytes.
fn env(seq: u64, size: usize) -> Envelope {
    Envelope {
        schema_version: 1,
        agent_id: "agent".into(),
        seq,
        kind: Kind::Event as i32,
        payload: vec![b'x'; size],
        payload_codec: "json".into(),
        ..Default::default()
    }
}

/// Output number `seq`.
fn out(seq: u64) -> OutputRecord {
    OutputRecord {
        seq,
        payload: format!("out-{seq}").into_bytes(),
        codec: "json".into(),
    }
}

/// Applies an assignment change to `owned`; panics on anything else.
fn apply(owned: &mut BTreeSet<i32>, event: ConsumerEvent) {
    match event {
        ConsumerEvent::Assigned(p) => owned.extend(p),
        ConsumerEvent::Revoked(p) => {
            for p in p {
                owned.remove(&p);
            }
        }
        other => panic!("expected an assignment change, got {other:?}"),
    }
}

/// Polls `source` until it holds exactly `want`.
async fn wait_owned(source: &dyn CommandSource, owned: &mut BTreeSet<i32>, want: &BTreeSet<i32>) {
    timeout(WAIT, async {
        while owned != want {
            apply(owned, source.next().await.unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("holds {owned:?}, not {want:?}"));
}

/// Polls `a`, holding every partition, and `b`, which just joined, until
/// each holds some and together they hold `all`, each partition once.
async fn share(
    a: &dyn CommandSource,
    b: &dyn CommandSource,
    all: &BTreeSet<i32>,
) -> (BTreeSet<i32>, BTreeSet<i32>) {
    let mut owned = (all.clone(), BTreeSet::new());
    timeout(WAIT, async {
        while owned.0.is_empty()
            || owned.1.is_empty()
            || !owned.0.is_disjoint(&owned.1)
            || owned.0.union(&owned.1).cloned().collect::<BTreeSet<_>>() != *all
        {
            tokio::select! {
                e = a.next() => apply(&mut owned.0, e.unwrap()),
                e = b.next() => apply(&mut owned.1, e.unwrap()),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not shared: {owned:?}"));
    owned
}

/// The writer row of a partition: epoch, journal, output and dead
/// counters, committed position.
async fn writer_row(db: &PgPool, name: &str, partition: i32) -> (i64, i64, i64, i64, Option<i64>) {
    sqlx::query_as(
        "SELECT epoch, journal_next, output_next, dead_next, committed FROM truso.partitions \
         WHERE agent_type = $1 AND partition = $2",
    )
    .bind(name)
    .bind(partition)
    .fetch_one(db)
    .await
    .unwrap()
}

/// Rows of the journal, outputs and dead letters of an agent type.
async fn record_counts(db: &PgPool, name: &str) -> (i64, i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT count(*) FROM truso.journal WHERE agent_type = $1), \
                (SELECT count(*) FROM truso.outputs WHERE agent_type = $1), \
                (SELECT count(*) FROM truso.dead WHERE agent_type = $1)",
    )
    .bind(name)
    .fetch_one(db)
    .await
    .unwrap()
}

/// Member rows of an agent type.
async fn member_count(db: &PgPool, name: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM truso.members WHERE agent_type = $1")
        .bind(name)
        .fetch_one(db)
        .await
        .unwrap()
}

/// Waits until `cond` holds, polling every 20 ms; panics after `limit`.
async fn eventually<F, Fut>(limit: Duration, what: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    timeout(limit, async {
        while !cond().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not within {limit:?}: {what}"));
}

/// A writer that keeps committing, stopped at a random point 50 times,
/// never delays the next owner: each open and commit of another instance
/// finishes within 2 s, and no Truso connection is ever idle in a
/// transaction (nothing holds a lock between statements; `ensure`'s
/// session, `truso-ensure`, is the one exception and runs no commit).
#[tokio::test]
async fn stale_writer_cannot_block_a_new_owner() {
    let name = pg().await.unique_name("stale");
    let (a, b) = (storage().await, storage().await);
    a.ensure(&name, 1).await.unwrap();
    let source_a = a.commands(&name).await.unwrap();
    let source_b = b.commands(&name).await.unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let sampler = {
        let stop = Arc::clone(&stop);
        let db = admin().await;
        tokio::spawn(async move {
            let (mut samples, mut seen) = (0u64, Vec::new());
            while !stop.load(Ordering::Relaxed) {
                let idle: Vec<(i32, String)> = sqlx::query_as(
                    "SELECT pid, state FROM pg_stat_activity \
                     WHERE application_name = 'truso' AND state LIKE 'idle in transaction%'",
                )
                .fetch_all(&db)
                .await
                .unwrap();
                seen.extend(idle);
                samples += 1;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            (samples, seen)
        })
    };

    // A small linear congruential generator: no dependency for randomness.
    let mut rng = u64::try_from(now_ms()).unwrap();
    let mut seq = 0;
    for round in 0..50 {
        let w = source_a.open_partition(0).await.unwrap();
        let committing = tokio::spawn(async move {
            let mut seq = 0;
            loop {
                seq += 1;
                w.begin().unwrap();
                w.append_journal(&env(seq, 64 * 1024)).unwrap();
                w.append_output("agent", &out(seq)).unwrap();
                let _ = w.commit(0).await;
            }
        });
        rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        tokio::time::sleep(Duration::from_millis((rng >> 33) % 40)).await;
        committing.abort();
        let _ = committing.await;

        let started = Instant::now();
        let w = timeout(Duration::from_secs(2), source_b.open_partition(0))
            .await
            .unwrap_or_else(|_| panic!("round {round}: open took over 2 s"))
            .unwrap();
        seq += 1;
        w.begin().unwrap();
        w.append_journal(&env(seq, 16)).unwrap();
        timeout(Duration::from_secs(2), w.commit(0))
            .await
            .unwrap_or_else(|_| panic!("round {round}: commit took over 2 s"))
            .unwrap_or_else(|e| panic!("round {round}: commit: {e:?}"));
        assert!(started.elapsed() < Duration::from_secs(2), "round {round}");
    }
    stop.store(true, Ordering::Relaxed);
    // Instance B committed one journal record per round; more means A's
    // commits went through too, before it was stopped.
    let journal: i64 =
        sqlx::query_scalar("SELECT count(*) FROM truso.journal WHERE agent_type = $1")
            .bind(&name)
            .fetch_one(&admin().await)
            .await
            .unwrap();
    assert!(journal > 50, "instance A committed nothing: {journal} rows");
    let (samples, seen) = sampler.await.unwrap();
    assert!(samples > 50, "only {samples} samples");
    assert!(
        seen.is_empty(),
        "{} samples idle in transaction, first: {:?}",
        seen.len(),
        &seen[..seen.len().min(5)]
    );
}

/// The transaction id that last wrote each command row of `name`, by offset.
async fn command_row_versions(db: &PgPool, name: &str) -> Vec<(i64, String)> {
    sqlx::query_as(
        r#"SELECT "offset", xmin::text FROM truso.commands WHERE agent_type = $1 ORDER BY "offset""#,
    )
    .bind(name)
    .fetch_all(db)
    .await
    .unwrap()
}

/// An erase of an agent's commands rewrites only rows not yet blank: a
/// client that keeps sending to an erased agent costs one row per command,
/// not every row of the agent again.
#[tokio::test]
async fn erase_commands_leaves_blank_rows_untouched() {
    let s = storage().await;
    let name = pg().await.unique_name("reblank");
    s.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let sink = s.command_sink(&name).unwrap();
    for _ in 0..2 {
        sink.send_to_partition(0, "a", b"x", &[("h", "v")])
            .await
            .unwrap();
    }
    let w = s
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();
    let erase = |next: i64| {
        let w = &w;
        async move {
            w.begin().unwrap();
            w.erase_commands("a").unwrap();
            w.commit(next).await.unwrap();
        }
    };
    erase(2).await;
    let blanked = command_row_versions(&db, &name).await;
    assert_eq!(blanked.len(), 2);
    // A command after the erase, then the erase again (as a dead letter
    // `erased` does): only the new row is rewritten.
    sink.send_to_partition(0, "a", b"y", &[("h", "v")])
        .await
        .unwrap();
    erase(3).await;
    let after = command_row_versions(&db, &name).await;
    assert_eq!(after[..2], blanked[..], "blank rows rewritten");
    let rows = s.reader().read_commands(&name, 0).await.unwrap();
    for row in rows {
        let row = row.unwrap();
        assert!(row.payload.is_empty() && row.headers.is_empty(), "{row:?}");
    }
}

/// The commit of a fenced writer changes no row: no record is inserted and
/// the writer row's counters, position and epoch stay as they were.
#[tokio::test]
async fn commit_of_a_fenced_writer_changes_no_row() {
    let name = pg().await.unique_name("fenced");
    let (a, b) = (storage().await, storage().await);
    a.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let old = a
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();
    old.begin().unwrap();
    old.append_journal(&env(1, 16)).unwrap();
    old.append_output("agent", &out(1)).unwrap();
    old.append_dead(&DeadRecord {
        partition: 0,
        offset: 3,
        key: None,
        payload: b"p".to_vec(),
        headers: vec![("h".into(), b"v".to_vec())],
        reason: DeadReason::NoKey,
        truncated: None,
    })
    .unwrap();
    let _new = b
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();

    let before = (
        writer_row(&db, &name, 0).await,
        record_counts(&db, &name).await,
    );
    let res = old.commit(4).await;
    assert!(matches!(res, Err(StorageError::Fenced)), "{res:?}");
    let after = (
        writer_row(&db, &name, 0).await,
        record_counts(&db, &name).await,
    );
    assert_eq!(after, before);
    assert_eq!(after.1, (0, 0, 0));
    assert_eq!(after.0.4, None);
}

/// A commit the server refuses (a journal offset already taken) is
/// `Abortable`, changes nothing, and the writer commits once the cause is
/// gone.
#[tokio::test]
async fn commit_rejected_by_the_server_is_abortable_and_changes_nothing() {
    let name = pg().await.unique_name("rejected");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let w = s
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();
    let insert = |offset: i64| {
        sqlx::query(
            r#"INSERT INTO truso.journal (agent_type, partition, "offset", agent_id, envelope)
               VALUES ($1, 0, $2, 'squatter', '')"#,
        )
        .bind(name.clone())
        .bind(offset)
    };
    insert(0).execute(&db).await.unwrap();
    let before = writer_row(&db, &name, 0).await;

    w.begin().unwrap();
    w.append_journal(&env(1, 16)).unwrap();
    w.append_output("agent", &out(1)).unwrap();
    let res = w.commit(1).await;
    assert!(
        matches!(&res, Err(StorageError::Abortable(m)) if m.contains("23505")),
        "{res:?}"
    );
    assert_eq!(writer_row(&db, &name, 0).await, before);
    assert_eq!(record_counts(&db, &name).await, (1, 0, 0));
    w.abort().await.unwrap();

    sqlx::query("DELETE FROM truso.journal WHERE agent_type = $1")
        .bind(&name)
        .execute(&db)
        .await
        .unwrap();
    w.begin().unwrap();
    w.append_journal(&env(1, 16)).unwrap();
    assert_eq!(w.commit(1).await.unwrap().journal_offsets, [0]);
}

/// A commit that waits on a row lock for longer than the statement timeout
/// (nine tenths of the liveness timeout) is cancelled as a statement
/// (SQLSTATE `57014`, [`StorageError::Abortable`]) before the transaction
/// timeout (the liveness timeout) could end its session (`25P04`, an
/// unknown outcome, [`StorageError::Fatal`]). Repeated: with the two
/// timeouts equal, which of them fires first is a race. The SQLSTATE shows
/// which timeout fired, so how long the commit took is not asserted.
#[tokio::test]
async fn commit_stalled_on_a_lock_fails_as_a_statement_not_a_lost_session() {
    const LIVENESS: Duration = Duration::from_secs(1);
    let name = pg().await.unique_name("stalled_commit");
    let s = PostgresStorage::connect(fast(LIVENESS).await)
        .await
        .unwrap();
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    let w = source.open_partition(0).await.unwrap();
    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query("SELECT 1 FROM truso.partitions WHERE agent_type = $1 FOR UPDATE")
        .bind(&name)
        .execute(&mut holder)
        .await
        .unwrap();
    for attempt in 0..5 {
        w.begin().unwrap();
        w.append_journal(&env(1, 16)).unwrap();
        let res = w.commit(1).await;
        assert!(
            matches!(&res, Err(StorageError::Abortable(m)) if m.contains("57014")),
            "attempt {attempt}: {res:?}"
        );
        w.abort().await.unwrap();
    }
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
    w.begin().unwrap();
    w.append_journal(&env(1, 16)).unwrap();
    assert_eq!(w.commit(1).await.unwrap().journal_offsets, [0]);
}

/// Every pooled connection commits with `synchronous_commit = on`
/// whatever the role's or database's default: a commit acknowledged to the
/// runner is durable on the server (not lost in a server crash). Seen from
/// inside the backend's own sessions by a trigger on its sends, for a role
/// whose default is `off`.
#[tokio::test]
async fn statements_commit_synchronously_whatever_the_role_default() {
    let pg = pg().await;
    let role = pg.unique_name("async_role");
    let name = pg.unique_name("sync_commit");
    let seen = format!("{name}_seen");
    let db = admin().await;
    // The schema and tables exist before the trigger is put on them.
    storage().await.ensure(&name, 1).await.unwrap();
    // The trigger runs in the session of the statement that fires it: it
    // records that session's `synchronous_commit`, for this agent type's
    // sends only (other tests share the table).
    for stmt in [
        format!("CREATE ROLE {role} LOGIN PASSWORD 'sc' SUPERUSER"),
        format!("ALTER ROLE {role} SET synchronous_commit = off"),
        format!("CREATE TABLE public.{seen} (setting text NOT NULL)"),
        format!(
            "CREATE FUNCTION public.{seen}_fn() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN INSERT INTO public.{seen} VALUES (current_setting('synchronous_commit')); \
             RETURN NEW; END $$"
        ),
        format!(
            "CREATE TRIGGER {seen}_tr AFTER INSERT ON truso.commands FOR EACH ROW \
             WHEN (NEW.agent_type = '{name}') EXECUTE FUNCTION public.{seen}_fn()"
        ),
    ] {
        sqlx::raw_sql(AssertSqlSafe(stmt))
            .execute(&db)
            .await
            .unwrap();
    }
    let url = format!(
        "postgres://{role}:sc@127.0.0.1:{}/postgres",
        url_port(pg.url())
    );
    // The role's own sessions default to `off`.
    let mut plain = PgConnection::connect(&url).await.unwrap();
    let setting: String = sqlx::query_scalar("SELECT current_setting('synchronous_commit')")
        .fetch_one(&mut plain)
        .await
        .unwrap();
    assert_eq!(setting, "off");
    let s = PostgresStorage::connect(PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        ..PostgresConfig::new(url)
    })
    .await
    .unwrap();
    let sink = s.command_sink(&name).unwrap();
    for i in 0..4 {
        sink.send("a", format!("{i}").as_bytes(), &[])
            .await
            .unwrap();
    }
    let settings: Vec<String> =
        sqlx::query_scalar(AssertSqlSafe(format!("SELECT setting FROM public.{seen}")))
            .fetch_all(&db)
            .await
            .unwrap();
    assert_eq!(settings, ["on"; 4]);
    for stmt in [
        format!("DROP TRIGGER {seen}_tr ON truso.commands"),
        format!("DROP FUNCTION public.{seen}_fn()"),
        format!("DROP TABLE public.{seen}"),
    ] {
        sqlx::raw_sql(AssertSqlSafe(stmt))
            .execute(&db)
            .await
            .unwrap();
    }
}

/// Statements run at READ COMMITTED whatever the role's or database's
/// default isolation. A send that waits on its partition's counter row
/// while another transaction updates that row and commits goes on with the
/// new version; under the role's default here, REPEATABLE READ, it would
/// fail with SQLSTATE `40001` (the row changed after its snapshot).
#[tokio::test]
async fn statements_run_at_read_committed_whatever_the_role_default() {
    let pg = pg().await;
    let role = pg.unique_name("rr_role");
    let db = admin().await;
    for stmt in [
        format!("CREATE ROLE {role} LOGIN PASSWORD 'rr' SUPERUSER"),
        format!("ALTER ROLE {role} SET default_transaction_isolation = 'repeatable read'"),
    ] {
        sqlx::raw_sql(AssertSqlSafe(stmt))
            .execute(&db)
            .await
            .unwrap();
    }
    let url = format!(
        "postgres://{role}:rr@127.0.0.1:{}/postgres",
        url_port(pg.url())
    );
    // The role's own sessions default to REPEATABLE READ.
    let mut plain = PgConnection::connect(&url).await.unwrap();
    let isolation: String = sqlx::query_scalar("SELECT current_setting('transaction_isolation')")
        .fetch_one(&mut plain)
        .await
        .unwrap();
    assert_eq!(isolation, "repeatable read");
    let s = PostgresStorage::connect(PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        ..PostgresConfig::new(url)
    })
    .await
    .unwrap();
    let name = pg.unique_name("rr");
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    assert_eq!(
        sink.send_to_partition(0, "a", b"0", &[]).await.unwrap(),
        (0, 0)
    );

    let mut holder = PgConnection::connect(pg.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query("UPDATE truso.command_heads SET next = next WHERE agent_type = $1")
        .bind(&name)
        .execute(&mut holder)
        .await
        .unwrap();
    let send = tokio::spawn({
        let sink = Arc::clone(&sink);
        async move { sink.send_to_partition(0, "a", b"1", &[]).await }
    });
    // Let the send take its snapshot and wait for the row lock.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !send.is_finished(),
        "the send did not wait for the row lock"
    );
    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    let res = timeout(WAIT, send).await.unwrap().unwrap();
    assert!(matches!(res, Ok((0, 1))), "{res:?}");
}

/// A send that cannot reach the database is `Abortable`: worth a retry, as
/// the sink stays usable. The first send of a sink included, which reads the
/// partition count.
#[tokio::test]
async fn send_to_an_unreachable_database_is_abortable() {
    // Port 1: nothing listens, so the connection is refused.
    let mut cfg = PostgresConfig::new("postgres://user@127.0.0.1:1/db");
    cfg.liveness_timeout = Duration::from_millis(500);
    cfg.heartbeat_interval = Duration::from_millis(100);
    let sink = PostgresStorage::connect_lazy(cfg)
        .unwrap()
        .command_sink("nowhere")
        .unwrap();
    let first = timeout(WAIT, sink.send("a", b"1", &[])).await.unwrap();
    assert!(
        matches!(first, Err(StorageError::Abortable(_))),
        "{first:?}"
    );
    let placed = sink.send_to_partition(0, "a", b"1", &[]);
    let placed = timeout(WAIT, placed).await.unwrap();
    assert!(
        matches!(placed, Err(StorageError::Abortable(_))),
        "{placed:?}"
    );
}

/// So is a read of what is stored: a reader asks again.
#[tokio::test]
async fn reads_of_an_unreachable_database_are_abortable() {
    // Port 1: nothing listens, so the connection is refused.
    let mut cfg = PostgresConfig::new("postgres://user@127.0.0.1:1/db");
    cfg.liveness_timeout = Duration::from_millis(500);
    cfg.heartbeat_interval = Duration::from_millis(100);
    let s = PostgresStorage::connect_lazy(cfg).unwrap();
    let (reader, owners) = (s.reader(), s.owners());
    fn failed<T>(read: Result<T, StorageError>) -> Option<StorageError> {
        read.err()
    }
    let failures = timeout(WAIT, async {
        [
            ("partitions", failed(s.partition_count("t").await)),
            ("offsets", failed(reader.offsets("t", 0).await)),
            ("chunk", failed(reader.read_chunk("t", 0, 0, 1).await)),
            ("commands", failed(reader.read_commands("t", 0).await)),
            (
                "outputs",
                failed(reader.read_agent_outputs("t", "a", None, 1, 1).await),
            ),
            ("dead", failed(reader.read_dead_page("t", None, 1).await)),
            ("owners", failed(owners.load().await)),
        ]
    });
    for (read, e) in failures.await.unwrap() {
        assert!(
            matches!(e, Some(StorageError::Abortable(_))),
            "{read}: {e:?}"
        );
    }
}

/// A commit whose connection is terminated while the statement runs is
/// `Fatal` (whether it committed is unknown), not `Abortable`.
#[tokio::test]
async fn commit_with_a_lost_connection_is_fatal_not_abortable() {
    let name = pg().await.unique_name("lost");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let w = s
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();

    // Hold the writer row so that the commit statement waits on it.
    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query("SELECT 1 FROM truso.partitions WHERE agent_type = $1 FOR UPDATE")
        .bind(&name)
        .execute(&mut holder)
        .await
        .unwrap();
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut holder)
        .await
        .unwrap();
    let committing = tokio::spawn(async move {
        w.begin().unwrap();
        w.append_journal(&env(1, 16)).unwrap();
        w.commit(1).await
    });
    let pid: i32 = timeout(WAIT, async {
        loop {
            let pid = sqlx::query_scalar(
                "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
            )
            .bind(holder_pid)
            .fetch_optional(&db)
            .await
            .unwrap();
            if let Some(pid) = pid {
                return pid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the commit never waited on the held row");
    let terminated: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(&db)
        .await
        .unwrap();
    assert!(terminated);
    let res = timeout(WAIT, committing).await.unwrap().unwrap();
    assert!(matches!(res, Err(StorageError::Fatal(_))), "{res:?}");
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
    assert_eq!(record_counts(&db, &name).await, (0, 0, 0));
}

/// A commit with outputs notifies `truso_outputs` with the agent type; one
/// without outputs does not.
#[tokio::test]
async fn commit_with_outputs_notifies_the_outputs_channel() {
    let name = pg().await.unique_name("outnotify");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let w = s
        .commands(&name)
        .await
        .unwrap()
        .open_partition(0)
        .await
        .unwrap();
    let mut listener = PgListener::connect(pg().await.url()).await.unwrap();
    listener.listen(OUTPUTS_CHANNEL).await.unwrap();
    // Other tests commit concurrently: only this agent type's count.
    let mut mine = async |within: Duration| {
        timeout(within, async {
            loop {
                if listener.recv().await.unwrap().payload() == name {
                    return;
                }
            }
        })
        .await
        .is_ok()
    };

    w.begin().unwrap();
    w.append_journal(&env(1, 16)).unwrap();
    w.commit(0).await.unwrap();
    assert!(
        !mine(Duration::from_secs(1)).await,
        "notified without outputs"
    );

    w.begin().unwrap();
    w.append_output("agent", &out(1)).unwrap();
    w.commit(0).await.unwrap();
    assert!(mine(WAIT).await, "no notification on truso_outputs");
}

/// The fixture's configuration with short timings for membership tests.
async fn fast(liveness: Duration) -> PostgresConfig {
    PostgresConfig {
        liveness_timeout: liveness,
        heartbeat_interval: Duration::from_millis(100),
        ..config().await
    }
}

/// A member whose heartbeat stops (its row held by another session) loses
/// its partitions to the other member within the liveness timeout.
#[tokio::test]
async fn member_that_stops_heartbeating_loses_its_partitions_within_the_liveness_timeout() {
    const LIVENESS: Duration = Duration::from_secs(2);
    let name = pg().await.unique_name("heartbeat");
    let (a, b) = (
        PostgresStorage::connect(fast(LIVENESS).await)
            .await
            .unwrap(),
        PostgresStorage::connect(fast(LIVENESS).await)
            .await
            .unwrap(),
    );
    a.ensure(&name, 4).await.unwrap();
    let all: BTreeSet<i32> = (0..4).collect();
    let first = a.commands(&name).await.unwrap();
    wait_owned(first.as_ref(), &mut BTreeSet::new(), &all).await;
    let second = b.commands(&name).await.unwrap();
    let (kept, mut moved) = share(first.as_ref(), second.as_ref(), &all).await;

    // The first member's row, found by a claim it holds, locked: its
    // heartbeat statement waits.
    let kept = *kept.iter().next().unwrap();
    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    let locked = sqlx::query(
        "SELECT 1 FROM truso.members WHERE agent_type = $1 AND member_id = \
         (SELECT member_id FROM truso.claims WHERE agent_type = $1 AND partition = $2) \
         FOR UPDATE",
    )
    .bind(&name)
    .bind(kept)
    .execute(&mut holder)
    .await
    .unwrap();
    assert_eq!(locked.rows_affected(), 1);
    let stopped = Instant::now();

    wait_owned(second.as_ref(), &mut moved, &all).await;
    let took = stopped.elapsed();
    assert!(
        took <= LIVENESS + Duration::from_secs(1),
        "took {took:?}, liveness timeout {LIVENESS:?}"
    );
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
}

/// A source whose `next` is not called for the maximum poll gap leaves:
/// its row is deleted and another source is assigned every partition well
/// before the liveness timeout; at its next call it is told its partitions
/// were revoked, and it joins again.
#[tokio::test]
async fn source_that_is_not_polled_for_max_poll_gap_leaves() {
    let name = pg().await.unique_name("pollgap");
    let cfg = PostgresConfig {
        max_poll_gap: Duration::from_secs(1),
        ..fast(Duration::from_secs(10)).await
    };
    let a = PostgresStorage::connect(cfg.clone()).await.unwrap();
    a.ensure(&name, 2).await.unwrap();
    let all: BTreeSet<i32> = (0..2).collect();
    let idle = a.commands(&name).await.unwrap();
    wait_owned(idle.as_ref(), &mut BTreeSet::new(), &all).await;

    let db = admin().await;
    eventually(Duration::from_secs(3), "the idle member left", || async {
        member_count(&db, &name).await == 0
    })
    .await;
    let b = PostgresStorage::connect(cfg).await.unwrap();
    let other = b.commands(&name).await.unwrap();
    let started = Instant::now();
    wait_owned(other.as_ref(), &mut BTreeSet::new(), &all).await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );

    let event = timeout(WAIT, idle.next()).await.unwrap().unwrap();
    assert_eq!(event, ConsumerEvent::Revoked(vec![0, 1]));
    eventually(
        Duration::from_secs(3),
        "the idle member joined again",
        || async { member_count(&db, &name).await == 2 },
    )
    .await;
}

/// The member row is deleted once the source and every writer opened from
/// it are dropped, not before.
#[tokio::test]
async fn dropping_the_source_and_its_writers_deletes_the_member_row() {
    let name = pg().await.unique_name("drop");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let source = s.commands(&name).await.unwrap();
    let w = source.open_partition(0).await.unwrap();
    assert_eq!(member_count(&db, &name).await, 1);
    drop(source);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        member_count(&db, &name).await,
        1,
        "left while a writer lives"
    );
    drop(w);
    eventually(
        Duration::from_secs(3),
        "the member row is deleted",
        || async { member_count(&db, &name).await == 0 },
    )
    .await;
}

/// Commands keep arriving after the listener connection is terminated: the
/// listener reconnects (with a 60 s poll interval, only a notification can
/// deliver within seconds), and a command stored without any notification
/// arrives by polling.
#[tokio::test]
async fn delivery_survives_a_dropped_listener_connection() {
    let name = pg().await.unique_name("listener");
    let slow = PostgresConfig {
        poll_interval: Duration::from_secs(60),
        ..config().await
    };
    let s = PostgresStorage::connect(slow).await.unwrap();
    s.ensure(&name, 1).await.unwrap();
    let db = admin().await;
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &[0].into()).await;
    let w = source.open_partition(0).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    // `next` waits (nothing to read) before the send, so only a wake-up
    // delivers within 10 s.
    let delivered = async |payload: &'static [u8]| {
        let send = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            sink.send("a", payload, &[]).await.unwrap().1
        };
        let (got, sent) = tokio::join!(timeout(Duration::from_secs(10), source.next()), send);
        match got {
            Ok(Ok(ConsumerEvent::Command(c))) => assert_eq!(c.offset, sent),
            other => panic!("expected a command within 10 s, got {other:?}"),
        }
        sent
    };
    delivered(b"1").await;

    let killed: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
         WHERE application_name = 'truso' AND query LIKE 'LISTEN \"truso_commands\"%'",
    )
    .fetch_all(&db)
    .await
    .unwrap();
    assert!(killed.contains(&true), "no listener terminated");
    // Let the listener notice and reconnect.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let second = delivered(b"2").await;
    w.begin().unwrap();
    w.commit(second + 1).await.unwrap();
    drop((w, source));

    // Stored without a notification: found by polling (default interval),
    // by a source that is now the only member.
    eventually(Duration::from_secs(3), "the first member left", || async {
        member_count(&db, &name).await == 0
    })
    .await;
    let polling = PostgresStorage::connect(config().await).await.unwrap();
    let source = polling.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &[0].into()).await;
    let _w = source.open_partition(0).await.unwrap();
    let insert = sqlx::query(
        r#"WITH head AS (
               UPDATE truso.command_heads SET next = next + 1
               WHERE agent_type = $1 AND partition = 0 RETURNING next - 1 AS o)
           INSERT INTO truso.commands (agent_type, partition, "offset", key, payload,
               header_names, header_values, timestamp_ms)
           SELECT $1, 0, o, 'a', '3', '{}', '{}', 0 FROM head"#,
    )
    .bind(&name);
    let insert = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        insert.execute(&db).await.unwrap();
    };
    let (got, ()) = tokio::join!(timeout(Duration::from_secs(10), source.next()), insert);
    match got {
        Ok(Ok(ConsumerEvent::Command(c))) => assert_eq!(c.payload, b"3"),
        other => panic!("a command stored without notification was not polled: {other:?}"),
    }
}

/// A raw PostgreSQL protocol client, for what no driver lets a test do:
/// stop between `Execute` and `Sync`.
mod raw {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// A message: type byte, length (itself included), body.
    fn message(kind: u8, body: &[u8]) -> Vec<u8> {
        let mut m = vec![kind];
        m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
        m.extend_from_slice(body);
        m
    }

    /// Reads one backend message: its type byte and body.
    async fn read(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let kind = stream.read_u8().await.unwrap();
        let len = usize::try_from(stream.read_i32().await.unwrap()).unwrap();
        let mut body = vec![0; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (kind, body)
    }

    /// Connects as `user` (trusted, no password) to database `postgres`,
    /// with the startup parameters `params`, and waits for `ReadyForQuery`.
    pub async fn connect(port: u16, user: &str, params: &[(&str, &str)]) -> TcpStream {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut body = 196_608_i32.to_be_bytes().to_vec(); // protocol 3.0
        for (k, v) in [("user", user), ("database", "postgres")]
            .iter()
            .chain(params)
        {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut startup = i32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        startup.extend_from_slice(&body);
        stream.write_all(&startup).await.unwrap();
        loop {
            match read(&mut stream).await {
                (b'Z', _) => return stream,
                (b'E', body) => panic!("startup failed: {}", String::from_utf8_lossy(&body)),
                (b'R', body) => assert_eq!(&body[..4], &[0, 0, 0, 0], "not trusted"),
                _ => {}
            }
        }
    }

    /// Sends `Parse`, `Bind` (text parameters) and `Execute` of `sql`, and
    /// no `Sync`: the server runs the statement and then waits for `Sync`
    /// inside the statement's implicit transaction.
    pub async fn execute_without_sync(stream: &mut TcpStream, sql: &str, params: &[&str]) {
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(&[0, 0, 0]);
        let mut bind = vec![0, 0, 0, 0];
        bind.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
        for p in params {
            bind.extend_from_slice(&i32::try_from(p.len()).unwrap().to_be_bytes());
            bind.extend_from_slice(p.as_bytes());
        }
        bind.extend_from_slice(&[0, 0]);
        let mut out = message(b'P', &parse);
        out.extend(message(b'B', &bind));
        out.extend(message(b'E', &[0, 0, 0, 0, 0]));
        // `Flush`, so the server answers up to `CommandComplete` now.
        out.extend(message(b'H', &[]));
        stream.write_all(&out).await.unwrap();
        loop {
            match read(stream).await {
                (b'C', _) => return,
                (b'E', body) => panic!("execute failed: {}", String::from_utf8_lossy(&body)),
                _ => {}
            }
        }
    }

    /// The SQLSTATE of the next `ErrorResponse`, or `None` if the server
    /// closed the connection first.
    pub async fn next_error_code(stream: &mut TcpStream) -> Option<String> {
        loop {
            let kind = stream.read_u8().await.ok()?;
            let len = usize::try_from(stream.read_i32().await.ok()?).ok()?;
            let mut body = vec![0; len - 4];
            stream.read_exact(&mut body).await.ok()?;
            if kind == b'E' {
                return body
                    .split(|b| *b == 0)
                    .find(|f| f.first() == Some(&b'C'))
                    .map(|f| String::from_utf8_lossy(&f[1..]).into_owned());
            }
        }
    }
}

/// A role allowed to log in without a password (`trust` for it alone in
/// `pg_hba.conf`), for the raw client. Once per test binary.
async fn trusted_raw_role() -> &'static str {
    static DONE: OnceCell<()> = OnceCell::const_new();
    const ROLE: &str = "truso_raw";
    DONE.get_or_init(|| async {
        let db = admin().await;
        sqlx::raw_sql(
            "DO $$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'truso_raw') THEN \
                 CREATE ROLE truso_raw LOGIN SUPERUSER; \
               END IF; END $$",
        )
        .execute(&db)
        .await
        .unwrap();
        // Prepend the trust lines (the first matching line wins), written
        // through a large object: the export reads it in a later statement.
        let lo: sqlx::postgres::types::Oid = sqlx::query_scalar(
            "SELECT lo_from_bytea(0, convert_to( \
               E'host all truso_raw 0.0.0.0/0 trust\\nhost all truso_raw ::/0 trust\\n' \
               || pg_read_file(current_setting('hba_file')), 'UTF8'))",
        )
        .fetch_one(&db)
        .await
        .unwrap();
        sqlx::query("SELECT lo_export($1, current_setting('hba_file')), lo_unlink($1)")
            .bind(lo)
            .execute(&db)
            .await
            .unwrap();
        sqlx::query("SELECT pg_reload_conf()")
            .execute(&db)
            .await
            .unwrap();
    })
    .await;
    ROLE
}

/// The server's port on this host.
async fn pg_port() -> u16 {
    let url = pg().await.url();
    let after = url.rsplit_once(':').unwrap().1;
    after.split('/').next().unwrap().parse().unwrap()
}

/// A session that ran an `UPDATE` of a writer row and stopped before
/// `Sync` holds the row lock; with `transaction_timeout` (set on every
/// pooled connection to the liveness timeout) the server ends it, and a
/// new owner's `open_partition` completes within the liveness timeout.
#[tokio::test]
async fn a_session_stalled_before_sync_cannot_hold_the_partition_past_the_liveness_timeout() {
    const LIVENESS: Duration = Duration::from_secs(2);
    let role = trusted_raw_role().await;
    let port = pg_port().await;
    let name = pg().await.unique_name("stalled");
    let s = PostgresStorage::connect(PostgresConfig {
        liveness_timeout: LIVENESS,
        ..config().await
    })
    .await
    .unwrap();
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    let stall = "UPDATE truso.partitions SET epoch = epoch WHERE agent_type = $1 AND partition = 0";

    // Without a transaction timeout the lock is held as long as the
    // session lives: another session's update of the row waits.
    let mut stalled = raw::connect(port, role, &[]).await;
    raw::execute_without_sync(&mut stalled, stall, &[&name]).await;
    let db = admin().await;
    let waiter = sqlx::query(
        "UPDATE truso.partitions SET epoch = epoch WHERE agent_type = $1 AND partition = 0",
    )
    .bind(&name)
    .execute(&db);
    assert!(
        timeout(LIVENESS * 2, waiter).await.is_err(),
        "the row was not held by the session stalled before Sync"
    );
    drop(stalled);

    // With transaction_timeout = liveness, the server ends the session.
    let ms = LIVENESS.as_millis().to_string();
    let mut stalled = raw::connect(port, role, &[("transaction_timeout", &ms)]).await;
    raw::execute_without_sync(&mut stalled, stall, &[&name]).await;
    let started = Instant::now();
    // The new owner opens later than the stalled statement began, as it
    // does after a takeover: its own transaction timeout runs out after
    // the stalled session's.
    tokio::time::sleep(LIVENESS / 2).await;
    let w = timeout(LIVENESS * 3, source.open_partition(0))
        .await
        .expect("open_partition still blocked")
        .expect("open_partition");
    let took = started.elapsed();
    assert!(
        took <= LIVENESS + Duration::from_secs(1),
        "open took {took:?}, liveness {LIVENESS:?}"
    );
    let code = timeout(WAIT, raw::next_error_code(&mut stalled))
        .await
        .unwrap();
    assert_eq!(
        code.as_deref(),
        Some("25P04"),
        "the stalled session's error"
    );
    w.begin().unwrap();
    w.commit(0).await.unwrap();
}

/// The `heartbeat_at` of the members of `name`, as text.
async fn heartbeats(db: &PgPool, name: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT heartbeat_at::text FROM truso.members WHERE agent_type = $1 ORDER BY member_id",
    )
    .bind(name)
    .fetch_all(db)
    .await
    .unwrap()
}

/// `next` does not heartbeat: 50 calls in a row, well within one heartbeat
/// interval, leave `heartbeat_at` as it was.
#[tokio::test]
async fn next_calls_do_not_heartbeat() {
    let name = pg().await.unique_name("beats");
    let s = PostgresStorage::connect(PostgresConfig {
        heartbeat_interval: Duration::from_secs(60),
        // Above the heartbeat interval, as `validate` requires.
        liveness_timeout: Duration::from_secs(120),
        ..config().await
    })
    .await
    .unwrap();
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &BTreeSet::from([0])).await;
    let _w = source.open_partition(0).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    for i in 0..50 {
        sink.send("a", format!("{i}").as_bytes(), &[])
            .await
            .unwrap();
    }
    // The heartbeat that published the assignment has run.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let db = admin().await;
    let before = heartbeats(&db, &name).await;
    for _ in 0..50 {
        let e = timeout(WAIT, source.next()).await.unwrap().unwrap();
        assert!(matches!(e, ConsumerEvent::Command(_)), "{e:?}");
    }
    assert_eq!(heartbeats(&db, &name).await, before, "next heartbeated");
}

/// One source of a pair, driven as the runner drives it: a writer opened
/// on `Assigned`, after a random delay of up to 300 ms (a slow runner),
/// and committed at once; dropped on `Revoked`.
struct Driven {
    source: Box<dyn CommandSource>,
    writers: std::collections::BTreeMap<i32, Box<dyn truso_storage::PartitionWriter>>,
    rng: u64,
    /// How many opened writers were fenced at their first commit.
    fenced: usize,
}

impl Driven {
    /// Commits a unit on every writer; a fenced writer is dropped. Returns
    /// whether every writer committed.
    async fn commit_all(&mut self) -> bool {
        let mut fenced = Vec::new();
        for (p, w) in &self.writers {
            w.begin().unwrap();
            match w.commit(1).await {
                Ok(_) => {}
                Err(StorageError::Fenced) => fenced.push(*p),
                Err(e) => panic!("partition {p}: {e:?}"),
            }
        }
        for p in &fenced {
            self.writers.remove(p);
        }
        fenced.is_empty()
    }

    /// Handles events for `d`.
    async fn drive(&mut self, d: Duration) {
        let until = Instant::now() + d;
        while let Ok(e) = tokio::time::timeout_at(until.into(), self.source.next()).await {
            match e.unwrap() {
                ConsumerEvent::Assigned(ps) => {
                    self.rng = self
                        .rng
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1);
                    tokio::time::sleep(Duration::from_millis((self.rng >> 33) % 300)).await;
                    for p in ps {
                        let w = self.source.open_partition(p).await.unwrap();
                        w.begin().unwrap();
                        match w.commit(0).await {
                            Ok(_) => {
                                self.writers.insert(p, w);
                            }
                            Err(StorageError::Fenced) => self.fenced += 1,
                            Err(e) => panic!("commit: {e:?}"),
                        }
                    }
                }
                ConsumerEvent::Revoked(ps) => {
                    for p in ps {
                        self.writers.remove(&p);
                    }
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    }
}

/// A writer whose commit is `Fenced` (another node opened its partition,
/// here by the same epoch bump `open_partition` runs) makes its source
/// yield `Revoked` of that partition alone; the partition is then assigned
/// to the source again, and the writer opened then is the one holder that
/// commits. The other partition's writer is not disturbed.
#[tokio::test]
async fn fenced_commit_revokes_the_partition_and_it_ends_with_one_committing_holder() {
    let name = pg().await.unique_name("fencedrevoke");
    let s = PostgresStorage::connect(fast(Duration::from_secs(2)).await)
        .await
        .unwrap();
    s.ensure(&name, 2).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    wait_owned(
        source.as_ref(),
        &mut BTreeSet::new(),
        &BTreeSet::from([0, 1]),
    )
    .await;
    let kept = source.open_partition(0).await.unwrap();
    let old = source.open_partition(1).await.unwrap();
    for w in [&kept, &old] {
        w.begin().unwrap();
        w.commit(0).await.unwrap();
    }

    // Another owner opens partition 1.
    let db = admin().await;
    sqlx::query(
        "UPDATE truso.partitions SET epoch = epoch + 1 WHERE agent_type = $1 AND partition = 1",
    )
    .bind(&name)
    .execute(&db)
    .await
    .unwrap();
    old.begin().unwrap();
    let r = old.commit(0).await;
    assert!(matches!(r, Err(StorageError::Fenced)), "{r:?}");

    let e = timeout(WAIT, source.next())
        .await
        .expect("no event after a fenced commit")
        .unwrap();
    assert_eq!(e, ConsumerEvent::Revoked(vec![1]));
    drop(old);
    let e = timeout(WAIT, source.next())
        .await
        .expect("partition 1 not assigned again")
        .unwrap();
    assert_eq!(e, ConsumerEvent::Assigned(vec![1]));
    let new = source.open_partition(1).await.unwrap();
    new.begin().unwrap();
    new.commit(0).await.unwrap();
    kept.begin().unwrap();
    kept.commit(0).await.unwrap();
    let holders: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT member_id::text FROM truso.claims WHERE agent_type = $1 ORDER BY partition",
    )
    .bind(&name)
    .fetch_all(&db)
    .await
    .unwrap();
    assert!(
        holders.len() == 2 && holders[0].is_some() && holders[0] == holders[1],
        "claims: {holders:?}"
    );
}

/// Two sources started together, each opening a writer on `Assigned`, 50
/// times: in the end every partition has exactly one holder, and its writer
/// commits (is not fenced). Whether a writer is fenced in a round depends on
/// timing; that a fenced writer's partition is revoked is tested
/// deterministically by
/// `fenced_commit_revokes_the_partition_and_it_ends_with_one_committing_holder`.
#[tokio::test]
async fn sources_started_together_end_with_one_committing_holder_per_partition() {
    const PARTITIONS: i32 = 4;
    let cfg = fast(Duration::from_secs(2)).await;
    let (a, b) = (
        PostgresStorage::connect(cfg.clone()).await.unwrap(),
        PostgresStorage::connect(cfg).await.unwrap(),
    );
    let all: BTreeSet<i32> = (0..PARTITIONS).collect();
    let mut fenced = 0;
    for round in 0..50_u64 {
        let name = pg().await.unique_name("together");
        a.ensure(&name, PARTITIONS).await.unwrap();
        let seed = u64::try_from(now_ms()).unwrap() + round;
        // Started together, the second up to 300 ms after the first.
        let (sa, sb) = tokio::join!(a.commands(&name), async {
            tokio::time::sleep(Duration::from_millis(seed % 300)).await;
            b.commands(&name).await
        });
        let mut x = Driven {
            source: sa.unwrap(),
            writers: Default::default(),
            rng: seed,
            fenced: 0,
        };
        let mut y = Driven {
            source: sb.unwrap(),
            writers: Default::default(),
            rng: seed.wrapping_mul(31),
            fenced: 0,
        };
        let deadline = Instant::now() + WAIT;
        loop {
            tokio::join!(
                x.drive(Duration::from_millis(300)),
                y.drive(Duration::from_millis(300))
            );
            let (hx, hy): (BTreeSet<i32>, BTreeSet<i32>) = (
                x.writers.keys().copied().collect(),
                y.writers.keys().copied().collect(),
            );
            let settled = !hx.is_empty()
                && !hy.is_empty()
                && hx.is_disjoint(&hy)
                && hx.union(&hy).copied().collect::<BTreeSet<_>>() == all;
            // Settled, and every writer commits: done. A writer fenced
            // here was taken over meanwhile; its source is told so by an
            // event still to come, and driving goes on, as a runner's does.
            if settled && x.commit_all().await && y.commit_all().await {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "round {round}: not settled: {hx:?} {hy:?}"
            );
        }
        fenced += x.fenced + y.fenced;
    }
    eprintln!("writers fenced at their first commit: {fenced}");
}

/// When heartbeats fail for the liveness timeout (the member's row held by
/// another session), `next` yields `Revoked` of every partition, then the
/// last heartbeat error.
#[tokio::test]
async fn failing_heartbeats_revoke_everything_and_next_returns_the_error() {
    const LIVENESS: Duration = Duration::from_secs(1);
    let name = pg().await.unique_name("failing");
    let s = PostgresStorage::connect(fast(LIVENESS).await)
        .await
        .unwrap();
    s.ensure(&name, 2).await.unwrap();
    let all: BTreeSet<i32> = (0..2).collect();
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &all).await;

    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query("SELECT 1 FROM truso.members WHERE agent_type = $1 FOR UPDATE")
        .bind(&name)
        .execute(&mut holder)
        .await
        .unwrap();
    let started = Instant::now();
    let e = timeout(WAIT, source.next()).await.unwrap().unwrap();
    assert_eq!(e, ConsumerEvent::Revoked(vec![0, 1]));
    let err = timeout(WAIT, source.next()).await.unwrap();
    assert!(
        matches!(&err, Err(StorageError::Fatal(m)) if m.contains("57014") || m.contains("25P04")),
        "{err:?}"
    );
    assert!(
        started.elapsed() < LIVENESS * 4,
        "took {:?}",
        started.elapsed()
    );
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
}

/// A send waits for the partition's counter row: it does not complete
/// while another session holds the row, completes once it is released,
/// and the source yields the commands in offset order.
#[tokio::test]
async fn send_waits_for_the_counter_row_and_offsets_stay_in_order() {
    let name = pg().await.unique_name("order");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let sink = s.command_sink(&name).unwrap();
    assert_eq!(sink.send("a", b"0", &[]).await.unwrap(), (0, 0));

    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    sqlx::query(
        "SELECT 1 FROM truso.command_heads WHERE agent_type = $1 AND partition = 0 FOR UPDATE",
    )
    .bind(&name)
    .execute(&mut holder)
    .await
    .unwrap();
    let mut send = Box::pin(sink.send("a", b"1", &[]));
    assert!(
        timeout(Duration::from_millis(500), &mut send)
            .await
            .is_err(),
        "the send completed while the counter row was held"
    );
    sqlx::raw_sql("ROLLBACK")
        .execute(&mut holder)
        .await
        .unwrap();
    let sent = timeout(WAIT, send)
        .await
        .expect("send still blocked")
        .unwrap();
    assert_eq!(sent, (0, 1));
    assert_eq!(sink.send("a", b"2", &[]).await.unwrap(), (0, 2));

    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &BTreeSet::from([0])).await;
    let mut got = Vec::new();
    while got.len() < 3 {
        match timeout(WAIT, source.next()).await.unwrap().unwrap() {
            ConsumerEvent::Command(c) => got.push((c.offset, c.payload)),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(
        got,
        [(0, b"0".to_vec()), (1, b"1".to_vec()), (2, b"2".to_vec())]
    );
}

/// A partition whose claim a live member holds is not gained by another
/// member until the holder has released it: a member that heartbeats
/// rarely keeps its partitions until it gives them up, and the two never
/// hold one partition at the same time.
#[tokio::test]
async fn a_live_members_claim_is_not_taken_over() {
    let name = pg().await.unique_name("claims");
    let slow = PostgresStorage::connect(PostgresConfig {
        heartbeat_interval: Duration::from_secs(3),
        ..fast(Duration::from_secs(10)).await
    })
    .await
    .unwrap();
    let quick = PostgresStorage::connect(fast(Duration::from_secs(10)).await)
        .await
        .unwrap();
    slow.ensure(&name, 4).await.unwrap();
    let all: BTreeSet<i32> = (0..4).collect();
    let a = slow.commands(&name).await.unwrap();
    wait_owned(a.as_ref(), &mut BTreeSet::new(), &all).await;
    let b = quick.commands(&name).await.unwrap();
    let mut owned = (all.clone(), BTreeSet::new());
    timeout(WAIT, async {
        while owned.1.is_empty() || owned.0.union(&owned.1).count() != all.len() {
            tokio::select! {
                // The holder's events first: its release is queued before
                // the other can claim.
                biased;
                e = a.next() => apply(&mut owned.0, e.unwrap()),
                e = b.next() => apply(&mut owned.1, e.unwrap()),
            }
            // `a.next` may have been reading commands when its release was
            // queued, and so not have yielded it before `b` gained.
            while let Some(e) = a.try_rebalance() {
                apply(&mut owned.0, e);
            }
            assert!(
                owned.0.is_disjoint(&owned.1),
                "both hold a partition: {owned:?}"
            );
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not shared: {owned:?}"));
}

/// A heartbeat whose statement gets no answer (a black-holed network:
/// nothing is refused, nothing arrives, the server never sees the
/// statement, so its own timeouts do not apply) fails on the client's
/// clock after the liveness timeout: the member revokes its partitions
/// instead of believing it holds them until the operating system gives the
/// connection up.
#[tokio::test]
async fn heartbeat_without_an_answer_fails_after_the_liveness_timeout() {
    const LIVENESS: Duration = Duration::from_secs(1);
    let pg = pg().await;
    let proxy = BlackHoleProxy::start(url_port(pg.url())).await;
    let url = format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres?sslmode=disable",
        proxy.port
    );
    let s = PostgresStorage::connect(PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        liveness_timeout: LIVENESS,
        heartbeat_interval: Duration::from_millis(100),
        ..PostgresConfig::new(url)
    })
    .await
    .unwrap();
    let name = pg.unique_name("black_hole");
    s.ensure(&name, 2).await.unwrap();
    let all: BTreeSet<i32> = (0..2).collect();
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &all).await;

    proxy.swallow_statements();
    let started = Instant::now();
    // Not `next`: its poll statement would get no answer either.
    let revoked = timeout(WAIT, async {
        loop {
            if let Some(event) = source.try_rebalance() {
                return event;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("no revocation: the heartbeat waits for an answer that never comes");
    assert_eq!(revoked, ConsumerEvent::Revoked(vec![0, 1]));
    assert!(
        started.elapsed() < LIVENESS * 4,
        "took {:?}",
        started.elapsed()
    );
}

/// A graceful stop with the database black-holed (statements get no
/// answer) is bounded: `close` waits for a heartbeat in flight (bounded by
/// the liveness timeout) and then for the `LEAVE`, which is bounded by the
/// liveness timeout too, so it returns after about two liveness timeouts.
/// The bound checked, ten liveness timeouts, leaves a wide margin; an
/// unbounded `LEAVE` waits until the operating system gives the connection
/// up, which on an open connection that answers nothing does not happen
/// within it.
#[tokio::test]
async fn close_with_the_database_black_holed_returns_within_a_bound() {
    const LIVENESS: Duration = Duration::from_secs(1);
    let pg = pg().await;
    let proxy = BlackHoleProxy::start(url_port(pg.url())).await;
    let url = format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres?sslmode=disable",
        proxy.port
    );
    let s = PostgresStorage::connect(PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        liveness_timeout: LIVENESS,
        heartbeat_interval: Duration::from_millis(100),
        ..PostgresConfig::new(url)
    })
    .await
    .unwrap();
    let name = pg.unique_name("black_hole_close");
    s.ensure(&name, 2).await.unwrap();
    let all: BTreeSet<i32> = (0..2).collect();
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &all).await;

    proxy.swallow_statements();
    timeout(LIVENESS * 10, source.close())
        .await
        .expect("close did not return: the leave waits for an answer that never comes");
}

/// A TCP proxy in front of the test server that, once
/// [`BlackHoleProxy::swallow_statements`] is called, stops forwarding a
/// connection's client messages at the first one that runs a statement
/// (`Parse`, `Bind`, `Execute` or `Query`), and everything after it; the
/// connection stays open. A ping (`Sync` alone) still passes. Needs
/// `sslmode=disable`: an encrypted stream cannot be read.
struct BlackHoleProxy {
    port: u16,
    swallow: Arc<AtomicBool>,
}

impl BlackHoleProxy {
    /// Listens on a free local port, forwarding to the server at `upstream_port`.
    async fn start(upstream_port: u16) -> BlackHoleProxy {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let swallow = Arc::new(AtomicBool::new(false));
        let shared = Arc::clone(&swallow);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = tokio::net::TcpStream::connect(("127.0.0.1", upstream_port))
                    .await
                    .unwrap();
                let (mut client_rd, mut client_wr) = client.into_split();
                let (mut server_rd, mut server_wr) = server.into_split();
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut server_rd, &mut client_wr).await;
                });
                let swallow = Arc::clone(&shared);
                tokio::spawn(async move {
                    let _ = relay_until_swallowed(&mut client_rd, &mut server_wr, &swallow).await;
                    // Hold the connection open, answering nothing.
                    std::future::pending::<()>().await;
                });
            }
        });
        BlackHoleProxy { port, swallow }
    }

    /// From now on, every connection's next statement and all after it
    /// get no answer.
    fn swallow_statements(&self) {
        self.swallow.store(true, Ordering::SeqCst);
    }
}

/// Copies client messages to the server, the untyped startup message first,
/// until `swallow` is set and a message that runs a statement arrives.
async fn relay_until_swallowed(
    client: &mut tokio::net::tcp::OwnedReadHalf,
    server: &mut tokio::net::tcp::OwnedWriteHalf,
    swallow: &AtomicBool,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut len = [0u8; 4];
    client.read_exact(&mut len).await?;
    let mut body = vec![0u8; u32::from_be_bytes(len) as usize - 4];
    client.read_exact(&mut body).await?;
    server.write_all(&len).await?;
    server.write_all(&body).await?;
    loop {
        let mut head = [0u8; 5];
        client.read_exact(&mut head).await?;
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        client.read_exact(&mut body).await?;
        if swallow.load(Ordering::SeqCst) && matches!(head[0], b'P' | b'B' | b'E' | b'Q') {
            return Ok(());
        }
        server.write_all(&head).await?;
        server.write_all(&body).await?;
    }
}

/// A TCP proxy in front of the test server that reads the server's side of
/// every connection through it as PostgreSQL protocol messages, and
/// records the rows (`DataRow`) of each statement (ended by
/// `CommandComplete`): how many statements completed and the most rows one
/// returned. Needs `sslmode=disable`: an encrypted stream cannot be read.
struct RowCountingProxy {
    port: u16,
    counts: Arc<std::sync::Mutex<RowCounts>>,
}

/// What [`RowCountingProxy`] saw since its last reset.
#[derive(Default, Clone, Copy, Debug)]
struct RowCounts {
    statements: usize,
    max_rows: usize,
}

impl RowCountingProxy {
    /// Listens on a free local port, forwarding to the server at `upstream_port`.
    async fn start(upstream_port: u16) -> RowCountingProxy {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let counts = Arc::new(std::sync::Mutex::new(RowCounts::default()));
        let shared = Arc::clone(&counts);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = tokio::net::TcpStream::connect(("127.0.0.1", upstream_port))
                    .await
                    .unwrap();
                let (mut client_rd, mut client_wr) = client.into_split();
                let (mut server_rd, mut server_wr) = server.into_split();
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut client_rd, &mut server_wr).await;
                });
                let counts = Arc::clone(&shared);
                tokio::spawn(async move {
                    let _ = relay_counting(&mut server_rd, &mut client_wr, &counts).await;
                });
            }
        });
        RowCountingProxy { port, counts }
    }

    /// Forgets what was seen so far.
    fn reset(&self) {
        *self.counts.lock().unwrap() = RowCounts::default();
    }

    fn counts(&self) -> RowCounts {
        *self.counts.lock().unwrap()
    }
}

/// Copies server messages to the client one by one, counting the rows of
/// each statement into `counts`.
async fn relay_counting(
    server: &mut tokio::net::tcp::OwnedReadHalf,
    client: &mut tokio::net::tcp::OwnedWriteHalf,
    counts: &std::sync::Mutex<RowCounts>,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut rows = 0usize;
    loop {
        let mut head = [0u8; 5];
        server.read_exact(&mut head).await?;
        let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        server.read_exact(&mut body).await?;
        match head[0] {
            b'D' => rows += 1,
            b'C' => {
                let mut c = counts.lock().unwrap();
                c.statements += 1;
                c.max_rows = c.max_rows.max(rows);
                rows = 0;
            }
            _ => {}
        }
        client.write_all(&head).await?;
        client.write_all(&body).await?;
    }
}

/// The port of a `postgres://user:password@127.0.0.1:<port>/db` URL.
fn url_port(url: &str) -> u16 {
    let after_host = url.split("@127.0.0.1:").nth(1).expect("a local URL");
    after_host.split('/').next().unwrap().parse().unwrap()
}

/// Records of a partition more than [`POLL_BATCH`] long are read in pages
/// of at most [`POLL_BATCH`] rows, each its own statement (no read
/// statement runs long enough to meet the transaction timeout), and read
/// back whole and in order: the journal (also from an offset on a page
/// boundary), the outputs, the commands and the dead letters, which span
/// two partitions. Rows stored past each counter (`journal_next`,
/// `output_next`, the command head, each partition's `dead_next`; as if
/// committed after the read began) are not read: each read ends at the
/// counter it read first.
///
/// Counted at the protocol level by a proxy, not by timing a long replay:
/// the rows a statement returns are exact, where a replay's duration
/// depends on the machine.
#[tokio::test]
async fn reads_longer_than_a_batch_are_paged() {
    let pg = pg().await;
    let proxy = RowCountingProxy::start(url_port(pg.url())).await;
    let url = format!(
        "postgres://postgres:postgres@127.0.0.1:{}/postgres?sslmode=disable",
        proxy.port
    );
    let s = PostgresStorage::connect(PostgresConfig {
        max_connections: POOL_CONNECTIONS,
        ..PostgresConfig::new(url)
    })
    .await
    .unwrap();
    let name = pg.unique_name("paged");
    s.ensure(&name, 2).await.unwrap();

    let n = 2 * POLL_BATCH + 1;
    let n64 = i64::try_from(n).unwrap();
    // Journal, outputs and commands: five rows past the counter (`n`).
    let envs: Vec<Vec<u8>> = (0..n + 5)
        .map(|i| env(u64::try_from(i).unwrap(), 8).encode_to_vec())
        .collect();
    let db = admin().await;
    for stmt in [
        r#"INSERT INTO truso.journal (agent_type, partition, "offset", agent_id, envelope)
           SELECT $1, 0, o - 1, 'agent', e FROM unnest($2::bytea[]) WITH ORDINALITY AS u(e, o)"#,
        r#"INSERT INTO truso.outputs (agent_type, partition, "offset", agent_id, seq, codec, payload)
           SELECT $1, 0, g, 'agent', g, 'json', '' FROM generate_series(0, $3 - 1 + 5) AS g"#,
        r#"INSERT INTO truso.commands (agent_type, partition, "offset", key, payload,
               header_names, header_values, timestamp_ms)
           SELECT $1, 0, g, 'a', convert_to(g::text, 'UTF8'), '{}', '{}', 0
           FROM generate_series(0, $3 - 1 + 5) AS g"#,
        // Partition 1: five rows past its counter.
        "INSERT INTO truso.dead (agent_type, partition, dead_offset, source_offset, key, \
             payload, header_names, header_values, reason, truncated) \
         SELECT $1, p, g, g, 'k', '', '{}', '{}', 'no_key', NULL \
         FROM generate_series(0, 1) AS p, generate_series(0, $3 - 1 + 5 * p) AS g",
        "UPDATE truso.partitions SET journal_next = $3, output_next = $3, dead_next = $3 \
         WHERE agent_type = $1 AND partition = 0",
        "UPDATE truso.partitions SET dead_next = $3 WHERE agent_type = $1 AND partition = 1",
        "UPDATE truso.command_heads SET next = $3 WHERE agent_type = $1 AND partition = 0",
    ] {
        sqlx::query(AssertSqlSafe(stmt))
            .bind(&name)
            .bind(&envs)
            .bind(n64)
            .execute(&db)
            .await
            .unwrap();
    }

    let r = s.reader();
    let pages = n.div_ceil(POLL_BATCH);
    let check = |what: &str, got: Vec<i64>, from: i64| {
        let counts = proxy.counts();
        assert_eq!(
            got,
            (from..n64).collect::<Vec<_>>(),
            "{what}: not whole, not in order, or read past its counter"
        );
        assert!(
            counts.max_rows <= POLL_BATCH,
            "{what}: one statement returned {} rows, more than {POLL_BATCH}",
            counts.max_rows
        );
        assert!(
            counts.statements >= pages,
            "{what}: {} statements for {pages} pages",
            counts.statements
        );
        proxy.reset();
    };
    proxy.reset();
    let journal = r.read_partition(&name, 0, 0).await.unwrap();
    assert!(
        journal
            .iter()
            .all(|(o, e)| u64::try_from(*o).unwrap() == e.seq)
    );
    check("journal", journal.iter().map(|(o, _)| *o).collect(), 0);
    let boundary = i64::try_from(POLL_BATCH).unwrap();
    let journal = r.read_partition(&name, 0, boundary).await.unwrap();
    // From the page boundary: fewer rows, so only the order is checked.
    assert_eq!(
        journal.iter().map(|(o, _)| *o).collect::<Vec<_>>(),
        (boundary..n64).collect::<Vec<_>>(),
        "journal from a page boundary: not whole, not in order, or read past its counter"
    );
    proxy.reset();
    let outputs = r.read_outputs(&name, 0).await.unwrap();
    assert!(
        outputs
            .iter()
            .all(|m| u64::try_from(m.offset).unwrap() == m.seq)
    );
    check("outputs", outputs.iter().map(|m| m.offset).collect(), 0);
    let commands = r.read_commands(&name, 0).await.unwrap();
    let offsets = commands
        .iter()
        .map(|c| c.as_ref().map(|c| c.offset).expect("a command"))
        .collect();
    check("commands", offsets, 0);
    let dead = r.read_dead(&name).await.unwrap();
    let counts = proxy.counts();
    let want: Vec<(i32, i64)> = (0..2).flat_map(|p| (0..n64).map(move |o| (p, o))).collect();
    assert_eq!(
        dead.iter()
            .map(|d| (d.partition, d.offset))
            .collect::<Vec<_>>(),
        want,
        "dead letters: not whole, not in order, or read past a counter"
    );
    assert!(
        counts.max_rows <= POLL_BATCH,
        "dead letters: one statement returned {} rows, more than {POLL_BATCH}",
        counts.max_rows
    );
    assert!(
        counts.statements >= 2 * pages,
        "dead letters: {} statements for {} pages",
        counts.statements,
        2 * pages
    );
}

/// Connecting to the live test server with a wrong password fails with an
/// error whose text and `Debug` name neither the password nor the URL, by
/// `connect` and at first use after `connect_lazy`.
#[tokio::test]
async fn wrong_password_error_hides_the_password_and_the_url() {
    const MARKER: &str = "Wr0ng-Pa55word-c41d";
    let pg = pg().await;
    let port = url_port(pg.url());
    let url = format!("postgres://postgres:{MARKER}@127.0.0.1:{port}/postgres");
    let host_port = format!("127.0.0.1:{port}");
    let check = |err: &StorageError| {
        for text in [err.to_string(), format!("{err:?}"), format!("{err:#?}")] {
            assert!(!text.contains(MARKER), "password shown: {text}");
            assert!(!text.contains(&host_port), "URL shown: {text}");
            assert!(!text.contains("postgres://"), "URL shown: {text}");
        }
    };
    let err = match PostgresStorage::connect(PostgresConfig::new(url.clone())).await {
        Ok(_) => panic!("connected with a wrong password"),
        Err(e) => e,
    };
    // The server refused the login (SQLSTATE 28P01), not the network.
    assert!(err.to_string().contains("28P01"), "{err}");
    check(&err);
    let lazy = PostgresStorage::connect_lazy(PostgresConfig::new(url)).unwrap();
    let err = lazy.partition_count("any").await.unwrap_err();
    assert!(err.to_string().contains("28P01"), "{err}");
    check(&err);
}

/// A long partition read by a reader of another instance while its writer
/// keeps committing units of 50 back to back: the read ends (within
/// [`WAIT`]) and returns exactly the records below some end, at or past the
/// end `offsets()` reported before it, in offset order, none twice and none
/// skipped. PostgreSQL only: on Kafka such a read does not end while the
/// commits go on (an accepted Kafka exception: see `JournalRead` in
/// `truso-storage`).
#[tokio::test]
async fn read_while_committing_returns_exactly_a_prefix() {
    const RECORDS: u64 = 1_201;
    const UNIT: u64 = 50;
    let name = pg().await.unique_name("chase");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    wait_owned(source.as_ref(), &mut BTreeSet::new(), &BTreeSet::from([0])).await;
    let w = source.open_partition(0).await.unwrap();
    let commit = |range: std::ops::Range<u64>| {
        let w = &w;
        async move {
            w.begin().unwrap();
            for seq in range {
                w.append_journal(&env(seq, 8)).unwrap();
            }
            w.commit(0).await.unwrap();
        }
    };
    for unit in [0..500, 500..1_000, 1_000..RECORDS] {
        commit(unit).await;
    }

    let other = storage().await;
    let reader = other.reader();
    let (_, end_before) = reader.offsets(&name, 0).await.unwrap();
    let done = std::cell::Cell::new(false);
    let read = async {
        let records = timeout(WAIT, reader.read_partition(&name, 0, 0))
            .await
            .expect("the read did not end while commits went on")
            .unwrap();
        done.set(true);
        records
    };
    let write = async {
        let (mut next, mut units) = (RECORDS, 0);
        while !done.get() {
            commit(next..next + UNIT).await;
            next += UNIT;
            units += 1;
        }
        (next, units)
    };
    let (read, (written, units)) = tokio::join!(read, write);

    let all = reader.read_partition(&name, 0, 0).await.unwrap();
    let pos =
        |r: &[(i64, Envelope)]| -> Vec<(i64, u64)> { r.iter().map(|(o, e)| (*o, e.seq)).collect() };
    assert_eq!(
        all.iter().map(|(_, e)| e.seq).collect::<Vec<_>>(),
        (0..written).collect::<Vec<_>>()
    );
    let end = read.last().map_or(0, |(o, _)| o + 1);
    let below: Vec<(i64, Envelope)> = all.iter().filter(|(o, _)| *o < end).cloned().collect();
    assert_eq!(
        pos(&read),
        pos(&below),
        "the read is not exactly the records below its end"
    );
    assert!(
        all.iter().filter(|(o, _)| *o < end_before).count() <= read.len(),
        "the read stops before the end reported before it"
    );
    eprintln!(
        "read {} records while {units} units of {UNIT} were committed",
        read.len()
    );
}

/// A command for agent `a` with `payload` and one header.
fn new_command(payload: &str) -> NewCommand {
    NewCommand {
        agent_id: "a".into(),
        payload: payload.as_bytes().to_vec(),
        headers: vec![("x-secret".into(), b"header-marker".to_vec())],
    }
}

/// A commit that appended commands wakes the target type's waiting source
/// by a notification: with a 60 s poll interval, only that delivers within
/// 10 s.
#[tokio::test]
async fn commit_with_commands_notifies_the_commands_channel() {
    let p = pg().await;
    let (sender, target) = (p.unique_name("from"), p.unique_name("to"));
    let s = PostgresStorage::connect(PostgresConfig {
        poll_interval: Duration::from_secs(60),
        ..config().await
    })
    .await
    .unwrap();
    s.ensure(&sender, 1).await.unwrap();
    s.ensure(&target, 1).await.unwrap();
    let from = s.commands(&sender).await.unwrap();
    let w = from.open_partition(0).await.unwrap();
    let to = s.commands(&target).await.unwrap();
    wait_owned(to.as_ref(), &mut BTreeSet::new(), &[0].into()).await;
    let _t = to.open_partition(0).await.unwrap();
    let commit = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        w.begin().unwrap();
        w.append_command(&target, 0, &new_command("wake")).unwrap();
        w.commit(0).await.unwrap();
    };
    let (got, ()) = tokio::join!(timeout(Duration::from_secs(10), to.next()), commit);
    match got {
        Ok(Ok(ConsumerEvent::Command(c))) => assert_eq!(c.payload, b"wake"),
        other => panic!("expected a command within 10 s, got {other:?}"),
    }
}

/// Commits that each append commands to the same partitions of two agent
/// types, in opposite orders and next to plain sends, never deadlock, and
/// no command is lost or reordered: each partition's offsets are dense and
/// each sender's commands are in the order it appended them.
#[tokio::test]
async fn commits_sending_to_each_others_partitions_do_not_deadlock() {
    const PARTITIONS: i32 = 4;
    const UNITS: usize = 60;
    let p = pg().await;
    let types = [p.unique_name("cross_a"), p.unique_name("cross_b")];
    let s = storage().await;
    for t in &types {
        s.ensure(t, PARTITIONS).await.unwrap();
    }
    let mut tasks = Vec::new();
    for own in 0..2usize {
        for partition in 0..PARTITIONS {
            let types = types.clone();
            tasks.push(tokio::spawn(async move {
                let s = storage().await;
                let source = s.commands(&types[own]).await.unwrap();
                let w = source.open_partition(partition).await.unwrap();
                for unit in 0..UNITS {
                    let mut targets: Vec<(usize, i32)> = (0..2)
                        .flat_map(|t| (0..PARTITIONS).map(move |p| (t, p)))
                        .collect();
                    // Every writer a rotation of its own, half of them backwards.
                    let by = (usize::try_from(partition).unwrap() + unit) % targets.len();
                    targets.rotate_left(by);
                    if (own + unit) % 2 == 1 {
                        targets.reverse();
                    }
                    w.begin().unwrap();
                    for (t, target) in targets {
                        let cmd = new_command(&format!("{own}-{partition} {unit}"));
                        w.append_command(&types[t], target, &cmd).unwrap();
                    }
                    w.commit(0)
                        .await
                        .unwrap_or_else(|e| panic!("writer {own}-{partition}, unit {unit}: {e:?}"));
                }
            }));
        }
    }
    let sink = s.command_sink(&types[0]).unwrap();
    for unit in 0..UNITS {
        sink.send_to_partition(0, "a", format!("sink {unit}").as_bytes(), &[])
            .await
            .unwrap();
    }
    for t in tasks {
        t.await.unwrap();
    }

    let writers = 2 * usize::try_from(PARTITIONS).unwrap();
    for (t, name) in types.iter().enumerate() {
        for partition in 0..PARTITIONS {
            let read = s.reader().read_commands(name, partition).await.unwrap();
            let senders = writers + usize::from(t == 0 && partition == 0);
            assert_eq!(read.len(), senders * UNITS, "{name} {partition}");
            let mut next: std::collections::BTreeMap<String, usize> = Default::default();
            for (offset, c) in (0..).zip(read) {
                let c = c.unwrap();
                assert_eq!(c.offset, offset);
                let text = String::from_utf8(c.payload).unwrap();
                let (sender, unit) = text.split_once(' ').unwrap();
                let want = next.entry(sender.to_owned()).or_default();
                assert_eq!(unit, want.to_string(), "{sender} in {name} {partition}");
                *want += 1;
            }
            assert_eq!(next.len(), senders);
        }
    }
}

/// A command for an agent type or partition that is not set up fails the
/// whole commit as `Abortable`, naming no content: nothing of the unit is
/// stored, the command to a partition that exists included, and the writer
/// commits the next unit.
#[tokio::test]
async fn command_to_a_missing_partition_fails_the_whole_commit() {
    let p = pg().await;
    let (name, missing) = (p.unique_name("lost"), p.unique_name("missing"));
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    let w = source.open_partition(0).await.unwrap();
    let db = admin().await;
    let before = writer_row(&db, &name, 0).await;
    for (agent_type, partition) in [(&missing, 0), (&name, 1), (&name, -1)] {
        w.begin().unwrap();
        w.append_journal(&env(1, 16)).unwrap();
        w.append_command(&name, 0, &new_command("beside")).unwrap();
        w.append_command(agent_type, partition, &new_command("payload-marker"))
            .unwrap();
        match w.commit(1).await {
            Err(StorageError::Abortable(m)) => assert!(!m.contains("marker"), "{m}"),
            other => panic!("{agent_type} {partition}: {other:?}"),
        }
        w.abort().await.unwrap();
        assert_eq!(writer_row(&db, &name, 0).await, before);
        assert_eq!(record_counts(&db, &name).await, (0, 0, 0));
        assert!(s.reader().read_commands(&name, 0).await.unwrap().is_empty());
    }
    w.begin().unwrap();
    w.append_command(&name, 0, &new_command("kept")).unwrap();
    w.commit(1).await.unwrap();
    let read = s.reader().read_commands(&name, 0).await.unwrap();
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].as_ref().unwrap().offset, 0);
}

/// Dead letters and commands of one unit share the header arrays: each
/// record reads back with its own headers.
#[tokio::test]
async fn dead_letters_and_commands_of_one_unit_keep_their_own_headers() {
    let name = pg().await.unique_name("mixed_headers");
    let s = storage().await;
    s.ensure(&name, 1).await.unwrap();
    let source = s.commands(&name).await.unwrap();
    let w = source.open_partition(0).await.unwrap();
    let headers = |tag: &str, n: usize| -> Vec<(String, Vec<u8>)> {
        (0..n)
            .map(|i| (format!("{tag}-{i}"), format!("{tag}={i}").into_bytes()))
            .collect()
    };
    w.begin().unwrap();
    for i in 0..3usize {
        let command = NewCommand {
            headers: headers(&format!("c{i}"), i),
            ..new_command("c")
        };
        w.append_command(&name, 0, &command).unwrap();
        w.append_dead(&DeadRecord {
            partition: 0,
            offset: i64::try_from(i).unwrap(),
            key: None,
            payload: Vec::new(),
            headers: headers(&format!("d{i}"), 2 - i),
            reason: DeadReason::NoKey,
            truncated: None,
        })
        .unwrap();
    }
    w.commit(0).await.unwrap();
    let commands = s.reader().read_commands(&name, 0).await.unwrap();
    let dead = s.reader().read_dead(&name).await.unwrap();
    assert_eq!((commands.len(), dead.len()), (3, 3));
    for i in 0..3usize {
        let got = &commands[i].as_ref().unwrap().headers;
        assert_eq!(got, &headers(&format!("c{i}"), i));
        assert_eq!(
            dead[i].headers[..2 - i],
            headers(&format!("d{i}"), 2 - i)[..]
        );
    }
}

/// `find_partitions` on a database where nothing was ever set up is `None`,
/// while `partition_count` stays a configuration error.
#[tokio::test]
async fn find_partitions_without_a_schema_is_none() {
    let s = PostgresStorage::connect(PostgresConfig {
        schema: pg().await.unique_name("no_schema"),
        ..config().await
    })
    .await
    .unwrap();
    assert_eq!(s.find_partitions("t").await.unwrap(), None);
    let res = s.partition_count("t").await;
    assert!(matches!(res, Err(StorageError::Config(_))), "{res:?}");
}
