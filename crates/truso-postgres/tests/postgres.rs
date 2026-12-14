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
use truso_postgres::{COMMANDS_CHANNEL, OUTPUTS_CHANNEL, PostgresConfig, PostgresStorage};
use truso_storage::{
    CommandSource, ConsumerEvent, DeadReason, DeadRecord, OutputMessage, Owner, Storage,
    StorageError, headers, partition_for,
};
use truso_testkit::PostgresFixture;

static PG: OnceCell<PostgresFixture> = OnceCell::const_new();

const WAIT: Duration = Duration::from_secs(30);

async fn pg() -> &'static PostgresFixture {
    PG.get_or_init(PostgresFixture::start).await
}

/// A storage instance on the shared server, default schema.
async fn storage() -> PostgresStorage {
    PostgresStorage::connect(pg().await.config()).await.unwrap()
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
            ..p.config()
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
            "command_heads",
            "commands",
            "dead",
            "journal",
            "members",
            "outputs",
            "owners",
            "partitions"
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
    let s = PostgresStorage::connect(PostgresConfig {
        schema: schema.clone(),
        ..p.config()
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
        ..p.config()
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
        ..p.config()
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
            ..pg().await.config()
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

#[tokio::test]
async fn oversized_send_stores_nothing() {
    const LIMIT: usize = 1000;
    let s = PostgresStorage::connect(PostgresConfig {
        max_record_bytes: LIMIT,
        ..pg().await.config()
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
    sqlx::query(
        "UPDATE truso.partitions SET journal_next = 2, committed = 5 \
         WHERE agent_type = $1 AND partition = 1",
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
/// transaction (nothing holds a lock between statements).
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
    let (samples, seen) = sampler.await.unwrap();
    assert!(samples > 50, "only {samples} samples");
    assert!(
        seen.is_empty(),
        "{} samples idle in transaction, first: {:?}",
        seen.len(),
        &seen[..seen.len().min(5)]
    );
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
        ..pg().await.config()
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

    // The first member's row, found by what it holds, locked: its
    // heartbeat statement waits.
    let kept: Vec<i32> = kept.into_iter().collect();
    let mut holder = PgConnection::connect(pg().await.url()).await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut holder).await.unwrap();
    let locked =
        sqlx::query("SELECT 1 FROM truso.members WHERE agent_type = $1 AND held = $2 FOR UPDATE")
            .bind(&name)
            .bind(&kept)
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
        ..pg().await.config()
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
    let polling = PostgresStorage::connect(pg().await.config()).await.unwrap();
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
