//! The tables, and every SQL statement of the crate.
//!
//! Statements are constants with one placeholder, `{s}`, replaced by the
//! configured schema name (validated by [`validate_schema`], then quoted).
//! Every other value is a bound parameter.

use std::sync::Arc;

use std::time::Duration;

use sqlx::{AssertSqlSafe, PgPool, Row};
use truso_storage::StorageError;

use crate::Db;
use crate::error::sql;

/// Longest identifier PostgreSQL keeps whole (`NAMEDATALEN - 1`); a longer
/// one is truncated, so it is refused.
const MAX_IDENTIFIER_BYTES: usize = 63;

/// Creates the schema and its tables if absent. Run inside `ensure`'s
/// transaction, under its advisory lock.
const CREATE: &str = r#"
CREATE SCHEMA IF NOT EXISTS {s};
CREATE TABLE IF NOT EXISTS {s}.agent_types (
    name text PRIMARY KEY,
    partitions integer NOT NULL CHECK (partitions > 0)
);
CREATE TABLE IF NOT EXISTS {s}.partitions (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    epoch bigint NOT NULL,
    journal_next bigint NOT NULL,
    output_next bigint NOT NULL,
    dead_next bigint NOT NULL,
    committed bigint,
    PRIMARY KEY (agent_type, partition)
);
CREATE TABLE IF NOT EXISTS {s}.command_heads (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    next bigint NOT NULL,
    PRIMARY KEY (agent_type, partition)
);
CREATE TABLE IF NOT EXISTS {s}.commands (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    "offset" bigint NOT NULL,
    key bytea,
    payload bytea NOT NULL,
    header_names text[] NOT NULL,
    header_values bytea[] NOT NULL,
    timestamp_ms bigint NOT NULL,
    PRIMARY KEY (agent_type, partition, "offset")
);
CREATE TABLE IF NOT EXISTS {s}.journal (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    "offset" bigint NOT NULL,
    agent_id text NOT NULL,
    envelope bytea NOT NULL,
    PRIMARY KEY (agent_type, partition, "offset")
);
CREATE TABLE IF NOT EXISTS {s}.outputs (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    "offset" bigint NOT NULL,
    agent_id text NOT NULL,
    seq bigint NOT NULL,
    codec text NOT NULL,
    payload bytea NOT NULL,
    PRIMARY KEY (agent_type, partition, "offset")
);
CREATE INDEX IF NOT EXISTS outputs_agent_seq ON {s}.outputs (agent_type, agent_id, seq);
CREATE TABLE IF NOT EXISTS {s}.dead (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    dead_offset bigint NOT NULL,
    source_offset bigint NOT NULL,
    key bytea,
    payload bytea NOT NULL,
    header_names text[] NOT NULL,
    header_values bytea[] NOT NULL,
    reason text NOT NULL,
    truncated bigint,
    PRIMARY KEY (agent_type, partition, dead_offset)
);
CREATE TABLE IF NOT EXISTS {s}.owners (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    node_id text NOT NULL,
    address text NOT NULL,
    since_ms bigint NOT NULL,
    PRIMARY KEY (agent_type, partition)
);
CREATE TABLE IF NOT EXISTS {s}.members (
    agent_type text NOT NULL,
    member_id text NOT NULL,
    heartbeat_at timestamptz NOT NULL,
    held integer[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (agent_type, member_id)
);
"#;

/// Every relation [`CREATE`] makes, by name within the schema.
const RELATIONS: [&str; 10] = [
    "agent_types",
    "partitions",
    "command_heads",
    "commands",
    "journal",
    "outputs",
    "outputs_agent_seq",
    "dead",
    "owners",
    "members",
];

/// How many of the relations `$1` (qualified names) exist. `to_regclass`
/// looks a name up and returns NULL if there is none; run in autocommit,
/// outside `ensure`'s transaction.
const COUNT_EXISTING: &str =
    "SELECT count(*) FROM unnest($1::text[]) AS r(name) WHERE to_regclass(r.name) IS NOT NULL";

/// Bounds `ensure`'s transaction: the session is ended if it sits idle in
/// the transaction for `$1` ms (a stopped client), and a lock wait fails
/// after `$2` ms. Both only for this transaction (`is_local`).
const TIMEOUTS: &str = "SELECT set_config('idle_in_transaction_session_timeout', $1, true), \
     set_config('lock_timeout', $2, true)";

/// Serializes concurrent `ensure` calls on one schema until their
/// transaction ends. `$1`: a key naming the schema.
const LOCK: &str = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))";

/// Registers an agent type unless it is registered. `$1` name, `$2` partitions.
const INSERT_AGENT_TYPE: &str =
    "INSERT INTO {s}.agent_types (name, partitions) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING";

/// The partition count of an agent type. `$1` name.
const SELECT_PARTITIONS: &str = "SELECT partitions FROM {s}.agent_types WHERE name = $1";

/// The writer's row of each partition, unless present. `$1` name, `$2` partitions.
const INSERT_PARTITIONS: &str = "INSERT INTO {s}.partitions \
     (agent_type, partition, epoch, journal_next, output_next, dead_next, committed) \
     SELECT $1, p, 0, 0, 0, 0, NULL FROM generate_series(0, $2 - 1) AS p \
     ON CONFLICT (agent_type, partition) DO NOTHING";

/// The senders' row of each partition, unless present. `$1` name, `$2` partitions.
const INSERT_HEADS: &str = "INSERT INTO {s}.command_heads (agent_type, partition, next) \
     SELECT $1, p, 0 FROM generate_series(0, $2 - 1) AS p \
     ON CONFLICT (agent_type, partition) DO NOTHING";

/// Stores one command and notifies its senders' channel, in one statement.
///
/// `$1` agent type, `$2` partition, `$3` key, `$4` payload, `$5` header
/// names, `$6` header values. Returns one row with the command's offset,
/// or none if the agent type or partition has no counter row.
///
/// `head` takes the row lock of the counter and returns the offset; a
/// concurrent send to the same partition waits for that lock until this
/// statement commits, so offsets are stored in increasing order. The
/// insert reads the offset through `head`'s `RETURNING`, the only way a
/// sub-statement sees another's change. `pg_notify` is in the final
/// `SELECT`, evaluated once per inserted row: an unreferenced
/// non-modifying `WITH` query would not run.
const SEND: &str = r#"
WITH head AS (
    UPDATE {s}.command_heads SET next = next + 1
    WHERE agent_type = $1 AND partition = $2
    RETURNING next - 1 AS "offset"
), cmd AS (
    INSERT INTO {s}.commands
        (agent_type, partition, "offset", key, payload, header_names, header_values, timestamp_ms)
    SELECT $1, $2, head."offset", $3, $4, $5, $6,
           floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
    FROM head
    RETURNING "offset"
)
SELECT cmd."offset", pg_notify('truso_commands', $1 || ':' || $2::text) FROM cmd
"#;

/// `$1` agent type, `$2` partition, `$3` first offset.
const SELECT_JOURNAL: &str = r#"SELECT "offset", envelope FROM {s}.journal
     WHERE agent_type = $1 AND partition = $2 AND "offset" >= $3 ORDER BY "offset""#;

/// `$1` agent type, `$2` partition.
const SELECT_JOURNAL_NEXT: &str =
    "SELECT journal_next FROM {s}.partitions WHERE agent_type = $1 AND partition = $2";

/// `$1` agent type, `$2` partition.
const SELECT_COMMANDS: &str = r#"SELECT "offset", key, payload, header_names, header_values, timestamp_ms
     FROM {s}.commands WHERE agent_type = $1 AND partition = $2 ORDER BY "offset""#;

/// `$1` agent type.
const SELECT_DEAD: &str = "SELECT partition, source_offset, key, payload, header_names, \
     header_values, reason, truncated FROM {s}.dead WHERE agent_type = $1 \
     ORDER BY partition, dead_offset";

/// `$1` agent type, `$2` partition.
const SELECT_OUTPUTS: &str = r#"SELECT partition, "offset", agent_id, seq, codec, payload
     FROM {s}.outputs WHERE agent_type = $1 AND partition = $2 ORDER BY "offset""#;

/// The outputs at or past each partition's cursor, at most `$4` per
/// partition. `$1` agent type, `$2` partitions, `$3` their cursors.
const SELECT_OUTPUTS_AFTER: &str = r#"SELECT o.partition, o."offset", o.agent_id, o.seq, o.codec, o.payload
     FROM unnest($2::integer[], $3::bigint[]) AS c(partition, next)
     CROSS JOIN LATERAL (
         SELECT * FROM {s}.outputs
         WHERE agent_type = $1 AND partition = c.partition AND "offset" >= c.next
         ORDER BY "offset" LIMIT $4
     ) AS o
     ORDER BY o.partition, o."offset""#;

/// `$1` agent type, `$2` partition count.
const SELECT_COMMITTED: &str = "SELECT partition, committed FROM {s}.partitions \
     WHERE agent_type = $1 AND partition >= 0 AND partition < $2";

/// Replaces the owner of one partition. `$1` agent type, `$2` partition,
/// `$3` node id, `$4` address, `$5` since.
const UPSERT_OWNER: &str = "INSERT INTO {s}.owners (agent_type, partition, node_id, address, since_ms) \
     VALUES ($1, $2, $3, $4, $5) ON CONFLICT (agent_type, partition) DO UPDATE \
     SET node_id = EXCLUDED.node_id, address = EXCLUDED.address, since_ms = EXCLUDED.since_ms";

const SELECT_OWNERS: &str =
    "SELECT agent_type, partition, node_id, address, since_ms FROM {s}.owners";

/// Fences every earlier writer of one partition. `$1` agent type, `$2`
/// partition. Returns the new epoch and the committed command position, or
/// no row if the partition is not set up.
const OPEN: &str = "UPDATE {s}.partitions SET epoch = epoch + 1 \
     WHERE agent_type = $1 AND partition = $2 RETURNING epoch, committed";

/// Commits one unit of work, in one statement.
///
/// `$1` agent type, `$2` partition, `$3` the writer's epoch, `$4`/`$5`/`$6`
/// the number of journal, output and dead records, `$7` the command
/// position. Journal: `$8` agent ids, `$9` envelopes. Outputs: `$10` agent
/// ids, `$11` seqs, `$12` codecs, `$13` payloads. Dead: `$14` source
/// offsets, `$15` keys, `$16` payloads, `$17` reasons, `$18` truncated
/// lengths, `$19`/`$20` the first index (0-based) and count of each
/// record's headers in `$21` names and `$22` values.
///
/// `p` updates the writer row only if its epoch is still `$3`; it holds the
/// row lock until the statement commits, so offsets are taken in commit
/// order. Every insert reads `p`'s `RETURNING` (the base offsets) and
/// inserts nothing if `p` returned no row. The final `SELECT` returns the
/// journal base offset, one row, or none if the writer was fenced; it also
/// notifies the outputs channel when outputs were written (`CASE` evaluates
/// `pg_notify` only then; an unreferenced `WITH` query would not run).
const COMMIT: &str = r#"
WITH p AS (
    UPDATE {s}.partitions
       SET journal_next = journal_next + $4::bigint,
           output_next = output_next + $5::bigint,
           dead_next = dead_next + $6::bigint,
           committed = $7::bigint
     WHERE agent_type = $1 AND partition = $2 AND epoch = $3::bigint
    RETURNING journal_next - $4::bigint AS jb, output_next - $5::bigint AS ob,
              dead_next - $6::bigint AS db
), j AS (
    INSERT INTO {s}.journal (agent_type, partition, "offset", agent_id, envelope)
    SELECT $1, $2, p.jb + u.ord - 1, u.agent_id, u.envelope
    FROM p, unnest($8::text[], $9::bytea[]) WITH ORDINALITY AS u(agent_id, envelope, ord)
), o AS (
    INSERT INTO {s}.outputs (agent_type, partition, "offset", agent_id, seq, codec, payload)
    SELECT $1, $2, p.ob + u.ord - 1, u.agent_id, u.seq, u.codec, u.payload
    FROM p, unnest($10::text[], $11::bigint[], $12::text[], $13::bytea[])
        WITH ORDINALITY AS u(agent_id, seq, codec, payload, ord)
), d AS (
    INSERT INTO {s}.dead (agent_type, partition, dead_offset, source_offset, key, payload,
                          header_names, header_values, reason, truncated)
    SELECT $1, $2, p.db + u.ord - 1, u.source_offset, u.key, u.payload,
           ($21::text[])[u.hs + 1 : u.hs + u.hc], ($22::bytea[])[u.hs + 1 : u.hs + u.hc],
           u.reason, u.truncated
    FROM p, unnest($14::bigint[], $15::bytea[], $16::bytea[], $17::text[], $18::bigint[],
                   $19::integer[], $20::integer[])
        WITH ORDINALITY AS u(source_offset, key, payload, reason, truncated, hs, hc, ord)
)
SELECT p.jb, CASE WHEN $5::bigint > 0 THEN pg_notify('truso_outputs', $1) END FROM p
"#;

/// The commands at or past each partition's cursor, at most `$4` per
/// partition. `$1` agent type, `$2` partitions, `$3` their cursors; a NULL
/// cursor starts at the partition's stored committed position (0 if none).
/// Columns as `SELECT_COMMANDS`, then the partition.
const POLL_COMMANDS: &str = r#"SELECT m."offset", m.key, m.payload, m.header_names,
            m.header_values, m.timestamp_ms, c.partition
     FROM unnest($2::integer[], $3::bigint[]) AS c(partition, next)
     JOIN {s}.partitions AS w ON w.agent_type = $1 AND w.partition = c.partition
     CROSS JOIN LATERAL (
         SELECT * FROM {s}.commands
         WHERE agent_type = $1 AND partition = c.partition
           AND "offset" >= COALESCE(c.next, w.committed, 0)
         ORDER BY "offset" LIMIT $4
     ) AS m
     ORDER BY c.partition, m."offset""#;

/// Inserts a member with a random id, holding nothing. `$1` agent type.
const JOIN: &str = "INSERT INTO {s}.members (agent_type, member_id, heartbeat_at, held) \
     VALUES ($1, gen_random_uuid()::text, now(), '{}') RETURNING member_id";

/// One heartbeat of member `$2` of agent type `$1`, holding partitions
/// `$3`, with liveness timeout `$4` ms; in one statement.
///
/// `me` upserts the member's row (re-creating it if it was deleted).
/// `gone` deletes the rows of other members dead for the liveness timeout,
/// skipping rows another statement has locked, so that it never waits. The
/// final `SELECT` returns this member and every other member whose
/// heartbeat is within the timeout, each with the partitions it holds, all
/// on the database clock (`now()`, the statement's start).
const HEARTBEAT: &str = r#"
WITH me AS (
    INSERT INTO {s}.members (agent_type, member_id, heartbeat_at, held)
    VALUES ($1, $2, now(), $3::integer[])
    ON CONFLICT (agent_type, member_id)
    DO UPDATE SET heartbeat_at = EXCLUDED.heartbeat_at, held = EXCLUDED.held
    RETURNING member_id, held
), gone AS (
    DELETE FROM {s}.members WHERE (agent_type, member_id) IN (
        SELECT agent_type, member_id FROM {s}.members
        WHERE agent_type = $1 AND member_id <> $2
          AND heartbeat_at < now() - $4::bigint * interval '1 millisecond'
        FOR UPDATE SKIP LOCKED)
)
SELECT member_id, held FROM me
UNION ALL
SELECT member_id, held FROM {s}.members
WHERE agent_type = $1 AND member_id <> $2
  AND heartbeat_at >= now() - $4::bigint * interval '1 millisecond'
"#;

/// Deletes one member's row. `$1` agent type, `$2` member id.
const LEAVE: &str = "DELETE FROM {s}.members WHERE agent_type = $1 AND member_id = $2";

/// Checks that `schema` is an identifier this crate may put into SQL:
/// `[a-z_][a-z0-9_]*`, at most 63 bytes.
pub(crate) fn validate_schema(schema: &str) -> Result<(), StorageError> {
    let mut chars = schema.chars();
    let first_ok = chars
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_');
    let rest_ok = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if first_ok && rest_ok && schema.len() <= MAX_IDENTIFIER_BYTES {
        Ok(())
    } else {
        Err(StorageError::Config(format!(
            "schema name {schema:?} must match [a-z_][a-z0-9_]* and be at most {MAX_IDENTIFIER_BYTES} bytes"
        )))
    }
}

/// One statement with the schema filled in.
#[derive(Clone)]
pub(crate) struct Stmt(Arc<str>);

impl Stmt {
    /// `template` with `{s}` replaced by the quoted, validated `schema`.
    fn new(template: &str, schema: &str) -> Stmt {
        Stmt(template.replace("{s}", &format!("\"{schema}\"")).into())
    }

    /// The statement, for `sqlx::query`.
    pub(crate) fn sql(&self) -> AssertSqlSafe<Arc<str>> {
        AssertSqlSafe(Arc::clone(&self.0))
    }
}

/// Every statement of the crate, for one schema.
pub(crate) struct Statements {
    /// The validated schema name.
    pub(crate) schema: String,
    pub(crate) create: Stmt,
    pub(crate) insert_agent_type: Stmt,
    pub(crate) select_partitions: Stmt,
    pub(crate) insert_partitions: Stmt,
    pub(crate) insert_heads: Stmt,
    pub(crate) send: Stmt,
    pub(crate) select_journal: Stmt,
    pub(crate) select_journal_next: Stmt,
    pub(crate) select_commands: Stmt,
    pub(crate) select_dead: Stmt,
    pub(crate) select_outputs: Stmt,
    pub(crate) select_outputs_after: Stmt,
    pub(crate) select_committed: Stmt,
    pub(crate) upsert_owner: Stmt,
    pub(crate) select_owners: Stmt,
    pub(crate) open: Stmt,
    pub(crate) commit: Stmt,
    pub(crate) poll_commands: Stmt,
    pub(crate) join: Stmt,
    pub(crate) heartbeat: Stmt,
    pub(crate) leave: Stmt,
}

impl Statements {
    /// The statements of `schema`, which must be valid ([`validate_schema`]).
    pub(crate) fn new(schema: &str) -> Result<Statements, StorageError> {
        validate_schema(schema)?;
        let s = |t| Stmt::new(t, schema);
        Ok(Statements {
            schema: schema.to_owned(),
            create: s(CREATE),
            insert_agent_type: s(INSERT_AGENT_TYPE),
            select_partitions: s(SELECT_PARTITIONS),
            insert_partitions: s(INSERT_PARTITIONS),
            insert_heads: s(INSERT_HEADS),
            send: s(SEND),
            select_journal: s(SELECT_JOURNAL),
            select_journal_next: s(SELECT_JOURNAL_NEXT),
            select_commands: s(SELECT_COMMANDS),
            select_dead: s(SELECT_DEAD),
            select_outputs: s(SELECT_OUTPUTS),
            select_outputs_after: s(SELECT_OUTPUTS_AFTER),
            select_committed: s(SELECT_COMMITTED),
            upsert_owner: s(UPSERT_OWNER),
            select_owners: s(SELECT_OWNERS),
            open: s(OPEN),
            commit: s(COMMIT),
            poll_commands: s(POLL_COMMANDS),
            join: s(JOIN),
            heartbeat: s(HEARTBEAT),
            leave: s(LEAVE),
        })
    }
}

/// Creates the schema and tables if absent and registers `agent_type` with
/// `partitions` partitions and their writer and counter rows, or checks
/// that its stored partition count is `partitions`.
///
/// The one transaction of the crate. Once every relation exists (checked
/// first, in autocommit), it runs no schema statement: `CREATE INDEX IF
/// NOT EXISTS` takes a `SHARE` lock on its table even when the index
/// exists, which would block every writer of outputs until the transaction
/// ends. What remains takes row locks only. An advisory lock on the schema
/// makes concurrent callers run one after another (concurrent `CREATE ...
/// IF NOT EXISTS` of one object can fail with a unique violation). The transaction ends the session if its
/// client stops for `liveness_timeout`, and a lock wait in it fails after
/// twice that, so that a waiter outlasts a stopped holder. A failed check
/// leaves nothing behind.
pub(crate) async fn ensure(db: &Db, agent_type: &str, partitions: i32) -> Result<(), StorageError> {
    if partitions <= 0 {
        return Err(StorageError::Config(format!(
            "agent type {agent_type}: partitions must be positive, got {partitions}"
        )));
    }
    let stmts = &db.stmts;
    let names: Vec<String> = RELATIONS
        .iter()
        .map(|r| format!("\"{}\".{r}", stmts.schema))
        .collect();
    let existing: i64 = sqlx::query_scalar(COUNT_EXISTING)
        .bind(&names)
        .fetch_one(&db.pool)
        .await
        .map_err(sql)?;
    let created = usize::try_from(existing).is_ok_and(|n| n == RELATIONS.len());

    let mut tx = db.pool.begin().await.map_err(sql)?;
    let ms = |d: Duration| d.as_millis().to_string();
    sqlx::query(TIMEOUTS)
        .bind(ms(db.liveness_timeout))
        .bind(ms(db.liveness_timeout.saturating_mul(2)))
        .execute(&mut *tx)
        .await
        .map_err(sql)?;
    sqlx::query(LOCK)
        .bind(format!("truso.ensure.{}", stmts.schema))
        .execute(&mut *tx)
        .await
        .map_err(sql)?;
    if !created {
        sqlx::raw_sql(stmts.create.sql())
            .execute(&mut *tx)
            .await
            .map_err(sql)?;
    }
    sqlx::query(stmts.insert_agent_type.sql())
        .bind(agent_type)
        .bind(partitions)
        .execute(&mut *tx)
        .await
        .map_err(sql)?;
    let found: i32 = sqlx::query(stmts.select_partitions.sql())
        .bind(agent_type)
        .fetch_one(&mut *tx)
        .await
        .and_then(|row| row.try_get(0))
        .map_err(sql)?;
    if found != partitions {
        return Err(StorageError::LayoutMismatch {
            object: format!("agent type {agent_type}"),
            setting: "partitions".into(),
            expected: partitions.to_string(),
            found: found.to_string(),
        });
    }
    for stmt in [&stmts.insert_partitions, &stmts.insert_heads] {
        sqlx::query(stmt.sql())
            .bind(agent_type)
            .bind(partitions)
            .execute(&mut *tx)
            .await
            .map_err(sql)?;
    }
    tx.commit().await.map_err(sql)
}

/// The partition count of `agent_type`; [`StorageError::Config`] if it has
/// not been set up.
pub(crate) async fn partition_count(
    pool: &PgPool,
    stmts: &Statements,
    agent_type: &str,
) -> Result<i32, StorageError> {
    let row = sqlx::query(stmts.select_partitions.sql())
        .bind(agent_type)
        .fetch_optional(pool)
        .await
        .map_err(sql)?;
    match row {
        Some(row) => row.try_get(0).map_err(sql),
        None => Err(StorageError::Config(format!(
            "agent type {agent_type} is not set up"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_names_are_validated() {
        for ok in ["truso", "_x", "a1_b2", &"a".repeat(63)] {
            assert!(validate_schema(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "1a",
            "Truso",
            "tru\"so",
            "a-b",
            "a;b",
            "a b",
            "zażółć",
            &"a".repeat(64),
        ] {
            assert!(
                matches!(validate_schema(bad), Err(StorageError::Config(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn only_the_quoted_schema_is_filled_in() {
        let s = Statements::new("my_schema").unwrap();
        assert!(s.send.0.contains("\"my_schema\".command_heads"));
        assert!(!s.send.0.contains("{s}"));
        assert!(!s.create.0.contains("{s}"));
    }
}
