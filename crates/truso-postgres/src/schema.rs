//! The tables, and every SQL statement of the crate.
//!
//! Statements are constants with placeholders: `{s}`, replaced by the
//! configured schema name (validated by [`validate_schema`], then quoted),
//! and `{commands}` and `{outputs}`, replaced by the constant channel names
//! [`COMMANDS_CHANNEL`] and [`OUTPUTS_CHANNEL`]. Every other value is a
//! bound parameter.

use std::sync::Arc;
use std::time::Duration;

use sqlx::{AssertSqlSafe, PgPool, Row};
use truso_storage::StorageError;

use crate::error::{not_set_up, reach_error, sql};
use crate::{COMMANDS_CHANNEL, Db, OUTPUTS_CHANNEL};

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
    watermark bigint,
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
CREATE INDEX IF NOT EXISTS commands_key ON {s}.commands (agent_type, partition, key);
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
    PRIMARY KEY (agent_type, member_id)
);
CREATE TABLE IF NOT EXISTS {s}.claims (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    member_id text,
    PRIMARY KEY (agent_type, partition)
);
CREATE TABLE IF NOT EXISTS {s}.keys (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    agent_id text NOT NULL,
    key_id text NOT NULL,
    key bytea NOT NULL,
    PRIMARY KEY (agent_type, partition, agent_id)
);
CREATE TABLE IF NOT EXISTS {s}.snapshots (
    agent_type text NOT NULL,
    partition integer NOT NULL,
    agent_id text NOT NULL,
    record bytea NOT NULL,
    PRIMARY KEY (agent_type, partition, agent_id)
);
CREATE TABLE IF NOT EXISTS {s}.layout (
    version integer NOT NULL
);
"#;

/// The version of the layout [`CREATE`] makes, stored in `layout` when the
/// schema is created and checked by every `ensure`. Raised whenever a
/// table changes; there is no migration (nothing has been released).
pub(crate) const LAYOUT_VERSION: i32 = 3;

/// Stores the layout version of a schema just created. `$1` version.
const INSERT_VERSION: &str =
    "INSERT INTO {s}.layout (version) SELECT $1 WHERE NOT EXISTS (SELECT 1 FROM {s}.layout)";

/// The stored layout version.
const SELECT_VERSION: &str = "SELECT max(version) FROM {s}.layout";

/// Whether the relation `$1` (a qualified name) exists.
const EXISTS: &str = "SELECT to_regclass($1) IS NOT NULL";

/// Sets, for the session, the `transaction_timeout` of `ensure`'s
/// transaction (`$1` ms; it applies from the next transaction on, which is
/// why it is set before `BEGIN`), and names the session `truso-ensure` in
/// `pg_stat_activity`: the only Truso session that runs a transaction of
/// more than one statement.
const SESSION_TRANSACTION_TIMEOUT: &str = "SELECT set_config('transaction_timeout', $1, false), \
     set_config('application_name', 'truso-ensure', false)";

/// Every relation [`CREATE`] makes, by name within the schema.
const RELATIONS: [&str; 15] = [
    "agent_types",
    "partitions",
    "command_heads",
    "commands",
    "commands_key",
    "journal",
    "outputs",
    "outputs_agent_seq",
    "dead",
    "owners",
    "members",
    "claims",
    "keys",
    "snapshots",
    "layout",
];

/// How many of the relations `$1` (qualified names) exist. `to_regclass`
/// looks a name up and returns NULL if there is none; run in autocommit,
/// outside `ensure`'s transaction.
const COUNT_EXISTING: &str =
    "SELECT count(*) FROM unnest($1::text[]) AS r(name) WHERE to_regclass(r.name) IS NOT NULL";

/// Bounds `ensure`'s transaction: the session is ended if it sits idle in
/// the transaction for `$1` ms (a stopped client), and a lock wait fails
/// after `$2` ms; a statement is cancelled after `$3` ms, above the lock
/// timeout, so that a lock wait ends by the lock timeout. All only for this
/// transaction (`is_local`).
const TIMEOUTS: &str = "SELECT set_config('idle_in_transaction_session_timeout', $1, true), \
     set_config('lock_timeout', $2, true), set_config('statement_timeout', $3, true)";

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

/// The membership claim row of each partition, unless present. `$1` name,
/// `$2` partitions.
const INSERT_CLAIMS: &str = "INSERT INTO {s}.claims (agent_type, partition, member_id) \
     SELECT $1, p, NULL FROM generate_series(0, $2 - 1) AS p \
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
SELECT cmd."offset", pg_notify('{commands}', $1 || ':' || $2::text) FROM cmd
"#;

/// One page of a partition's journal: the records with offsets in
/// `$3..$4`, at most `$5`. `$1` agent type, `$2` partition.
const SELECT_JOURNAL: &str = r#"SELECT "offset", envelope FROM {s}.journal
     WHERE agent_type = $1 AND partition = $2 AND "offset" >= $3 AND "offset" < $4
     ORDER BY "offset" LIMIT $5"#;

/// A partition's journal bounds: `journal_next`, and the lowest offset of
/// the journal rows still stored (NULL if none), read in one snapshot. The
/// subquery walks the journal's primary key `(agent_type, partition,
/// "offset")` from its low end. `$1` agent type, `$2` partition.
const SELECT_JOURNAL_BOUNDS: &str = r#"SELECT p.journal_next,
        (SELECT j."offset" FROM {s}.journal j
          WHERE j.agent_type = $1 AND j.partition = $2
          ORDER BY j."offset" LIMIT 1)
     FROM {s}.partitions p WHERE p.agent_type = $1 AND p.partition = $2"#;

/// The offset of the next journal record of a partition. `$1` agent type,
/// `$2` partition.
const SELECT_JOURNAL_NEXT: &str =
    "SELECT journal_next FROM {s}.partitions WHERE agent_type = $1 AND partition = $2";

/// One page of a partition's commands: those with offsets in `$3..$4`, at
/// most `$5`. `$1` agent type, `$2` partition.
const SELECT_COMMANDS: &str = r#"SELECT "offset", key, payload, header_names, header_values, timestamp_ms
     FROM {s}.commands
     WHERE agent_type = $1 AND partition = $2 AND "offset" >= $3 AND "offset" < $4
     ORDER BY "offset" LIMIT $5"#;

/// The offset of the next command sent to a partition. `$1` agent type,
/// `$2` partition.
const SELECT_COMMANDS_NEXT: &str =
    "SELECT next FROM {s}.command_heads WHERE agent_type = $1 AND partition = $2";

/// One page of a partition's dead letters: those with dead offsets in
/// `$3..$4`, at most `$5`. `$1` agent type, `$2` partition.
const SELECT_DEAD: &str = "SELECT partition, source_offset, key, payload, header_names, \
     header_values, reason, truncated, dead_offset FROM {s}.dead \
     WHERE agent_type = $1 AND partition = $2 AND dead_offset >= $3 AND dead_offset < $4 \
     ORDER BY dead_offset LIMIT $5";

/// The dead offset of the next dead letter of a partition. `$1` agent
/// type, `$2` partition.
const SELECT_DEAD_NEXT: &str =
    "SELECT dead_next FROM {s}.partitions WHERE agent_type = $1 AND partition = $2";

/// One page of a partition's outputs: those with offsets in `$3..$4`, at
/// most `$5`. `$1` agent type, `$2` partition.
const SELECT_OUTPUTS: &str = r#"SELECT partition, "offset", agent_id, seq, codec, payload
     FROM {s}.outputs
     WHERE agent_type = $1 AND partition = $2 AND "offset" >= $3 AND "offset" < $4
     ORDER BY "offset" LIMIT $5"#;

/// One page of an agent's outputs, by `outputs_agent_seq`: those after the
/// output with seq `$4` and offset `$5`, at most `$6`. `$1` agent type, `$2`
/// partition, `$3` agent id.
const SELECT_AGENT_OUTPUTS: &str = r#"SELECT partition, "offset", agent_id, seq, codec, payload
     FROM {s}.outputs
     WHERE agent_type = $1 AND partition = $2 AND agent_id = $3
       AND seq >= $4 AND (seq, "offset") > ($4, $5)
     ORDER BY seq, "offset" LIMIT $6"#;

/// The offset of the next output of a partition. `$1` agent type, `$2`
/// partition.
const SELECT_OUTPUTS_NEXT: &str =
    "SELECT output_next FROM {s}.partitions WHERE agent_type = $1 AND partition = $2";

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

/// The journal records at or past the position of each of many followers, at
/// most `$4` each. `$1` agent types, `$2` partitions, `$3` positions, one
/// element of each per follower; `slot` is the follower's place in them, from
/// 1, so two followers of one partition get their own rows.
const FOLLOW_JOURNALS: &str = r#"SELECT j."offset", j.envelope, f.slot
     FROM unnest($1::text[], $2::integer[], $3::bigint[])
          WITH ORDINALITY AS f(agent_type, partition, next, slot)
     CROSS JOIN LATERAL (
         SELECT "offset", envelope FROM {s}.journal
         WHERE agent_type = f.agent_type AND partition = f.partition AND "offset" >= f.next
         ORDER BY "offset" LIMIT $4
     ) AS j
     ORDER BY f.slot, j."offset""#;

/// As [`FOLLOW_JOURNALS`], for outputs.
const FOLLOW_OUTPUTS: &str = r#"SELECT o.partition, o."offset", o.agent_id, o.seq, o.codec, o.payload, f.slot
     FROM unnest($1::text[], $2::integer[], $3::bigint[])
          WITH ORDINALITY AS f(agent_type, partition, next, slot)
     CROSS JOIN LATERAL (
         SELECT * FROM {s}.outputs
         WHERE agent_type = f.agent_type AND partition = f.partition AND "offset" >= f.next
         ORDER BY "offset" LIMIT $4
     ) AS o
     ORDER BY f.slot, o."offset""#;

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

/// The committed keys of one partition. `$1` agent type, `$2` partition.
const SELECT_KEYS: &str =
    "SELECT agent_id, key_id, key FROM {s}.keys WHERE agent_type = $1 AND partition = $2";

/// The committed snapshots and watermark of one partition, in one
/// statement (one snapshot of the database, so the watermark is never newer
/// than the snapshots returned). `$1` agent type, `$2` partition. One row
/// per snapshot (agent id, record), with the watermark (NULL if none); one
/// row with NULL agent id and record if the partition has no snapshot; no
/// row if the partition is not set up.
const SELECT_SNAPSHOTS: &str = "SELECT s.agent_id, s.record, p.watermark FROM {s}.partitions p \
     LEFT JOIN {s}.snapshots s ON s.agent_type = p.agent_type AND s.partition = p.partition \
     WHERE p.agent_type = $1 AND p.partition = $2";

/// The watermark of one partition, NULL if none; no row if the partition is
/// not set up. `$1` agent type, `$2` partition.
const SELECT_WATERMARK: &str =
    "SELECT watermark FROM {s}.partitions WHERE agent_type = $1 AND partition = $2";

/// The first page of a partition's snapshots (agent id, record), at most
/// `$3`. `$1` agent type, `$2` partition.
///
/// Has no lower bound: the empty id is an agent id, and none is below it. A
/// statement of its own, so that [`SELECT_SNAPSHOTS_PAGE_AFTER`] needs no
/// `$3 IS NULL OR`, which would keep a generic plan from starting its index
/// scan at `$3`.
const SELECT_SNAPSHOTS_PAGE: &str = "SELECT agent_id, record FROM {s}.snapshots \
     WHERE agent_type = $1 AND partition = $2 ORDER BY agent_id LIMIT $3";

/// A later page: as [`SELECT_SNAPSHOTS_PAGE`], the agents after `$3`, at
/// most `$4`.
///
/// The comparison and the sort must use one collation, or a page passes
/// agents over. Both use the column's, the database's default, which is also
/// the primary key's, so that the key serves both.
const SELECT_SNAPSHOTS_PAGE_AFTER: &str = "SELECT agent_id, record FROM {s}.snapshots \
     WHERE agent_type = $1 AND partition = $2 AND agent_id > $3 ORDER BY agent_id LIMIT $4";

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
/// record's headers in `$21` names and `$22` values. Keys: `$23` agent ids,
/// `$24` key ids and `$25` keys to store (replacing an agent's key), `$26`
/// agent ids whose key to delete; the two lists name no agent twice, and
/// none in both. `$27` the keys (agent ids as bytes) whose commands of the
/// partition to blank: payload and headers emptied, row, offset, key and
/// timestamp kept; a row already blank is not rewritten. Snapshots: `$28`
/// agent ids and `$29` encoded records to store (replacing an agent's
/// snapshot; no agent twice), `$30` the watermark, NULL to leave the stored
/// one unchanged. Commands to append, to any agent type: `$31` agent types,
/// `$32` partitions, `$33` keys, `$34` payloads, `$35`/`$36` the first index
/// and count of each one's headers in `$21` and `$22`. `p` writes the
/// watermark with the rest of the writer row (a second update of that row
/// in one statement is not allowed).
///
/// `p` updates the writer row only if its epoch is still `$3`; it holds the
/// row lock until the statement commits, so offsets are taken in commit
/// order. Every insert, the key delete, the snapshot upsert and the command
/// blanking read `p` and change nothing if `p` returned no row; all of it
/// commits or fails with the statement, so a fenced or failed commit writes
/// no key, no snapshot and no watermark, and blanks no command. The final `SELECT` returns the
/// journal base offset, one row, or none if the writer was fenced; it also
/// notifies the outputs channel when outputs were written (`CASE` evaluates
/// `pg_notify` only then; an unreferenced `WITH` query would not run), and
/// the commands channel once per partition commands were appended to, with
/// the payload of `SEND`.
///
/// Commands: `t` counts them per target partition, `l` locks the targets'
/// counter rows, `h` takes their offsets as `SEND` does and `m` stores them,
/// those of one partition in append order. Two commits that send to the same
/// partitions must lock the counter rows in the same order, or they
/// deadlock; an `UPDATE` alone locks in the order its join yields, so `l`
/// locks first, sorted (`FOR UPDATE` locks after `ORDER BY`), and `h`
/// updates rows already locked. `l` reads `t`, which reads `p`, so a
/// commit holds its writer row before any counter row, and a fenced one
/// locks none. A command whose partition has no counter row has no `h` row;
/// `m` then divides by zero, which fails the statement: a command is never
/// dropped in silence, and the error, unlike a violated `NOT NULL`, does not
/// put the row into the server's log.
const COMMIT: &str = r#"
WITH p AS (
    UPDATE {s}.partitions
       SET journal_next = journal_next + $4::bigint,
           output_next = output_next + $5::bigint,
           dead_next = dead_next + $6::bigint,
           committed = $7::bigint,
           watermark = COALESCE($30::bigint, watermark)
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
), kp AS (
    INSERT INTO {s}.keys (agent_type, partition, agent_id, key_id, key)
    SELECT $1, $2, u.agent_id, u.key_id, u.key
    FROM p, unnest($23::text[], $24::text[], $25::bytea[]) AS u(agent_id, key_id, key)
    ON CONFLICT (agent_type, partition, agent_id)
    DO UPDATE SET key_id = EXCLUDED.key_id, key = EXCLUDED.key
), kd AS (
    DELETE FROM {s}.keys AS k USING p
    WHERE k.agent_type = $1 AND k.partition = $2 AND k.agent_id = ANY($26::text[])
), sp AS (
    INSERT INTO {s}.snapshots (agent_type, partition, agent_id, record)
    SELECT $1, $2, u.agent_id, u.record
    FROM p, unnest($28::text[], $29::bytea[]) AS u(agent_id, record)
    ON CONFLICT (agent_type, partition, agent_id)
    DO UPDATE SET record = EXCLUDED.record
), e AS (
    UPDATE {s}.commands AS c
       SET payload = ''::bytea, header_names = '{}', header_values = '{}'
      FROM p
     WHERE c.agent_type = $1 AND c.partition = $2 AND c.key = ANY($27::bytea[])
       AND (c.payload <> ''::bytea OR cardinality(c.header_names) > 0
            OR cardinality(c.header_values) > 0)
), t AS (
    SELECT u.agent_type, u.partition, count(*) AS n
    FROM p, unnest($31::text[], $32::integer[]) AS u(agent_type, partition)
    GROUP BY u.agent_type, u.partition
), l AS MATERIALIZED (
    SELECT c.agent_type, c.partition, t.n
    FROM t JOIN {s}.command_heads AS c
      ON c.agent_type = t.agent_type AND c.partition = t.partition
    ORDER BY c.agent_type, c.partition
    FOR UPDATE OF c
), h AS (
    UPDATE {s}.command_heads AS c SET next = c.next + l.n
      FROM l
     WHERE c.agent_type = l.agent_type AND c.partition = l.partition
    RETURNING c.agent_type, c.partition, c.next - l.n AS base
), m AS (
    INSERT INTO {s}.commands
        (agent_type, partition, "offset", key, payload, header_names, header_values, timestamp_ms)
    SELECT u.agent_type, u.partition,
           h.base + u.rank / (h.base IS NOT NULL)::integer,
           u.key, u.payload,
           ($21::text[])[u.hs + 1 : u.hs + u.hc], ($22::bytea[])[u.hs + 1 : u.hs + u.hc],
           floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
    FROM (
        SELECT c.*, row_number() OVER (PARTITION BY c.agent_type, c.partition ORDER BY c.ord) - 1
                    AS rank
        FROM p, unnest($31::text[], $32::integer[], $33::bytea[], $34::bytea[],
                       $35::integer[], $36::integer[])
            WITH ORDINALITY AS c(agent_type, partition, key, payload, hs, hc, ord)
    ) AS u
    LEFT JOIN h ON h.agent_type = u.agent_type AND h.partition = u.partition
)
SELECT p.jb, CASE WHEN $5::bigint > 0 THEN pg_notify('{outputs}', $1) END,
       (SELECT count(pg_notify('{commands}', h.agent_type || ':' || h.partition::text)) FROM h)
FROM p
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

/// Inserts a member with a random id. `$1` agent type.
const JOIN: &str = "INSERT INTO {s}.members (agent_type, member_id, heartbeat_at) \
     VALUES ($1, gen_random_uuid()::text, now()) RETURNING member_id";

/// One heartbeat of member `$2` of agent type `$1`, in one statement: `$3`
/// the partitions it keeps, `$4` the liveness timeout in ms, `$5` the
/// partitions it wants to gain. All times are the database clock (`now()`,
/// the statement's start); every sub-statement reads the snapshot taken
/// at the statement's start.
///
/// - `prev`: the member's row before this heartbeat.
/// - `me`: upserts the row (re-creating it if it was deleted).
/// - `gone`: deletes the rows of other members dead for the liveness
///   timeout, skipping rows another statement has locked, so that it never
///   waits on them. Their claims stay, and are free to take.
/// - `released`: frees the claims of this member not in `$3`.
/// - `claimed`: takes the claims in `$5` that are not this member's (no
///   row is changed twice in the statement) and are free: unclaimed, or
///   claimed by a member dead for the liveness timeout or without a row.
///   The claim rows are locked with `SKIP LOCKED`, and a locked row is
///   checked again in its newest version (READ COMMITTED): the holder
///   compared is the current one, and a row being claimed by another
///   statement right now is skipped. Each claim row has one holder at a
///   time. The holder's
///   liveness, however, is read from the `members` rows of this
///   statement's snapshot, which are not locked or checked again: a
///   member whose heartbeat commits concurrently, or that re-creates its
///   row after a leave, can look dead here, and its claim can be taken
///   while it is alive. It loses the partition at its next heartbeat (the
///   claim is no longer among `mine`), and the writer row's epoch keeps
///   the two from both committing meanwhile.
///
/// Returns one row: `stale`, whether the member's row was missing or its
/// last heartbeat older than the liveness timeout (the others may have
/// taken its claims); the live members' ids, this one included; and the
/// partitions this member holds a claim on afterwards (those of `$3` it
/// held, and those just claimed).
const HEARTBEAT: &str = r#"
WITH prev AS (
    SELECT heartbeat_at FROM {s}.members WHERE agent_type = $1 AND member_id = $2
), me AS (
    INSERT INTO {s}.members (agent_type, member_id, heartbeat_at)
    VALUES ($1, $2, now())
    ON CONFLICT (agent_type, member_id)
    DO UPDATE SET heartbeat_at = EXCLUDED.heartbeat_at
), gone AS (
    DELETE FROM {s}.members WHERE (agent_type, member_id) IN (
        SELECT agent_type, member_id FROM {s}.members
        WHERE agent_type = $1 AND member_id <> $2
          AND heartbeat_at < now() - $4::bigint * interval '1 millisecond'
        FOR UPDATE SKIP LOCKED)
), released AS (
    UPDATE {s}.claims SET member_id = NULL
    WHERE agent_type = $1 AND member_id = $2 AND partition <> ALL($3::integer[])
), claimed AS (
    UPDATE {s}.claims SET member_id = $2
    WHERE (agent_type, partition) IN (
        SELECT c.agent_type, c.partition FROM {s}.claims AS c
        WHERE c.agent_type = $1 AND c.partition = ANY($5::integer[])
          AND c.member_id IS DISTINCT FROM $2
          AND (c.member_id IS NULL
               OR NOT EXISTS (
                   SELECT 1 FROM {s}.members AS m
                   WHERE m.agent_type = $1 AND m.member_id = c.member_id
                     AND m.heartbeat_at >= now() - $4::bigint * interval '1 millisecond'))
        FOR UPDATE OF c SKIP LOCKED)
    RETURNING partition
)
SELECT
    NOT EXISTS (
        SELECT 1 FROM prev
        WHERE heartbeat_at >= now() - $4::bigint * interval '1 millisecond'
    ) AS stale,
    ARRAY(
        SELECT $2::text
        UNION
        SELECT member_id FROM {s}.members
        WHERE agent_type = $1 AND member_id <> $2
          AND heartbeat_at >= now() - $4::bigint * interval '1 millisecond'
    ) AS live,
    ARRAY(
        SELECT partition FROM {s}.claims
        WHERE agent_type = $1 AND member_id = $2 AND partition = ANY($3::integer[])
        UNION
        SELECT partition FROM claimed
    ) AS mine
"#;

/// Frees one member's claims and deletes its row, in one statement. `$1`
/// agent type, `$2` member id.
const LEAVE: &str = "WITH freed AS ( \
         UPDATE {s}.claims SET member_id = NULL WHERE agent_type = $1 AND member_id = $2) \
     DELETE FROM {s}.members WHERE agent_type = $1 AND member_id = $2";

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
    /// `template` with `{s}` replaced by the quoted, validated `schema`
    /// and the channel placeholders by the channel names.
    fn new(template: &str, schema: &str) -> Stmt {
        Stmt(
            template
                .replace("{s}", &format!("\"{schema}\""))
                .replace("{commands}", COMMANDS_CHANNEL)
                .replace("{outputs}", OUTPUTS_CHANNEL)
                .into(),
        )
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
    pub(crate) insert_claims: Stmt,
    pub(crate) send: Stmt,
    pub(crate) select_journal: Stmt,
    pub(crate) select_journal_bounds: Stmt,
    pub(crate) select_journal_next: Stmt,
    pub(crate) select_commands: Stmt,
    pub(crate) select_commands_next: Stmt,
    pub(crate) select_dead: Stmt,
    pub(crate) select_dead_next: Stmt,
    pub(crate) select_outputs: Stmt,
    pub(crate) select_outputs_next: Stmt,
    pub(crate) select_agent_outputs: Stmt,
    pub(crate) select_outputs_after: Stmt,
    pub(crate) follow_journals: Stmt,
    pub(crate) follow_outputs: Stmt,
    pub(crate) select_committed: Stmt,
    pub(crate) upsert_owner: Stmt,
    pub(crate) select_owners: Stmt,
    pub(crate) select_keys: Stmt,
    pub(crate) select_snapshots: Stmt,
    pub(crate) select_watermark: Stmt,
    pub(crate) select_snapshots_page: Stmt,
    pub(crate) select_snapshots_page_after: Stmt,
    pub(crate) open: Stmt,
    pub(crate) commit: Stmt,
    pub(crate) poll_commands: Stmt,
    pub(crate) join: Stmt,
    pub(crate) heartbeat: Stmt,
    pub(crate) leave: Stmt,
    pub(crate) insert_version: Stmt,
    pub(crate) select_version: Stmt,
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
            insert_claims: s(INSERT_CLAIMS),
            send: s(SEND),
            select_journal: s(SELECT_JOURNAL),
            select_journal_bounds: s(SELECT_JOURNAL_BOUNDS),
            select_journal_next: s(SELECT_JOURNAL_NEXT),
            select_commands: s(SELECT_COMMANDS),
            select_commands_next: s(SELECT_COMMANDS_NEXT),
            select_dead: s(SELECT_DEAD),
            select_dead_next: s(SELECT_DEAD_NEXT),
            select_outputs: s(SELECT_OUTPUTS),
            select_outputs_next: s(SELECT_OUTPUTS_NEXT),
            select_agent_outputs: s(SELECT_AGENT_OUTPUTS),
            select_outputs_after: s(SELECT_OUTPUTS_AFTER),
            follow_journals: s(FOLLOW_JOURNALS),
            follow_outputs: s(FOLLOW_OUTPUTS),
            select_committed: s(SELECT_COMMITTED),
            upsert_owner: s(UPSERT_OWNER),
            select_owners: s(SELECT_OWNERS),
            select_keys: s(SELECT_KEYS),
            select_snapshots: s(SELECT_SNAPSHOTS),
            select_watermark: s(SELECT_WATERMARK),
            select_snapshots_page: s(SELECT_SNAPSHOTS_PAGE),
            select_snapshots_page_after: s(SELECT_SNAPSHOTS_PAGE_AFTER),
            open: s(OPEN),
            commit: s(COMMIT),
            poll_commands: s(POLL_COMMANDS),
            join: s(JOIN),
            heartbeat: s(HEARTBEAT),
            leave: s(LEAVE),
            insert_version: s(INSERT_VERSION),
            select_version: s(SELECT_VERSION),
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
    let all_exist = |n: i64| usize::try_from(n).is_ok_and(|n| n == RELATIONS.len());

    // A connection of its own, closed afterwards: its session's
    // `transaction_timeout` is raised above the pool's for this
    // transaction (it must outlast the lock timeout, so that a waiter
    // outlasts a stalled holder), and the change must not reach the pool.
    let mut conn = db.pool.acquire().await.map_err(sql)?;
    conn.close_on_drop();
    let ms = |d: Duration| d.as_millis().to_string();
    sqlx::query(SESSION_TRANSACTION_TIMEOUT)
        .bind(ms(db.liveness_timeout.saturating_mul(3)))
        .execute(&mut *conn)
        .await
        .map_err(sql)?;
    let mut tx = sqlx::Connection::begin(&mut *conn).await.map_err(sql)?;
    sqlx::query(TIMEOUTS)
        .bind(ms(db.liveness_timeout))
        .bind(ms(db.liveness_timeout.saturating_mul(2)))
        .bind(ms(db.liveness_timeout.saturating_mul(3)))
        .execute(&mut *tx)
        .await
        .map_err(sql)?;
    sqlx::query(LOCK)
        .bind(format!("truso.ensure.{}", stmts.schema))
        .execute(&mut *tx)
        .await
        .map_err(sql)?;
    if !all_exist(existing) {
        // Again, under the lock: another caller may have created it.
        let existing: i64 = sqlx::query_scalar(COUNT_EXISTING)
            .bind(&names)
            .fetch_one(&mut *tx)
            .await
            .map_err(sql)?;
        if existing == 0 {
            sqlx::raw_sql(stmts.create.sql())
                .execute(&mut *tx)
                .await
                .map_err(sql)?;
            sqlx::query(stmts.insert_version.sql())
                .bind(LAYOUT_VERSION)
                .execute(&mut *tx)
                .await
                .map_err(sql)?;
        } else if !all_exist(existing) {
            // Some relations but not all: an older layout, which names its
            // version if it has a `layout` table (from before versioning
            // if not).
            let found = stored_version(&mut tx, stmts).await?;
            return Err(version_mismatch(&stmts.schema, &found));
        }
    }
    let version: Option<i32> = sqlx::query_scalar(stmts.select_version.sql())
        .fetch_one(&mut *tx)
        .await
        .map_err(sql)?;
    if version != Some(LAYOUT_VERSION) {
        let found = version.map_or_else(|| "none".to_owned(), |v| v.to_string());
        return Err(version_mismatch(&stmts.schema, &found));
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
    for stmt in [
        &stmts.insert_partitions,
        &stmts.insert_heads,
        &stmts.insert_claims,
    ] {
        sqlx::query(stmt.sql())
            .bind(agent_type)
            .bind(partitions)
            .execute(&mut *tx)
            .await
            .map_err(sql)?;
    }
    tx.commit().await.map_err(sql)
}

/// The version stored in the schema's `layout` table, or `none` if it has
/// none or no such table.
async fn stored_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    stmts: &Statements,
) -> Result<String, StorageError> {
    let has_layout: bool = sqlx::query_scalar(EXISTS)
        .bind(format!("\"{}\".layout", stmts.schema))
        .fetch_one(&mut **tx)
        .await
        .map_err(sql)?;
    if !has_layout {
        return Ok("none".to_owned());
    }
    let version: Option<i32> = sqlx::query_scalar(stmts.select_version.sql())
        .fetch_one(&mut **tx)
        .await
        .map_err(sql)?;
    Ok(version.map_or_else(|| "none".to_owned(), |v| v.to_string()))
}

/// The layout of `schema` is not [`LAYOUT_VERSION`].
fn version_mismatch(schema: &str, found: &str) -> StorageError {
    StorageError::LayoutMismatch {
        object: format!("schema {schema}"),
        setting: "version".into(),
        expected: LAYOUT_VERSION.to_string(),
        found: found.to_owned(),
    }
}

/// The partition count of `agent_type`; [`StorageError::Config`] if it has
/// not been set up.
pub(crate) async fn partition_count(
    pool: &PgPool,
    stmts: &Statements,
    agent_type: &str,
) -> Result<i32, StorageError> {
    select_partitions(pool, stmts, agent_type)
        .await
        .map_err(reach_error)?
        .ok_or_else(|| not_registered(agent_type))
}

/// The error for an `agent_type` that has not been set up.
pub(crate) fn not_registered(agent_type: &str) -> StorageError {
    StorageError::Config(format!("agent type {agent_type} is not set up"))
}

/// As [`partition_count`], but `None` if `agent_type` has not been set up,
/// also because the schema or its tables do not exist.
pub(crate) async fn find_partitions(
    pool: &PgPool,
    stmts: &Statements,
    agent_type: &str,
) -> Result<Option<i32>, StorageError> {
    match select_partitions(pool, stmts, agent_type).await {
        Err(e) if not_set_up(&e) => Ok(None),
        res => res.map_err(sql),
    }
}

/// The stored partition count of `agent_type`, if it is registered.
pub(crate) async fn select_partitions(
    pool: &PgPool,
    stmts: &Statements,
    agent_type: &str,
) -> Result<Option<i32>, sqlx::Error> {
    sqlx::query_scalar(stmts.select_partitions.sql())
        .bind(agent_type)
        .fetch_optional(pool)
        .await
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

    #[test]
    fn every_relation_of_layout_3_is_listed() {
        assert_eq!(LAYOUT_VERSION, 3);
        assert_eq!(RELATIONS.len(), 15);
        let create = Statements::new("x").unwrap().create.0;
        for r in RELATIONS {
            let qualified = format!("\"x\".{r} ");
            let named = format!(" {r} ON \"x\"");
            assert!(
                create.contains(&qualified) || create.contains(&named),
                "{r} is not created"
            );
        }
    }
}
