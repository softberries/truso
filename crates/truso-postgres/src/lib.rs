//! PostgreSQL storage for Truso: [`PostgresStorage`], the implementation of
//! the `truso-storage` traits on one database schema.
//!
//! This is the only crate in the workspace that depends on `sqlx`; no `sqlx`
//! type appears in its public API. The record types and the error it uses
//! are those of `truso-storage`.
//!
//! How PostgreSQL meets the contracts:
//!
//! - An agent type is a row of `agent_types` and, per partition, a writer
//!   row (`partitions`) and a counter row (`command_heads`); its records
//!   are rows of `commands`, `journal`, `outputs` and `dead`, keyed by
//!   (agent type, partition, offset). [`truso_storage::Storage::ensure`]
//!   creates the schema and tables in one transaction under an advisory
//!   lock, and stores the layout version (`layout`); a schema of another
//!   version is a [`StorageError::LayoutMismatch`]. There is no migration.
//! - Every other statement that locks or modifies a row runs alone in
//!   autocommit mode, at READ COMMITTED, with `synchronous_commit = on`
//!   (both pinned per connection, so a commit that returned is durable): no
//!   client-held transaction exists that a paused node could keep open.
//!   Every connection sets `transaction_timeout` to the liveness timeout,
//!   so a client stopped in the middle of a statement (even between
//!   `Execute` and `Sync`) holds no lock past it, and `statement_timeout`
//!   below it, so a statement that runs long fails before its session is
//!   ended.
//! - A send is one statement: it increments the partition's counter row,
//!   which it holds locked until it commits, inserts the command at the
//!   returned offset with the database clock's time, and notifies
//!   [`COMMANDS_CHANNEL`]. Offsets of one partition are therefore stored in
//!   increasing order. Commands are never deleted; erasing an agent's
//!   commands empties their payload and headers and keeps the rows.
//! - Readers are plain `SELECT`s and see only committed rows.
//! - Opening a partition is one statement that increments the epoch of its
//!   writer row and returns the committed command position. A commit is
//!   one statement that updates the writer row only if the epoch is still
//!   the writer's, and inserts the unit's journal, output and dead records
//!   at offsets taken from that row only if it did: a writer whose epoch
//!   moved is [`StorageError::Fenced`] and writes nothing. The same
//!   statement stores and deletes the unit's agent keys (`keys`, one row
//!   per agent of a partition) and blanks the commands
//!   [`truso_storage::PartitionWriter::erase_commands`] names, so these
//!   commit or vanish with the records.
//! - The same statement stores the commands
//!   [`truso_storage::PartitionWriter::append_command`] added, as a send
//!   does: it takes the counter rows of their partitions, always in the
//!   same order, so that commits sending to each other's partitions cannot
//!   deadlock, and notifies [`COMMANDS_CHANNEL`] once per partition. A
//!   command for a partition that is not set up fails the whole commit
//!   ([`StorageError::Abortable`]).
//! - Membership is a row per command source, heartbeated by a background
//!   task on the database clock; partitions are shared out round-robin over
//!   the sorted live member ids, and a partition is gained by taking its
//!   claim row (`claims`) in the heartbeat statement, from no member that
//!   looks alive in that statement's snapshot. A live member can look dead
//!   there (its row missing or older than the liveness timeout in the
//!   snapshot while it heartbeats concurrently, or re-creates its row after
//!   a leave), so a claim can be taken from a live member. That heals by
//!   itself: the member loses the partition at its next heartbeat, whose
//!   claims no longer include it. Membership is liveness only: two sources
//!   that briefly both believe they hold a partition cannot both commit,
//!   since only the writer of the latest epoch can.
//! - Command sources poll the assigned partitions' commands from per-
//!   partition cursors and are woken early by [`COMMANDS_CHANNEL`].
//! - The followers of one storage instance
//!   ([`truso_storage::Storage::follow_journal`],
//!   [`truso_storage::Storage::follow_outputs`]) are served by one task that
//!   polls every 20 ms, with one statement for all followed journal
//!   partitions and one for all followed outputs partitions, on one pooled
//!   connection at a time. A failed statement is reported to every follower
//!   it read for and ends none.

mod config;
mod error;
mod follow;
mod keys;
mod listen;
mod members;
mod outputs;
mod owners;
mod reader;
mod schema;
mod sink;
mod snapshots;
mod source;
mod writer;

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use truso_storage::{
    BoxFuture, CommandSink, CommandSource, FollowFrom, JournalFollow, JournalRead, KeyRead,
    OutputFollow, OutputSource, OwnerMap, SnapshotRead, Storage, StorageError, check_agent_type,
};

pub use config::PostgresConfig;

use crate::error::sql;
use crate::follow::Followers;
use crate::keys::PgKeys;
use crate::outputs::PgOutputSource;
use crate::owners::PgOwners;
use crate::reader::PgReader;
use crate::schema::{Statements, ensure, find_partitions, partition_count};
use crate::sink::PgCommandSink;
use crate::snapshots::PgSnapshots;
use crate::source::PgCommandSource;

/// How often a command source's member heartbeats (default of
/// [`PostgresConfig::heartbeat_interval`]).
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
/// How long a member stays alive without a heartbeat (default of
/// [`PostgresConfig::liveness_timeout`]).
pub const LIVENESS_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a command source may go without a call of `next` before it
/// leaves (default of [`PostgresConfig::max_poll_gap`]).
pub const MAX_POLL_GAP: Duration = Duration::from_secs(5 * 60);
/// How often a waiting reader polls for new rows when no notification
/// wakes it earlier (default of [`PostgresConfig::poll_interval`]).
pub const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Most rows a poll reads per partition.
pub const POLL_BATCH: usize = 500;
/// Largest record stored by default ([`PostgresConfig::max_record_bytes`]): 16 MiB.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
/// Shortest [`PostgresConfig::liveness_timeout`] accepted: 100 ms. The
/// statement timeout is nine tenths of the liveness timeout in whole
/// milliseconds, and PostgreSQL takes a `statement_timeout` of 0 as no
/// timeout; at this floor it is 90 ms.
pub const MIN_LIVENESS_TIMEOUT: Duration = Duration::from_millis(100);
/// Upper bound of the `statement_timeout` of every pooled connection. The
/// value in effect is the lower of this and nine tenths of
/// [`PostgresConfig::liveness_timeout`]: 9 s with the default liveness
/// timeout of 10 s, so this bound applies only to liveness timeouts above
/// 33.3 s.
pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
/// Channel notified by each send, and by each commit for every partition it
/// appended commands to, with payload `<agent_type>:<partition>`.
pub const COMMANDS_CHANNEL: &str = "truso_commands";
/// Channel on which output sources wait for new outputs.
pub const OUTPUTS_CHANNEL: &str = "truso_outputs";

/// `application_name` of every connection.
const APPLICATION_NAME: &str = "truso";

/// What every part of one storage instance shares.
pub(crate) struct Db {
    pub(crate) pool: PgPool,
    pub(crate) stmts: Statements,
    pub(crate) max_record_bytes: usize,
    /// [`PostgresConfig::liveness_timeout`].
    pub(crate) liveness_timeout: Duration,
    /// [`PostgresConfig::heartbeat_interval`].
    pub(crate) heartbeat_interval: Duration,
    /// [`PostgresConfig::max_poll_gap`].
    pub(crate) max_poll_gap: Duration,
    /// [`PostgresConfig::poll_interval`].
    pub(crate) poll_interval: Duration,
}

/// Storage on a PostgreSQL database, in one schema.
pub struct PostgresStorage {
    db: Arc<Db>,
    followers: Arc<Followers>,
}

impl PostgresStorage {
    /// Connects a pool of up to `cfg.max_connections` connections, opening
    /// one now to check the configuration.
    ///
    /// Each connection sets `application_name=truso`,
    /// `default_transaction_isolation` to `read committed` and
    /// `synchronous_commit` to `on` (whatever the database's or role's
    /// default), `statement_timeout` to the lower of
    /// [`STATEMENT_TIMEOUT`] and nine tenths of `cfg.liveness_timeout`, and
    /// `transaction_timeout` to `cfg.liveness_timeout`: the server ends a
    /// session whose transaction, an implicit one of a single statement
    /// included, lasts longer, so a client stopped mid-statement (even
    /// between `Execute` and `Sync`) holds no row lock past the liveness
    /// timeout. A statement that merely runs long is cancelled first, by
    /// the statement timeout, so that it fails as a statement rather than
    /// ending the session. Requires PostgreSQL 17 or later
    /// ([`StorageError::Config`] otherwise). A statement waits at most
    /// `cfg.liveness_timeout` for a connection. Fails with
    /// [`StorageError::Config`] if the schema name is invalid, the pool size
    /// or a duration is zero or the URL cannot be parsed, and with [`StorageError::Fatal`]
    /// if no connection can be opened within `cfg.liveness_timeout`. No
    /// error names the URL.
    pub async fn connect(cfg: PostgresConfig) -> Result<PostgresStorage, StorageError> {
        let (pool_options, options, stmts) = pool_options(&cfg)?;
        let pool = pool_options
            .connect_with(options)
            .await
            .map_err(connect_error)?;
        Ok(PostgresStorage::with_pool(pool, stmts, &cfg))
    }

    /// As [`PostgresStorage::connect`], but opens no connection now: the
    /// first operation that needs one does, and fails then if the server
    /// cannot be reached or is older than PostgreSQL 17. For callers that
    /// cannot wait here, such as test fixtures handing out storage
    /// instances synchronously. Fails at once, as `connect` does, on an
    /// invalid configuration.
    ///
    /// # Panics
    ///
    /// If called outside a Tokio runtime: the pool spawns its maintenance
    /// task here.
    pub fn connect_lazy(cfg: PostgresConfig) -> Result<PostgresStorage, StorageError> {
        let (pool_options, options, stmts) = pool_options(&cfg)?;
        let pool = pool_options.connect_lazy_with(options);
        Ok(PostgresStorage::with_pool(pool, stmts, &cfg))
    }

    /// The storage of `pool` and the schema's `stmts`, configured by `cfg`.
    fn with_pool(pool: PgPool, stmts: Statements, cfg: &PostgresConfig) -> PostgresStorage {
        let db = Arc::new(Db {
            pool,
            stmts,
            max_record_bytes: cfg.max_record_bytes,
            liveness_timeout: cfg.liveness_timeout,
            heartbeat_interval: cfg.heartbeat_interval,
            max_poll_gap: cfg.max_poll_gap,
            poll_interval: cfg.poll_interval,
        });
        PostgresStorage {
            followers: Arc::new(Followers::new(Arc::clone(&db))),
            db,
        }
    }
}

/// The pool settings, the per-connection settings (see
/// [`PostgresStorage::connect`]) and the statements of `cfg`, after checking
/// it. No error names the URL.
fn pool_options(
    cfg: &PostgresConfig,
) -> Result<(PgPoolOptions, PgConnectOptions, Statements), StorageError> {
    let stmts = Statements::new(&cfg.schema)?;
    cfg.validate()?;
    if cfg.max_connections == 0 {
        return Err(StorageError::Config(
            "max_connections must be positive".into(),
        ));
    }
    // The parse error is not passed on: the URL is never echoed.
    let options: PgConnectOptions = cfg
        .url
        .parse()
        .map_err(|_| StorageError::Config("the database URL is not valid".into()))?;
    let options = options.application_name(APPLICATION_NAME).options([
        (
            "statement_timeout",
            statement_timeout(cfg.liveness_timeout)
                .as_millis()
                .to_string(),
        ),
        (
            "transaction_timeout",
            cfg.liveness_timeout.as_millis().to_string(),
        ),
        // Fencing and claiming rely on READ COMMITTED's re-check of a row
        // after a lock wait; a database or role default of REPEATABLE READ
        // or SERIALIZABLE would fail concurrent statements with 40001.
        ("default_transaction_isolation", "read committed".to_owned()),
        // A commit acknowledged to the runner must survive a server crash:
        // its effects are handed off once it returns. A database or role
        // default of `off` (or `local`) would acknowledge before the WAL
        // is flushed.
        ("synchronous_commit", "on".to_owned()),
    ]);
    let pool_options = PgPoolOptions::new()
        .max_connections(cfg.max_connections)
        .acquire_timeout(cfg.liveness_timeout);
    Ok((pool_options, options, stmts))
}

/// The `statement_timeout` of every pooled connection: the lower of
/// [`STATEMENT_TIMEOUT`] and nine tenths of `liveness_timeout`, so that a
/// statement that runs too long is cancelled (SQLSTATE `57014`, a failed
/// statement) before `transaction_timeout` (the liveness timeout) would end
/// its session (`25P04`, an unknown outcome).
fn statement_timeout(liveness_timeout: Duration) -> Duration {
    STATEMENT_TIMEOUT.min(liveness_timeout * 9 / 10)
}

/// SQLSTATE `undefined_object`: at connect, a startup parameter the server
/// does not know; of ours, only `transaction_timeout` (PostgreSQL 17+) can be.
const UNDEFINED_OBJECT: &str = "42704";

/// Maps an error of opening the pool: a server that does not know
/// `transaction_timeout` is [`StorageError::Config`], naming the minimum
/// version; everything else as [`sql`].
fn connect_error(err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db) = &err
        && db.code().as_deref() == Some(UNDEFINED_OBJECT)
    {
        return StorageError::Config(format!(
            "PostgreSQL 17 or later is required (transaction_timeout): {}",
            db.message()
        ));
    }
    sql(err)
}

impl Storage for PostgresStorage {
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            ensure(&self.db, agent_type, partitions).await
        })
    }

    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            partition_count(&self.db.pool, &self.db.stmts, agent_type).await
        })
    }

    /// `None` too if the schema or its tables do not exist yet.
    fn find_partitions<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Option<i32>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            find_partitions(&self.db.pool, &self.db.stmts, agent_type).await
        })
    }

    /// Joins as a new member (a row of `members` with a random id, kept
    /// alive by a heartbeat every [`PostgresConfig::heartbeat_interval`])
    /// and opens a listener connection of its own. Fails with
    /// [`StorageError::Config`] if the agent type is not set up.
    ///
    /// The member is dropped by the other members when its heartbeat is
    /// older than [`PostgresConfig::liveness_timeout`] on the database
    /// clock. It leaves, and its partitions are revoked, when
    /// [`CommandSource::next`] has not been called for
    /// [`PostgresConfig::max_poll_gap`]; it joins again at the next call.
    /// [`CommandSource::close`] deletes the row and frees its claims, and
    /// returns once that is done, or once it has failed: it waits at most
    /// about twice the liveness timeout, also with the database down (the
    /// row then ages out). Without it, the row is deleted after the
    /// source and its writers are dropped, by a task that is not waited
    /// for (if the process exits first, the row ages out).
    fn commands<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let partitions = partition_count(&self.db.pool, &self.db.stmts, agent_type).await?;
            let source = PgCommandSource::new(Arc::clone(&self.db), agent_type, partitions).await?;
            Ok(Box::new(source) as Box<dyn CommandSource>)
        })
    }

    /// Reads nothing until the first send; a send to an agent type not set
    /// up fails with [`StorageError::Config`].
    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
        check_agent_type(agent_type)?;
        Ok(Arc::new(PgCommandSink::new(
            Arc::clone(&self.db),
            agent_type,
        )))
    }

    fn reader(&self) -> Arc<dyn JournalRead> {
        Arc::new(PgReader {
            db: Arc::clone(&self.db),
        })
    }

    fn owners(&self) -> Arc<dyn OwnerMap> {
        Arc::new(PgOwners {
            db: Arc::clone(&self.db),
        })
    }

    fn keys(&self) -> Arc<dyn KeyRead> {
        Arc::new(PgKeys {
            db: Arc::clone(&self.db),
        })
    }

    fn snapshots(&self) -> Arc<dyn SnapshotRead> {
        Arc::new(PgSnapshots {
            db: Arc::clone(&self.db),
        })
    }

    fn outputs<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let partitions = partition_count(&self.db.pool, &self.db.stmts, agent_type).await?;
            let source = PgOutputSource::new(Arc::clone(&self.db), agent_type, partitions).await?;
            Ok(Box::new(source) as Box<dyn OutputSource>)
        })
    }

    /// Served by the instance's one poll task, which runs on the Tokio
    /// runtime of the call that started it. An offset past the partition's
    /// end is waited for.
    fn follow_journal<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn JournalFollow>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let follower = self.followers.journal(agent_type, partition, from).await?;
            Ok(Box::new(follower) as Box<dyn JournalFollow>)
        })
    }

    /// As [`Storage::follow_journal`] here.
    fn follow_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from: FollowFrom,
    ) -> BoxFuture<'a, Result<Box<dyn OutputFollow>, StorageError>> {
        Box::pin(async move {
            check_agent_type(agent_type)?;
            let follower = self.followers.outputs(agent_type, partition, from).await?;
            Ok(Box::new(follower) as Box<dyn OutputFollow>)
        })
    }

    /// [`PostgresConfig::max_record_bytes`].
    fn max_record_bytes(&self) -> usize {
        self.db.max_record_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A configuration of a server nothing listens on, with a short
    /// liveness timeout, so a connection attempt fails quickly.
    fn unreachable() -> PostgresConfig {
        PostgresConfig {
            liveness_timeout: Duration::from_millis(500),
            heartbeat_interval: Duration::from_millis(100),
            ..PostgresConfig::new("postgres://u:hunter2@127.0.0.1:1/db")
        }
    }

    #[test]
    fn statement_timeout_is_below_the_liveness_timeout() {
        for (liveness, statement) in [
            (Duration::from_secs(10), Duration::from_secs(9)),
            (Duration::from_secs(1), Duration::from_millis(900)),
            (Duration::from_secs(60), STATEMENT_TIMEOUT),
            (MIN_LIVENESS_TIMEOUT, Duration::from_millis(90)),
        ] {
            assert_eq!(statement_timeout(liveness), statement, "{liveness:?}");
        }
    }

    #[tokio::test]
    async fn connect_lazy_opens_no_connection_until_used() {
        let storage = PostgresStorage::connect_lazy(unreachable()).expect("no connection yet");
        match storage.partition_count("t").await {
            Err(StorageError::Abortable(msg)) => assert!(!msg.contains("hunter2"), "{msg}"),
            other => panic!("expected an Abortable error at first use, got {other:?}"),
        }
        assert!(matches!(
            PostgresStorage::connect(unreachable()).await,
            Err(StorageError::Fatal(_))
        ));
    }

    #[tokio::test]
    async fn connect_lazy_checks_the_configuration_at_once() {
        for cfg in [
            PostgresConfig {
                schema: "Bad-Schema".into(),
                ..unreachable()
            },
            PostgresConfig {
                liveness_timeout: Duration::ZERO,
                ..unreachable()
            },
            PostgresConfig {
                max_connections: 0,
                ..unreachable()
            },
            PostgresConfig::new("postgres://u:hunter2@h:port/db"),
        ] {
            match PostgresStorage::connect_lazy(cfg) {
                Err(StorageError::Config(msg)) => assert!(!msg.contains("hunter2"), "{msg}"),
                Err(e) => panic!("expected a Config error, got {e:?}"),
                Ok(_) => panic!("expected a Config error"),
            }
        }
    }
}
