//! PostgreSQL storage for Truso: [`PostgresStorage`], the implementation of
//! the `truso-storage` traits on one database schema.
//!
//! This is the only crate in the workspace that depends on `sqlx`; no `sqlx`
//! type appears in its public API. The record types and the error it uses
//! are those of `truso-storage`.
//!
//! How PostgreSQL meets the contracts (so far):
//!
//! - An agent type is a row of `agent_types` and, per partition, a writer
//!   row (`partitions`) and a counter row (`command_heads`); its records
//!   are rows of `commands`, `journal`, `outputs` and `dead`, keyed by
//!   (agent type, partition, offset). [`truso_storage::Storage::ensure`]
//!   creates the schema and tables in one transaction under an advisory
//!   lock.
//! - Every other statement that locks or modifies a row runs alone in
//!   autocommit mode: no client-held transaction exists that a paused node
//!   could keep open.
//! - A send is one statement: it increments the partition's counter row,
//!   which it holds locked until it commits, inserts the command at the
//!   returned offset with the database clock's time, and notifies
//!   [`COMMANDS_CHANNEL`]. Offsets of one partition are therefore stored in
//!   increasing order. Commands are never deleted.
//! - Readers are plain `SELECT`s and see only committed rows.
//!
//! The command source and partition writer are not implemented yet:
//! [`truso_storage::Storage::commands`] fails with
//! [`StorageError::Config`].

mod config;
mod error;
mod outputs;
mod owners;
mod reader;
mod schema;
mod sink;

use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use truso_storage::{
    BoxFuture, CommandSink, CommandSource, JournalRead, OutputSource, OwnerMap, Storage,
    StorageError,
};

pub use config::PostgresConfig;

use crate::error::sql;
use crate::outputs::PgOutputSource;
use crate::owners::PgOwners;
use crate::reader::PgReader;
use crate::schema::{Statements, ensure, partition_count};
use crate::sink::PgCommandSink;

/// How long a member stays alive without a heartbeat (default of
/// [`PostgresConfig::liveness_timeout`]).
pub const LIVENESS_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a waiting reader polls for new rows when no notification
/// wakes it earlier.
pub const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Most rows a poll reads per partition.
pub const POLL_BATCH: usize = 500;
/// Largest record stored by default ([`PostgresConfig::max_record_bytes`]): 16 MiB.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
/// `statement_timeout` of every connection.
pub const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);
/// Channel notified by each send, with payload `<agent_type>:<partition>`.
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
}

/// Storage on a PostgreSQL database, in one schema.
pub struct PostgresStorage {
    db: Arc<Db>,
}

impl PostgresStorage {
    /// Connects a pool of up to `cfg.max_connections` connections, opening
    /// one now to check the configuration.
    ///
    /// Each connection sets `application_name=truso` and `statement_timeout`
    /// to [`STATEMENT_TIMEOUT`]. A statement waits at most
    /// `cfg.liveness_timeout` for a connection. Fails with
    /// [`StorageError::Config`] if the schema name is invalid, the pool size
    /// is zero or the URL cannot be parsed, and with [`StorageError::Fatal`]
    /// if no connection can be opened within `cfg.liveness_timeout`. No
    /// error names the URL.
    pub async fn connect(cfg: PostgresConfig) -> Result<PostgresStorage, StorageError> {
        let stmts = Statements::new(&cfg.schema)?;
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
        let options = options
            .application_name(APPLICATION_NAME)
            .options([("statement_timeout", STATEMENT_TIMEOUT.as_millis())]);
        let pool = PgPoolOptions::new()
            .max_connections(cfg.max_connections)
            .acquire_timeout(cfg.liveness_timeout)
            .connect_with(options)
            .await
            .map_err(sql)?;
        Ok(PostgresStorage {
            db: Arc::new(Db {
                pool,
                stmts,
                max_record_bytes: cfg.max_record_bytes,
                liveness_timeout: cfg.liveness_timeout,
            }),
        })
    }
}

impl Storage for PostgresStorage {
    fn ensure<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(ensure(&self.db, agent_type, partitions))
    }

    fn partition_count<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<i32, StorageError>> {
        Box::pin(partition_count(&self.db.pool, &self.db.stmts, agent_type))
    }

    /// Not implemented yet: fails with [`StorageError::Config`].
    fn commands<'a>(
        &'a self,
        _agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn CommandSource>, StorageError>> {
        Box::pin(async { Err(StorageError::Config("not implemented".into())) })
    }

    /// Reads nothing until the first send; a send to an agent type not set
    /// up fails with [`StorageError::Config`].
    fn command_sink(&self, agent_type: &str) -> Result<Arc<dyn CommandSink>, StorageError> {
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

    fn outputs<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn OutputSource>, StorageError>> {
        Box::pin(async move {
            let partitions = partition_count(&self.db.pool, &self.db.stmts, agent_type).await?;
            let source = PgOutputSource::new(Arc::clone(&self.db), agent_type, partitions).await?;
            Ok(Box::new(source) as Box<dyn OutputSource>)
        })
    }

    /// [`PostgresConfig::max_record_bytes`].
    fn max_record_bytes(&self) -> usize {
        self.db.max_record_bytes
    }
}
