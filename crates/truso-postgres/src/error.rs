//! Mapping of client errors to storage errors.
//!
//! No error built here contains the database URL: the client's own error
//! text names neither the URL nor the password (a failed login reports the
//! user name only), and nothing here adds either.

use truso_storage::StorageError;

/// SQLSTATE `undefined_table`: a table of the schema does not exist.
const UNDEFINED_TABLE: &str = "42P01";
/// SQLSTATE `invalid_schema_name`: the schema does not exist.
const INVALID_SCHEMA_NAME: &str = "3F000";

/// SQLSTATE `character_not_in_repertoire`: a bound `text` value the
/// server cannot store; from Rust strings, only one holding U+0000.
const CHARACTER_NOT_IN_REPERTOIRE: &str = "22021";

/// SQLSTATE `transaction_timeout`: the server ended the session.
const TRANSACTION_TIMEOUT: &str = "25P04";

/// Whether `err` says that the schema or a table of it does not exist:
/// nothing was set up by [`truso_storage::Storage::ensure`].
pub(crate) fn not_set_up(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::Database(db)
        if matches!(db.code().as_deref(), Some(UNDEFINED_TABLE | INVALID_SCHEMA_NAME)))
}

/// Maps a client error by its kind and SQLSTATE, never by message text.
///
/// A missing schema or table is [`StorageError::Config`]: nothing was set
/// up by [`truso_storage::Storage::ensure`]. So is a `text` value holding
/// U+0000 (an agent type or header name, say), which PostgreSQL cannot
/// store and no retry changes. A failed connection, a pool timeout and
/// every other error is [`StorageError::Fatal`]. Nothing maps
/// to [`StorageError::Fenced`] here: fencing is decided by the rows a
/// statement updated, not by an error.
pub(crate) fn sql(err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db) = &err {
        let code = db.code();
        if not_set_up(&err) {
            return StorageError::Config(format!("storage is not set up: {}", db.message()));
        }
        if code.as_deref() == Some(CHARACTER_NOT_IN_REPERTOIRE) {
            return StorageError::Config(format!(
                "a name holds a character PostgreSQL text cannot store (U+0000): {}",
                db.message()
            ));
        }
        return StorageError::Fatal(format!(
            "database error {}: {}",
            code.as_deref().unwrap_or("?"),
            db.message()
        ));
    }
    StorageError::Fatal(err.to_string())
}

/// Maps an error of a statement that writes a unit of work
/// ([`truso_storage::PartitionWriter::commit`]).
///
/// An error the server reported for the statement means the statement, and
/// with it the autocommit transaction, failed as a whole: nothing was
/// written, and the unit of work can be aborted and retried
/// ([`StorageError::Abortable`]). The exceptions are SQLSTATE `25P04`
/// (`transaction_timeout`: the session was ended) and the classes `08`
/// (connection exception), `57P` (operator intervention: the session was
/// terminated, possibly after a local commit) and `XX` (internal error):
/// those, a lost connection, an I/O or protocol error and a pool timeout
/// leave the outcome unknown and are [`StorageError::Fatal`].
pub(crate) fn commit_error(err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db) = &err {
        let code = db.code().map(|c| c.into_owned()).unwrap_or_default();
        if !outcome_unknown(&code) {
            return StorageError::Abortable(format!("database error {code}: {}", db.message()));
        }
    }
    sql(err)
}

/// Maps an error of a statement that sends a command
/// ([`truso_storage::CommandSink`]) or reads what is stored
/// ([`truso_storage::JournalRead`], say). Never one of a unit of work: that is
/// [`commit_error`].
///
/// A database that cannot be reached for now is [`StorageError::Abortable`]:
/// another try may succeed. Unlike for a commit it does not matter that the
/// outcome is unknown, since a send is at least once and a read changes
/// nothing. Every other error is that of [`sql`].
pub(crate) fn reach_error(err: sqlx::Error) -> StorageError {
    match &err {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => StorageError::Abortable(err.to_string()),
        sqlx::Error::Database(db) if unreachable(&db.code().unwrap_or_default()) => {
            StorageError::Abortable(err.to_string())
        }
        _ => sql(err),
    }
}

/// Whether SQLSTATE `code` says that the server has ended the session or
/// takes none for now: class `08` (connection exception), `57P01` to `57P03`
/// (the server shuts down, has crashed or starts up) and `55000` (the
/// database does not accept connections; the statements that send and read
/// do nothing that raises it).
fn unreachable(code: &str) -> bool {
    code.starts_with("08") || ["57P01", "57P02", "57P03", "55000"].contains(&code)
}

/// Whether a commit that failed with SQLSTATE `code` may have committed or
/// lost its session (see [`commit_error`]).
fn outcome_unknown(code: &str) -> bool {
    code.is_empty()
        || code == TRANSACTION_TIMEOUT
        || code.starts_with("08")
        || code.starts_with("57P")
        || code.starts_with("XX")
}

/// The error of a row whose stored value cannot be what this crate wrote.
pub(crate) fn corrupt(what: impl std::fmt::Display) -> StorageError {
    StorageError::Fatal(format!("unexpected stored value: {what}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_and_pool_failures_are_fatal() {
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert!(matches!(sql(refused.into()), StorageError::Fatal(_)));
        assert!(matches!(
            sql(sqlx::Error::PoolTimedOut),
            StorageError::Fatal(_)
        ));
        assert!(matches!(
            sql(sqlx::Error::PoolClosed),
            StorageError::Fatal(_)
        ));
    }

    #[test]
    fn a_send_or_read_that_cannot_reach_the_database_is_abortable() {
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        for err in [reset.into(), sqlx::Error::PoolTimedOut] {
            assert!(matches!(reach_error(err), StorageError::Abortable(_)));
        }
        assert!(matches!(
            reach_error(sqlx::Error::PoolClosed),
            StorageError::Fatal(_)
        ));
        for code in ["08006", "57P01", "57P02", "57P03", "55000"] {
            assert!(unreachable(code), "{code}");
        }
        for code in ["", "22021", "28P01", "42P01", "57014", "57P04", "XX000"] {
            assert!(!unreachable(code), "{code}");
        }
    }

    #[test]
    fn a_commit_that_lost_its_connection_is_fatal() {
        let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert!(matches!(commit_error(reset.into()), StorageError::Fatal(_)));
        assert!(matches!(
            commit_error(sqlx::Error::PoolTimedOut),
            StorageError::Fatal(_)
        ));
    }

    #[test]
    fn only_codes_of_a_failed_statement_are_abortable() {
        for code in ["", "25P04", "08006", "57P01", "XX000"] {
            assert!(outcome_unknown(code), "{code}");
        }
        for code in ["23505", "57014", "40001", "55P03"] {
            assert!(!outcome_unknown(code), "{code}");
        }
    }
}
