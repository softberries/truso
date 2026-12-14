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

/// Maps a client error by its kind and SQLSTATE, never by message text.
///
/// A missing schema or table is [`StorageError::Config`]: nothing was set
/// up by [`truso_storage::Storage::ensure`]. A failed connection, a pool
/// timeout and every other error is [`StorageError::Fatal`]. Nothing maps
/// to [`StorageError::Fenced`] here: fencing is decided by the rows a
/// statement updated, not by an error.
pub(crate) fn sql(err: sqlx::Error) -> StorageError {
    if let sqlx::Error::Database(db) = &err {
        let code = db.code();
        if matches!(code.as_deref(), Some(UNDEFINED_TABLE | INVALID_SCHEMA_NAME)) {
            return StorageError::Config(format!("storage is not set up: {}", db.message()));
        }
        return StorageError::Fatal(format!(
            "database error {}: {}",
            code.as_deref().unwrap_or("?"),
            db.message()
        ));
    }
    StorageError::Fatal(err.to_string())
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
}
