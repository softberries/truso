//! The error of every storage operation.

/// Failure of a storage operation.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// Something the agent type's storage consists of exists with a setting
    /// other than the one [`crate::Storage::ensure`] would create it with.
    #[error("{object} has {setting}={found}, expected {expected}")]
    LayoutMismatch {
        /// What has the setting: a topic, table or other storage object.
        object: String,
        /// The setting: `partitions` or a backend configuration key.
        setting: String,
        /// The value it would be created with.
        expected: String,
        /// The value found.
        found: String,
    },
    /// A record is larger than the backend accepts; the open unit of work
    /// must be aborted.
    #[error("record too large")]
    RecordTooLarge,
    /// A newer writer of the same partition took over; this writer must stop
    /// and must not retry.
    #[error("writer fenced by a newer instance")]
    Fenced,
    /// From a writer: the open unit of work failed and must be aborted; the
    /// writer stays usable. From a send or a read: the backend could not be
    /// reached for now, and another try may succeed. Such a send may have
    /// stored its command.
    #[error("abortable storage error: {0}")]
    Abortable(String),
    /// Any other failure.
    #[error("storage error: {0}")]
    Fatal(String),
    /// Invalid or missing configuration.
    #[error("configuration error: {0}")]
    Config(String),
}
