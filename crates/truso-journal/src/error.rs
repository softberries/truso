//! Journal errors and their mapping from client errors.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};

/// Failure of a journal operation.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// A topic of the agent type exists with a different partition count.
    #[error("topic {topic} has {actual} partitions, expected {expected}")]
    PartitionMismatch {
        /// The topic.
        topic: String,
        /// Partition count asked for.
        expected: i32,
        /// Partition count found.
        actual: i32,
    },
    /// A newer writer with the same `transactional.id` took over; this writer
    /// must stop and must not retry.
    #[error("producer fenced by a newer instance")]
    Fenced,
    /// The open transaction failed and must be aborted; the writer stays usable.
    #[error("abortable transaction error: {0}")]
    Abortable(String),
    /// Any other failure.
    #[error("kafka error: {0}")]
    Fatal(String),
    /// Invalid or missing configuration.
    #[error("configuration error: {0}")]
    Config(String),
}

/// Maps a client error using the client's own flags and codes, never message text.
pub(crate) fn kafka(err: KafkaError) -> JournalError {
    if err.rdkafka_error_code() == Some(RDKafkaErrorCode::Fenced) {
        return JournalError::Fenced;
    }
    if let KafkaError::Transaction(e) = &err {
        let fencing = matches!(
            e.code(),
            RDKafkaErrorCode::ProducerFenced | RDKafkaErrorCode::InvalidProducerEpoch
        );
        if e.is_fatal() && fencing {
            return JournalError::Fenced;
        }
        if e.txn_requires_abort() {
            return JournalError::Abortable(e.to_string());
        }
    }
    JournalError::Fatal(err.to_string())
}

/// Runs a blocking client call off the async executor.
pub(crate) async fn blocking<T, F>(f: F) -> Result<T, JournalError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, JournalError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| JournalError::Fatal(format!("blocking task failed: {e}")))?
}
