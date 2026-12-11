//! Journal errors and their mapping from client errors.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};

/// Failure of a journal operation.
#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    /// A topic of the agent type exists with a setting other than the one
    /// [`crate::ensure_topics`] would create it with.
    #[error("topic {topic} has {setting}={found}, expected {expected}")]
    TopicMismatch {
        /// The topic.
        topic: String,
        /// The setting: `partitions` or a topic configuration key.
        setting: String,
        /// The value it would be created with.
        expected: String,
        /// The value found.
        found: String,
    },
    /// A record is larger than the client or the topic accepts; the open
    /// transaction must be aborted.
    #[error("record too large")]
    RecordTooLarge,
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
    // Too large: refused at send (the client's `message.max.bytes`), or by
    // the broker (the topic's `max.message.bytes`), which librdkafka reports
    // as an abortable transaction error carrying the produce error's code.
    let too_large = err.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageSizeTooLarge);
    if let KafkaError::Transaction(e) = &err {
        if too_large && e.txn_requires_abort() {
            return JournalError::RecordTooLarge;
        }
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
    } else if too_large {
        return JournalError::RecordTooLarge;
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
