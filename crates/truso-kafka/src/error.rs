//! Mapping of client errors to storage errors.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use truso_storage::StorageError;

/// Maps a client error using the client's own flags and codes, never message text.
pub(crate) fn kafka(err: KafkaError) -> StorageError {
    if err.rdkafka_error_code() == Some(RDKafkaErrorCode::Fenced) {
        return StorageError::Fenced;
    }
    // Too large: refused at send (the client's `message.max.bytes`), or by
    // the broker (the topic's `max.message.bytes`), which librdkafka reports
    // as an abortable transaction error carrying the produce error's code.
    let too_large = err.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageSizeTooLarge);
    if let KafkaError::Transaction(e) = &err {
        if too_large && e.txn_requires_abort() {
            return StorageError::RecordTooLarge;
        }
        let fencing = matches!(
            e.code(),
            RDKafkaErrorCode::ProducerFenced | RDKafkaErrorCode::InvalidProducerEpoch
        );
        if e.is_fatal() && fencing {
            return StorageError::Fenced;
        }
        if e.txn_requires_abort() {
            return StorageError::Abortable(e.to_string());
        }
    } else if too_large {
        return StorageError::RecordTooLarge;
    }
    StorageError::Fatal(err.to_string())
}

/// Runs a blocking client call off the async executor.
pub(crate) async fn blocking<T, F>(f: F) -> Result<T, StorageError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, StorageError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| StorageError::Fatal(format!("blocking task failed: {e}")))?
}
