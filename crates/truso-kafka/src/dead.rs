//! Encoding of dead-lettered records on the dead-letter topic.

use rdkafka::Message;
use rdkafka::message::{BorrowedMessage, Headers};
use truso_storage::{DeadReason, DeadRecord, StorageError, headers};

/// The value of the [`headers::DEAD_SOURCE`] header of `rec`:
/// `<commands topic>:<partition>:<offset>`.
pub(crate) fn dead_source(rec: &DeadRecord, commands_topic: &str) -> String {
    format!("{commands_topic}:{}:{}", rec.partition, rec.offset)
}

/// A commands record as received, with `reason`.
pub(crate) fn dead_from_message(m: &BorrowedMessage<'_>, reason: DeadReason) -> DeadRecord {
    DeadRecord {
        partition: m.partition(),
        offset: m.offset(),
        key: m.key().map(<[u8]>::to_vec),
        payload: m.payload().unwrap_or_default().to_vec(),
        headers: raw_headers(m),
        reason,
        truncated: None,
    }
}

/// Every header of `m`, in order; a header with no value gets an empty one.
pub(crate) fn raw_headers(m: &BorrowedMessage<'_>) -> Vec<(String, Vec<u8>)> {
    m.headers().map_or_else(Vec::new, |hs| {
        hs.iter()
            .map(|h| (h.key.to_owned(), h.value.unwrap_or_default().to_vec()))
            .collect()
    })
}

/// Decodes a dead-letter topic record: its source position and reason come
/// from the [`headers::DEAD_SOURCE`] and [`headers::DEAD_REASON`] headers.
pub(crate) fn dead_record(m: &BorrowedMessage<'_>) -> Result<DeadRecord, StorageError> {
    let headers = raw_headers(m);
    let bad = |what: &str| {
        StorageError::Fatal(format!(
            "{} {}/{}: {what}",
            m.topic(),
            m.partition(),
            m.offset()
        ))
    };
    let last = |name: &str| {
        headers
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .and_then(|(_, v)| std::str::from_utf8(v).ok())
    };
    let reason = last(headers::DEAD_REASON)
        .and_then(DeadReason::parse)
        .ok_or_else(|| bad("missing or invalid dead reason"))?;
    let (partition, offset) = last(headers::DEAD_SOURCE)
        .and_then(parse_source)
        .ok_or_else(|| bad("missing or invalid dead source"))?;
    let truncated = match last(headers::DEAD_TRUNCATED) {
        None => None,
        Some(len) => Some(
            len.parse()
                .map_err(|_| bad("invalid dead truncated length"))?,
        ),
    };
    Ok(DeadRecord {
        partition,
        offset,
        key: m.key().map(<[u8]>::to_vec),
        payload: m.payload().unwrap_or_default().to_vec(),
        headers,
        reason,
        truncated,
    })
}

/// Partition and offset of a `<topic>:<partition>:<offset>` source.
fn parse_source(source: &str) -> Option<(i32, i64)> {
    let mut parts = source.rsplitn(3, ':');
    let offset = parts.next()?.parse().ok()?;
    let partition = parts.next()?.parse().ok()?;
    parts.next()?;
    Some((partition, offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_is_topic_partition_offset() {
        let rec = DeadRecord {
            partition: 3,
            offset: 41,
            key: None,
            payload: Vec::new(),
            headers: Vec::new(),
            reason: DeadReason::NoKey,
            truncated: None,
        };
        let source = dead_source(&rec, "truso.t.commands");
        assert_eq!(source, "truso.t.commands:3:41");
        assert_eq!(parse_source(&source), Some((3, 41)));
        assert_eq!(parse_source("3:41"), None);
        assert_eq!(parse_source("t:x:41"), None);
    }
}
