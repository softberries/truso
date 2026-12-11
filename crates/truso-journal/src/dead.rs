//! Records the runtime cannot process, and the dead-letter topic they go to.

use std::fmt;

use rdkafka::Message;
use rdkafka::message::{BorrowedMessage, Headers};

use crate::JournalError;
use crate::headers;

/// Why a commands record was dead-lettered; the value of the
/// [`headers::DEAD_REASON`] header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadReason {
    /// The record has no key, so it names no agent.
    NoKey,
    /// The record key is not UTF-8.
    BadKey,
    /// A `truso-*` header the runtime reads is not UTF-8.
    BadHeader,
    /// The record is not in the partition its key hashes to.
    Misplaced,
    /// A journal or output record of its step is over the size limit.
    TooLarge,
    /// Folding the step into the agent's state panicked.
    AgentPanic,
}

impl DeadReason {
    /// Every reason, in declaration order.
    const ALL: [DeadReason; 6] = [
        DeadReason::NoKey,
        DeadReason::BadKey,
        DeadReason::BadHeader,
        DeadReason::Misplaced,
        DeadReason::TooLarge,
        DeadReason::AgentPanic,
    ];

    /// The value written to the [`headers::DEAD_REASON`] header.
    pub fn as_str(self) -> &'static str {
        match self {
            DeadReason::NoKey => "no_key",
            DeadReason::BadKey => "bad_key",
            DeadReason::BadHeader => "bad_header",
            DeadReason::Misplaced => "misplaced",
            DeadReason::TooLarge => "too_large",
            DeadReason::AgentPanic => "agent_panic",
        }
    }

    /// The reason whose [`DeadReason::as_str`] is `s`.
    fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.as_str() == s)
    }
}

impl fmt::Display for DeadReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A commands record the runtime cannot process, as received, with the reason.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadRecord {
    /// Partition of the commands topic the record was in.
    pub partition: i32,
    /// Offset of the record in that partition.
    pub offset: i64,
    /// The record key, if it has one.
    pub key: Option<Vec<u8>>,
    /// The record payload (empty if it has none).
    pub payload: Vec<u8>,
    /// Every header of the record, in order; a header with no value has an
    /// empty one. Read back from the dead-letter topic, this includes the
    /// [`headers::DEAD_REASON`] and [`headers::DEAD_SOURCE`] headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Why it cannot be processed.
    pub reason: DeadReason,
    /// Set if the record was dead-lettered without its payload because it was
    /// too large with it: the original payload length in bytes
    /// ([`headers::DEAD_TRUNCATED`]). `payload` is then empty.
    pub truncated: Option<usize>,
}

impl DeadRecord {
    /// The record without its payload, marked as truncated from the payload's
    /// length; for a record too large to dead-letter whole.
    pub fn without_payload(self) -> Self {
        DeadRecord {
            truncated: Some(self.truncated.unwrap_or(self.payload.len())),
            payload: Vec::new(),
            ..self
        }
    }

    /// The value of the [`headers::DEAD_SOURCE`] header:
    /// `<commands topic>:<partition>:<offset>`.
    pub(crate) fn source(&self, commands_topic: &str) -> String {
        format!("{commands_topic}:{}:{}", self.partition, self.offset)
    }

    /// A commands record as received, with `reason`.
    pub(crate) fn from_message(m: &BorrowedMessage<'_>, reason: DeadReason) -> Self {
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
pub(crate) fn dead_record(m: &BorrowedMessage<'_>) -> Result<DeadRecord, JournalError> {
    let headers = raw_headers(m);
    let bad = |what: &str| {
        JournalError::Fatal(format!(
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
    fn reasons_round_trip_through_their_names() {
        let names: Vec<_> = DeadReason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(
            names,
            [
                "no_key",
                "bad_key",
                "bad_header",
                "misplaced",
                "too_large",
                "agent_panic"
            ]
        );
        for r in DeadReason::ALL {
            assert_eq!(DeadReason::parse(r.as_str()), Some(r));
        }
        assert_eq!(DeadReason::parse("other"), None);
    }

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
        let source = rec.source("truso.t.commands");
        assert_eq!(source, "truso.t.commands:3:41");
        assert_eq!(parse_source(&source), Some((3, 41)));
        assert_eq!(parse_source("3:41"), None);
        assert_eq!(parse_source("t:x:41"), None);
    }

    #[test]
    fn without_payload_keeps_the_original_length() {
        let rec = DeadRecord {
            partition: 1,
            offset: 2,
            key: Some(b"a".to_vec()),
            payload: vec![b'x'; 7],
            headers: vec![("h".into(), b"v".to_vec())],
            reason: DeadReason::TooLarge,
            truncated: None,
        };
        let cut = rec.clone().without_payload();
        assert_eq!(cut.payload, b"");
        assert_eq!(cut.truncated, Some(7));
        assert_eq!((&cut.key, &cut.headers), (&rec.key, &rec.headers));
        assert_eq!(cut.reason, DeadReason::TooLarge);
        // Truncating twice keeps the first length.
        assert_eq!(
            DeadRecord {
                payload: Vec::new(),
                truncated: Some(7),
                ..rec
            }
            .without_payload()
            .truncated,
            Some(7)
        );
    }
}
