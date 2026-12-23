//! Records a backend reads and writes: commands, dead-lettered records,
//! outputs, partition owners and what a commit wrote.

use std::fmt;

use serde::{Deserialize, Serialize};

/// One record of an agent type's commands.
///
/// Its `Debug` output holds the agent id, the record's place and time, the
/// payload's length and the header names, never the payload or anything
/// read from a header's value.
#[derive(Clone, PartialEq, Eq)]
pub struct CommandRecord {
    /// Target agent (the record key).
    pub agent_id: String,
    /// Raw payload.
    pub payload: Vec<u8>,
    /// `truso-kind` header, default `command`.
    pub kind: String,
    /// `truso-codec` header, default `json`.
    pub codec: String,
    /// `truso-call-id` header, if present.
    pub call_id: Option<String>,
    /// `truso-command-id` header, if present.
    pub command_id: Option<String>,
    /// `truso-reason` header, if present.
    pub reason: Option<String>,
    /// Partition of the commands.
    pub partition: i32,
    /// Offset in that partition.
    pub offset: i64,
    /// Milliseconds since the Unix epoch, assigned by storage when the
    /// command was stored, not by the sender; the same on every delivery of
    /// the command and in [`crate::JournalRead::read_commands`]. `-1` if
    /// storage recorded none.
    pub timestamp_ms: i64,
    /// Every header of the record as received, in order; a header with no
    /// value has an empty one.
    pub headers: Vec<(String, Vec<u8>)>,
}

impl fmt::Debug for CommandRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandRecord")
            .field("agent_id", &self.agent_id)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("payload_len", &self.payload.len())
            .field("header_names", &header_names(&self.headers))
            .finish()
    }
}

/// The names of `headers`, in order: what `Debug` output holds of them.
fn header_names(headers: &[(String, Vec<u8>)]) -> Vec<&str> {
    headers.iter().map(|(name, _)| name.as_str()).collect()
}

impl CommandRecord {
    /// The record as received (key, payload and headers), to dead-letter for `reason`.
    pub fn into_dead(self, reason: DeadReason) -> DeadRecord {
        DeadRecord {
            partition: self.partition,
            offset: self.offset,
            key: Some(self.agent_id.into_bytes()),
            payload: self.payload,
            headers: self.headers,
            reason,
            truncated: None,
        }
    }
}

/// A command to append in a unit of work
/// ([`crate::PartitionWriter::append_command`]).
///
/// Its `Debug` output holds the agent id, the payload's length and the
/// header names, never the payload or a header value.
#[derive(Clone, PartialEq, Eq)]
pub struct NewCommand {
    /// Target agent (the record key).
    pub agent_id: String,
    /// Raw payload.
    pub payload: Vec<u8>,
    /// Headers, in order, as [`CommandRecord::headers`] returns them.
    pub headers: Vec<(String, Vec<u8>)>,
}

impl fmt::Debug for NewCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewCommand")
            .field("agent_id", &self.agent_id)
            .field("payload_len", &self.payload.len())
            .field("header_names", &header_names(&self.headers))
            .finish()
    }
}

/// What [`crate::CommandSource::next`] yields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsumerEvent {
    /// A command to process.
    Command(CommandRecord),
    /// A record that cannot be decoded as a command (no key, or a key or
    /// `truso-*` header that is not UTF-8); it is to be dead-lettered.
    Dead(DeadRecord),
    /// Commands partitions newly assigned to this node: only partitions the
    /// source did not hold. Delivery of each restarts at its committed
    /// position, and nothing fetched before this event is yielded after it.
    /// The caller opens each ([`crate::CommandSource::open_partition`])
    /// before calling [`crate::CommandSource::next`] again.
    Assigned(Vec<i32>),
    /// Commands partitions being taken away from this node.
    Revoked(Vec<i32>),
}

/// Why a commands record was dead-lettered; the value of the
/// [`crate::headers::DEAD_REASON`] header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadReason {
    /// The record has no key, so it names no agent.
    NoKey,
    /// The record key is not UTF-8, or, on a backend that cannot store
    /// U+0000 in an agent id (PostgreSQL), holds U+0000.
    BadKey,
    /// A `truso-*` header the runtime reads is not UTF-8.
    BadHeader,
    /// The record is not in the partition its key hashes to.
    Misplaced,
    /// A journal or output record of its step is over the size limit.
    TooLarge,
    /// Folding the step into the agent's state panicked.
    AgentPanic,
    /// The blob its [`crate::headers::BLOB`] header names cannot be
    /// fetched: the header is not a valid reference, or the blob is
    /// missing or corrupt in the blob store.
    BlobMissing,
    /// The agent it names was erased: its key is deleted and it is never
    /// recreated under the same id.
    Erased,
    /// The agent it names had a key that the key store no longer holds,
    /// and was not erased.
    KeyMissing,
    /// Its [`crate::headers::ENC`] header, or a sealed
    /// [`crate::headers::REASON`] value, does not parse, names a key the
    /// agent does not hold, or does not open.
    BadEncryption,
}

impl DeadReason {
    /// Every reason, in declaration order.
    const ALL: [DeadReason; 10] = [
        DeadReason::NoKey,
        DeadReason::BadKey,
        DeadReason::BadHeader,
        DeadReason::Misplaced,
        DeadReason::TooLarge,
        DeadReason::AgentPanic,
        DeadReason::BlobMissing,
        DeadReason::Erased,
        DeadReason::KeyMissing,
        DeadReason::BadEncryption,
    ];

    /// The value written to the [`crate::headers::DEAD_REASON`] header.
    pub fn as_str(self) -> &'static str {
        match self {
            DeadReason::NoKey => "no_key",
            DeadReason::BadKey => "bad_key",
            DeadReason::BadHeader => "bad_header",
            DeadReason::Misplaced => "misplaced",
            DeadReason::TooLarge => "too_large",
            DeadReason::AgentPanic => "agent_panic",
            DeadReason::BlobMissing => "blob_missing",
            DeadReason::Erased => "erased",
            DeadReason::KeyMissing => "key_missing",
            DeadReason::BadEncryption => "bad_encryption",
        }
    }

    /// The reason whose [`DeadReason::as_str`] is `s`.
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|r| r.as_str() == s)
    }
}

impl fmt::Display for DeadReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A commands record the runtime cannot process, as received, with the reason.
///
/// Its `Debug` output holds the record's place, the reason, the lengths of
/// the key and the payload and the header names, never the key's or the
/// payload's bytes or a header's value.
#[derive(Clone, PartialEq, Eq)]
pub struct DeadRecord {
    /// Partition of the commands the record was in.
    pub partition: i32,
    /// Offset of the record in that partition.
    pub offset: i64,
    /// The record key, if it has one.
    pub key: Option<Vec<u8>>,
    /// The record payload (empty if it has none).
    pub payload: Vec<u8>,
    /// Every header of the record, in order; a header with no value has an
    /// empty one. Read back from the dead letters, this includes the
    /// [`crate::headers::DEAD_REASON`] and [`crate::headers::DEAD_SOURCE`] headers.
    pub headers: Vec<(String, Vec<u8>)>,
    /// Why it cannot be processed.
    pub reason: DeadReason,
    /// Set if the record was dead-lettered without its payload because it was
    /// too large with it: the original payload length in bytes
    /// ([`crate::headers::DEAD_TRUNCATED`]). `payload` is then empty.
    pub truncated: Option<usize>,
}

impl fmt::Debug for DeadRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeadRecord")
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("reason", &self.reason)
            .field("truncated", &self.truncated)
            .field("key_len", &self.key.as_ref().map(Vec::len))
            .field("payload_len", &self.payload.len())
            .field("header_names", &header_names(&self.headers))
            .finish()
    }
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
}

/// One committed output record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputMessage {
    /// Agent that emitted it (the record key).
    pub agent_id: String,
    /// Seq of the matching `OutputEmitted` journal record (`truso-seq` header).
    pub seq: u64,
    /// Raw payload.
    pub payload: Vec<u8>,
    /// Payload codec (`truso-codec` header).
    pub codec: String,
    /// Partition of the outputs.
    pub partition: i32,
    /// Offset in that partition.
    pub offset: i64,
}

/// The node that owns a partition, as it announced itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    /// Id of the node.
    pub node_id: String,
    /// Address the node advertises for requests to its agents; may be empty.
    pub address: String,
    /// When the node opened the partition, in Unix milliseconds on its clock.
    pub since_ms: i64,
}

/// What a committed unit of work wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitInfo {
    /// The journal offset of each [`crate::PartitionWriter::append_journal`]
    /// call of the unit of work, in call order.
    pub journal_offsets: Vec<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_command_debug_hides_the_payload_and_header_values() {
        let cmd = NewCommand {
            agent_id: "agent-1".into(),
            payload: b"body".to_vec(),
            headers: vec![("x-name".into(), b"value".to_vec())],
        };
        assert_eq!(
            format!("{cmd:?}"),
            r#"NewCommand { agent_id: "agent-1", payload_len: 4, header_names: ["x-name"] }"#
        );
    }

    /// A command and a dead letter carry the bodies of messages and command
    /// ids: neither prints a payload, a key's bytes or a header's value.
    #[test]
    fn command_and_dead_record_debug_hide_the_payload_and_header_values() {
        let cmd = CommandRecord {
            agent_id: "agent-1".into(),
            payload: b"MARKER".to_vec(),
            kind: "MARKER".into(),
            codec: "MARKER".into(),
            call_id: Some("MARKER".into()),
            command_id: Some("MARKER".into()),
            reason: Some("MARKER".into()),
            partition: 2,
            offset: 7,
            timestamp_ms: 9,
            headers: vec![(crate::headers::COMMAND_ID.into(), b"MARKER".to_vec())],
        };
        let mut dead = cmd.clone().into_dead(DeadReason::TooLarge);
        dead.key = Some(b"MARKER".to_vec());
        // As text, or as a list of bytes.
        let bytes = format!("{:?}", b"MARKER");
        for text in [
            format!("{cmd:?}"),
            format!("{:?}", ConsumerEvent::Command(cmd.clone())),
            format!("{dead:?}"),
            format!("{:?}", ConsumerEvent::Dead(dead.clone())),
        ] {
            assert!(
                !text.contains("MARKER") && !text.contains(bytes.trim_matches(['[', ']'])),
                "{text}"
            );
            assert!(text.contains("payload_len: 6"), "{text}");
        }
        assert_eq!(
            format!("{cmd:?}"),
            "CommandRecord { agent_id: \"agent-1\", partition: 2, offset: 7, timestamp_ms: 9, \
             payload_len: 6, header_names: [\"truso-command-id\"] }"
        );
        assert_eq!(
            format!("{dead:?}"),
            "DeadRecord { partition: 2, offset: 7, reason: TooLarge, truncated: None, \
             key_len: Some(6), payload_len: 6, header_names: [\"truso-command-id\"] }"
        );
    }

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
                "agent_panic",
                "blob_missing",
                "erased",
                "key_missing",
                "bad_encryption"
            ]
        );
        for r in DeadReason::ALL {
            assert_eq!(DeadReason::parse(r.as_str()), Some(r));
        }
        assert_eq!(DeadReason::parse("other"), None);
    }

    #[test]
    fn new_dead_reasons_parse_and_print() {
        for (reason, name) in [
            (DeadReason::Erased, "erased"),
            (DeadReason::KeyMissing, "key_missing"),
            (DeadReason::BadEncryption, "bad_encryption"),
        ] {
            assert_eq!(reason.as_str(), name);
            assert_eq!(reason.to_string(), name);
            assert_eq!(DeadReason::parse(name), Some(reason));
        }
        assert_eq!(DeadReason::ALL.len(), 10);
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
