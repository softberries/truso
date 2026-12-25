//! The snapshot record of one agent, as every backend stores it.
//!
//! A snapshot is the agent's state at a journal position: replay starts from
//! it instead of from the first event. The record is stored as one version
//! byte, [`WIRE_VERSION`], then a Protobuf message; both backends store these
//! same bytes.

use std::fmt;

use prost::Message;

use crate::StorageError;

/// The [`SnapshotRecord::format`] this version writes: the layout of the
/// payload. Format 2 adds the conversation to the payload; format 1
/// payloads read as format 2 with an empty one. Format 3 adds the pending
/// regeneration; format 1 and 2 payloads hold none, so they read as format
/// 3 unchanged. Format 4 adds the timers, the open waits and the wait
/// counter; payloads of formats 1 to 3 hold none, so they read as format 4
/// with none and a counter of 1. Format 5 adds which waits are asks and the
/// command ids remembered; payloads of formats 1 to 4 hold none, so they read
/// as format 5 with none.
pub const SNAPSHOT_FORMAT: u32 = 5;

/// The first byte of an encoded [`SnapshotRecord`].
const WIRE_VERSION: u8 = 1;

/// The snapshot of one agent: its state as of the journal position
/// `next_seq`, or a marker that the agent was erased.
#[derive(Clone, PartialEq, Eq)]
pub struct SnapshotRecord {
    /// The sequence number of the first event the snapshot does not cover.
    pub next_seq: u64,
    /// The journal schema version the state was written under.
    pub schema_version: u32,
    /// The layout of `payload`: [`SNAPSHOT_FORMAT`] when written by this
    /// version.
    pub format: u32,
    /// Whether the agent was erased. An erased marker has an empty payload,
    /// no `key_id`, no `encryption` and no `blob`.
    pub erased: bool,
    /// The id of the key `payload` is sealed under, if it is sealed.
    pub key_id: Option<String>,
    /// How `payload` is sealed, if it is.
    pub encryption: Option<SnapshotSeal>,
    /// The state, or, with `blob`, empty.
    pub payload: Vec<u8>,
    /// Where the state is, if it is in the blob store instead of `payload`.
    pub blob: Option<SnapshotBlob>,
}

/// What a [`SnapshotRecord`] says about itself, without its payload: small
/// enough to be held for every agent of a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotHead {
    /// [`SnapshotRecord::next_seq`].
    pub next_seq: u64,
    /// [`SnapshotRecord::schema_version`].
    pub schema_version: u32,
    /// [`SnapshotRecord::format`].
    pub format: u32,
    /// [`SnapshotRecord::erased`].
    pub erased: bool,
    /// [`SnapshotRecord::key_id`].
    pub key_id: Option<String>,
}

/// How a snapshot payload is sealed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotSeal {
    /// The algorithm name.
    pub algorithm: String,
    /// The nonce the payload was sealed with.
    pub nonce: Vec<u8>,
}

/// A snapshot payload held in the blob store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotBlob {
    /// The content hash that names the blob.
    pub hash: Vec<u8>,
    /// The blob's size in bytes.
    pub size: u64,
    /// The blob's media type.
    pub media_type: String,
}

/// The wire message; kept private so the public record can use `Option`s of
/// plain types and no prost types.
#[derive(Clone, PartialEq, Message)]
struct Wire {
    #[prost(uint64, tag = "1")]
    next_seq: u64,
    #[prost(uint32, tag = "2")]
    schema_version: u32,
    #[prost(uint32, tag = "3")]
    format: u32,
    #[prost(bool, tag = "4")]
    erased: bool,
    #[prost(string, optional, tag = "5")]
    key_id: Option<String>,
    #[prost(message, optional, tag = "6")]
    encryption: Option<WireSeal>,
    #[prost(bytes = "vec", tag = "7")]
    payload: Vec<u8>,
    #[prost(message, optional, tag = "8")]
    blob: Option<WireBlob>,
}

#[derive(Clone, PartialEq, Message)]
struct WireSeal {
    #[prost(string, tag = "1")]
    algorithm: String,
    #[prost(bytes = "vec", tag = "2")]
    nonce: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct WireBlob {
    #[prost(bytes = "vec", tag = "1")]
    hash: Vec<u8>,
    #[prost(uint64, tag = "2")]
    size: u64,
    #[prost(string, tag = "3")]
    media_type: String,
}

impl SnapshotRecord {
    /// The record without its payload.
    pub fn head(&self) -> SnapshotHead {
        SnapshotHead {
            next_seq: self.next_seq,
            schema_version: self.schema_version,
            format: self.format,
            erased: self.erased,
            key_id: self.key_id.clone(),
        }
    }

    /// The marker of an erased agent: no payload, key or encryption, in
    /// [`SNAPSHOT_FORMAT`].
    pub fn erased_marker(next_seq: u64, schema_version: u32) -> SnapshotRecord {
        SnapshotRecord {
            next_seq,
            schema_version,
            format: SNAPSHOT_FORMAT,
            erased: true,
            key_id: None,
            encryption: None,
            payload: Vec::new(),
            blob: None,
        }
    }

    /// The stored bytes: [`WIRE_VERSION`], then the Protobuf message.
    pub fn encode(&self) -> Vec<u8> {
        let wire = Wire {
            next_seq: self.next_seq,
            schema_version: self.schema_version,
            format: self.format,
            erased: self.erased,
            key_id: self.key_id.clone(),
            encryption: self.encryption.as_ref().map(|s| WireSeal {
                algorithm: s.algorithm.clone(),
                nonce: s.nonce.clone(),
            }),
            payload: self.payload.clone(),
            blob: self.blob.as_ref().map(|b| WireBlob {
                hash: b.hash.clone(),
                size: b.size,
                media_type: b.media_type.clone(),
            }),
        };
        let mut out = Vec::with_capacity(1 + wire.encoded_len());
        out.push(WIRE_VERSION);
        out.extend_from_slice(&wire.encode_to_vec());
        out
    }

    /// Reads bytes made by [`SnapshotRecord::encode`]. Fails with
    /// [`StorageError::Fatal`] for an unknown version byte or a malformed
    /// message; the error names the length and the version byte only, never
    /// the bytes.
    pub fn decode(bytes: &[u8]) -> Result<SnapshotRecord, StorageError> {
        let Some((&version, rest)) = bytes.split_first() else {
            return Err(StorageError::Fatal("snapshot record is empty".into()));
        };
        if version != WIRE_VERSION {
            return Err(StorageError::Fatal(format!(
                "snapshot record of {} bytes has unknown version {version}",
                bytes.len()
            )));
        }
        let wire = Wire::decode(rest).map_err(|_| {
            StorageError::Fatal(format!(
                "snapshot record of {} bytes, version {version}, is malformed",
                bytes.len()
            ))
        })?;
        Ok(SnapshotRecord {
            next_seq: wire.next_seq,
            schema_version: wire.schema_version,
            format: wire.format,
            erased: wire.erased,
            key_id: wire.key_id,
            encryption: wire.encryption.map(|s| SnapshotSeal {
                algorithm: s.algorithm,
                nonce: s.nonce,
            }),
            payload: wire.payload,
            blob: wire.blob.map(|b| SnapshotBlob {
                hash: b.hash,
                size: b.size,
                media_type: b.media_type,
            }),
        })
    }
}

impl fmt::Debug for SnapshotRecord {
    /// Shows the payload's length, never its bytes.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotRecord")
            .field("next_seq", &self.next_seq)
            .field("schema_version", &self.schema_version)
            .field("format", &self.format)
            .field("erased", &self.erased)
            .field("key_id", &self.key_id)
            .field("encryption", &self.encryption)
            .field("payload_len", &self.payload.len())
            .field("blob", &self.blob)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full() -> SnapshotRecord {
        SnapshotRecord {
            next_seq: 42,
            schema_version: 3,
            format: SNAPSHOT_FORMAT,
            erased: false,
            key_id: Some("k1".into()),
            encryption: Some(SnapshotSeal {
                algorithm: "AES-256-GCM".into(),
                nonce: vec![1, 2, 3],
            }),
            payload: vec![9, 8, 7],
            blob: Some(SnapshotBlob {
                hash: vec![0xaa, 0xbb],
                size: 1000,
                media_type: "application/json".into(),
            }),
        }
    }

    #[test]
    fn record_round_trips_through_its_bytes() {
        let r = full();
        assert_eq!(SnapshotRecord::decode(&r.encode()).unwrap(), r);
        let bare = SnapshotRecord {
            next_seq: 0,
            schema_version: 0,
            format: SNAPSHOT_FORMAT,
            erased: false,
            key_id: None,
            encryption: None,
            payload: Vec::new(),
            blob: None,
        };
        assert_eq!(SnapshotRecord::decode(&bare.encode()).unwrap(), bare);
        let plain = SnapshotRecord {
            payload: b"state".to_vec(),
            ..bare
        };
        assert_eq!(SnapshotRecord::decode(&plain.encode()).unwrap(), plain);
    }

    #[test]
    fn encoded_bytes_are_stable() {
        let r = SnapshotRecord {
            next_seq: 5,
            schema_version: 2,
            format: 1,
            erased: false,
            key_id: Some("k".into()),
            encryption: Some(SnapshotSeal {
                algorithm: "a".into(),
                nonce: vec![7],
            }),
            payload: vec![1, 2],
            blob: Some(SnapshotBlob {
                hash: vec![3],
                size: 4,
                media_type: "m".into(),
            }),
        };
        let golden: &[u8] = &[
            1, // version
            0x08, 5, // next_seq
            0x10, 2, // schema_version
            0x18, 1, // format
            0x2a, 1, b'k', // key_id
            0x32, 6, 0x0a, 1, b'a', 0x12, 1, 7, // encryption
            0x3a, 2, 1, 2, // payload
            0x42, 8, 0x0a, 1, 3, 0x10, 4, 0x1a, 1, b'm', // blob
        ];
        assert_eq!(r.encode(), golden);
        assert_eq!(
            SnapshotRecord::encode(&SnapshotRecord::decode(golden).unwrap()),
            golden
        );
    }

    #[test]
    fn head_holds_the_fields_of_its_record() {
        let head = SnapshotHead {
            next_seq: 42,
            schema_version: 3,
            format: SNAPSHOT_FORMAT,
            erased: false,
            key_id: Some("k1".into()),
        };
        assert_eq!(full().head(), head);
        assert!(SnapshotRecord::erased_marker(9, 2).head().erased);
    }

    #[test]
    fn snapshot_format_is_5() {
        assert_eq!(SNAPSHOT_FORMAT, 5);
    }

    #[test]
    fn unknown_version_byte_and_garbage_are_fatal() {
        for bytes in [&[2u8, 0x08, 0xAB][..], &[][..], &[1, 0xff, 0xff][..]] {
            let err = SnapshotRecord::decode(bytes).unwrap_err();
            assert!(matches!(err, StorageError::Fatal(_)), "{err:?}");
            let text = err.to_string();
            assert!(!text.contains("171") && !text.contains("0xab"), "{text}");
            assert!(!text.contains("255") && !text.contains("ff"), "{text}");
        }
    }

    #[test]
    fn erased_marker_has_no_payload_key_or_encryption() {
        let m = SnapshotRecord::erased_marker(9, 2);
        assert!(m.erased);
        assert_eq!(
            (m.next_seq, m.schema_version, m.format),
            (9, 2, SNAPSHOT_FORMAT)
        );
        assert!(m.payload.is_empty());
        assert!(m.key_id.is_none() && m.encryption.is_none() && m.blob.is_none());
        assert_eq!(SnapshotRecord::decode(&m.encode()).unwrap(), m);
    }

    #[test]
    fn debug_prints_the_payload_length_not_its_bytes() {
        let r = SnapshotRecord {
            payload: b"MARKER-TEXT".to_vec(),
            ..full()
        };
        let text = format!("{r:?}");
        assert!(!text.contains("MARKER"), "{text}");
        assert!(!text.contains("77, 65, 82"), "{text}");
        assert!(text.contains("11"), "{text}");
    }
}
