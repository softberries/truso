//! The JSON objects answers are made of.

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use serde::Serialize;
use serde_json::value::RawValue;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use truso_core::{Codec, Envelope, JsonCodec, Kind, reason_is_code};
use truso_crypt::is_sealed_text;
use truso_storage::{DeadRecord, OutputMessage, Owner, headers};

use crate::auth::hex;

/// An output of an agent.
#[derive(Serialize)]
pub(crate) struct Output<'a> {
    agent_id: &'a str,
    seq: u64,
    codec: &'a str,
    partition: i32,
    offset: i64,
    #[serde(flatten)]
    payload: Payload<'a>,
}

/// A payload: the JSON it is, if its codec says so and it is; else its
/// bytes.
#[derive(Serialize)]
enum Payload<'a> {
    /// As stored, not parsed and written again: a number may have more digits
    /// than a parsed one keeps.
    #[serde(rename = "payload")]
    Json(&'a RawValue),
    #[serde(rename = "payload_base64")]
    Base64(String),
}

impl<'a> Payload<'a> {
    fn new(codec: &str, bytes: &'a [u8]) -> Payload<'a> {
        let json = (codec == JsonCodec::NAME).then(|| serde_json::from_slice(bytes).ok());
        match json.flatten() {
            Some(json) => Payload::Json(json),
            None => Payload::Base64(BASE64_STANDARD.encode(bytes)),
        }
    }
}

impl<'a> Output<'a> {
    pub(crate) fn new(out: &'a OutputMessage) -> Output<'a> {
        Output {
            agent_id: &out.agent_id,
            seq: out.seq,
            codec: &out.codec,
            partition: out.partition,
            offset: out.offset,
            payload: Payload::new(&out.codec, &out.payload),
        }
    }
}

/// A page of a listing.
#[derive(Serialize)]
pub(crate) struct Page<'a, T> {
    pub(crate) items: Vec<T>,
    /// The cursor to read on from.
    pub(crate) next: &'a str,
    /// Whether there may be more to read now.
    pub(crate) more: bool,
}

/// A journal record, its fields named as `truso journal --json` names them.
/// Its command id is never shown: it is the client's `Idempotency-Key`.
#[derive(Serialize)]
pub(crate) struct Record<'a> {
    seq: u64,
    kind: &'static str,
    time: Option<String>,
    /// Where the command that caused it is stored.
    #[serde(skip_serializing_if = "Option::is_none")]
    cause: Option<Position>,
    #[serde(skip_serializing_if = "Option::is_none")]
    call: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    peer: Option<PeerAgent<'a>>,
    encrypted: bool,
    codec: &'a str,
    /// Neither this nor `blob` for an encrypted record.
    #[serde(flatten)]
    payload: Option<Payload<'a>>,
    /// Of a payload in the blob store.
    #[serde(skip_serializing_if = "Option::is_none")]
    blob: Option<Blob<'a>>,
}

#[derive(Serialize)]
struct Position {
    partition: i32,
    offset: i64,
}

/// The other agent of a message or reply.
#[derive(Serialize)]
struct PeerAgent<'a> {
    #[serde(rename = "type")]
    agent_type: &'a str,
    id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    ask: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<&'a str>,
}

/// Names a payload in the blob store, which the gateway does not read.
#[derive(Serialize)]
struct Blob<'a> {
    /// Lowercase hex.
    hash: String,
    size: u64,
    media_type: &'a str,
}

impl<'a> Record<'a> {
    pub(crate) fn new(env: &'a Envelope) -> Record<'a> {
        let encrypted = env.encryption.is_some();
        // The one reason of an encrypted record that is not sealed is a fixed
        // code; journals from before that hold the code sealed, too.
        let readable =
            |reason: &&str| !encrypted || (reason_is_code(env.kind()) && !is_sealed_text(reason));
        let blob = env.blob.as_ref().filter(|_| !encrypted);
        Record {
            seq: env.seq,
            kind: kind_name(env.kind()),
            time: rfc3339(env.timestamp_ms),
            cause: env.cause.as_ref().map(|cause| Position {
                partition: cause.partition,
                offset: cause.offset,
            }),
            call: env.call_id.as_deref(),
            reason: env.reason.as_deref().filter(readable),
            peer: env.peer.as_ref().map(|peer| PeerAgent {
                agent_type: &peer.agent_type,
                id: &peer.agent_id,
                ask: peer.ask.as_deref(),
                outcome: peer.outcome.as_deref(),
            }),
            encrypted,
            codec: &env.payload_codec,
            payload: (!encrypted && blob.is_none())
                .then(|| Payload::new(&env.payload_codec, &env.payload)),
            blob: blob.map(|blob| Blob {
                hash: hex(&blob.hash),
                size: blob.size,
                media_type: &blob.media_type,
            }),
        }
    }
}

/// A dead-lettered command, at its position in the commands.
#[derive(Serialize)]
pub(crate) struct Dead<'a> {
    partition: i32,
    offset: i64,
    reason: &'static str,
    key_present: bool,
    payload_bytes: usize,
    /// The payload's length, if it was dropped for its size or its secrecy.
    #[serde(skip_serializing_if = "Option::is_none")]
    truncated: Option<usize>,
    /// None for a sealed one.
    #[serde(flatten)]
    payload: Option<Payload<'a>>,
}

impl<'a> Dead<'a> {
    pub(crate) fn new(rec: &'a DeadRecord) -> Dead<'a> {
        let header = |name| rec.headers.iter().rev().find(|(n, _)| n == name);
        // Sealed as a dead letter, or before that as the outcome of a call.
        let sealed = header(headers::DEAD_ENC).or(header(headers::ENC)).is_some();
        let codec = header(headers::CODEC).map(|(_, value)| str::from_utf8(value));
        let codec = codec.unwrap_or(Ok(JsonCodec::NAME)).unwrap_or_default();
        Dead {
            partition: rec.partition,
            offset: rec.offset,
            reason: rec.reason.as_str(),
            key_present: rec.key.is_some(),
            payload_bytes: rec.payload.len(),
            truncated: rec.truncated,
            payload: (!sealed).then(|| Payload::new(codec, &rec.payload)),
        }
    }
}

/// The partitions of an agent type and who has announced to own them.
#[derive(Serialize)]
pub(crate) struct Owners<'a> {
    pub(crate) partitions: i32,
    pub(crate) owners: Vec<OwnerEntry<'a>>,
}

/// The last node that announced to own a partition.
#[derive(Serialize)]
pub(crate) struct OwnerEntry<'a> {
    partition: i32,
    node_id: &'a str,
    address: &'a str,
    since: Option<String>,
}

impl<'a> OwnerEntry<'a> {
    pub(crate) fn new(partition: i32, owner: &'a Owner) -> OwnerEntry<'a> {
        OwnerEntry {
            partition,
            node_id: &owner.node_id,
            address: &owner.address,
            since: rfc3339(owner.since_ms),
        }
    }

    pub(crate) fn partition(&self) -> i32 {
        self.partition
    }
}

/// Unix milliseconds as an RFC 3339 UTC timestamp; `None` for a time it
/// cannot express.
fn rfc3339(unix_ms: i64) -> Option<String> {
    let time = OffsetDateTime::from_unix_timestamp_nanos(i128::from(unix_ms) * 1_000_000);
    time.ok()?.format(&Rfc3339).ok()
}

/// The name of a record kind, as `truso journal` prints it. Part of the API:
/// spelled out here so that a rename in `truso-core` cannot change it.
fn kind_name(kind: Kind) -> &'static str {
    match kind {
        Kind::Unspecified => "Unspecified",
        Kind::InputReceived => "InputReceived",
        Kind::InputRejected => "InputRejected",
        Kind::Event => "Event",
        Kind::LlmIntent => "LlmIntent",
        Kind::LlmResult => "LlmResult",
        Kind::DuplicateResultIgnored => "DuplicateResultIgnored",
        Kind::OutputEmitted => "OutputEmitted",
        Kind::ResultRejected => "ResultRejected",
        Kind::LlmFailed => "LlmFailed",
        Kind::ToolIntent => "ToolIntent",
        Kind::ToolResult => "ToolResult",
        Kind::ToolFailed => "ToolFailed",
        Kind::ToolUnknown => "ToolUnknown",
        Kind::ToolRejected => "ToolRejected",
        Kind::LateResult => "LateResult",
        Kind::ToolRetry => "ToolRetry",
        Kind::Erased => "Erased",
        Kind::ConversationChanged => "ConversationChanged",
        Kind::CompactionStarted => "CompactionStarted",
        Kind::ContextViewUpdated => "ContextViewUpdated",
        Kind::TimerScheduled => "TimerScheduled",
        Kind::TimerCancelled => "TimerCancelled",
        Kind::TimerFired => "TimerFired",
        Kind::WaitOpened => "WaitOpened",
        Kind::WaitClosed => "WaitClosed",
        Kind::MessageSent => "MessageSent",
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use truso_core::envelope::BlobRef;
    use truso_core::{Cause, Encryption, Peer};
    use truso_storage::DeadReason;

    use super::*;

    fn shown(codec: &str, payload: &[u8]) -> String {
        let out = OutputMessage {
            agent_id: "a".to_owned(),
            seq: 7,
            payload: payload.to_vec(),
            codec: codec.to_owned(),
            partition: 1,
            offset: 42,
        };
        serde_json::to_string(&Output::new(&out)).unwrap()
    }

    #[test]
    fn json_payload_is_embedded_as_stored() {
        let head = r#"{"agent_id":"a","seq":7,"codec":"json","partition":1,"offset":42"#;
        for payload in [
            r#"{"b":1,"a":123456789012345678901234567890.10}"#,
            r#""text""#,
            "null",
        ] {
            let expected = format!(r#"{head},"payload":{payload}}}"#);
            assert_eq!(shown("json", payload.as_bytes()), expected);
        }
    }

    #[test]
    fn other_payloads_are_base64() {
        let cases: [(&str, &[u8], &str); 5] = [
            ("text", b"{}", "e30="),
            ("json", b"{", "ew=="),
            ("json", b"", ""),
            ("json", b"\"\xff\"", "Iv8i"),
            ("bytes", b"\x00\xff", "AP8="),
        ];
        for (codec, payload, base64) in cases {
            let expected = format!(
                r#"{{"agent_id":"a","seq":7,"codec":"{codec}","partition":1,"offset":42,"payload_base64":"{base64}"}}"#
            );
            assert_eq!(shown(codec, payload), expected);
        }
    }

    fn json(value: impl Serialize) -> Value {
        serde_json::to_value(value).unwrap()
    }

    fn sealed(kind: Kind, reason: &str) -> Envelope {
        Envelope {
            seq: 3,
            kind: kind as i32,
            payload: b"ciphertext".to_vec(),
            payload_codec: "json".to_owned(),
            encryption: Some(Encryption::default()),
            reason: Some(reason.to_owned()),
            ..Envelope::default()
        }
    }

    #[test]
    fn record_shows_every_field_but_the_command_id() {
        let env = Envelope {
            agent_id: "a".to_owned(),
            seq: 7,
            kind: Kind::InputReceived as i32,
            cause: Some(Cause {
                topic: "t".to_owned(),
                partition: 2,
                offset: 9,
            }),
            timestamp_ms: 1_700_000_000_123,
            payload: b"[1]".to_vec(),
            payload_codec: "json".to_owned(),
            command_id: Some("secret-id".to_owned()),
            call_id: Some("call".to_owned()),
            reason: Some("why".to_owned()),
            peer: Some(Peer {
                agent_type: "clerk".to_owned(),
                agent_id: "b".to_owned(),
                ask: Some("ask".to_owned()),
                outcome: None,
            }),
            ..Envelope::default()
        };
        let expected = json!({
            "seq": 7, "kind": "InputReceived", "time": "2023-11-14T22:13:20.123Z",
            "cause": {"partition": 2, "offset": 9}, "call": "call", "reason": "why",
            "peer": {"type": "clerk", "id": "b", "ask": "ask"},
            "encrypted": false, "codec": "json", "payload": [1],
        });
        assert_eq!(json(Record::new(&env)), expected);
    }

    #[test]
    fn payload_in_the_blob_store_is_shown_as_its_reference() {
        let env = Envelope {
            blob: Some(BlobRef {
                hash: vec![0xab, 1],
                size: 70_000,
                media_type: "application/json".to_owned(),
            }),
            ..Envelope::default()
        };
        let blob = json!({"hash": "ab01", "size": 70_000, "media_type": "application/json"});
        let shown = json(Record::new(&env));
        assert_eq!(shown["blob"], blob);
        assert_eq!(
            (shown.get("payload"), shown.get("payload_base64")),
            (None, None)
        );
    }

    #[test]
    fn encrypted_record_shows_a_plain_code_and_no_payload() {
        let shown = |env: Envelope| json(Record::new(&env));
        let head = |kind: &str| {
            json!({
                "seq": 3, "kind": kind, "time": "1970-01-01T00:00:00Z",
                "encrypted": true, "codec": "json",
            })
        };
        let mut with_code = head("InputRejected");
        with_code["reason"] = json!("agent");
        assert_eq!(shown(sealed(Kind::InputRejected, "agent")), with_code);
        let old = sealed(Kind::InputRejected, "enc:c2VhbGVk");
        assert_eq!(shown(old), head("InputRejected"));
        // Not a code, whatever it looks like.
        assert_eq!(shown(sealed(Kind::LlmFailed, "text")), head("LlmFailed"));
        let offloaded = Envelope {
            blob: Some(BlobRef::default()),
            payload: Vec::new(),
            ..sealed(Kind::LlmFailed, "enc:c2VhbGVk")
        };
        assert_eq!(shown(offloaded), head("LlmFailed"));
    }

    #[test]
    fn time_out_of_range_is_null() {
        let env = Envelope {
            timestamp_ms: i64::MAX,
            ..Envelope::default()
        };
        assert_eq!(json(Record::new(&env))["time"], Value::Null);
    }

    #[test]
    fn dead_letter_shows_its_payload_unless_sealed() {
        let record = |payload: &[u8], headers: &[(&str, &str)]| DeadRecord {
            partition: 1,
            offset: 5,
            key: None,
            payload: payload.to_vec(),
            headers: headers
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.as_bytes().to_vec()))
                .collect(),
            reason: DeadReason::NoKey,
            truncated: None,
        };
        let shown = |rec: DeadRecord| json(Dead::new(&rec));
        let head = |bytes: usize| {
            json!({
                "partition": 1, "offset": 5, "reason": "no_key", "key_present": false,
                "payload_bytes": bytes,
            })
        };
        let mut plain = head(1);
        plain["payload"] = json!(4);
        assert_eq!(shown(record(b"4", &[])), plain);
        let mut text = head(1);
        text["payload_base64"] = json!("NA==");
        assert_eq!(shown(record(b"4", &[(headers::CODEC, "text")])), text);
        for header in [headers::DEAD_ENC, headers::ENC] {
            assert_eq!(shown(record(b"4", &[(header, "x")])), head(1));
        }
        let mut truncated = head(0);
        truncated["truncated"] = json!(40);
        truncated["payload_base64"] = json!("");
        assert_eq!(shown(record(&[b'x'; 40], &[]).without_payload()), truncated);
    }

    /// The names are part of the API, and the CLI's.
    #[test]
    fn kinds_have_the_names_of_their_variants() {
        for number in 0..=26 {
            let kind = Kind::try_from(number).unwrap();
            assert_eq!(kind_name(kind), format!("{kind:?}"));
        }
        assert!(Kind::try_from(27).is_err());
    }
}
