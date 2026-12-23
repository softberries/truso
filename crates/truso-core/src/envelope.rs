//! The Protobuf journal envelope.

use prost::Message;

#[allow(missing_docs)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/truso.v1.rs"));
}

pub use generated::{BlobRef, Cause, Encryption, Envelope, Kind, Peer};

/// Failure to decode an [`Envelope`].
#[derive(Debug, thiserror::Error)]
pub enum EnvelopeError {
    /// The bytes are not a valid envelope.
    #[error("envelope decode failed: {0}")]
    Decode(#[from] prost::DecodeError),
}

impl Envelope {
    /// Serializes the envelope to Protobuf bytes.
    pub fn encode_to_vec(&self) -> Vec<u8> {
        Message::encode_to_vec(self)
    }

    /// Parses an envelope from Protobuf bytes.
    pub fn decode_from(bytes: &[u8]) -> Result<Envelope, EnvelopeError> {
        Ok(<Envelope as Message>::decode(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::ToolRequest;
    use proptest::collection::vec;
    use proptest::prelude::*;

    fn sample_envelope(agent: &str, seq: u64, payload: Vec<u8>) -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: agent.to_owned(),
            seq,
            kind: Kind::Event as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 2,
                offset: 9,
            }),
            timestamp_ms: 1_700_000_000_000,
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            payload,
            payload_codec: "json".into(),
            command_id: None,
            encryption: None,
            call_id: None,
            reason: None,
            blob: None,
            peer: None,
        }
    }

    proptest! {
        #[test]
        fn envelope_round_trips(agent in "[a-z0-9-]{1,40}", seq in 1u64.., payload in vec(any::<u8>(), 0..2048)) {
            let e = sample_envelope(&agent, seq, payload);
            prop_assert_eq!(Envelope::decode_from(&e.encode_to_vec()).unwrap(), e);
        }
    }

    #[test]
    fn garbage_is_an_error_not_a_panic() {
        assert!(matches!(
            Envelope::decode_from(&[0xff, 0xff, 0xff]),
            Err(EnvelopeError::Decode(_))
        ));
    }

    #[test]
    fn reserved_fields_default_to_none() {
        let e = sample_envelope("a", 1, vec![]);
        assert!(e.command_id.is_none() && e.encryption.is_none() && e.reason.is_none());
    }

    /// Wire bytes of [`golden_envelope`], generated once from this code and
    /// hard-coded. The journal keeps records for years: if this test fails,
    /// the envelope's wire format changed and old journals may not decode.
    const GOLDEN_HEX: &str = concat!(
        "080112076167656e742d31182a20052a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d2093080d095ffbc313a10aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "aa4208bbbbbbbbbbbbbbbb4a0568656c6c6f5204746578745a05636d642d3762",
        "220a056b65792d31120b6165732d3235362d67636d1a0ccccccccccccccccccc",
        "cccccc6a0663616c6c2d39",
    );

    fn golden_envelope() -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq: 42,
            kind: Kind::LlmResult as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_234,
            }),
            timestamp_ms: 1_700_000_000_000,
            trace_id: vec![0xaa; 16],
            span_id: vec![0xbb; 8],
            payload: b"hello".to_vec(),
            payload_codec: "text".into(),
            command_id: Some("cmd-7".into()),
            encryption: Some(Encryption {
                key_id: "key-1".into(),
                algorithm: "aes-256-gcm".into(),
                nonce: vec![0xcc; 12],
            }),
            call_id: Some("call-9".into()),
            reason: None,
            blob: None,
            peer: None,
        }
    }

    /// Wire bytes of [`golden_failed_envelope`]: a record of a kind added
    /// after the first golden bytes, with the `reason` field set.
    const GOLDEN_FAILED_HEX: &str = concat!(
        "080112076167656e742d31182b20092a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d3093080d095ffbc315204746578746a0663616c6c2d39721870",
        "65726d616e656e74204c4c4d206572726f723a20626164",
    );

    fn golden_failed_envelope() -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq: 43,
            kind: Kind::LlmFailed as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_235,
            }),
            timestamp_ms: 1_700_000_000_000,
            payload_codec: "text".into(),
            call_id: Some("call-9".into()),
            reason: Some("permanent LLM error: bad".into()),
            ..Default::default()
        }
    }

    /// Wire bytes of [`golden_tool_intent_envelope`]: a tool intent, with a
    /// JSON `ToolRequest` payload.
    const GOLDEN_TOOL_INTENT_HEX: &str = concat!(
        "080112076167656e742d31182c200a2a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d4093080d095ffbc314a257b22746f6f6c223a22726566756e64",
        "222c2261726773223a7b22616d6f756e74223a357d7d52046a736f6e6a0a6167",
        "656e742d313a3434",
    );

    fn golden_tool_intent_envelope() -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq: 44,
            kind: Kind::ToolIntent as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_236,
            }),
            timestamp_ms: 1_700_000_000_000,
            payload: br#"{"tool":"refund","args":{"amount":5}}"#.to_vec(),
            payload_codec: "json".into(),
            call_id: Some("agent-1:44".into()),
            ..Default::default()
        }
    }

    fn from_hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn to_hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn golden_bytes_decode_to_the_expected_envelope() {
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_HEX)).unwrap();
        assert_eq!(decoded, golden_envelope());
        assert_eq!(decoded.kind(), Kind::LlmResult);
        assert_eq!(decoded.command_id.as_deref(), Some("cmd-7"));
        assert_eq!(decoded.call_id.as_deref(), Some("call-9"));
        assert_eq!(decoded.cause.unwrap().offset, 1_234);
        assert_eq!(decoded.encryption.unwrap().algorithm, "aes-256-gcm");
    }

    #[test]
    fn expected_envelope_encodes_to_the_golden_bytes() {
        assert_eq!(to_hex(&golden_envelope().encode_to_vec()), GOLDEN_HEX);
    }

    #[test]
    fn golden_failed_bytes_round_trip() {
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_FAILED_HEX)).unwrap();
        assert_eq!(decoded, golden_failed_envelope());
        assert_eq!(decoded.kind(), Kind::LlmFailed);
        assert_eq!(decoded.reason.as_deref(), Some("permanent LLM error: bad"));
        assert_eq!(
            to_hex(&golden_failed_envelope().encode_to_vec()),
            GOLDEN_FAILED_HEX
        );
    }

    #[test]
    fn golden_tool_intent_bytes_round_trip() {
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_TOOL_INTENT_HEX)).unwrap();
        assert_eq!(decoded, golden_tool_intent_envelope());
        assert_eq!(decoded.kind(), Kind::ToolIntent);
        assert_eq!(decoded.call_id.as_deref(), Some("agent-1:44"));
        let request: ToolRequest = serde_json::from_slice(&decoded.payload).unwrap();
        assert_eq!(
            request,
            ToolRequest {
                tool: "refund".into(),
                args: serde_json::json!({ "amount": 5 }),
            }
        );
        assert_eq!(
            to_hex(&golden_tool_intent_envelope().encode_to_vec()),
            GOLDEN_TOOL_INTENT_HEX
        );
    }

    /// Wire bytes of [`golden_blob_envelope`]: an event whose payload was
    /// moved to the blob store, so `payload` is empty and `blob` is set.
    /// Encoded by hand from the Protobuf wire format, then checked against
    /// this code.
    const GOLDEN_BLOB_HEX: &str = concat!(
        "080112076167656e742d31182d20032a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d5093080d095ffbc3152046a736f6e7a380a20dddddddddddddd",
        "dddddddddddddddddddddddddddddddddddddddddddddddddd108080401a1061",
        "70706c69636174696f6e2f6a736f6e",
    );

    fn golden_blob_envelope() -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq: 45,
            kind: Kind::Event as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_237,
            }),
            timestamp_ms: 1_700_000_000_000,
            payload_codec: "json".into(),
            blob: Some(BlobRef {
                hash: vec![0xdd; 32],
                size: 1_048_576,
                media_type: "application/json".into(),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn golden_blob_bytes_round_trip() {
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_BLOB_HEX)).unwrap();
        assert_eq!(decoded, golden_blob_envelope());
        assert!(decoded.payload.is_empty());
        let blob = decoded.blob.unwrap();
        assert_eq!((blob.hash.len(), blob.size), (32, 1_048_576));
        assert_eq!(blob.media_type, "application/json");
        assert_eq!(
            to_hex(&golden_blob_envelope().encode_to_vec()),
            GOLDEN_BLOB_HEX
        );
    }

    /// Field 15 is additive: an envelope without a blob encodes to the bytes
    /// it had in M2a, so every journal written before still decodes as it was.
    #[test]
    fn envelope_without_blob_keeps_its_m2a_bytes() {
        for (envelope, hex) in [
            (golden_envelope(), GOLDEN_HEX),
            (golden_failed_envelope(), GOLDEN_FAILED_HEX),
            (golden_tool_intent_envelope(), GOLDEN_TOOL_INTENT_HEX),
        ] {
            assert!(envelope.blob.is_none());
            assert_eq!(to_hex(&envelope.encode_to_vec()), hex);
            assert!(
                Envelope::decode_from(&from_hex(hex))
                    .unwrap()
                    .blob
                    .is_none()
            );
        }
    }

    /// Wire bytes of [`golden_erased_envelope`]: the record of an erase
    /// order, kind 17 with an empty payload. Encoded by hand from the
    /// Protobuf wire format, then checked against this code.
    const GOLDEN_ERASED_HEX: &str = concat!(
        "080112076167656e742d31182e20112a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc315204746578745a09636d642d6572617365",
    );

    fn golden_erased_envelope() -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq: 46,
            kind: Kind::Erased as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_238,
            }),
            timestamp_ms: 1_700_000_000_000,
            payload_codec: "text".into(),
            command_id: Some("cmd-erase".into()),
            ..Default::default()
        }
    }

    #[test]
    fn erased_kind_is_17_on_the_wire() {
        assert_eq!(Kind::Erased as i32, 17);
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_ERASED_HEX)).unwrap();
        assert_eq!(decoded, golden_erased_envelope());
        assert_eq!(decoded.kind(), Kind::Erased);
        assert!(decoded.payload.is_empty() && decoded.encryption.is_none());
        assert_eq!(
            to_hex(&golden_erased_envelope().encode_to_vec()),
            GOLDEN_ERASED_HEX
        );
    }

    /// A conversation record shaped like [`golden_erased_envelope`]: kind
    /// `kind`, seq `seq`, a JSON payload and, if given, a call id.
    fn golden_conversation_envelope(
        kind: Kind,
        seq: u64,
        payload: &str,
        call_id: Option<&str>,
    ) -> Envelope {
        Envelope {
            schema_version: 1,
            agent_id: "agent-1".into(),
            seq,
            kind: kind as i32,
            cause: Some(Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 1_238,
            }),
            timestamp_ms: 1_700_000_000_000,
            payload: payload.as_bytes().to_vec(),
            payload_codec: "json".into(),
            call_id: call_id.map(str::to_owned),
            ..Default::default()
        }
    }

    /// Payload of the golden `CompactionStarted` record.
    const GOLDEN_COMPACTION_JSON: &str = r#"{"summary_call":"a:9","cut_seq":5,"generator":"rolling","deferred":{"call_id":"a:8","upto_seq":7,"request":{"model":"m","max_tokens":64}}}"#;
    /// Payload of the golden `ContextViewUpdated` record.
    const GOLDEN_VIEW_UPDATE_JSON: &str =
        r#"{"version":1,"generator":"rolling","covers_up_to":5,"summary":"s","call_id":"a:9"}"#;

    /// Wire bytes of a `ConversationChanged` record (seq 47, payload
    /// `{"retract":2}`); holds the kind as `20 12`.
    const GOLDEN_CONVERSATION_CHANGED_HEX: &str = concat!(
        "080112076167656e742d31182f20122a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a0d7b2272657472616374223a327d5204",
        "6a736f6e",
    );
    /// Wire bytes of a `CompactionStarted` record (seq 48, call id
    /// `agent-1:47`); holds the kind as `20 13`.
    const GOLDEN_COMPACTION_STARTED_HEX: &str = concat!(
        "080112076167656e742d31183020132a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a8a017b2273756d6d6172795f63616c6c",
        "223a22613a39222c226375745f736571223a352c2267656e657261746f72223a",
        "22726f6c6c696e67222c226465666572726564223a7b2263616c6c5f6964223a",
        "22613a38222c227570746f5f736571223a372c2272657175657374223a7b226d",
        "6f64656c223a226d222c226d61785f746f6b656e73223a36347d7d7d52046a73",
        "6f6e6a0a6167656e742d313a3437",
    );
    /// Wire bytes of a `ContextViewUpdated` record (seq 49); holds the kind
    /// as `20 14`.
    const GOLDEN_CONTEXT_VIEW_UPDATED_HEX: &str = concat!(
        "080112076167656e742d31183120142a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a527b2276657273696f6e223a312c2267",
        "656e657261746f72223a22726f6c6c696e67222c22636f766572735f75705f74",
        "6f223a352c2273756d6d617279223a2273222c2263616c6c5f6964223a22613a",
        "39227d52046a736f6e",
    );

    #[test]
    fn conversation_kinds_round_trip_their_golden_bytes() {
        let cases = [
            (
                golden_conversation_envelope(
                    Kind::ConversationChanged,
                    47,
                    r#"{"retract":2}"#,
                    None,
                ),
                GOLDEN_CONVERSATION_CHANGED_HEX,
            ),
            (
                golden_conversation_envelope(
                    Kind::CompactionStarted,
                    48,
                    GOLDEN_COMPACTION_JSON,
                    Some("agent-1:47"),
                ),
                GOLDEN_COMPACTION_STARTED_HEX,
            ),
            (
                golden_conversation_envelope(
                    Kind::ContextViewUpdated,
                    49,
                    GOLDEN_VIEW_UPDATE_JSON,
                    None,
                ),
                GOLDEN_CONTEXT_VIEW_UPDATED_HEX,
            ),
        ];
        for (envelope, hex) in cases {
            assert_eq!(Envelope::decode_from(&from_hex(hex)).unwrap(), envelope);
            assert_eq!(to_hex(&envelope.encode_to_vec()), hex);
        }
        // The pinned payloads are the payload types' JSON.
        let compaction: crate::Compaction = serde_json::from_str(GOLDEN_COMPACTION_JSON).unwrap();
        assert_eq!(
            serde_json::to_string(&compaction).unwrap(),
            GOLDEN_COMPACTION_JSON
        );
        let update: crate::ViewUpdate = serde_json::from_str(GOLDEN_VIEW_UPDATE_JSON).unwrap();
        assert_eq!(
            serde_json::to_string(&update).unwrap(),
            GOLDEN_VIEW_UPDATE_JSON
        );
    }

    /// Payload of the golden `TimerScheduled` and `TimerFired` records.
    const GOLDEN_TIMER_DUE_JSON: &str = r#"{"id":"t-1","due":1700000060000}"#;
    /// Payload of the golden `TimerCancelled` record.
    const GOLDEN_TIMER_ID_JSON: &str = r#"{"id":"t-1"}"#;

    #[test]
    fn kind_wire_values_are_pinned() {
        assert_eq!(Kind::Unspecified as i32, 0);
        assert_eq!(Kind::InputReceived as i32, 1);
        assert_eq!(Kind::InputRejected as i32, 2);
        assert_eq!(Kind::Event as i32, 3);
        assert_eq!(Kind::LlmIntent as i32, 4);
        assert_eq!(Kind::LlmResult as i32, 5);
        assert_eq!(Kind::DuplicateResultIgnored as i32, 6);
        assert_eq!(Kind::OutputEmitted as i32, 7);
        assert_eq!(Kind::ResultRejected as i32, 8);
        assert_eq!(Kind::LlmFailed as i32, 9);
        assert_eq!(Kind::ToolIntent as i32, 10);
        assert_eq!(Kind::ToolResult as i32, 11);
        assert_eq!(Kind::ToolFailed as i32, 12);
        assert_eq!(Kind::ToolUnknown as i32, 13);
        assert_eq!(Kind::ToolRejected as i32, 14);
        assert_eq!(Kind::LateResult as i32, 15);
        assert_eq!(Kind::ToolRetry as i32, 16);
        assert_eq!(Kind::Erased as i32, 17);
        assert_eq!(Kind::ConversationChanged as i32, 18);
        assert_eq!(Kind::CompactionStarted as i32, 19);
        assert_eq!(Kind::ContextViewUpdated as i32, 20);
        assert_eq!(Kind::TimerScheduled as i32, 21);
        assert_eq!(Kind::TimerCancelled as i32, 22);
        assert_eq!(Kind::TimerFired as i32, 23);
        assert_eq!(Kind::WaitOpened as i32, 24);
        assert_eq!(Kind::WaitClosed as i32, 25);
        assert_eq!(Kind::MessageSent as i32, 26);
    }

    /// Payload of the golden `WaitOpened` record without a timeout.
    const GOLDEN_WAIT_JSON: &str = r#"{"wait":"agent-1:w1"}"#;
    /// Payload of the golden `WaitOpened` record with a timeout.
    const GOLDEN_WAIT_DUE_JSON: &str = r#"{"wait":"agent-1:w1","due":1700000060000}"#;
    /// Payload of the golden `WaitClosed` record.
    const GOLDEN_WAIT_CLOSED_JSON: &str = r#"{"wait":"agent-1:w1","how":"answered"}"#;

    /// Wire bytes of a `WaitOpened` record (seq 53, payload
    /// [`GOLDEN_WAIT_JSON`]); holds the kind as `20 18`.
    const GOLDEN_WAIT_OPENED_HEX: &str = concat!(
        "080112076167656e742d31183520182a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a157b2277616974223a226167656e742d",
        "313a7731227d52046a736f6e",
    );
    /// Wire bytes of a `WaitOpened` record (seq 54, payload
    /// [`GOLDEN_WAIT_DUE_JSON`]).
    const GOLDEN_WAIT_OPENED_DUE_HEX: &str = concat!(
        "080112076167656e742d31183620182a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a297b2277616974223a226167656e742d",
        "313a7731222c22647565223a313730303030303036303030307d52046a736f6e",
    );
    /// Wire bytes of a `WaitClosed` record (seq 55, payload
    /// [`GOLDEN_WAIT_CLOSED_JSON`]); holds the kind as `20 19`.
    const GOLDEN_WAIT_CLOSED_HEX: &str = concat!(
        "080112076167656e742d31183720192a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a267b2277616974223a226167656e742d",
        "313a7731222c22686f77223a22616e737765726564227d52046a736f6e",
    );

    #[test]
    fn wait_kinds_round_trip_their_golden_bytes() {
        use crate::waits::{OpenedRecord, WaitEnd, closed_payload, opened_payload};
        use crate::{AgentId, Timestamp, WaitId};
        let cases = [
            (
                Kind::WaitOpened,
                53,
                GOLDEN_WAIT_JSON,
                GOLDEN_WAIT_OPENED_HEX,
            ),
            (
                Kind::WaitOpened,
                54,
                GOLDEN_WAIT_DUE_JSON,
                GOLDEN_WAIT_OPENED_DUE_HEX,
            ),
            (
                Kind::WaitClosed,
                55,
                GOLDEN_WAIT_CLOSED_JSON,
                GOLDEN_WAIT_CLOSED_HEX,
            ),
        ];
        for (kind, seq, payload, hex) in cases {
            let envelope = golden_conversation_envelope(kind, seq, payload, None);
            let decoded = Envelope::decode_from(&from_hex(hex)).unwrap();
            assert_eq!(decoded, envelope);
            assert_eq!(decoded.kind(), kind);
            assert_eq!(to_hex(&envelope.encode_to_vec()), hex);
        }
        // The pinned payloads are the payload types' JSON.
        let wait = WaitId::derive(&AgentId::from("agent-1"), 1);
        assert_eq!(
            opened_payload(&wait, None, None),
            GOLDEN_WAIT_JSON.as_bytes()
        );
        let due = Timestamp::from_millis(1_700_000_060_000);
        assert_eq!(
            opened_payload(&wait, Some(due), None),
            GOLDEN_WAIT_DUE_JSON.as_bytes()
        );
        for json in [GOLDEN_WAIT_JSON, GOLDEN_WAIT_DUE_JSON] {
            let record: OpenedRecord = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&record).unwrap(), json);
        }
        assert_eq!(
            closed_payload(&wait, WaitEnd::Answered),
            GOLDEN_WAIT_CLOSED_JSON.as_bytes()
        );
        for (how, text) in [
            (WaitEnd::Answered, "answered"),
            (WaitEnd::TimedOut, "timed_out"),
            (WaitEnd::Closed, "closed"),
        ] {
            let expected = format!(r#"{{"wait":"agent-1:w1","how":"{text}"}}"#);
            assert_eq!(closed_payload(&wait, how), expected.as_bytes());
        }
    }

    /// Wire bytes of a `TimerScheduled` record (seq 50, payload
    /// [`GOLDEN_TIMER_DUE_JSON`]); holds the kind as `20 15`.
    const GOLDEN_TIMER_SCHEDULED_HEX: &str = concat!(
        "080112076167656e742d31183220152a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a207b226964223a22742d31222c226475",
        "65223a313730303030303036303030307d52046a736f6e",
    );
    /// Wire bytes of a `TimerCancelled` record (seq 51, payload
    /// [`GOLDEN_TIMER_ID_JSON`]); holds the kind as `20 16`.
    const GOLDEN_TIMER_CANCELLED_HEX: &str = concat!(
        "080112076167656e742d31183320162a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a0c7b226964223a22742d31227d52046a",
        "736f6e",
    );
    /// Wire bytes of a `TimerFired` record (seq 52, payload
    /// [`GOLDEN_TIMER_DUE_JSON`]); holds the kind as `20 17`.
    const GOLDEN_TIMER_FIRED_HEX: &str = concat!(
        "080112076167656e742d31183420172a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a207b226964223a22742d31222c226475",
        "65223a313730303030303036303030307d52046a736f6e",
    );

    #[test]
    fn timer_kinds_round_trip_their_golden_bytes() {
        let cases = [
            (
                Kind::TimerScheduled,
                50,
                GOLDEN_TIMER_DUE_JSON,
                GOLDEN_TIMER_SCHEDULED_HEX,
            ),
            (
                Kind::TimerCancelled,
                51,
                GOLDEN_TIMER_ID_JSON,
                GOLDEN_TIMER_CANCELLED_HEX,
            ),
            (
                Kind::TimerFired,
                52,
                GOLDEN_TIMER_DUE_JSON,
                GOLDEN_TIMER_FIRED_HEX,
            ),
        ];
        for (kind, seq, payload, hex) in cases {
            let envelope = golden_conversation_envelope(kind, seq, payload, None);
            let decoded = Envelope::decode_from(&from_hex(hex)).unwrap();
            assert_eq!(decoded, envelope);
            assert_eq!(decoded.kind(), kind);
            assert_eq!(to_hex(&envelope.encode_to_vec()), hex);
        }
        // The pinned payloads are the payload types' JSON.
        let due: crate::timers::DueRecord = serde_json::from_str(GOLDEN_TIMER_DUE_JSON).unwrap();
        assert_eq!(serde_json::to_string(&due).unwrap(), GOLDEN_TIMER_DUE_JSON);
        assert_eq!(
            crate::timers::due_payload("t-1", crate::Timestamp::from_millis(1_700_000_060_000)),
            GOLDEN_TIMER_DUE_JSON.as_bytes()
        );
        let id: crate::timers::IdRecord = serde_json::from_str(GOLDEN_TIMER_ID_JSON).unwrap();
        assert_eq!(serde_json::to_string(&id).unwrap(), GOLDEN_TIMER_ID_JSON);
    }

    /// Payload of the golden `MessageSent` record.
    const GOLDEN_MESSAGE_JSON: &str =
        r#"{"to":{"type":"ledger","id":"l-1"},"what":"message","body":{"n":5}}"#;

    /// Wire bytes of a `MessageSent` record (seq 56, payload
    /// [`GOLDEN_MESSAGE_JSON`]); holds the kind as `20 1a`. Encoded by hand
    /// from the Protobuf wire format, then checked against this code.
    const GOLDEN_MESSAGE_SENT_HEX: &str = concat!(
        "080112076167656e742d311838201a2a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a437b22746f223a7b2274797065223a22",
        "6c6564676572222c226964223a226c2d31227d2c2277686174223a226d657373",
        "616765222c22626f6479223a7b226e223a357d7d52046a736f6e",
    );
    /// Wire bytes of an `InputReceived` record (seq 57, payload `{"n":5}`)
    /// standing for a message from the agent `d-1` of type `desk` with the
    /// ask `d-1:w2`: field 16 follows the codec, as `82 01`. Encoded by
    /// hand, as above.
    const GOLDEN_PEER_HEX: &str = concat!(
        "080112076167656e742d31183920012a170a10747275736f2e742e636f6d6d61",
        "6e6473100318d6093080d095ffbc314a077b226e223a357d52046a736f6e8201",
        "130a046465736b1203642d311a06642d313a7732",
    );

    #[test]
    fn message_sent_round_trips_its_golden_bytes() {
        let envelope =
            golden_conversation_envelope(Kind::MessageSent, 56, GOLDEN_MESSAGE_JSON, None);
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_MESSAGE_SENT_HEX)).unwrap();
        assert_eq!(decoded, envelope);
        assert_eq!(decoded.kind(), Kind::MessageSent);
        assert_eq!(to_hex(&envelope.encode_to_vec()), GOLDEN_MESSAGE_SENT_HEX);
    }

    #[test]
    fn peer_round_trips_its_golden_bytes() {
        let envelope = Envelope {
            peer: Some(Peer {
                agent_type: "desk".into(),
                agent_id: "d-1".into(),
                ask: Some("d-1:w2".into()),
                outcome: None,
            }),
            ..golden_conversation_envelope(Kind::InputReceived, 57, r#"{"n":5}"#, None)
        };
        let decoded = Envelope::decode_from(&from_hex(GOLDEN_PEER_HEX)).unwrap();
        assert_eq!(decoded, envelope);
        assert_eq!(to_hex(&envelope.encode_to_vec()), GOLDEN_PEER_HEX);
    }

    /// Field 16 is additive: an envelope without a peer encodes to the bytes
    /// it had in M4a.
    #[test]
    fn envelope_without_a_peer_encodes_as_before() {
        for (envelope, hex) in [
            (golden_envelope(), GOLDEN_HEX),
            (golden_failed_envelope(), GOLDEN_FAILED_HEX),
            (golden_tool_intent_envelope(), GOLDEN_TOOL_INTENT_HEX),
            (golden_blob_envelope(), GOLDEN_BLOB_HEX),
            (golden_erased_envelope(), GOLDEN_ERASED_HEX),
        ] {
            assert!(envelope.peer.is_none());
            assert_eq!(to_hex(&envelope.encode_to_vec()), hex);
            let decoded = Envelope::decode_from(&from_hex(hex)).unwrap();
            assert!(decoded.peer.is_none());
        }
    }

    #[test]
    fn kind_accessor_returns_typed_variants() {
        let e = sample_envelope("a", 1, vec![]);
        assert_eq!(e.kind(), Kind::Event);
        assert_ne!(Kind::InputReceived, Kind::InputRejected);
        let _ = [
            Kind::LlmIntent,
            Kind::LlmResult,
            Kind::DuplicateResultIgnored,
            Kind::OutputEmitted,
        ];
    }
}
