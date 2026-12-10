//! The Protobuf journal envelope.

use prost::Message;

#[allow(missing_docs)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/truso.v1.rs"));
}

pub use generated::{Cause, Encryption, Envelope, Kind};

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
        assert!(e.command_id.is_none() && e.encryption.is_none());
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
