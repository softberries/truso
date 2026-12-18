//! Payload codecs.

use serde::{Serialize, de::DeserializeOwned};

/// Failure to encode or decode a payload.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The value could not be encoded.
    #[error("encode failed: {0}")]
    Encode(String),
    /// The bytes could not be decoded into the requested type.
    #[error("decode failed: {0}")]
    Decode(String),
}

/// A named serialization format for agent payloads.
pub trait Codec {
    /// Name recorded in `Envelope::payload_codec`.
    const NAME: &'static str;

    /// Encodes a value to bytes.
    fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, CodecError>;

    /// Decodes bytes into a value.
    fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, CodecError>;
}

/// JSON codec backed by `serde_json`.
pub struct JsonCodec;

impl Codec for JsonCodec {
    const NAME: &'static str = "json";

    fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, CodecError> {
        serde_json::to_vec(v).map_err(|e| CodecError::Encode(e.to_string()))
    }

    fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, CodecError> {
        serde_json::from_slice(b).map_err(|e| CodecError::Decode(e.to_string()))
    }
}

/// What JSON decode error `e` of a payload of `len` bytes says without any
/// of the payload's content: the error's category and position, and the
/// length. serde_json's own text quotes values it could not take, which
/// for a payload of an encrypted agent type is plaintext.
pub fn json_decode_fault(e: &serde_json::Error, len: usize) -> String {
    let category = match e.classify() {
        serde_json::error::Category::Io => "i/o",
        serde_json::error::Category::Syntax => "syntax",
        serde_json::error::Category::Data => "data",
        serde_json::error::Category::Eof => "end of input",
    };
    format!(
        "{category} error at line {} column {} of {len} bytes",
        e.line(),
        e.column()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[test]
    fn json_codec_round_trips_and_rejects_bad_input() {
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct P {
            n: i64,
        }
        assert_eq!(
            JsonCodec::decode::<P>(&JsonCodec::encode(&P { n: 3 }).unwrap()).unwrap(),
            P { n: 3 }
        );
        assert!(JsonCodec::decode::<P>(b"not json").is_err());
        assert_eq!(JsonCodec::NAME, "json");
    }
}
