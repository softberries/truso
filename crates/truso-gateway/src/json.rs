//! The JSON objects answers are made of.

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use serde::Serialize;
use serde_json::value::RawValue;
use truso_core::{Codec, JsonCodec};
use truso_storage::OutputMessage;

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

#[cfg(test)]
mod tests {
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
}
