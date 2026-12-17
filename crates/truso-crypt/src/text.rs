use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::key::is_key_id;
use crate::{
    ALGORITHM, Aad, AgentKey, CryptError, NONCE_BYTES, TAG_BYTES, TEXT_PREFIX, open, seal,
};

/// Seals `text` and returns `enc:` followed by the standard padded base64 of
/// nonce, ciphertext and tag.
pub fn seal_text(key: &AgentKey, aad: &Aad<'_>, text: &str) -> Result<String, CryptError> {
    let sealed = seal(key, aad, text.as_bytes())?;
    let mut raw = Vec::with_capacity(NONCE_BYTES + sealed.ciphertext.len());
    raw.extend_from_slice(&sealed.nonce);
    raw.extend_from_slice(&sealed.ciphertext);
    Ok(format!("{TEXT_PREFIX}{}", STANDARD.encode(raw)))
}

/// Opens a value made by [`seal_text`]. A value without the prefix, with bad
/// base64 or too short is [`CryptError::Format`]; an authentication failure or
/// non-UTF-8 plaintext is [`CryptError::Open`].
pub fn open_text(key: &AgentKey, aad: &Aad<'_>, value: &str) -> Result<String, CryptError> {
    let encoded = value
        .strip_prefix(TEXT_PREFIX)
        .ok_or_else(|| CryptError::Format("missing enc: prefix".into()))?;
    let raw = STANDARD
        .decode(encoded)
        .map_err(|_| CryptError::Format("invalid base64".into()))?;
    if raw.len() < NONCE_BYTES + TAG_BYTES {
        return Err(CryptError::Format("sealed value too short".into()));
    }
    let (nonce, ciphertext) = raw.split_at(NONCE_BYTES);
    let plain = open(key, aad, nonce, ciphertext)?;
    String::from_utf8(plain).map_err(|_| CryptError::Open)
}

/// Whether `value` has the sealed-text prefix. Says nothing about validity.
pub fn is_sealed_text(value: &str) -> bool {
    value.starts_with(TEXT_PREFIX)
}

/// The value of the `truso-enc` header: which key and nonce sealed a payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncHeader {
    /// The id of the key that sealed the payload.
    pub key_id: String,
    /// The nonce used.
    pub nonce: [u8; NONCE_BYTES],
}

impl EncHeader {
    /// `<key id>:aes-256-gcm:<base64 nonce>`.
    pub fn to_value(&self) -> String {
        format!(
            "{}:{ALGORITHM}:{}",
            self.key_id,
            STANDARD.encode(self.nonce)
        )
    }

    /// Parses a value made by [`EncHeader::to_value`].
    pub fn parse(value: &str) -> Result<EncHeader, CryptError> {
        let mut parts = value.split(':');
        let (Some(key_id), Some(algorithm), Some(nonce), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(CryptError::Format("header needs 3 fields".into()));
        };
        if !is_key_id(key_id) {
            return Err(CryptError::Format("bad key id".into()));
        }
        if algorithm != ALGORITHM {
            return Err(CryptError::Format("unsupported algorithm".into()));
        }
        let nonce = STANDARD
            .decode(nonce)
            .ok()
            .and_then(|n| <[u8; NONCE_BYTES]>::try_from(n).ok())
            .ok_or_else(|| CryptError::Format("bad nonce".into()))?;
        Ok(EncHeader {
            key_id: key_id.to_owned(),
            nonce,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn aad() -> Aad<'static> {
        Aad::Reason {
            agent_id: "a",
            seq: 1,
            kind: 5,
        }
    }

    #[test]
    fn text_round_trip_and_prefix() {
        let k = AgentKey::generate().unwrap();
        let sealed = seal_text(&k, &aad(), "hello ünïcode").unwrap();
        assert!(sealed.starts_with("enc:"));
        assert!(is_sealed_text(&sealed));
        assert!(!is_sealed_text("hello"));
        assert!(!sealed.contains("hello"));
        assert_eq!(open_text(&k, &aad(), &sealed).unwrap(), "hello ünïcode");
        assert_eq!(
            open_text(&k, &aad(), &seal_text(&k, &aad(), "").unwrap()).unwrap(),
            ""
        );
    }

    #[test]
    fn open_text_refuses_plain_and_garbled() {
        let k = AgentKey::generate().unwrap();
        let five = format!("enc:{}", STANDARD.encode([1u8; 5]));
        // Long enough to pass the length check but not authentic.
        let forged = format!("enc:{}", STANDARD.encode([1u8; 40]));
        for bad in ["boom", "enc:!!!", "enc:", five.as_str(), forged.as_str()] {
            assert!(
                matches!(
                    open_text(&k, &aad(), bad),
                    Err(CryptError::Format(_) | CryptError::Open)
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn open_text_binds_key_and_context() {
        let k = AgentKey::generate().unwrap();
        let sealed = seal_text(&k, &aad(), "x").unwrap();
        let other_aad = Aad::Reason {
            agent_id: "a",
            seq: 2,
            kind: 5,
        };
        assert!(matches!(
            open_text(&k, &other_aad, &sealed),
            Err(CryptError::Open)
        ));
        assert!(matches!(
            open_text(&AgentKey::generate().unwrap(), &aad(), &sealed),
            Err(CryptError::Open)
        ));
    }

    #[test]
    fn enc_header_round_trip_and_refusals() {
        let h = EncHeader {
            key_id: "0123456789abcdef".into(),
            nonce: [9u8; NONCE_BYTES],
        };
        assert_eq!(EncHeader::parse(&h.to_value()).unwrap(), h);
        assert!(h.to_value().starts_with("0123456789abcdef:aes-256-gcm:"));
        let nonce = STANDARD.encode([9u8; NONCE_BYTES]);
        let short = STANDARD.encode([9u8; 11]);
        for bad in [
            format!("0123456789abcdef:{nonce}"),
            format!("0123456789abcdef:aes-128-gcm:{nonce}"),
            format!("0123456789abcdef:aes-256-gcm:{short}"),
            format!("0123456789abcdef:aes-256-gcm:{nonce}:extra"),
            format!("NOTAKEYID:aes-256-gcm:{nonce}"),
            "0123456789abcdef:aes-256-gcm:!!!".to_owned(),
        ] {
            assert!(
                matches!(EncHeader::parse(&bad), Err(CryptError::Format(_))),
                "{bad}"
            );
        }
    }

    #[test]
    fn open_error_text_holds_no_input() {
        assert_eq!(CryptError::Open.to_string(), "decryption failed");
    }
}
