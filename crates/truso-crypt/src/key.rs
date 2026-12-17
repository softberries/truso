use std::fmt;
use std::sync::Arc;

use aws_lc_rs::rand;
use zeroize::Zeroizing;

use crate::{CryptError, KEY_BYTES};

const ID_BYTES: usize = 8;
const ID_CHARS: usize = ID_BYTES * 2;

/// An agent's AES-256-GCM key and its id.
///
/// Clones share the key bytes, which are zeroed when the last clone drops.
#[derive(Clone)]
pub struct AgentKey {
    id: String,
    bytes: Arc<Zeroizing<[u8; KEY_BYTES]>>,
}

impl AgentKey {
    /// A new key of random bytes with a random id (16 lowercase hex characters).
    pub fn generate() -> Result<AgentKey, CryptError> {
        let mut bytes = Zeroizing::new([0u8; KEY_BYTES]);
        rand::fill(bytes.as_mut_slice()).map_err(|_| CryptError::Random)?;
        let mut id_bytes = [0u8; ID_BYTES];
        rand::fill(&mut id_bytes).map_err(|_| CryptError::Random)?;
        Ok(AgentKey {
            id: hex(&id_bytes),
            bytes: Arc::new(bytes),
        })
    }

    /// A key from stored parts. `id` must be 16 lowercase hex characters and
    /// `bytes` exactly 32 long.
    pub fn from_parts(id: &str, bytes: &[u8]) -> Result<AgentKey, CryptError> {
        if !is_key_id(id) {
            return Err(CryptError::Key(
                "id must be 16 lowercase hex characters".into(),
            ));
        }
        let array: [u8; KEY_BYTES] = bytes
            .try_into()
            .map_err(|_| CryptError::Key(format!("key must be {KEY_BYTES} bytes")))?;
        Ok(AgentKey {
            id: id.to_owned(),
            bytes: Arc::new(Zeroizing::new(array)),
        })
    }

    /// The key id: 16 lowercase hex characters.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The raw key bytes. For storage backends that persist the key; do not log
    /// or otherwise display them.
    pub fn expose(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

impl PartialEq for AgentKey {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.bytes.as_slice() == other.bytes.as_slice()
    }
}

impl fmt::Debug for AgentKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentKey").field("id", &self.id).finish()
    }
}

/// Whether `id` is 16 lowercase hex characters.
pub(crate) fn is_key_id(id: &str) -> bool {
    id.len() == ID_CHARS && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[usize::from(b >> 4)] as char);
        out.push(DIGITS[usize::from(b & 0x0f)] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;

    use super::*;

    #[test]
    fn key_debug_shows_only_the_id() {
        let k = AgentKey::generate().unwrap();
        let shown = format!("{k:?}");
        assert!(shown.contains(k.id()));
        assert_eq!(shown, format!("AgentKey {{ id: \"{}\" }}", k.id()));
        let hex_form = k
            .expose()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert!(!shown.contains(&hex_form));
        assert!(!shown.contains(&STANDARD.encode(k.expose())));
    }

    #[test]
    fn key_id_is_16_lowercase_hex() {
        for _ in 0..50 {
            let k = AgentKey::generate().unwrap();
            assert_eq!(k.id().len(), 16);
            assert!(
                k.id()
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            );
            assert_eq!(k.expose().len(), KEY_BYTES);
        }
        assert_ne!(
            AgentKey::generate().unwrap().id(),
            AgentKey::generate().unwrap().id()
        );
    }

    #[test]
    fn from_parts_refuses_bad_id_and_bad_length() {
        let bytes = [7u8; KEY_BYTES];
        let ok = AgentKey::from_parts("0123456789abcdef", &bytes).unwrap();
        assert_eq!(ok.id(), "0123456789abcdef");
        assert_eq!(ok.expose(), &bytes);
        for bad_id in [
            "",
            "0123456789abcde",
            "0123456789abcdef0",
            "0123456789ABCDEF",
            "0123456789abcdeg",
        ] {
            assert!(matches!(
                AgentKey::from_parts(bad_id, &bytes),
                Err(CryptError::Key(_))
            ));
        }
        for len in [0, 16, 31, 33, 64] {
            assert!(matches!(
                AgentKey::from_parts("0123456789abcdef", &vec![7u8; len]),
                Err(CryptError::Key(_))
            ));
        }
    }

    #[test]
    fn equality_compares_id_and_bytes() {
        let a = AgentKey::from_parts("0123456789abcdef", &[1u8; KEY_BYTES]).unwrap();
        assert_eq!(a, a.clone());
        let other_id = AgentKey::from_parts("0123456789abcdee", &[1u8; KEY_BYTES]).unwrap();
        let other_bytes = AgentKey::from_parts("0123456789abcdef", &[2u8; KEY_BYTES]).unwrap();
        assert_ne!(a, other_id);
        assert_ne!(a, other_bytes);
    }
}
