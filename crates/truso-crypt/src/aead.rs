use aws_lc_rs::aead::{self, AES_256_GCM, LessSafeKey, UnboundKey};
use aws_lc_rs::rand;

use crate::{AgentKey, CryptError, NONCE_BYTES, TAG_BYTES};

/// The context a sealed value is bound to, as additional authenticated data.
///
/// A value sealed for one context does not open under another, so ciphertext
/// cannot be moved between records, kinds or agents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Aad<'a> {
    /// A journal event payload.
    Journal {
        /// The agent the event belongs to.
        agent_id: &'a str,
        /// The event's sequence number.
        seq: u64,
        /// The event's kind.
        kind: i32,
    },
    /// The reason carried by a journal event.
    Reason {
        /// The agent the event belongs to.
        agent_id: &'a str,
        /// The event's sequence number.
        seq: u64,
        /// The event's kind.
        kind: i32,
    },
    /// A stored effect outcome.
    Outcome {
        /// The agent the call belongs to.
        agent_id: &'a str,
        /// The effect call id.
        call_id: &'a str,
    },
    /// The reason stored with an effect outcome.
    OutcomeReason {
        /// The agent the call belongs to.
        agent_id: &'a str,
        /// The effect call id.
        call_id: &'a str,
    },
    /// A dead-lettered record.
    Dead {
        /// The agent the record belongs to.
        agent_id: &'a str,
        /// The source partition.
        partition: i32,
        /// The source offset.
        offset: i64,
    },
    /// An agent's snapshot.
    Snapshot {
        /// The agent the snapshot belongs to.
        agent_id: &'a str,
        /// The sequence number the snapshot's agent is at: the next event's.
        next_seq: u64,
    },
}

impl Aad<'_> {
    /// The bytes authenticated with the data: one tag byte (1 to 6 in the order
    /// of the variants), then each field. Strings are a big-endian `u32` length
    /// followed by the bytes; integers are big-endian.
    pub fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match *self {
            Aad::Journal {
                agent_id,
                seq,
                kind,
            } => {
                out.push(1);
                put_str(&mut out, agent_id);
                out.extend_from_slice(&seq.to_be_bytes());
                out.extend_from_slice(&kind.to_be_bytes());
            }
            Aad::Reason {
                agent_id,
                seq,
                kind,
            } => {
                out.push(2);
                put_str(&mut out, agent_id);
                out.extend_from_slice(&seq.to_be_bytes());
                out.extend_from_slice(&kind.to_be_bytes());
            }
            Aad::Outcome { agent_id, call_id } => {
                out.push(3);
                put_str(&mut out, agent_id);
                put_str(&mut out, call_id);
            }
            Aad::OutcomeReason { agent_id, call_id } => {
                out.push(4);
                put_str(&mut out, agent_id);
                put_str(&mut out, call_id);
            }
            Aad::Dead {
                agent_id,
                partition,
                offset,
            } => {
                out.push(5);
                put_str(&mut out, agent_id);
                out.extend_from_slice(&partition.to_be_bytes());
                out.extend_from_slice(&offset.to_be_bytes());
            }
            Aad::Snapshot { agent_id, next_seq } => {
                out.push(6);
                put_str(&mut out, agent_id);
                out.extend_from_slice(&next_seq.to_be_bytes());
            }
        }
        out
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    // A length beyond u32 is not a real id; saturating keeps the encoding total.
    let len = u32::try_from(s.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

/// A sealed value: the nonce and the ciphertext with the tag appended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    /// The random nonce used for this seal.
    pub nonce: [u8; NONCE_BYTES],
    /// The ciphertext followed by the authentication tag.
    pub ciphertext: Vec<u8>,
}

fn cipher(key: &AgentKey) -> Result<LessSafeKey, CryptError> {
    UnboundKey::new(&AES_256_GCM, key.expose())
        .map(LessSafeKey::new)
        .map_err(|_| CryptError::Key("unusable key".into()))
}

/// Encrypts `plaintext` under `key` with a fresh random nonce, binding it to `aad`.
pub fn seal(key: &AgentKey, aad: &Aad<'_>, plaintext: &[u8]) -> Result<Sealed, CryptError> {
    let cipher = cipher(key)?;
    let mut nonce = [0u8; NONCE_BYTES];
    rand::fill(&mut nonce).map_err(|_| CryptError::Random)?;
    let mut ciphertext = Vec::with_capacity(plaintext.len() + TAG_BYTES);
    ciphertext.extend_from_slice(plaintext);
    cipher
        .seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad.bytes()),
            &mut ciphertext,
        )
        // Not the random source (used above): aws-lc-rs fails here, for
        // example, on a plaintext over its per-nonce limit.
        .map_err(|_| CryptError::Format("plaintext could not be sealed".into()))?;
    Ok(Sealed { nonce, ciphertext })
}

/// Decrypts and authenticates `ciphertext` (with its tag) under `key`, `aad` and
/// `nonce`. Any mismatch or alteration is [`CryptError::Open`].
pub fn open(
    key: &AgentKey,
    aad: &Aad<'_>,
    nonce: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, CryptError> {
    let cipher = cipher(key)?;
    let nonce = aead::Nonce::try_assume_unique_for_key(nonce).map_err(|_| CryptError::Open)?;
    let mut buf = ciphertext.to_vec();
    let plain_len = cipher
        .open_in_place(nonce, aead::Aad::from(aad.bytes()), &mut buf)
        .map_err(|_| CryptError::Open)?
        .len();
    buf.truncate(plain_len);
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn journal() -> Aad<'static> {
        Aad::Journal {
            agent_id: "a",
            seq: 3,
            kind: 3,
        }
    }

    #[test]
    fn round_trip() {
        let k = AgentKey::generate().unwrap();
        let aad = journal();
        let s = seal(&k, &aad, b"secret").unwrap();
        assert_ne!(s.ciphertext, b"secret");
        assert_eq!(s.ciphertext.len(), 6 + TAG_BYTES);
        assert_eq!(open(&k, &aad, &s.nonce, &s.ciphertext).unwrap(), b"secret");
    }

    #[test]
    fn empty_plaintext_round_trips() {
        let k = AgentKey::generate().unwrap();
        let s = seal(&k, &journal(), b"").unwrap();
        assert_eq!(s.ciphertext.len(), TAG_BYTES);
        assert!(
            open(&k, &journal(), &s.nonce, &s.ciphertext)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn wrong_key_fails() {
        let k = AgentKey::generate().unwrap();
        let s = seal(&k, &journal(), b"secret").unwrap();
        let other = AgentKey::generate().unwrap();
        assert!(matches!(
            open(&other, &journal(), &s.nonce, &s.ciphertext),
            Err(CryptError::Open)
        ));
    }

    #[test]
    fn wrong_aad_fails() {
        let k = AgentKey::generate().unwrap();
        let s = seal(&k, &journal(), b"secret").unwrap();
        for wrong in [
            Aad::Journal {
                agent_id: "a",
                seq: 4,
                kind: 3,
            },
            Aad::Journal {
                agent_id: "a",
                seq: 3,
                kind: 4,
            },
            Aad::Journal {
                agent_id: "b",
                seq: 3,
                kind: 3,
            },
            Aad::Reason {
                agent_id: "a",
                seq: 3,
                kind: 3,
            },
        ] {
            assert!(
                matches!(
                    open(&k, &wrong, &s.nonce, &s.ciphertext),
                    Err(CryptError::Open)
                ),
                "{wrong:?} must not open"
            );
        }
    }

    #[test]
    fn tampered_tag_fails() {
        let k = AgentKey::generate().unwrap();
        let mut s = seal(&k, &journal(), b"secret").unwrap();
        *s.ciphertext.last_mut().unwrap() ^= 1;
        assert!(matches!(
            open(&k, &journal(), &s.nonce, &s.ciphertext),
            Err(CryptError::Open)
        ));
    }

    #[test]
    fn tampered_ciphertext_and_nonce_fail() {
        let k = AgentKey::generate().unwrap();
        let s = seal(&k, &journal(), b"secret").unwrap();
        let mut body = s.ciphertext.clone();
        body[0] ^= 1;
        assert!(matches!(
            open(&k, &journal(), &s.nonce, &body),
            Err(CryptError::Open)
        ));
        // A truncated ciphertext and a wrong-length nonce are refused, not panics.
        assert!(matches!(
            open(&k, &journal(), &s.nonce, &s.ciphertext[..4]),
            Err(CryptError::Open)
        ));
        assert!(matches!(
            open(&k, &journal(), &s.nonce[..11], &s.ciphertext),
            Err(CryptError::Open)
        ));
    }

    #[test]
    fn tampered_nonce_fails() {
        let k = AgentKey::generate().unwrap();
        let mut s = seal(&k, &journal(), b"secret").unwrap();
        s.nonce[0] ^= 1;
        assert!(matches!(
            open(&k, &journal(), &s.nonce, &s.ciphertext),
            Err(CryptError::Open)
        ));
    }

    #[test]
    fn nonces_differ_between_seals() {
        let k = AgentKey::generate().unwrap();
        let a = seal(&k, &journal(), b"same").unwrap();
        let b = seal(&k, &journal(), b"same").unwrap();
        assert_ne!(a.nonce, b.nonce);
        assert_ne!(a.ciphertext, b.ciphertext);
    }

    #[test]
    fn aad_fields_do_not_run_together() {
        let a = Aad::Outcome {
            agent_id: "ab",
            call_id: "c",
        };
        let b = Aad::Outcome {
            agent_id: "a",
            call_id: "bc",
        };
        assert_ne!(a.bytes(), b.bytes());
    }

    #[test]
    fn aad_layout_is_tag_then_fields() {
        let mut want = vec![1u8, 0, 0, 0, 1, b'a'];
        want.extend_from_slice(&3u64.to_be_bytes());
        want.extend_from_slice(&7i32.to_be_bytes());
        assert_eq!(
            Aad::Journal {
                agent_id: "a",
                seq: 3,
                kind: 7
            }
            .bytes(),
            want
        );
        let tags: Vec<u8> = [
            Aad::Journal {
                agent_id: "a",
                seq: 0,
                kind: 0,
            },
            Aad::Reason {
                agent_id: "a",
                seq: 0,
                kind: 0,
            },
            Aad::Outcome {
                agent_id: "a",
                call_id: "c",
            },
            Aad::OutcomeReason {
                agent_id: "a",
                call_id: "c",
            },
            Aad::Dead {
                agent_id: "a",
                partition: 0,
                offset: 0,
            },
            Aad::Snapshot {
                agent_id: "a",
                next_seq: 0,
            },
        ]
        .iter()
        .map(|a| a.bytes()[0])
        .collect();
        assert_eq!(tags, [1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn snapshot_aad_differs_by_agent_and_seq() {
        let base = Aad::Snapshot {
            agent_id: "a",
            next_seq: 3,
        };
        let other_agent = Aad::Snapshot {
            agent_id: "b",
            next_seq: 3,
        };
        let other_seq = Aad::Snapshot {
            agent_id: "a",
            next_seq: 4,
        };
        assert_ne!(base.bytes(), other_agent.bytes());
        assert_ne!(base.bytes(), other_seq.bytes());
        let k = AgentKey::generate().unwrap();
        let s = seal(&k, &base, b"state").unwrap();
        assert_eq!(open(&k, &base, &s.nonce, &s.ciphertext).unwrap(), b"state");
        for wrong in [other_agent, other_seq] {
            assert!(matches!(
                open(&k, &wrong, &s.nonce, &s.ciphertext),
                Err(CryptError::Open)
            ));
        }
    }

    #[test]
    fn sealed_snapshot_does_not_open_as_a_journal_record() {
        let k = AgentKey::generate().unwrap();
        let snap = Aad::Snapshot {
            agent_id: "a",
            next_seq: 3,
        };
        let s = seal(&k, &snap, b"state").unwrap();
        let as_journal = Aad::Journal {
            agent_id: "a",
            seq: 3,
            kind: 0,
        };
        assert!(matches!(
            open(&k, &as_journal, &s.nonce, &s.ciphertext),
            Err(CryptError::Open)
        ));
    }
}
