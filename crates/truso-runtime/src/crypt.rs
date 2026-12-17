//! Per-agent encryption of journal records (M2c).
//!
//! For an encrypted agent type the runner seals, after `step` and the fold
//! into live state and before blob offload, every non-empty payload and
//! every reason of the records it appends ([`encrypt_records`]). Recovery
//! opens the payloads replay reads after resolving their blobs
//! ([`decrypt_record`]). Neither the plaintext nor a key appears in an
//! error.

use truso_core::{Encryption, Envelope};
use truso_crypt::{ALGORITHM, Aad, AgentKey, open, seal, seal_text};
use truso_storage::AgentKeys;

use crate::RuntimeError;

/// Seals each record of `journal` with `key`: a non-empty payload becomes
/// ciphertext bound to the record's agent, seq and kind ([`Aad::Journal`])
/// and the record carries [`Encryption`]; a reason becomes sealed text
/// ([`Aad::Reason`]). An empty payload stays empty and carries no
/// `encryption`.
///
/// A record that already carries `encryption` or a blob reference is
/// refused with [`RuntimeError::Runner`]: sealing comes before offload, once.
pub(crate) fn encrypt_records(
    key: &AgentKey,
    journal: &mut [Envelope],
) -> Result<(), RuntimeError> {
    for env in journal {
        if env.encryption.is_some() || env.blob.is_some() {
            return Err(RuntimeError::Runner(format!(
                "record {} of agent {} is already encrypted or offloaded",
                env.seq, env.agent_id
            )));
        }
        let failed = |e: truso_crypt::CryptError| {
            RuntimeError::Runner(format!(
                "record {} of agent {} could not be encrypted: {e}",
                env.seq, env.agent_id
            ))
        };
        let (agent_id, seq, kind) = (env.agent_id.as_str(), env.seq, env.kind);
        let reason = match &env.reason {
            Some(text) => {
                let aad = Aad::Reason {
                    agent_id,
                    seq,
                    kind,
                };
                Some(seal_text(key, &aad, text).map_err(failed)?)
            }
            None => None,
        };
        let sealed = if env.payload.is_empty() {
            None
        } else {
            let aad = Aad::Journal {
                agent_id,
                seq,
                kind,
            };
            Some(seal(key, &aad, &env.payload).map_err(failed)?)
        };
        env.reason = reason;
        if let Some(sealed) = sealed {
            env.payload = sealed.ciphertext;
            env.encryption = Some(Encryption {
                key_id: key.id().to_owned(),
                algorithm: ALGORITHM.to_owned(),
                nonce: sealed.nonce.to_vec(),
            });
        }
    }
    Ok(())
}

/// What [`decrypt_record`] did with a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Opened {
    /// The record is not encrypted: unchanged.
    Plain,
    /// The payload was decrypted and `encryption` cleared.
    Decrypted,
    /// The agent holds no key with the id the record names: unchanged.
    KeyMissing,
}

/// Opens the payload of `env` with its agent's key in `keys`. A record
/// without `encryption` is [`Opened::Plain`]. If the agent has no key, or a
/// key with another id than the record names, the record is left as it is
/// and [`Opened::KeyMissing`] returned. Otherwise the payload is replaced by
/// its plaintext and `encryption` cleared; the reason stays sealed (replay
/// does not read it).
///
/// A record that names the agent's key and does not open (altered, moved to
/// another agent, seq or kind, or another algorithm) is
/// [`RuntimeError::Decrypt`]; the record is then unchanged.
pub(crate) fn decrypt_record(keys: &AgentKeys, env: &mut Envelope) -> Result<Opened, RuntimeError> {
    let Some(enc) = &env.encryption else {
        return Ok(Opened::Plain);
    };
    let Some(key) = keys.get(&env.agent_id).filter(|k| k.id() == enc.key_id) else {
        return Ok(Opened::KeyMissing);
    };
    let failed = || RuntimeError::Decrypt {
        agent_id: env.agent_id.clone(),
        seq: env.seq,
    };
    if enc.algorithm != ALGORITHM {
        return Err(failed());
    }
    let aad = Aad::Journal {
        agent_id: &env.agent_id,
        seq: env.seq,
        kind: env.kind,
    };
    let plain = open(key, &aad, &enc.nonce, &env.payload).map_err(|_| failed())?;
    env.payload = plain;
    env.encryption = None;
    Ok(Opened::Decrypted)
}

/// The reason of `env` as text: opened with `key` if it is sealed, as it is
/// otherwise; `None` if the record has none or it does not open.
#[cfg(test)]
pub(crate) fn decrypt_reason(key: &AgentKey, env: &Envelope) -> Option<String> {
    let reason = env.reason.as_deref()?;
    if !truso_crypt::is_sealed_text(reason) {
        return Some(reason.to_owned());
    }
    let aad = Aad::Reason {
        agent_id: &env.agent_id,
        seq: env.seq,
        kind: env.kind,
    };
    truso_crypt::open_text(key, &aad, reason).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_core::Kind;
    use truso_crypt::{ALGORITHM, NONCE_BYTES, TEXT_PREFIX};

    fn record(agent: &str, seq: u64, kind: Kind, payload: &[u8], reason: Option<&str>) -> Envelope {
        Envelope {
            agent_id: agent.into(),
            seq,
            kind: kind as i32,
            payload: payload.to_vec(),
            payload_codec: "json".into(),
            reason: reason.map(str::to_owned),
            ..Default::default()
        }
    }

    fn keys_of(agent: &str, key: &AgentKey) -> AgentKeys {
        AgentKeys::from([(agent.to_owned(), key.clone())])
    }

    #[test]
    fn encrypt_records_seals_payload_and_reason_and_sets_encryption() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![
            record("a", 1, Kind::InputReceived, b"{\"marker\":1}", None),
            record(
                "a",
                2,
                Kind::InputRejected,
                b"marker",
                Some("marker reason"),
            ),
        ];
        encrypt_records(&key, &mut journal).unwrap();
        for env in &journal {
            assert!(!env.payload.windows(6).any(|w| w == b"marker"));
            let enc = env.encryption.as_ref().expect("encryption set");
            assert_eq!(enc.algorithm, ALGORITHM);
            assert_eq!(enc.algorithm, "aes-256-gcm");
            assert_eq!(enc.key_id, key.id());
            assert_eq!(enc.nonce.len(), NONCE_BYTES);
            assert_eq!(enc.nonce.len(), 12);
        }
        assert!(journal[0].reason.is_none());
        let reason = journal[1].reason.as_deref().unwrap();
        assert!(reason.starts_with(TEXT_PREFIX) && reason.starts_with("enc:"));
        assert!(!reason.contains("marker"));
        assert_eq!(
            decrypt_reason(&key, &journal[1]).as_deref(),
            Some("marker reason")
        );
        // A fresh nonce per record.
        assert_ne!(
            journal[0].encryption.as_ref().unwrap().nonce,
            journal[1].encryption.as_ref().unwrap().nonce
        );
    }

    #[test]
    fn empty_payload_stays_empty_without_encryption() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::LlmFailed, b"", None)];
        encrypt_records(&key, &mut journal).unwrap();
        assert!(journal[0].payload.is_empty());
        assert!(journal[0].encryption.is_none());
        // A reason is sealed even when the payload is empty.
        let mut journal = vec![record("a", 1, Kind::LlmFailed, b"", Some("down"))];
        encrypt_records(&key, &mut journal).unwrap();
        assert!(journal[0].encryption.is_none());
        assert!(journal[0].reason.as_deref().unwrap().starts_with("enc:"));
    }

    #[test]
    fn records_already_encrypted_or_offloaded_are_refused() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::Event, b"{}", None)];
        encrypt_records(&key, &mut journal).unwrap();
        let err = encrypt_records(&key, &mut journal).unwrap_err();
        assert!(matches!(err, RuntimeError::Runner(_)), "{err:?}");
        let mut offloaded = vec![record("a", 1, Kind::Event, b"", None)];
        offloaded[0].blob = Some(truso_core::envelope::BlobRef::default());
        let err = encrypt_records(&key, &mut offloaded).unwrap_err();
        assert!(matches!(err, RuntimeError::Runner(_)), "{err:?}");
    }

    #[test]
    fn decrypt_record_restores_the_payload_and_clears_encryption() {
        let key = AgentKey::generate().unwrap();
        let plain = record("a", 3, Kind::Event, b"{\"n\":1}", Some("why"));
        let mut journal = vec![plain.clone()];
        encrypt_records(&key, &mut journal).unwrap();
        let mut env = journal.remove(0);
        let sealed_reason = env.reason.clone();
        let opened = decrypt_record(&keys_of("a", &key), &mut env).unwrap();
        assert_eq!(opened, Opened::Decrypted);
        assert_eq!(env.payload, plain.payload);
        assert!(env.encryption.is_none());
        // Replay does not read the reason: it stays sealed.
        assert_eq!(env.reason, sealed_reason);

        let mut unencrypted = plain.clone();
        let opened = decrypt_record(&keys_of("a", &key), &mut unencrypted).unwrap();
        assert_eq!(opened, Opened::Plain);
        assert_eq!(unencrypted, plain);
    }

    #[test]
    fn decrypt_record_reports_a_missing_key_and_a_foreign_key_id_as_key_missing() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::Event, b"{}", None)];
        encrypt_records(&key, &mut journal).unwrap();
        let sealed = journal.remove(0);

        let mut env = sealed.clone();
        let opened = decrypt_record(&AgentKeys::new(), &mut env).unwrap();
        assert_eq!(opened, Opened::KeyMissing);
        assert_eq!(env, sealed, "record changed");

        // Another agent's key does not count.
        let mut env = sealed.clone();
        let opened = decrypt_record(&keys_of("b", &key), &mut env).unwrap();
        assert_eq!(opened, Opened::KeyMissing);
        assert_eq!(env, sealed, "record changed");

        // The agent's key, but not the one the record was sealed with.
        let other = AgentKey::generate().unwrap();
        let mut env = sealed.clone();
        let opened = decrypt_record(&keys_of("a", &other), &mut env).unwrap();
        assert_eq!(opened, Opened::KeyMissing);
        assert_eq!(env, sealed, "record changed");
    }

    #[test]
    fn record_moved_to_another_seq_or_agent_fails_to_decrypt() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::Event, b"{}", None)];
        encrypt_records(&key, &mut journal).unwrap();
        let sealed = journal.remove(0);

        let mut moved = sealed.clone();
        moved.seq = 2;
        let err = decrypt_record(&keys_of("a", &key), &mut moved).unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Decrypt { agent_id, seq } if agent_id == "a" && *seq == 2),
            "{err:?}"
        );

        // To another agent holding the same key: still bound to agent `a`.
        let mut moved = sealed.clone();
        moved.agent_id = "b".into();
        let err = decrypt_record(&keys_of("b", &key), &mut moved).unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Decrypt { agent_id, seq } if agent_id == "b" && *seq == 1),
            "{err:?}"
        );

        // Relabelled as another kind.
        let mut relabelled = sealed.clone();
        relabelled.kind = Kind::LlmIntent as i32;
        let err = decrypt_record(&keys_of("a", &key), &mut relabelled).unwrap_err();
        assert!(matches!(err, RuntimeError::Decrypt { .. }), "{err:?}");
    }

    #[test]
    fn decrypt_error_names_agent_and_seq_only() {
        let key = AgentKey::generate().unwrap();
        let payload = b"{\"secret\":\"MARKER-7f3a\"}";
        let mut journal = vec![record("agent-7", 9, Kind::Event, payload, None)];
        encrypt_records(&key, &mut journal).unwrap();
        let mut env = journal.remove(0);
        // Altered ciphertext.
        env.payload[0] ^= 1;
        let err = decrypt_record(&keys_of("agent-7", &key), &mut env).unwrap_err();
        let shown = err.to_string();
        let debug = format!("{err:?}");
        assert_eq!(shown, "record 9 of agent agent-7 does not decrypt");
        for text in [&shown, &debug] {
            assert!(!text.contains("MARKER"), "{text}");
            assert!(!text.contains(key.id()), "{text}");
            let hex: String = key.expose().iter().map(|b| format!("{b:02x}")).collect();
            assert!(!text.contains(&hex), "{text}");
        }
    }
}
