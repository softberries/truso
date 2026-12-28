//! Per-agent encryption of journal records, effect outcomes and dead
//! letters (M2c).
//!
//! For an encrypted agent type the runner seals, after `step` and the fold
//! into live state and before blob offload, every non-empty payload and
//! every reason of the records it appends, except the fixed codes of
//! rejection records ([`encrypt_records`]). Recovery
//! opens the payloads replay reads after resolving their blobs
//! ([`decrypt_record`]). The executors seal an outcome before offload and
//! send ([`seal_outcome`]); the runner opens it before `step`
//! ([`open_command`]) and seals a dead letter's payload ([`seal_dead`]).
//! Neither the plaintext nor a key appears in an error; log lines of a call
//! of an encrypted type show only the kind and length of a text ([`Shown`]).

use std::fmt;

use truso_core::{AgentId, CallId, Encryption, Envelope, reason_is_code};
use truso_crypt::{
    ALGORITHM, Aad, AgentKey, CryptError, EncHeader, is_sealed_text, open, open_text, seal,
    seal_text,
};
use truso_storage::{AgentKeys, CommandRecord, DeadRecord, headers};

use crate::RuntimeError;

/// Seals each record of `journal` with `key`: a non-empty payload becomes
/// ciphertext bound to the record's agent, seq and kind ([`Aad::Journal`])
/// and the record carries [`Encryption`]; a reason becomes sealed text
/// ([`Aad::Reason`]), except the fixed code of a rejection record
/// ([`reason_is_code`]), which is left as it is, so that a reader without
/// keys can tell a duplicate from a rejection. Such a reason neither needs
/// nor causes the marker.
///
/// [`Encryption`] is the only mark of a sealed record: without it nothing is
/// sealed, whatever a reason's prefix. With it the payload is, and the
/// reason too, except on the kinds of [`reason_is_code`], where the `enc:`
/// prefix tells sealed text from a code (see there). So a record with a sealed reason
/// carries it whatever its payload, and an empty payload is then sealed too
/// (its tag only), as an outcome's is ([`seal_outcome`]). An empty payload
/// without a sealed reason stays empty and carries no `encryption`.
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
        let sealed_reason = match &env.reason {
            Some(text) if !reason_is_code(env.kind()) => {
                let aad = Aad::Reason {
                    agent_id,
                    seq,
                    kind,
                };
                Some(seal_text(key, &aad, text).map_err(failed)?)
            }
            Some(code) => {
                debug_assert!(
                    !is_sealed_text(code),
                    "a rejection code looks like sealed text"
                );
                None
            }
            None => None,
        };
        // A sealed reason needs the marker, and the marker names a nonce of
        // a sealed payload: an empty payload is sealed too then.
        let sealed = if env.payload.is_empty() && sealed_reason.is_none() {
            None
        } else {
            let aad = Aad::Journal {
                agent_id,
                seq,
                kind,
            };
            Some(seal(key, &aad, &env.payload).map_err(failed)?)
        };
        if sealed_reason.is_some() {
            env.reason = sealed_reason;
        }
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
/// without `encryption` is [`Opened::Plain`], whatever its reason's prefix
/// ([`encrypt_records`]). If the agent has no key, or a
/// key with another id than the record names, the record is left as it is
/// and [`Opened::KeyMissing`] returned. Otherwise the payload is replaced by
/// its plaintext and `encryption` cleared; the reason is left as it is,
/// sealed or not (replay does not read it).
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

/// Seals the outcome of call `call_id` of `agent_id` with `key`, before it
/// is offloaded or sent: `payload` is replaced by its ciphertext
/// ([`Aad::Outcome`]), an empty payload too, and the [`headers::ENC`] value
/// naming the key and nonce returned; a `reason` is replaced by sealed text
/// ([`Aad::OutcomeReason`]). The header, never the reason's prefix, marks a
/// command as sealed ([`open_command`]). The reason must be cut to its
/// limit first: sealed text cannot be cut.
///
/// On an error both are unchanged; the error names the call only.
pub(crate) fn seal_outcome(
    key: &AgentKey,
    agent_id: &AgentId,
    call_id: &CallId,
    payload: &mut Vec<u8>,
    reason: &mut Option<String>,
) -> Result<String, RuntimeError> {
    let failed = |e: CryptError| {
        RuntimeError::Runner(format!(
            "outcome of call {call_id} of agent {agent_id} could not be encrypted: {e}"
        ))
    };
    let (agent_id, call_id) = (agent_id.as_str(), call_id.as_str());
    let sealed_reason = match reason.as_deref() {
        Some(text) => {
            let aad = Aad::OutcomeReason { agent_id, call_id };
            Some(seal_text(key, &aad, text).map_err(failed)?)
        }
        None => None,
    };
    let aad = Aad::Outcome { agent_id, call_id };
    let sealed = seal(key, &aad, payload).map_err(failed)?;
    *reason = sealed_reason;
    *payload = sealed.ciphertext;
    Ok(EncHeader {
        key_id: key.id().to_owned(),
        nonce: sealed.nonce,
    }
    .to_value())
}

/// A command's payload and reason as `step` reads them: opened if they were
/// sealed ([`open_command`]). It holds plaintext, so it has no `Debug`
/// outside tests.
#[cfg_attr(test, derive(Debug))]
#[derive(PartialEq, Eq)]
pub(crate) struct OpenedCommand {
    /// The payload, in plaintext.
    pub payload: Vec<u8>,
    /// The `truso-reason` value, in plaintext.
    pub reason: Option<String>,
}

/// Why [`open_command`] refused a command.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CommandRefusal {
    /// Its [`headers::ENC`] header or sealed reason is unusable: the text
    /// names the fault, never a byte of the command or of a key.
    BadEncryption(&'static str),
}

/// Opens command `rec`, whose payload (resolved from the blob store if it
/// names one) is `payload`, with the key its agent holds in `keys`. Only
/// the [`headers::ENC`] header marks a command as sealed ([`seal_outcome`]):
/// without it, payload and reason are returned unchanged, whatever the
/// reason's prefix, for every type and whether or not the agent has a key.
/// With it, the payload is opened, and a reason, if any, must be sealed
/// text and is opened.
///
/// A [`headers::ENC`] header that is not UTF-8 or does not parse, names a
/// key the agent does not hold, or whose payload does not open, and with it
/// a reason that is not sealed text or does not open, are
/// [`CommandRefusal::BadEncryption`]. A sealed outcome is bound to its
/// agent and call id, so a command without a call id cannot carry one.
pub(crate) fn open_command(
    keys: &AgentKeys,
    rec: &CommandRecord,
    payload: Vec<u8>,
) -> Result<OpenedCommand, CommandRefusal> {
    let refuse = |fault| Err(CommandRefusal::BadEncryption(fault));
    let enc = rec
        .headers
        .iter()
        .rev()
        .find(|(name, _)| name == headers::ENC)
        .map(|(_, value)| value);
    let Some(enc) = enc else {
        return Ok(OpenedCommand {
            payload,
            reason: rec.reason.clone(),
        });
    };
    let Some(call_id) = rec.call_id.as_deref() else {
        return refuse("encrypted command without a call id");
    };
    let Some(key) = keys.get(&rec.agent_id) else {
        return refuse("encrypted command of an agent that holds no key");
    };
    let agent_id = rec.agent_id.as_str();
    let Ok(value) = std::str::from_utf8(enc) else {
        return refuse("truso-enc header is not UTF-8");
    };
    let Ok(header) = EncHeader::parse(value) else {
        return refuse("truso-enc header does not parse");
    };
    if header.key_id != key.id() {
        return refuse("truso-enc header names a key the agent does not hold");
    }
    let aad = Aad::Outcome { agent_id, call_id };
    let Ok(payload) = open(key, &aad, &header.nonce, &payload) else {
        return refuse("payload does not decrypt");
    };
    let reason = match rec.reason.as_deref() {
        None => None,
        Some(sealed) if is_sealed_text(sealed) => {
            let aad = Aad::OutcomeReason { agent_id, call_id };
            match open_text(key, &aad, sealed) {
                Ok(text) => Some(text),
                Err(_) => return refuse("sealed truso-reason does not decrypt"),
            }
        }
        Some(_) => return refuse("truso-reason of a sealed command is not sealed text"),
    };
    Ok(OpenedCommand { payload, reason })
}

/// Seals the payload of dead letter `rec` of agent `agent_id` with `key`,
/// bound to the record's source position ([`Aad::Dead`]), and appends a
/// [`headers::DEAD_ENC`] header naming the key and nonce (replacing any the
/// record carried). A record that already has a [`headers::ENC`] header
/// (its payload is sealed as an outcome) and an empty payload are left as
/// they are.
pub(crate) fn seal_dead(
    key: &AgentKey,
    rec: &mut DeadRecord,
    agent_id: &str,
) -> Result<(), RuntimeError> {
    if rec.payload.is_empty() || rec.headers.iter().any(|(name, _)| name == headers::ENC) {
        return Ok(());
    }
    let aad = Aad::Dead {
        agent_id,
        partition: rec.partition,
        offset: rec.offset,
    };
    let sealed = seal(key, &aad, &rec.payload).map_err(|e| {
        RuntimeError::Runner(format!(
            "dead letter {}:{} of agent {agent_id} could not be encrypted: {e}",
            rec.partition, rec.offset
        ))
    })?;
    let header = EncHeader {
        key_id: key.id().to_owned(),
        nonce: sealed.nonce,
    };
    rec.payload = sealed.ciphertext;
    rec.headers.retain(|(name, _)| name != headers::DEAD_ENC);
    rec.headers
        .push((headers::DEAD_ENC.to_owned(), header.to_value().into_bytes()));
    Ok(())
}

/// How a call's outcome and log lines are protected: `key` seals the
/// outcome (an encrypted type's agent that has one); `hidden` (any call of
/// an encrypted type, with a key or not) makes its log lines show only the
/// kind and length of an error or reason, and no request content.
#[derive(Clone, Default)]
pub(crate) struct Secrecy {
    /// The agent's key, captured at dispatch.
    pub key: Option<AgentKey>,
    /// Whether log lines hide content.
    pub hidden: bool,
}

/// What a log line shows of an error or reason text of a call: the text
/// itself for a call of a type that is not encrypted, only its kind and
/// length in bytes for one of an encrypted type (which logs no content).
pub(crate) struct Shown<'a> {
    /// Whether the call's type is encrypted, so the text is hidden.
    pub hidden: bool,
    /// What kind of error or reason it is, shown in place of the text.
    pub kind: &'static str,
    /// The text.
    pub text: &'a str,
}

impl fmt::Display for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.hidden {
            write!(f, "{} ({} bytes)", self.kind, self.text.len())
        } else {
            f.write_str(self.text)
        }
    }
}

/// Captures every log line and span of the current thread, at every level,
/// as text, for tests asserting what is not logged.
#[cfg(test)]
pub(crate) mod captured {
    use std::fmt::{self, Write as _};
    use std::sync::{Arc, Mutex};

    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    /// The lines captured so far: each event, and each span's fields as
    /// opened or recorded, as `name=value` pairs.
    #[derive(Clone, Default)]
    pub(crate) struct Lines(Arc<Mutex<Vec<String>>>);

    impl Lines {
        /// Starts capturing on this thread until the guard is dropped.
        pub(crate) fn capture() -> (Lines, tracing::subscriber::DefaultGuard) {
            install_global_fallback();
            let lines = Lines::default();
            let subscriber = tracing_subscriber::registry().with(lines.clone());
            (lines, tracing::subscriber::set_default(subscriber))
        }

        /// Every line captured so far.
        pub(crate) fn all(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }

        fn push(&self, line: String) {
            self.0.lock().unwrap().push(line);
        }
    }

    /// Installs, once per process, a global default subscriber that is
    /// interested in every callsite and records nothing.
    ///
    /// A callsite caches its interest process-wide the first time any thread
    /// reaches it. While only one dispatcher exists, tracing-core computes
    /// that interest from the registering thread's own default alone. A
    /// callsite first reached by a test that has no capture (the no-op
    /// default says "never") would then stay disabled for a capturing test on
    /// another thread, which loses its events (span callsites too, on the
    /// other side of the same race). With this fallback every such thread
    /// sees "always", so the cache never hides a callsite; the scoped capture
    /// still receives the events of its own thread only.
    fn install_global_fallback() {
        static FALLBACK: std::sync::Once = std::sync::Once::new();
        FALLBACK.call_once(|| {
            // The lib test binary sets no other global default; if one ever
            // did, this would fail loudly instead of silently losing lines.
            tracing::subscriber::set_global_default(tracing_subscriber::registry())
                .expect("global default already set in the lib test binary");
        });
    }

    /// Writes each field as ` name=value`.
    struct Text(String);

    impl Visit for Text {
        fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            let _ = write!(self.0, " {}={value}", field.name());
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for Lines {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let mut text = Text(format!("{}", event.metadata().level()));
            event.record(&mut text);
            self.push(text.0);
        }

        fn on_new_span(&self, attrs: &Attributes<'_>, _id: &Id, _ctx: Context<'_, S>) {
            let mut text = Text(format!("span {}", attrs.metadata().name()));
            attrs.record(&mut text);
            self.push(text.0);
        }

        fn on_record(&self, _span: &Id, values: &Record<'_>, _ctx: Context<'_, S>) {
            let mut text = Text("span record".to_owned());
            values.record(&mut text);
            self.push(text.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use truso_core::{Kind, RejectReason};
    use truso_crypt::{ALGORITHM, NONCE_BYTES, TEXT_PREFIX};

    /// A command of agent `a` for call `a:2` with `payload`, `reason` (also
    /// as its header) and `enc` as its `truso-enc` header, if any.
    fn command_of(payload: &[u8], reason: Option<&str>, enc: Option<&str>) -> CommandRecord {
        let mut sent = Vec::new();
        if let Some(reason) = reason {
            sent.push((headers::REASON.to_owned(), reason.as_bytes().to_vec()));
        }
        if let Some(enc) = enc {
            sent.push((headers::ENC.to_owned(), enc.as_bytes().to_vec()));
        }
        CommandRecord {
            agent_id: "a".into(),
            payload: payload.to_vec(),
            kind: headers::KIND_TOOL_FAILED.into(),
            codec: "text".into(),
            call_id: Some("a:2".into()),
            command_id: None,
            reason: reason.map(str::to_owned),
            partition: 0,
            offset: 7,
            timestamp_ms: 0,
            headers: sent,
        }
    }

    /// Seals `payload` and `reason` as the outcome of call `a:2` of `a`.
    fn sealed_outcome(key: &AgentKey, payload: &[u8], reason: Option<&str>) -> CommandRecord {
        let mut payload = payload.to_vec();
        let mut reason = reason.map(str::to_owned);
        let (agent, call) = (AgentId::from("a"), CallId::from("a:2"));
        let enc = seal_outcome(key, &agent, &call, &mut payload, &mut reason).unwrap();
        command_of(&payload, reason.as_deref(), Some(&enc))
    }

    #[test]
    fn empty_outcome_with_a_key_carries_truso_enc_and_opens_empty() {
        let key = AgentKey::generate().unwrap();
        let rec = sealed_outcome(&key, b"", Some("enc: unsupported"));
        assert!(!rec.payload.is_empty(), "the empty payload was not sealed");
        let reason = rec.reason.as_deref().unwrap();
        assert!(reason.starts_with("enc:") && reason != "enc: unsupported");
        let keys = AgentKeys::from([("a".to_owned(), key)]);
        let opened = open_command(&keys, &rec, rec.payload.clone()).unwrap();
        assert_eq!(
            opened,
            OpenedCommand {
                payload: Vec::new(),
                reason: Some("enc: unsupported".into()),
            }
        );
    }

    /// A firing carries no content, so it is never sealed: with an empty
    /// payload and no `truso-enc` header it passes as it is, whether or not
    /// its agent holds a key.
    #[test]
    fn firing_of_an_agent_with_a_key_passes_unsealed() {
        let mut rec = command_of(b"", None, None);
        rec.kind = headers::KIND_TIMER_FIRED.into();
        rec.call_id = None;
        rec.headers = vec![
            (headers::TIMER_ID.to_owned(), b"t".to_vec()),
            (headers::DUE.to_owned(), b"10".to_vec()),
        ];
        let keys = AgentKeys::from([("a".to_owned(), AgentKey::generate().unwrap())]);
        for keys in [&keys, &AgentKeys::new()] {
            let opened = open_command(keys, &rec, Vec::new()).unwrap();
            assert_eq!(
                opened,
                OpenedCommand {
                    payload: Vec::new(),
                    reason: None,
                }
            );
        }
    }

    #[test]
    fn header_with_a_plaintext_reason_is_bad_encryption() {
        let key = AgentKey::generate().unwrap();
        let sealed = sealed_outcome(&key, b"", None);
        let (_, enc) = sealed
            .headers
            .iter()
            .find(|(k, _)| k == headers::ENC)
            .unwrap();
        let enc = std::str::from_utf8(enc).unwrap();
        let rec = command_of(&sealed.payload, Some("plain why"), Some(enc));
        let keys = AgentKeys::from([("a".to_owned(), key)]);
        let refused = open_command(&keys, &rec, rec.payload.clone());
        assert!(
            matches!(refused, Err(CommandRefusal::BadEncryption(_))),
            "{refused:?}"
        );
    }

    #[test]
    fn enc_prefixed_reason_without_a_header_passes_through() {
        let key = AgentKey::generate().unwrap();
        let rec = command_of(b"", Some("enc: unsupported"), None);
        for keys in [
            AgentKeys::new(),
            AgentKeys::from([("a".to_owned(), key.clone())]),
        ] {
            let opened = open_command(&keys, &rec, Vec::new()).unwrap();
            assert_eq!(opened.reason.as_deref(), Some("enc: unsupported"));
            assert!(opened.payload.is_empty());
        }
    }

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
            record("a", 2, Kind::LlmFailed, b"marker", Some("marker reason")),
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
        assert_eq!(open_reason(&key, &journal[1]), "marker reason");
        // A fresh nonce per record.
        assert_ne!(
            journal[0].encryption.as_ref().unwrap().nonce,
            journal[1].encryption.as_ref().unwrap().nonce
        );
    }

    /// Every reader would take such a code for sealed text.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "a rejection code looks like sealed text")]
    fn a_code_that_looks_like_sealed_text_is_a_bug() {
        let key = AgentKey::generate().unwrap();
        let reason = Some("enc:v1:code");
        let mut journal = vec![record("a", 1, Kind::ResultRejected, b"", reason)];
        let _ = encrypt_records(&key, &mut journal);
    }

    #[test]
    fn message_sent_is_sealed_and_peer_is_not() {
        let key = AgentKey::generate().unwrap();
        let peer = truso_core::Peer {
            agent_type: "ledger".into(),
            agent_id: "l-1".into(),
            ask: Some("l-1:w1".into()),
            outcome: None,
        };
        let sent =
            br#"{"to":{"type":"ledger","id":"l-1"},"what":"message","body":"SECRET-MARKER"}"#;
        let plain = vec![
            Envelope {
                peer: Some(peer.clone()),
                ..record("a", 1, Kind::InputReceived, b"\"SECRET-MARKER\"", None)
            },
            record("a", 2, Kind::MessageSent, sent, None),
        ];
        let mut journal = plain.clone();
        encrypt_records(&key, &mut journal).unwrap();
        for env in &journal {
            assert!(env.encryption.is_some(), "{:?}", env.kind());
            let bytes = env.encode_to_vec();
            assert!(!bytes.windows(13).any(|w| w == b"SECRET-MARKER"));
        }
        assert_eq!(journal[0].peer, Some(peer));
        let keys = keys_of("a", &key);
        for env in &mut journal {
            assert_eq!(decrypt_record(&keys, env).unwrap(), Opened::Decrypted);
        }
        assert_eq!(journal, plain);
    }

    #[test]
    fn conversation_records_are_sealed() {
        let key = AgentKey::generate().unwrap();
        let plain = vec![
            record(
                "a",
                1,
                Kind::ConversationChanged,
                br#"{"append":{"role":"user","content":[{"type":"text","text":"SECRET-MARKER"}]}}"#,
                None,
            ),
            record(
                "a",
                2,
                Kind::CompactionStarted,
                br#"{"summary_call":"a:9","cut_seq":1,"generator":"SECRET-MARKER","deferred":{"call_id":"a:8","upto_seq":1,"request":{"model":"m","max_tokens":64}}}"#,
                None,
            ),
            record(
                "a",
                3,
                Kind::ContextViewUpdated,
                br#"{"version":1,"generator":"rolling","covers_up_to":1,"summary":"SECRET-MARKER","call_id":"a:9"}"#,
                None,
            ),
        ];
        let mark = b"SECRET-MARKER";
        assert!(
            plain
                .iter()
                .all(|env| env.payload.windows(mark.len()).any(|w| w == mark))
        );
        let mut journal = plain.clone();
        encrypt_records(&key, &mut journal).unwrap();
        for (sealed, plain) in journal.iter_mut().zip(&plain) {
            let enc = sealed.encryption.as_ref().expect("encryption set");
            assert_eq!(enc.key_id, key.id());
            assert!(!sealed.payload.windows(mark.len()).any(|w| w == mark));
            let opened = decrypt_record(&keys_of("a", &key), sealed).unwrap();
            assert_eq!(opened, Opened::Decrypted);
            assert_eq!(sealed, plain);
        }
    }

    /// Asserts that `env`'s payload opens to `plain`.
    fn assert_payload_opens(key: &AgentKey, env: &mut Envelope, plain: &[u8]) {
        assert_ne!(env.payload, plain);
        assert!(env.encryption.is_some(), "no marker");
        let opened = decrypt_record(&keys_of("a", key), env).unwrap();
        assert_eq!(opened, Opened::Decrypted);
        assert_eq!(env.payload, plain);
    }

    #[test]
    fn rejection_reason_code_is_not_sealed() {
        let key = AgentKey::generate().unwrap();
        let reason = Some("duplicate_command");
        let mut journal = vec![record("a", 1, Kind::InputRejected, b"detail", reason)];
        encrypt_records(&key, &mut journal).unwrap();
        assert_eq!(journal[0].reason.as_deref(), reason);
        assert_payload_opens(&key, &mut journal[0], b"detail");
    }

    #[test]
    fn rejection_with_empty_payload_carries_no_marker() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::InputRejected, b"", Some("agent"))];
        encrypt_records(&key, &mut journal).unwrap();
        assert_eq!(journal[0].reason.as_deref(), Some("agent"));
        assert!(journal[0].payload.is_empty());
        assert!(journal[0].encryption.is_none());
    }

    #[test]
    fn result_rejected_reason_code_is_not_sealed() {
        let key = AgentKey::generate().unwrap();
        let reason = Some("unknown_call");
        let mut journal = vec![record("a", 1, Kind::ResultRejected, b"result", reason)];
        encrypt_records(&key, &mut journal).unwrap();
        assert_eq!(journal[0].reason.as_deref(), reason);
        assert_payload_opens(&key, &mut journal[0], b"result");
    }

    #[test]
    fn agent_rejection_detail_stays_sealed() {
        let key = AgentKey::generate().unwrap();
        let detail = b"MARKER-agent-text";
        let mut journal = vec![record("a", 1, Kind::InputRejected, detail, Some("agent"))];
        encrypt_records(&key, &mut journal).unwrap();
        let bytes = journal[0].encode_to_vec();
        assert!(!bytes.windows(6).any(|w| w == b"MARKER"));
        assert_payload_opens(&key, &mut journal[0], detail);
    }

    #[test]
    fn reason_of_other_kinds_is_still_sealed() {
        let key = AgentKey::generate().unwrap();
        for kind in [
            Kind::LlmFailed,
            Kind::ToolFailed,
            Kind::ToolUnknown,
            Kind::ToolRejected,
            Kind::LateResult,
        ] {
            // Even a text that is a fixed code on a rejection.
            let mut journal = vec![record("a", 1, kind, b"", Some("duplicate_command"))];
            encrypt_records(&key, &mut journal).unwrap();
            let reason = journal[0].reason.as_deref().unwrap();
            assert!(is_sealed_text(reason), "{kind:?}: {reason}");
            assert_eq!(open_reason(&key, &journal[0]), "duplicate_command");
        }
    }

    /// The variant after `reason`, in declaration order. No wildcard: a new
    /// variant does not compile until it is added here.
    fn next_reason(reason: RejectReason) -> Option<RejectReason> {
        use RejectReason::*;
        Some(match reason {
            UnknownCodec => UnknownKind,
            UnknownKind => DecodeFailed,
            DecodeFailed => Agent,
            Agent => NotEncrypted,
            NotEncrypted => ConversationCallPending,
            ConversationCallPending => NoView,
            NoView => UnknownGenerator,
            UnknownGenerator => CompactionRunning,
            CompactionRunning => TimerNotPending,
            TimerNotPending => TimerIdInvalid,
            TimerIdInvalid => TooManyTimers,
            TooManyTimers => DelayTooLong,
            DelayTooLong => WaitNotOpen,
            WaitNotOpen => TooManyWaits,
            TooManyWaits => DuplicateCommand,
            DuplicateCommand => CommandIdInvalid,
            CommandIdInvalid => UnknownTarget,
            UnknownTarget => TargetInvalid,
            TargetInvalid => MessageTooLarge,
            MessageTooLarge => TooManyMessages,
            TooManyMessages => return None,
        })
    }

    #[test]
    fn no_fixed_reason_code_looks_sealed() {
        let mut codes: Vec<&str> =
            std::iter::successors(Some(RejectReason::UnknownCodec), |r| next_reason(*r))
                .map(RejectReason::as_str)
                .collect();
        // The codes of `ResultRejected`, which `step`'s tests pin.
        codes.extend(["unknown_call", "kind_mismatch"]);
        for code in codes {
            assert!(!is_sealed_text(code), "{code}");
        }
    }

    #[test]
    fn empty_payload_without_a_reason_stays_empty_without_encryption() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::LlmFailed, b"", None)];
        encrypt_records(&key, &mut journal).unwrap();
        assert!(journal[0].payload.is_empty());
        assert!(journal[0].encryption.is_none());
    }

    /// The reason's sealed text and the record's marker, opened as a reader
    /// opens them: by the marker, never by the reason's prefix.
    fn open_reason(key: &AgentKey, env: &Envelope) -> String {
        assert!(
            env.encryption.is_some(),
            "a sealed reason without the marker"
        );
        let aad = Aad::Reason {
            agent_id: &env.agent_id,
            seq: env.seq,
            kind: env.kind,
        };
        open_text(key, &aad, env.reason.as_deref().unwrap()).unwrap()
    }

    #[test]
    fn empty_payload_with_a_sealed_reason_carries_the_marker_and_round_trips() {
        let key = AgentKey::generate().unwrap();
        let mut journal = vec![record("a", 1, Kind::LlmFailed, b"", Some("down"))];
        encrypt_records(&key, &mut journal).unwrap();
        let mut env = journal.remove(0);
        let enc = env.encryption.as_ref().expect("the marker");
        assert_eq!(enc.key_id, key.id());
        assert_eq!(enc.nonce.len(), NONCE_BYTES);
        // The empty payload is sealed (its tag only), as an outcome's is.
        assert_eq!(env.payload.len(), truso_crypt::TAG_BYTES);
        assert_ne!(env.reason.as_deref(), Some("down"));
        assert_eq!(open_reason(&key, &env), "down");
        let opened = decrypt_record(&keys_of("a", &key), &mut env).unwrap();
        assert_eq!(opened, Opened::Decrypted);
        assert!(env.payload.is_empty());
    }

    #[test]
    fn unmarked_record_with_an_enc_prefixed_reason_is_plain() {
        let key = AgentKey::generate().unwrap();
        let plain = record("a", 1, Kind::LlmFailed, b"", Some("enc: unsupported"));
        let mut env = plain.clone();
        let opened = decrypt_record(&keys_of("a", &key), &mut env).unwrap();
        assert_eq!(opened, Opened::Plain);
        assert_eq!(env, plain, "the plain reason was changed");
    }

    #[test]
    fn record_sealed_in_the_earlier_form_still_opens() {
        // The form written before the marker rule: a sealed payload with
        // the marker, a reason sealed under `Aad::Reason`.
        let key = AgentKey::generate().unwrap();
        let mut env = record("a", 4, Kind::ToolFailed, b"{\"n\":1}", None);
        let aad = Aad::Journal {
            agent_id: "a",
            seq: 4,
            kind: env.kind,
        };
        let sealed = seal(&key, &aad, &env.payload).unwrap();
        let reason_aad = Aad::Reason {
            agent_id: "a",
            seq: 4,
            kind: env.kind,
        };
        env.reason = Some(seal_text(&key, &reason_aad, "why").unwrap());
        env.payload = sealed.ciphertext;
        env.encryption = Some(Encryption {
            key_id: key.id().to_owned(),
            algorithm: ALGORITHM.to_owned(),
            nonce: sealed.nonce.to_vec(),
        });
        assert_eq!(open_reason(&key, &env), "why");
        let opened = decrypt_record(&keys_of("a", &key), &mut env).unwrap();
        assert_eq!(opened, Opened::Decrypted);
        assert_eq!(env.payload, b"{\"n\":1}");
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
