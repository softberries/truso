//! Payloads over a threshold live in the blob store (decision 038).
//!
//! Before a transaction is begun, [`offload`] stores every journal payload
//! larger than [`BlobOptions::threshold`] in the node's [`BlobStore`] and
//! replaces it with a reference: the record keeps its `payload_codec`, its
//! `payload` is emptied and its `blob` names the stored bytes. On recovery,
//! [`resolve`] fetches the payload back for the records whose payload replay
//! reads ([`truso_core::replay_reads_payload`]).
//!
//! An LLM or tool result over the threshold travels the same way to its
//! agent: the executor stores it ([`offload_outcome`]) and sends the outcome
//! command with an empty payload and a [`headers::BLOB`] header naming it;
//! the runner fetches it ([`command_ref`], [`fetch`]) before `step`.

use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use truso_blob::{BlobError, BlobRef, BlobStore};
use truso_core::envelope::BlobRef as WireRef;
use truso_core::{CallId, Codec, Envelope, JsonCodec, TEXT_CODEC};
use truso_storage::{CommandRecord, headers};

use crate::RuntimeError;

/// Journal payloads longer than this many bytes go to the blob store: 64 KiB.
pub const BLOB_THRESHOLD: usize = 64 * 1024;
/// Attempts at one blob store call that fails with [`BlobError::Unavailable`].
pub(crate) const MAX_BLOB_ATTEMPTS: u32 = 5;
/// Pause before the second attempt at a blob store call; doubled before each
/// later attempt.
pub(crate) const BLOB_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// How journal payloads are moved to the blob store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobOptions {
    /// Payloads longer than this many bytes are stored as blobs; a payload
    /// of exactly this length stays in its record. Defaults to
    /// [`BLOB_THRESHOLD`].
    pub threshold: usize,
}

impl Default for BlobOptions {
    fn default() -> Self {
        BlobOptions {
            threshold: BLOB_THRESHOLD,
        }
    }
}

/// Where the executors put outcome payloads over the threshold: the node's
/// blob store and its [`BlobOptions::threshold`].
#[derive(Clone)]
pub(crate) struct Offload {
    /// The node's blob store.
    pub store: Arc<dyn BlobStore>,
    /// Payloads longer than this many bytes are stored.
    pub threshold: usize,
}

/// Stores the payload of each record of `envelopes` that is longer than
/// `opts.threshold` in `store`, then empties it and sets the record's `blob`.
/// An encrypted payload is stored as `application/octet-stream`.
/// Records that already hold a reference are left as they are. A call that
/// fails with [`BlobError::Unavailable`] is tried [`MAX_BLOB_ATTEMPTS`] times
/// in all; on failure the failing record and those after it are unchanged.
pub(crate) async fn offload(
    store: &dyn BlobStore,
    opts: &BlobOptions,
    envelopes: &mut [Envelope],
) -> Result<(), RuntimeError> {
    for env in envelopes {
        if env.blob.is_some() || env.payload.len() <= opts.threshold {
            continue;
        }
        // Ciphertext is opaque bytes, whatever the codec of the plaintext.
        let media_type = if env.encryption.is_some() {
            "application/octet-stream"
        } else {
            media_type(&env.payload_codec)
        };
        let stalled = record(env);
        let stored = with_retries(&stalled, || store.put(&env.payload, media_type)).await;
        let blob = stored.map_err(|source| RuntimeError::Blob {
            agent_id: env.agent_id.clone(),
            seq: env.seq,
            source,
        })?;
        env.payload = Vec::new();
        env.blob = Some(WireRef {
            hash: blob.hash.to_vec(),
            size: blob.size,
            media_type: blob.media_type,
        });
    }
    Ok(())
}

/// Fetches the payload `env.blob` names from `store`, puts it in
/// `env.payload` and clears `env.blob`. Does nothing to a record without one.
/// The store checks the bytes against the reference's size and SHA-256. A
/// call that fails with [`BlobError::Unavailable`] is tried
/// [`MAX_BLOB_ATTEMPTS`] times in all; on failure `env` is unchanged.
pub(crate) async fn resolve(store: &dyn BlobStore, env: &mut Envelope) -> Result<(), BlobError> {
    let Some(wire) = &env.blob else {
        return Ok(());
    };
    let hash: [u8; 32] = wire.hash.as_slice().try_into().map_err(|_| {
        BlobError::InvalidRef(format!("hash of {} bytes, expected 32", wire.hash.len()))
    })?;
    let blob = BlobRef {
        hash,
        size: wire.size,
        media_type: wire.media_type.clone(),
    };
    env.payload = fetch(store, &blob, &record(env)).await?;
    env.blob = None;
    Ok(())
}

/// Moves `payload`, the payload of codec `codec` of an outcome of call
/// `call_id`, to the blob store of `blobs` if it is longer than its
/// threshold: stores it, empties `payload` and returns the
/// [`headers::BLOB`] value naming it. An `encrypted` payload is stored as
/// `application/octet-stream`, whatever the codec of its plaintext.
/// Returns `None`, leaving `payload` as it is, without a blob store or for
/// a payload of at most the threshold. A call that fails with
/// [`BlobError::Unavailable`] is tried [`MAX_BLOB_ATTEMPTS`] times in all;
/// on failure `payload` is unchanged.
pub(crate) async fn offload_outcome(
    blobs: Option<&Offload>,
    payload: &mut Vec<u8>,
    codec: &str,
    encrypted: bool,
    call_id: &CallId,
) -> Result<Option<String>, BlobError> {
    let Some(blobs) = blobs.filter(|b| payload.len() > b.threshold) else {
        return Ok(None);
    };
    let media_type = if encrypted {
        "application/octet-stream"
    } else {
        media_type(codec)
    };
    let stalled = format!("call {call_id}");
    let blob = with_retries(&stalled, || blobs.store.put(payload, media_type)).await?;
    payload.clear();
    Ok(Some(blob.to_header()))
}

/// The blob `rec`'s last [`headers::BLOB`] header names; `None` if it has
/// none. A value that is not UTF-8 or does not parse is
/// [`BlobError::InvalidRef`].
pub(crate) fn command_ref(rec: &CommandRecord) -> Option<Result<BlobRef, BlobError>> {
    let (_, value) = rec.headers.iter().rev().find(|(k, _)| k == headers::BLOB)?;
    Some(match std::str::from_utf8(value) {
        Ok(value) => BlobRef::from_header(value),
        Err(_) => Err(BlobError::InvalidRef(format!(
            "{} header is not UTF-8",
            headers::BLOB
        ))),
    })
}

/// Fetches `blob` from `store`; `stalled` names what needs it in the retry
/// warnings. A call that fails with [`BlobError::Unavailable`] is tried
/// [`MAX_BLOB_ATTEMPTS`] times in all.
pub(crate) async fn fetch(
    store: &dyn BlobStore,
    blob: &BlobRef,
    stalled: &(dyn Display + Sync),
) -> Result<Vec<u8>, BlobError> {
    with_retries(stalled, || store.get(blob)).await
}

/// Names journal record `env` in the retry warnings.
fn record(env: &Envelope) -> String {
    format!("agent {} record {}", env.agent_id, env.seq)
}

/// The media type a payload of codec `codec` is stored under.
fn media_type(codec: &str) -> &'static str {
    if codec == JsonCodec::NAME {
        "application/json"
    } else if codec == TEXT_CODEC {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}

/// Runs `call` until it returns anything but [`BlobError::Unavailable`], at
/// most [`MAX_BLOB_ATTEMPTS`] times, pausing [`BLOB_RETRY_BACKOFF`], doubled
/// each time, between attempts. `stalled` names what waits on the call in
/// the retry warnings.
pub(crate) async fn with_retries<T, F>(
    stalled: &(dyn Display + Sync),
    mut call: impl FnMut() -> F,
) -> Result<T, BlobError>
where
    F: Future<Output = Result<T, BlobError>>,
{
    let mut pause = BLOB_RETRY_BACKOFF;
    let mut attempt = 1;
    loop {
        match call().await {
            Err(BlobError::Unavailable(reason)) if attempt < MAX_BLOB_ATTEMPTS => {
                tracing::warn!(
                    attempt,
                    %reason,
                    stalled = %stalled,
                    "blob store unavailable; retrying"
                );
                tokio::time::sleep(pause).await;
                pause *= 2;
                attempt += 1;
            }
            other => return other,
        }
    }
}

#[cfg(test)]
pub(crate) struct FailingStore {
    error: fn() -> BlobError,
    /// Calls of `put` and `get` so far.
    pub calls: std::sync::atomic::AtomicU32,
}

#[cfg(test)]
impl FailingStore {
    /// A store failing every call with `error()`.
    pub fn new(error: fn() -> BlobError) -> Self {
        FailingStore {
            error,
            calls: std::sync::atomic::AtomicU32::new(0),
        }
    }

    fn fail<'a, T: 'a>(
        &self,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<T, BlobError>> + Send + 'a>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let error = (self.error)();
        Box::pin(async move { Err(error) })
    }
}

#[cfg(test)]
impl BlobStore for FailingStore {
    fn put<'a>(
        &'a self,
        _bytes: &'a [u8],
        _media_type: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<truso_blob::BlobRef, BlobError>> + Send + 'a>>
    {
        self.fail()
    }

    fn get<'a>(
        &'a self,
        _blob: &'a truso_blob::BlobRef,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<u8>, BlobError>> + Send + 'a>> {
        self.fail()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::Ordering;

    use truso_blob::{BlobRef, ObjectBlobStore};
    use truso_core::Kind;

    /// A journal record of `kind` with `payload` in codec `codec`.
    fn record(seq: u64, kind: Kind, codec: &str, payload: Vec<u8>) -> Envelope {
        Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload,
            payload_codec: codec.into(),
            ..Default::default()
        }
    }

    fn small() -> BlobOptions {
        BlobOptions { threshold: 16 }
    }

    #[test]
    fn default_threshold_is_64_kib() {
        assert_eq!(BlobOptions::default().threshold, 64 * 1024);
    }

    #[tokio::test]
    async fn payload_at_the_threshold_stays_inline() {
        let store = ObjectBlobStore::memory();
        let mut envs = [
            record(1, Kind::Event, "json", vec![b'x'; 16]),
            record(2, Kind::Event, "json", Vec::new()),
        ];
        let before = envs.clone();
        offload(&store, &small(), &mut envs).await.unwrap();
        assert_eq!(envs, before);
    }

    #[tokio::test]
    async fn payload_over_the_threshold_is_replaced_by_a_ref() {
        let store = ObjectBlobStore::memory();
        let json = vec![b'j'; 17];
        let text = vec![b't'; 40];
        let other = vec![b'o'; 18];
        let mut envs = [
            record(1, Kind::Event, "json", json.clone()),
            record(2, Kind::InputRejected, "text", text.clone()),
            record(3, Kind::InputReceived, "proto", other.clone()),
            record(4, Kind::Event, "json", vec![b'i'; 3]),
        ];
        offload(&store, &small(), &mut envs).await.unwrap();
        for (env, bytes, media_type) in [
            (&envs[0], &json, "application/json"),
            (&envs[1], &text, "text/plain"),
            (&envs[2], &other, "application/octet-stream"),
        ] {
            assert!(env.payload.is_empty(), "seq {}", env.seq);
            let blob = env.blob.as_ref().expect("a reference");
            let expected = BlobRef::of(bytes, media_type);
            assert_eq!(blob.hash, expected.hash);
            assert_eq!(blob.size, bytes.len() as u64);
            assert_eq!(blob.media_type, media_type);
            assert_eq!(&store.get(&expected).await.unwrap(), bytes);
        }
        // The codec still names the real payload's codec.
        assert_eq!(envs[0].payload_codec, "json");
        assert_eq!(envs[2].payload_codec, "proto");
        assert_eq!(envs[3].payload, b"iii");
        assert!(envs[3].blob.is_none());
    }

    #[tokio::test]
    async fn resolve_restores_the_payload() {
        let store = ObjectBlobStore::memory();
        let original = record(
            1,
            Kind::Event,
            "json",
            br#"{"text":"a long payload"}"#.to_vec(),
        );
        let mut envs = [original.clone()];
        offload(&store, &small(), &mut envs).await.unwrap();
        assert!(envs[0].blob.is_some());
        let [mut env] = envs;
        resolve(&store, &mut env).await.unwrap();
        assert_eq!(env, original);
        // A record without a reference is left as it is.
        resolve(&store, &mut env).await.unwrap();
        assert_eq!(env, original);
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_put_is_retried_then_fails() {
        let store = FailingStore::new(|| BlobError::Unavailable("down".into()));
        let mut envs = [record(7, Kind::Event, "json", vec![b'x'; 17])];
        let started = tokio::time::Instant::now();
        let err = offload(&store, &small(), &mut envs).await.unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Blob { agent_id, seq: 7, source: BlobError::Unavailable(_) }
                if agent_id == "a"),
            "{err:?}"
        );
        assert_eq!(store.calls.load(Ordering::SeqCst), MAX_BLOB_ATTEMPTS);
        // 100 + 200 + 400 + 800 ms between the five attempts.
        assert_eq!(started.elapsed(), Duration::from_millis(1_500));
        // The record is unchanged.
        assert_eq!(envs[0].payload.len(), 17);
        assert!(envs[0].blob.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn other_put_errors_are_not_retried() {
        let store = FailingStore::new(|| BlobError::TooLarge { size: 17 });
        let mut envs = [record(1, Kind::Event, "json", vec![b'x'; 17])];
        let err = offload(&store, &small(), &mut envs).await.unwrap_err();
        assert!(
            matches!(
                err,
                RuntimeError::Blob {
                    source: BlobError::TooLarge { .. },
                    ..
                }
            ),
            "{err:?}"
        );
        assert_eq!(store.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn resolve_of_a_missing_blob_is_an_error() {
        let store = ObjectBlobStore::memory();
        let mut env = record(1, Kind::Event, "json", Vec::new());
        let missing = BlobRef::of(b"never stored", "application/json");
        env.blob = Some(WireRef {
            hash: missing.hash.to_vec(),
            size: missing.size,
            media_type: missing.media_type.clone(),
        });
        let err = resolve(&store, &mut env).await.unwrap_err();
        assert!(
            matches!(&err, BlobError::NotFound { hash } if *hash == missing.hex()),
            "{err:?}"
        );
        assert!(env.blob.is_some(), "a failed resolve keeps the reference");
    }

    #[tokio::test]
    async fn resolve_of_a_malformed_ref_is_an_error() {
        let store = ObjectBlobStore::memory();
        let mut env = record(1, Kind::Event, "json", Vec::new());
        env.blob = Some(WireRef {
            hash: vec![0; 31],
            size: 0,
            media_type: "application/json".into(),
        });
        let err = resolve(&store, &mut env).await.unwrap_err();
        assert!(matches!(err, BlobError::InvalidRef(_)), "{err:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_get_is_retried_then_fails() {
        let store = FailingStore::new(|| BlobError::Unavailable("down".into()));
        let mut env = record(1, Kind::Event, "json", Vec::new());
        let blob = BlobRef::of(b"x", "application/json");
        env.blob = Some(WireRef {
            hash: blob.hash.to_vec(),
            size: blob.size,
            media_type: blob.media_type,
        });
        let err = resolve(&store, &mut env).await.unwrap_err();
        assert!(matches!(err, BlobError::Unavailable(_)), "{err:?}");
        assert_eq!(store.calls.load(Ordering::SeqCst), MAX_BLOB_ATTEMPTS);
    }
}
