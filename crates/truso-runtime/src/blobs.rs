//! Journal payloads over a threshold live in the blob store (decision 038).
//!
//! Before a transaction is begun, [`offload`] stores every journal payload
//! larger than [`BlobOptions::threshold`] in the node's [`BlobStore`] and
//! replaces it with a reference: the record keeps its `payload_codec`, its
//! `payload` is emptied and its `blob` names the stored bytes. On recovery,
//! [`resolve`] fetches the payload back for the records whose payload replay
//! reads ([`truso_core::replay_reads_payload`]).

use std::future::Future;
use std::time::Duration;

use truso_blob::{BlobError, BlobStore};
use truso_core::Envelope;
use truso_core::envelope::BlobRef as WireRef;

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

/// Stores the payload of each record of `envelopes` that is longer than
/// `opts.threshold` in `store`, then empties it and sets the record's `blob`.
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
        let media_type = media_type(&env.payload_codec);
        let stored = with_retries(|| store.put(&env.payload, media_type)).await;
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
    let blob = truso_blob::BlobRef {
        hash,
        size: wire.size,
        media_type: wire.media_type.clone(),
    };
    env.payload = with_retries(|| store.get(&blob)).await?;
    env.blob = None;
    Ok(())
}

/// The media type a payload of codec `codec` is stored under.
fn media_type(codec: &str) -> &'static str {
    match codec {
        "json" => "application/json",
        "text" => "text/plain",
        _ => "application/octet-stream",
    }
}

/// Runs `call` until it returns anything but [`BlobError::Unavailable`], at
/// most [`MAX_BLOB_ATTEMPTS`] times, pausing [`BLOB_RETRY_BACKOFF`], doubled
/// each time, between attempts.
async fn with_retries<'a, T, F>(mut call: impl FnMut() -> F) -> Result<T, BlobError>
where
    F: Future<Output = Result<T, BlobError>> + 'a,
{
    let mut pause = BLOB_RETRY_BACKOFF;
    let mut attempt = 1;
    loop {
        match call().await {
            Err(BlobError::Unavailable(reason)) if attempt < MAX_BLOB_ATTEMPTS => {
                tracing::warn!(attempt, %reason, "blob store unavailable; retrying");
                tokio::time::sleep(pause).await;
                pause *= 2;
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// A blob store whose every call fails with the error `error` makes,
/// counting the calls; for tests.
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
            record(2, Kind::LlmResult, "text", text.clone()),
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
