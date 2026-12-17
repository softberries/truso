//! [`BlobStore`] on any `object_store` backend.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sha2::{Digest, Sha256};
use url::Url;

use crate::{BlobError, BlobFuture, BlobRef, BlobStore, MAX_BLOB_BYTES};

/// Settings of an S3 (or S3-compatible, such as MinIO) bucket.
#[derive(Clone)]
pub struct S3Config {
    /// Bucket name.
    pub bucket: String,
    /// Region, for example `us-east-1`.
    pub region: String,
    /// Endpoint URL; `None` uses the AWS endpoint of the region. It must be
    /// an absolute `http` or `https` URL with a host and without a user
    /// name, password, query or fragment (a path is allowed), or
    /// [`ObjectBlobStore::s3`] refuses it. `Debug` shows only its origin
    /// (`scheme://host[:port]`), or `<refused>` for one that breaks the rule.
    pub endpoint: Option<String>,
    /// Access key id.
    pub access_key_id: String,
    /// Secret access key; redacted in `Debug`.
    pub secret_access_key: String,
    /// Allow plain `http://` endpoints.
    pub allow_http: bool,
    /// Address the bucket in the path (`host/bucket/key`), not the host name.
    pub path_style: bool,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("endpoint", &self.endpoint.as_deref().map(shown_endpoint))
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("allow_http", &self.allow_http)
            .field("path_style", &self.path_style)
            .finish()
    }
}

/// How `Debug` shows `endpoint`: only its origin, `scheme://host[:port]`,
/// rebuilt from the parsed URL if [`check_endpoint`] accepts it (never its
/// path, which may hold anything); `<refused>` otherwise, since a string it
/// refuses may hold credentials in a shape that cannot be stripped.
fn shown_endpoint(endpoint: &str) -> String {
    let Ok(url) = check_endpoint(endpoint) else {
        return "<refused>".to_owned();
    };
    // `check_endpoint` guarantees a host.
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

/// Accepts only an absolute `http` or `https` URL with a host and without a
/// user name, password, query or fragment, and returns it parsed; the error
/// never quotes `endpoint`. A path is allowed.
fn check_endpoint(endpoint: &str) -> Result<Url, BlobError> {
    let url = Url::parse(endpoint)
        .map_err(|e| BlobError::Config(format!("the endpoint is not a valid URL: {e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(BlobError::Config(
            "the endpoint's scheme is not http or https".to_owned(),
        ));
    }
    if !url.has_host() {
        return Err(BlobError::Config("the endpoint has no host".to_owned()));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(BlobError::Config(
            "credentials in the endpoint URL are not allowed".to_owned(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(BlobError::Config(
            "a query or fragment in the endpoint URL is not allowed".to_owned(),
        ));
    }
    Ok(url)
}

/// A [`BlobStore`] over an `object_store` backend. Objects are keyed
/// `blobs/<first 2 hex chars>/<64 hex chars>`.
#[derive(Clone)]
pub struct ObjectBlobStore {
    store: Arc<dyn ObjectStore>,
}

impl fmt::Debug for ObjectBlobStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectBlobStore").finish_non_exhaustive()
    }
}

fn key(hex: &str) -> ObjectPath {
    ObjectPath::from(format!("blobs/{}/{hex}", &hex[..2]))
}

fn unavailable(error: object_store::Error) -> BlobError {
    BlobError::Unavailable(error.to_string())
}

impl ObjectBlobStore {
    fn new(store: Arc<dyn ObjectStore>) -> ObjectBlobStore {
        ObjectBlobStore { store }
    }

    /// A store held in memory; for tests and single-process use.
    pub fn memory() -> ObjectBlobStore {
        ObjectBlobStore::new(Arc::new(InMemory::new()))
    }

    /// A store in the directory `dir`, which is created if missing.
    ///
    /// A put is synced before it returns (`object_store`'s
    /// `LocalFileSystem::with_fsync`): the written file (`File::sync_all`)
    /// and, on Unix only, the directory that holds its name, every directory
    /// the put created and the existing directory above them. A reference
    /// handed back by a put therefore names bytes on stable storage as far as
    /// the file system and the device honour the sync. `dir` itself, when
    /// this function creates it, is not synced.
    pub fn local(dir: impl AsRef<Path>) -> Result<ObjectBlobStore, BlobError> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)
            .map_err(|e| BlobError::Config(format!("create {}: {e}", dir.display())))?;
        let fs = LocalFileSystem::new_with_prefix(dir)
            .map_err(|e| BlobError::Config(format!("open {}: {e}", dir.display())))?
            .with_fsync(true);
        Ok(ObjectBlobStore::new(Arc::new(fs)))
    }

    /// A store in an S3 bucket. The bucket must already exist. An endpoint
    /// that is not an absolute `http` or `https` URL with a host, or that
    /// holds a user name, password, query or fragment, is refused with
    /// [`BlobError::Config`], which does not quote it.
    pub fn s3(cfg: S3Config) -> Result<ObjectBlobStore, BlobError> {
        if let Some(endpoint) = &cfg.endpoint {
            check_endpoint(endpoint)?;
        }
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(cfg.bucket)
            .with_region(cfg.region)
            .with_access_key_id(cfg.access_key_id)
            .with_secret_access_key(cfg.secret_access_key)
            .with_allow_http(cfg.allow_http)
            .with_virtual_hosted_style_request(!cfg.path_style);
        if let Some(endpoint) = cfg.endpoint {
            builder = builder.with_endpoint(endpoint);
        }
        let s3 = builder
            .build()
            .map_err(|e| BlobError::Config(e.to_string()))?;
        Ok(ObjectBlobStore::new(Arc::new(s3)))
    }

    async fn put_inner(&self, bytes: &[u8], media_type: &str) -> Result<BlobRef, BlobError> {
        if bytes.len() > MAX_BLOB_BYTES {
            return Err(BlobError::TooLarge { size: bytes.len() });
        }
        let blob = BlobRef::of(bytes, media_type);
        // Same key, same bytes: an overwrite is harmless and heals a damaged object.
        self.store
            .put(&key(&blob.hex()), PutPayload::from(bytes.to_vec()))
            .await
            .map_err(unavailable)?;
        Ok(blob)
    }

    async fn get_inner(&self, blob: &BlobRef) -> Result<Vec<u8>, BlobError> {
        let hex = blob.hex();
        if blob.size > MAX_BLOB_BYTES as u64 {
            return Err(BlobError::TooLarge {
                size: usize::try_from(blob.size).unwrap_or(usize::MAX),
            });
        }
        let bytes = match self.store.get(&key(&hex)).await {
            Ok(result) => result.bytes().await.map_err(unavailable)?,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(BlobError::NotFound { hash: hex });
            }
            Err(error) => return Err(unavailable(error)),
        };
        if bytes.len() as u64 != blob.size {
            return Err(BlobError::Corrupt {
                reason: format!("stored {} bytes, reference says {}", bytes.len(), blob.size),
                hash: hex,
            });
        }
        if Sha256::digest(&bytes).as_slice() != blob.hash {
            return Err(BlobError::Corrupt {
                reason: "SHA-256 of the stored bytes differs".to_owned(),
                hash: hex,
            });
        }
        Ok(bytes.to_vec())
    }
}

impl BlobStore for ObjectBlobStore {
    fn put<'a>(&'a self, bytes: &'a [u8], media_type: &'a str) -> BlobFuture<'a, BlobRef> {
        Box::pin(self.put_inner(bytes, media_type))
    }

    fn get<'a>(&'a self, blob: &'a BlobRef) -> BlobFuture<'a, Vec<u8>> {
        Box::pin(self.get_inner(blob))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The stores under test; the directory must outlive them.
    fn backends() -> (tempfile::TempDir, Vec<(&'static str, ObjectBlobStore)>) {
        let dir = tempfile::tempdir().unwrap();
        let local = ObjectBlobStore::local(dir.path().join("nested/blobs")).unwrap();
        (
            dir,
            vec![("memory", ObjectBlobStore::memory()), ("local", local)],
        )
    }

    #[tokio::test]
    async fn put_then_get_returns_the_bytes() {
        let (_dir, stores) = backends();
        for (name, store) in stores {
            let blob = store.put(b"payload", "text/plain").await.unwrap();
            assert_eq!(blob, BlobRef::of(b"payload", "text/plain"), "{name}");
            assert_eq!(store.get(&blob).await.unwrap(), b"payload", "{name}");
        }
    }

    #[tokio::test]
    async fn put_twice_returns_the_same_ref() {
        let (_dir, stores) = backends();
        for (name, store) in stores {
            let first = store.put(b"same", "a/b").await.unwrap();
            let second = store.put(b"same", "a/b").await.unwrap();
            assert_eq!(first, second, "{name}");
            assert_eq!(store.get(&second).await.unwrap(), b"same", "{name}");
        }
    }

    #[tokio::test]
    async fn get_of_an_unknown_ref_is_not_found() {
        let (_dir, stores) = backends();
        for (name, store) in stores {
            let unknown = BlobRef::of(b"never stored", "a/b");
            match store.get(&unknown).await {
                Err(BlobError::NotFound { hash }) => assert_eq!(hash, unknown.hex(), "{name}"),
                other => panic!("{name}: expected NotFound, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn get_detects_changed_bytes() {
        let backend = Arc::new(InMemory::new());
        let store = ObjectBlobStore::new(backend.clone());
        let blob = store.put(b"original", "a/b").await.unwrap();
        // Same length, different content: only the hash check can notice.
        backend
            .put(&key(&blob.hex()), PutPayload::from(b"tampered".to_vec()))
            .await
            .unwrap();
        assert!(matches!(
            store.get(&blob).await,
            Err(BlobError::Corrupt { .. })
        ));
        // A different length is caught as well.
        backend
            .put(&key(&blob.hex()), PutPayload::from(b"short".to_vec()))
            .await
            .unwrap();
        assert!(matches!(
            store.get(&blob).await,
            Err(BlobError::Corrupt { .. })
        ));
    }

    #[tokio::test]
    async fn get_detects_a_wrong_size_in_the_ref() {
        let (_dir, stores) = backends();
        for (name, store) in stores {
            let mut blob = store.put(b"twelve bytes", "a/b").await.unwrap();
            blob.size += 1;
            assert!(
                matches!(store.get(&blob).await, Err(BlobError::Corrupt { .. })),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn put_over_the_limit_is_too_large() {
        let store = ObjectBlobStore::memory();
        let bytes = vec![0u8; MAX_BLOB_BYTES + 1];
        assert!(matches!(
            store.put(&bytes, "a/b").await,
            Err(BlobError::TooLarge { size }) if size == MAX_BLOB_BYTES + 1
        ));
        // Exactly at the limit is accepted.
        let blob = store.put(&bytes[..MAX_BLOB_BYTES], "a/b").await.unwrap();
        assert_eq!(blob.size, MAX_BLOB_BYTES as u64);
    }

    #[test]
    fn debug_of_s3_config_hides_the_secret() {
        let cfg = S3Config {
            bucket: "b".into(),
            region: "r".into(),
            endpoint: None,
            access_key_id: "AKID".into(),
            secret_access_key: "s3cr3t-value".into(),
            allow_http: false,
            path_style: true,
        };
        let shown = format!("{cfg:?}");
        assert!(!shown.contains("s3cr3t-value"), "{shown}");
        assert!(shown.contains("AKID"));
    }

    #[test]
    fn endpoint_with_credentials_is_refused_without_quoting_them() {
        for endpoint in [
            "http://fake-user:fake-p4ss@minio:9000",
            "http://fake-p4ss@minio:9000",
            "not a url fake-p4ss@minio",
        ] {
            let cfg = S3Config {
                bucket: "b".into(),
                region: "r".into(),
                endpoint: Some(endpoint.into()),
                access_key_id: "AKID".into(),
                secret_access_key: "fake-secret".into(),
                allow_http: true,
                path_style: true,
            };
            let shown = format!("{cfg:?}");
            assert!(!shown.contains("fake-p4ss"), "{shown}");
            let error = ObjectBlobStore::s3(cfg).unwrap_err();
            assert!(matches!(error, BlobError::Config(_)), "{error:?}");
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.contains("fake-p4ss"), "{text}");
                assert!(!text.contains("fake-user"), "{text}");
            }
        }
    }

    fn s3_config(endpoint: &str) -> S3Config {
        S3Config {
            bucket: "b".into(),
            region: "r".into(),
            endpoint: Some(endpoint.into()),
            access_key_id: "AKID".into(),
            secret_access_key: "fake-secret".into(),
            allow_http: true,
            path_style: true,
        }
    }

    #[test]
    fn endpoint_that_is_not_http_with_a_host_is_refused_without_quoting_it() {
        for endpoint in [
            "fake-user:fake-p4ss@minio:9000",
            "minio:9000",
            "ftp://minio:9000",
            "http://",
        ] {
            let error = ObjectBlobStore::s3(s3_config(endpoint))
                .err()
                .unwrap_or_else(|| panic!("{endpoint:?} was accepted"));
            assert!(matches!(error, BlobError::Config(_)), "{error:?}");
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.contains(endpoint), "{endpoint:?}: {text}");
                assert!(!text.contains("fake-p4ss"), "{text}");
                assert!(!text.contains("minio"), "{text}");
            }
        }
    }

    #[test]
    fn debug_never_shows_a_password_whatever_the_endpoint() {
        for endpoint in [
            "fake-user:fake-p4ss@minio:9000",
            "http://fake-user:fake-p4ss@minio:9000",
            "ftp://fake-user:fake-p4ss@minio:9000",
            "fake-p4ss@minio",
            "not a url fake-p4ss@minio",
            "s3://fake-user:fake-p4ss@bucket",
        ] {
            let shown = format!("{:?}", s3_config(endpoint));
            assert!(!shown.contains("fake-p4ss"), "{endpoint:?}: {shown}");
        }
    }

    #[test]
    fn endpoint_with_a_query_or_fragment_is_refused_without_quoting_it() {
        for endpoint in [
            "http://host/?X-Amz-Credential=fake-s3cr3t",
            "http://host/?password=fake-s3cr3t",
            "http://host/#fake-s3cr3t",
        ] {
            let shown = format!("{:?}", s3_config(endpoint));
            assert!(!shown.contains("fake-s3cr3t"), "{endpoint:?}: {shown}");
            let error = ObjectBlobStore::s3(s3_config(endpoint))
                .err()
                .unwrap_or_else(|| panic!("{endpoint:?} was accepted"));
            assert!(matches!(error, BlobError::Config(_)), "{error:?}");
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.contains("fake-s3cr3t"), "{text}");
                assert!(!text.contains("host"), "{text}");
            }
        }
    }

    #[test]
    fn endpoint_path_is_accepted_and_never_shown() {
        for endpoint in [
            "http://a/user:fake-s3cr3t@host",
            "http://a\\user:fake-s3cr3t@host",
        ] {
            ObjectBlobStore::s3(s3_config(endpoint)).unwrap();
            let shown = format!("{:?}", s3_config(endpoint));
            assert!(!shown.contains("fake-s3cr3t"), "{endpoint:?}: {shown}");
            assert!(shown.contains("\"http://a\""), "{endpoint:?}: {shown}");
        }
    }

    #[test]
    fn debug_shows_the_endpoint_origin() {
        let shown = format!("{:?}", s3_config("http://minio:9000"));
        assert!(
            shown.contains("endpoint: Some(\"http://minio:9000\")"),
            "{shown}"
        );
        let shown = format!("{:?}", s3_config("https://s3.example.com"));
        assert!(
            shown.contains("endpoint: Some(\"https://s3.example.com\")"),
            "{shown}"
        );
    }

    #[test]
    fn http_and_https_endpoints_with_a_host_are_accepted() {
        for endpoint in ["http://minio:9000", "https://s3.example.com"] {
            ObjectBlobStore::s3(s3_config(endpoint)).unwrap();
            assert!(format!("{:?}", s3_config(endpoint)).contains(endpoint));
        }
    }

    #[test]
    fn endpoint_without_credentials_is_shown_and_accepted() {
        let cfg = S3Config {
            bucket: "b".into(),
            region: "r".into(),
            endpoint: Some("http://minio:9000".into()),
            access_key_id: "AKID".into(),
            secret_access_key: "fake-secret".into(),
            allow_http: true,
            path_style: true,
        };
        assert!(format!("{cfg:?}").contains("minio:9000"));
        ObjectBlobStore::s3(cfg).unwrap();
    }
}
