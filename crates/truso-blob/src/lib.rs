//! Content-addressed blob store: payloads too large for the journal live here,
//! and the journal carries a [`BlobRef`] (SHA-256, size, media type) instead.

mod object;

pub use object::{ObjectBlobStore, S3Config};

use std::future::Future;
use std::pin::Pin;

use sha2::{Digest, Sha256};

/// The largest blob the store accepts or returns: 64 MiB.
pub const MAX_BLOB_BYTES: usize = 64 * 1024 * 1024;

/// Reference to a stored blob. Equal bytes and media type give equal references.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobRef {
    /// SHA-256 of the blob's bytes.
    pub hash: [u8; 32],
    /// Length of the blob in bytes.
    pub size: u64,
    /// Media type of the blob, for example `application/json`.
    pub media_type: String,
}

impl BlobRef {
    /// Reference for `bytes`: their SHA-256, length and `media_type`.
    pub fn of(bytes: &[u8], media_type: &str) -> BlobRef {
        BlobRef {
            hash: Sha256::digest(bytes).into(),
            size: bytes.len() as u64,
            media_type: media_type.to_owned(),
        }
    }

    /// The hash as 64 lowercase hex characters.
    pub fn hex(&self) -> String {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(64);
        for byte in self.hash {
            out.push(DIGITS[usize::from(byte >> 4)] as char);
            out.push(DIGITS[usize::from(byte & 0xf)] as char);
        }
        out
    }

    /// The `truso-blob` header value: `<hex>:<size>:<media_type>`.
    pub fn to_header(&self) -> String {
        format!("{}:{}:{}", self.hex(), self.size, self.media_type)
    }

    /// Parse a [`to_header`](Self::to_header) value. The value is split at the
    /// first two colons only, so the media type may contain colons.
    pub fn from_header(value: &str) -> Result<BlobRef, BlobError> {
        let invalid = |why: &str| BlobError::InvalidRef(format!("{why}: {value:?}"));
        let mut parts = value.splitn(3, ':');
        let (Some(hex), Some(size), Some(media_type)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(invalid("expected <hash>:<size>:<media type>"));
        };
        if hex.len() != 64 {
            return Err(invalid("hash is not 64 hex characters"));
        }
        let mut hash = [0u8; 32];
        for (slot, pair) in hash.iter_mut().zip(hex.as_bytes().chunks(2)) {
            let digit = |c: u8| match c {
                b'0'..=b'9' => Some(c - b'0'),
                b'a'..=b'f' => Some(c - b'a' + 10),
                _ => None,
            };
            match (digit(pair[0]), digit(pair[1])) {
                (Some(high), Some(low)) => *slot = (high << 4) | low,
                _ => return Err(invalid("hash is not lowercase hex")),
            }
        }
        let size = size
            .parse::<u64>()
            .map_err(|_| invalid("size is not an unsigned integer"))?;
        Ok(BlobRef {
            hash,
            size,
            media_type: media_type.to_owned(),
        })
    }
}

/// Errors of a [`BlobStore`].
#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    /// No blob is stored under this hash (64 hex characters).
    #[error("blob {hash} not found")]
    NotFound {
        /// Hex hash of the missing blob.
        hash: String,
    },
    /// The stored bytes differ from the reference in size or hash.
    #[error("blob {hash} is corrupt: {reason}")]
    Corrupt {
        /// Hex hash of the blob.
        hash: String,
        /// What differs.
        reason: String,
    },
    /// The blob is over [`MAX_BLOB_BYTES`].
    #[error("blob of {size} bytes is over the {MAX_BLOB_BYTES} byte limit")]
    TooLarge {
        /// Size of the offending blob in bytes.
        size: usize,
    },
    /// A reference or header value could not be parsed.
    #[error("invalid blob reference: {0}")]
    InvalidRef(String),
    /// The backing store failed; the operation may succeed if retried.
    #[error("blob store unavailable: {0}")]
    Unavailable(String),
    /// The store is misconfigured.
    #[error("blob store configuration: {0}")]
    Config(String),
}

/// Boxed future returned by [`BlobStore`] methods.
type BlobFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BlobError>> + Send + 'a>>;

/// A content-addressed blob store.
pub trait BlobStore: Send + Sync + 'static {
    /// Store `bytes` and return their reference. Storing bytes that are already
    /// stored succeeds and returns the same reference.
    fn put<'a>(&'a self, bytes: &'a [u8], media_type: &'a str) -> BlobFuture<'a, BlobRef>;

    /// Fetch the bytes of `blob`, verifying their size and SHA-256.
    fn get<'a>(&'a self, blob: &'a BlobRef) -> BlobFuture<'a, Vec<u8>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_round_trips() {
        let blob = BlobRef::of(b"hello", "application/json; a=b:c");
        let header = blob.to_header();
        assert!(header.starts_with(&format!("{}:5:", blob.hex())));
        assert_eq!(BlobRef::from_header(&header).unwrap(), blob);
        assert_eq!(blob.hex().len(), 64);
    }

    #[test]
    fn from_header_rejects_bad_hex_and_bad_size() {
        let good = BlobRef::of(b"x", "text/plain").hex();
        for bad in [
            "".to_owned(),
            "nocolons".to_owned(),
            format!("{good}:1"),
            format!("{}:1:t", &good[..62]),
            format!("{}zz:1:t", &good[..62]),
            format!("{}:1:t", good.to_uppercase()),
            format!("{good}:-1:t"),
            format!("{good}:abc:t"),
            format!("{good}::t"),
        ] {
            assert!(
                matches!(BlobRef::from_header(&bad), Err(BlobError::InvalidRef(_))),
                "{bad:?} should be rejected"
            );
        }
    }
}
