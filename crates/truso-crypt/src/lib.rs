//! Per-agent AES-256-GCM keys and the functions that seal and open data with them.
//!
//! A key belongs to one agent. Every sealed value is bound, as additional
//! authenticated data, to the place it is stored (see [`Aad`]), so a value copied
//! to another record, agent or kind fails to open.

mod aead;
mod key;
mod text;

pub use aead::{Aad, Sealed, open, seal};
pub use key::AgentKey;
pub use text::{EncHeader, is_sealed_text, open_text, seal_text};

/// The only algorithm in use.
pub const ALGORITHM: &str = "aes-256-gcm";
/// Key length in bytes.
pub const KEY_BYTES: usize = 32;
/// Nonce length in bytes.
pub const NONCE_BYTES: usize = 12;
/// Authentication tag length in bytes.
pub const TAG_BYTES: usize = 16;
/// Prefix of a sealed text value.
pub const TEXT_PREFIX: &str = "enc:";

/// Why a key or a sealing operation failed. No variant carries key or data bytes.
#[derive(Debug, thiserror::Error)]
pub enum CryptError {
    /// A key or key id was malformed.
    #[error("invalid key: {0}")]
    Key(String),
    /// Authentication failed: wrong key, wrong context, or altered data.
    #[error("decryption failed")]
    Open,
    /// A sealed value or header was malformed.
    #[error("malformed sealed value: {0}")]
    Format(String),
    /// The system random source failed.
    #[error("random source failed")]
    Random,
}
