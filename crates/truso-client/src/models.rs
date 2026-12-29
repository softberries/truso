//! The wire types of the gateway's API: one for each component of its OpenAPI
//! document, under the document's name, except `Error`, which is
//! [`ErrorResponse`].
//!
//! `Debug` prints no payload, agent id, wait id, cursor, message or address.
//! What it does print: `seq`, `partition`, `offset`, `status`, `more`, the
//! partition count of [`Owners`] (`partitions`) and the partition of each
//! [`Owner`], the value of a [`Wait`], and a record's `kind`, an error code and
//! a rejection code where they are 1 to 64 ASCII letters or underscores (`..`
//! otherwise). The fields are public and `Serialize` writes them in full.
//!
//! A payload is held as [`Json`], the text the gateway sent, so it is read
//! whatever its depth and the size of its numbers.

use std::fmt;

use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

use crate::error::JsonError;

/// A string of the gateway that is printed only if it is 1 to 64 ASCII letters
/// or underscores, and as `..` otherwise. That keeps out a URL or a path; an id
/// made of those characters only would be printed.
struct Word<'a>(&'a str);

impl fmt::Debug for Word<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let plain = (1..=64).contains(&self.0.len())
            && self.0.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_');
        f.write_str(if plain { self.0 } else { ".." })
    }
}

/// Any JSON value, as the text it was written in: digits, key order and spaces
/// inside it are kept, and reading it has no limit of depth or of the size of a
/// number. Two are equal if their text is.
///
/// It is made and written by `serde_json`; another serializer or deserializer
/// does not know it. `serde_json` cannot read it through `#[serde(flatten)]`,
/// an untagged enum or an internally tagged one, and can write it into a
/// [`serde_json::Value`] only within the limits of [`Self::to_value`].
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Json(Box<RawValue>);

impl Json {
    /// The text.
    pub fn as_str(&self) -> &str {
        self.0.get()
    }

    /// The text read as a [`serde_json::Value`], which fails past 127 levels of
    /// arrays and objects and for a number such as `1e400`. A number that is
    /// not an integer of 64 bits is kept as an `f64`, so digits may be lost.
    pub fn to_value(&self) -> Result<Value, JsonError> {
        self.parse()
    }

    /// The text read as a `T`, within the limits of `serde_json`.
    pub fn parse<T: DeserializeOwned>(&self) -> Result<T, JsonError> {
        // The error of the parser is dropped: it can quote the text.
        serde_json::from_str(self.as_str()).map_err(|_| JsonError)
    }
}

impl PartialEq for Json {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Json {}

impl fmt::Debug for Json {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Json(..)")
    }
}

/// A payload that is there, `null` included.
fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Json>, D::Error> {
    Json::deserialize(deserializer).map(Some)
}

/// Declares the `status` of an answer, which has one value.
macro_rules! statuses {
    ($($(#[$doc:meta])* $name:ident: $variant:ident = $wire:literal),+ $(,)?) => {
        $(
            $(#[$doc])*
            #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
            pub enum $name {
                #[doc = concat!("`", $wire, "`")]
                #[default]
                #[serde(rename = $wire)]
                $variant,
            }
        )+
    };
}

statuses! {
    /// The `status` of [`Stored`].
    StoredStatus: Stored = "stored",
    /// The `status` of [`Pending`].
    PendingStatus: Pending = "pending",
    /// The `status` of [`Accepted`].
    AcceptedStatus: Accepted = "accepted",
    /// The `status` of [`Duplicate`].
    DuplicateStatus: Duplicate = "duplicate",
    /// The `status` of [`Rejected`].
    RejectedStatus: Rejected = "rejected",
}

/// Declares a code the gateway may add values to.
macro_rules! codes {
    ($(#[$doc:meta])* $name:ident { $($variant:ident = $wire:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(from = "String", into = "String")]
        #[non_exhaustive]
        pub enum $name {
            $(
                #[doc = concat!("`", $wire, "`")]
                $variant,
            )+
            /// A code this client does not know, as the gateway wrote it.
            Other(String),
        }

        impl $name {
            /// The code as it is on the wire.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)+
                    Self::Other(code) => code,
                }
            }
        }

        impl From<String> for $name {
            fn from(code: String) -> Self {
                match code.as_str() {
                    $($wire => Self::$variant,)+
                    _ => Self::Other(code),
                }
            }
        }

        impl From<$name> for String {
            fn from(code: $name) -> Self {
                match code {
                    $name::Other(code) => code,
                    known => known.as_str().to_owned(),
                }
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                Word(self.as_str()).fmt(f)
            }
        }
    };
}

codes! {
    /// The code of a gateway error.
    ErrorCode {
        BadRequest = "bad_request",
        Unauthorized = "unauthorized",
        Forbidden = "forbidden",
        NotFound = "not_found",
        WaitNotOpen = "wait_not_open",
        PayloadTooLarge = "payload_too_large",
        Rejected = "rejected",
        Overloaded = "overloaded",
        NotReady = "not_ready",
        StorageUnavailable = "storage_unavailable",
        StorageError = "storage_error",
    }
}

codes! {
    /// The code of a rejection.
    RejectionCode {
        Rejected = "rejected",
        WaitNotOpen = "wait_not_open",
    }
}

/// When the gateway answers a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Wait {
    /// Once the command is stored.
    Stored,
    /// Once the agent has decided on it.
    Processed,
    /// Once the agent has put something out after accepting it.
    Output,
}

/// The body of an error answer; the document's `Error`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ErrorResponse {
    /// What went wrong.
    pub error: ErrorBody,
}

/// The code and message of an error.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ErrorBody {
    /// The kind of error.
    pub code: ErrorCode,
    /// What the gateway says about it.
    pub message: String,
}

impl fmt::Debug for ErrorBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ErrorBody")
            .field("code", &self.code)
            .finish_non_exhaustive()
    }
}

/// The code and message of a rejection.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RejectionBody {
    /// The kind of rejection.
    pub code: RejectionCode,
    /// What the gateway says about it.
    pub message: String,
}

impl fmt::Debug for RejectionBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RejectionBody")
            .field("code", &self.code)
            .finish_non_exhaustive()
    }
}

/// The command is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Stored {
    /// `stored`.
    pub status: StoredStatus,
    /// Where the command is stored.
    pub partition: i32,
    /// The command's offset in the partition.
    pub offset: i64,
}

/// The command is stored, and the wait ended without the output the caller
/// asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Pending {
    /// `pending`.
    pub status: PendingStatus,
    /// Where the command is stored.
    pub partition: i32,
    /// The command's offset in the partition.
    pub offset: i64,
    /// Of the command's first journal record. With it the command was
    /// accepted, and only the output is missing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

/// The agent accepted the command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Accepted {
    /// `accepted`.
    pub status: AcceptedStatus,
    /// Where the command is stored.
    pub partition: i32,
    /// The command's offset in the partition.
    pub offset: i64,
    /// Of the command's first journal record.
    pub seq: u64,
    /// With `wait=output`, where there can be one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Output>,
}

/// The agent had already accepted a command with this `Idempotency-Key`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Duplicate {
    /// `duplicate`.
    pub status: DuplicateStatus,
    /// Where the command is stored.
    pub partition: i32,
    /// The command's offset in the partition.
    pub offset: i64,
}

/// The command was rejected.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Rejected {
    /// `rejected`.
    pub status: RejectedStatus,
    /// Where the command is stored.
    pub partition: i32,
    /// The command's offset in the partition.
    pub offset: i64,
    /// A code of the runtime; `agent` if the agent rejected it or failed on
    /// it.
    pub reason: String,
    /// The code and message of the rejection.
    pub error: RejectionBody,
}

impl fmt::Debug for Rejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rejected")
            .field("status", &self.status)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

/// The answer to a command once the agent has decided on it. Read by
/// `serde_json` only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum CommandDecided {
    /// The agent accepted it.
    Accepted(Accepted),
    /// The agent had already accepted it.
    Duplicate(Duplicate),
}

impl<'de> Deserialize<'de> for CommandDecided {
    /// Not derived: an untagged enum buffers what it reads, and the payload of
    /// an output cannot be read from that.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let answer = Json::deserialize(deserializer)?;
        answer
            .parse()
            .map(Self::Accepted)
            .or_else(|_| answer.parse().map(Self::Duplicate))
            .map_err(|_| D::Error::custom("not an accepted or duplicate command"))
    }
}

/// The answer to a command that is stored and not decided on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CommandStored {
    /// The command is stored.
    Stored(Stored),
    /// The wait ended without the output asked for.
    Pending(Pending),
}

/// One output of an agent.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Output {
    /// The agent that put it out.
    pub agent_id: String,
    /// Its sequence number in the agent's journal.
    pub seq: u64,
    /// The codec of the payload.
    pub codec: String,
    /// The partition it is in.
    pub partition: i32,
    /// Its offset in the partition.
    pub offset: i64,
    /// A payload that is JSON.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub payload: Option<Json>,
    /// In place of `payload`: the bytes of any other one, in base64.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
}

impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Output")
            .field("seq", &self.seq)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

/// Where the command that caused a record is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Cause {
    /// The partition of the command.
    pub partition: i32,
    /// Its offset in the partition.
    pub offset: i64,
}

/// The other agent of a message or reply.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Peer {
    /// Its agent type.
    #[serde(rename = "type")]
    pub agent_type: String,
    /// Its agent id.
    pub id: String,
    /// The ask of the exchange.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ask: Option<String>,
    /// How the exchange ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
}

impl fmt::Debug for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Peer").finish_non_exhaustive()
    }
}

/// A payload held in the blob store.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Blob {
    /// Lowercase hex.
    pub hash: String,
    /// The payload's length in bytes.
    pub size: u64,
    /// The payload's media type.
    pub media_type: String,
}

impl fmt::Debug for Blob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blob").finish_non_exhaustive()
    }
}

/// One record of an agent's journal.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Record {
    /// Its sequence number in the agent's journal.
    pub seq: u64,
    /// What the record says happened.
    pub kind: String,
    /// When, in RFC 3339; `None` for a time it cannot express.
    #[serde(deserialize_with = "Option::deserialize")]
    pub time: Option<String>,
    /// Where the command that caused it is stored.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<Cause>,
    /// The call it belongs to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call: Option<String>,
    /// Why, for a record of something refused or failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The other agent of a message or reply.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peer: Option<Peer>,
    /// Whether the journal holds the payload encrypted; it is not listed then.
    pub encrypted: bool,
    /// The codec of the payload.
    pub codec: String,
    /// A payload that is JSON.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub payload: Option<Json>,
    /// In place of `payload`: the bytes of any other one, in base64.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
    /// A payload in the blob store.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob: Option<Blob>,
}

impl fmt::Debug for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("seq", &self.seq)
            .field("kind", &Word(&self.kind))
            .finish_non_exhaustive()
    }
}

/// A command that was set aside as unprocessable.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeadLetter {
    /// The partition of the command.
    pub partition: i32,
    /// Its offset in the partition.
    pub offset: i64,
    /// Why it was set aside.
    pub reason: String,
    /// Whether the command had a key.
    pub key_present: bool,
    /// The length of the payload as listed here.
    pub payload_bytes: u64,
    /// The payload's length, if the payload was dropped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncated: Option<u64>,
    /// A payload that is JSON.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub payload: Option<Json>,
    /// In place of `payload`: the bytes of any other one, in base64.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_base64: Option<String>,
}

impl fmt::Debug for DeadLetter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeadLetter")
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

/// The node that last announced to own a partition.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Owner {
    /// The partition.
    pub partition: i32,
    /// The node's id.
    pub node_id: String,
    /// The address the node announced.
    pub address: String,
    /// Since when, in RFC 3339; `None` for a time it cannot express.
    #[serde(deserialize_with = "Option::deserialize")]
    pub since: Option<String>,
}

impl fmt::Debug for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Owner")
            .field("partition", &self.partition)
            .finish_non_exhaustive()
    }
}

/// The partitions of an agent type and who has announced to own them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Owners {
    /// How many the agent type has.
    pub partitions: i32,
    /// The owners announced.
    pub owners: Vec<Owner>,
}

/// Declares a page of a listing.
macro_rules! pages {
    ($($(#[$doc:meta])* $name:ident of $item:ty),+ $(,)?) => {
        $(
            $(#[$doc])*
            #[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
            #[non_exhaustive]
            pub struct $name {
                /// What the page holds.
                pub items: Vec<$item>,
                /// The `cursor` to read on from.
                pub next: String,
                /// Whether there may be more to read now. A page may be short
                /// of its `limit`, or empty, and there still be more.
                pub more: bool,
            }

            impl fmt::Debug for $name {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.debug_struct(stringify!($name))
                        .field("more", &self.more)
                        .finish_non_exhaustive()
                }
            }
        )+
    };
}

pages! {
    /// A page of outputs.
    OutputPage of Output,
    /// A page of journal records.
    RecordPage of Record,
    /// A page of dead letters.
    DeadLetterPage of DeadLetter,
}

/// The data of a stream's `gap` event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Gap {}
