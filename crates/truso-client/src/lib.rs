//! A client for the HTTP gateway of Truso, a runtime for durable AI agents.
//!
//! [`Client`] sends commands and replies, orders erases and regenerations, and
//! reads listings and streams. It runs on a `tokio` runtime with time and I/O
//! enabled, and starts no task of its own; the HTTP library runs one for each
//! connection.
//! Dropping a future ends its call and its retries, and dropping a stream ends
//! its connection.
//!
//! ```no_run
//! # async fn run() -> Result<(), truso_client::Error> {
//! use truso_client::{Client, SendOptions, Wait};
//!
//! let client = Client::new("http://127.0.0.1:8080", Some("token"))?;
//! let agent = client.agent("counter", "a");
//! let options = SendOptions::default().wait(Wait::Output);
//! let outcome = agent.send(serde_json::json!({"Add": {"amount": 2}}), options);
//! let outcome = outcome.await?;
//! println!("stored in partition {}", outcome.partition());
//! # Ok(())
//! # }
//! ```

/// Compiles and runs the code of the README.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

mod client;
mod core;
mod error;
mod follow;
pub mod models;
mod outcome;
mod pager;
mod retry;
mod sse;
mod stream;
mod transport;

pub use crate::client::{
    Agent, AgentType, Client, ClientBuilder, EraseOptions, FollowOptions, PageOptions,
    RegenerateOptions, ReplyOptions, SendOptions, StreamOptions,
};
pub use crate::core::Payload;
pub use crate::error::{
    ApiError, ApiErrorKind, Error, InvalidInput, JsonError, TransportError, TransportKind,
    UnexpectedResponse,
};
pub use crate::models::{Json, Wait};
pub use crate::outcome::{
    AcceptedOutcome, DuplicateOutcome, PendingOutcome, SendOutcome, StoredOutcome,
};
pub use crate::pager::{Page, Pager};
pub use crate::stream::{Follow, OutputStream, StreamItem};

/// Request building, for the test that holds it against the OpenAPI document.
/// Not part of the API.
#[doc(hidden)]
pub mod __private {
    pub use crate::core::{
        Listing, Options, Request, Waiting, erase_request, owners_request, page_request,
        regenerate_request, reply_request, send_request, stream_request,
    };
}
