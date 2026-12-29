//! A client for the HTTP gateway of Truso, a runtime for durable AI agents.

mod core;
mod error;
pub mod models;
mod outcome;
mod retry;

pub use crate::core::Payload;
pub use crate::error::{
    ApiError, ApiErrorKind, Error, InvalidInput, JsonError, TransportError, TransportKind,
    UnexpectedResponse,
};
pub use crate::models::{Json, Wait};
pub use crate::outcome::{
    AcceptedOutcome, DuplicateOutcome, PendingOutcome, SendOutcome, StoredOutcome,
};

/// The core without I/O, for this crate's own tests. Not part of its API.
#[doc(hidden)]
pub mod __private {
    pub use crate::core::{
        Listing, Options, Request, Waiting, attach_key, carry_maybe_stored, erase_request,
        owners_request, page_request, parse_error, parse_owners, parse_page, parse_send, path,
        regenerate_request, reply_request, send_request, stream_request, transport_error,
    };
    pub use crate::retry::RetryPolicy;
}
