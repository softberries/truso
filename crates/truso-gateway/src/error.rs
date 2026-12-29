//! The error [`crate::serve`] fails with and the error a request is answered
//! with. Neither ever shows a token, a hash, a payload, an id a client or an
//! agent chose, or backend error text.

use std::fmt;

use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};
use truso_storage::{StorageError, bad_cursor};

/// Why the gateway did not start, or stopped with a failure.
#[derive(thiserror::Error)]
pub enum GatewayError {
    /// The configuration is invalid; the message says how.
    #[error("{0}")]
    Config(String),
    /// Storage failed. `Display` says in a fixed text what kind of failure it
    /// is. The backend's text is in the value only: neither `Display` nor
    /// `Debug` prints it, and it is not the error's `source`.
    #[error("{}", storage_failure(.0))]
    Storage(StorageError),
    /// The server could not listen or accept.
    #[error("cannot serve")]
    Io(#[source] std::io::Error),
}

/// The text for a storage error, fixed per kind of failure.
fn storage_failure(e: &StorageError) -> &'static str {
    match e {
        StorageError::Config(_) => "the storage configuration is not valid",
        StorageError::LayoutMismatch { .. } => "the storage layout is not the one expected",
        StorageError::Abortable(_) => "storage is unavailable",
        StorageError::RecordTooLarge | StorageError::Fenced | StorageError::Fatal(_) => {
            "storage failed"
        }
    }
}

impl fmt::Debug for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GatewayError::Config(msg) => f.debug_tuple("Config").field(msg).finish(),
            GatewayError::Storage(_) => f.write_str("Storage(..)"),
            GatewayError::Io(e) => f.debug_tuple("Io").field(e).finish(),
        }
    }
}

/// Declares [`Code`] and [`Code::ALL`] from one list.
macro_rules! codes {
    ($($code:ident),+ $(,)?) => {
        /// The `code` of an error response.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum Code {
            $($code),+
        }

        impl Code {
            /// Every code.
            pub(crate) const ALL: &'static [Code] = &[$(Code::$code),+];
        }
    };
}

codes!(
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    WaitNotOpen,
    PayloadTooLarge,
    Rejected,
    Overloaded,
    NotReady,
    StorageUnavailable,
    StorageError,
);

/// Seconds in the `Retry-After` header of an [`Code::Overloaded`] response.
const RETRY_AFTER_SECONDS: &str = "1";

/// An error response: a status and
/// `{"error":{"code":"…","message":"…"}}`. The message is fixed per code, so
/// nothing from a request or a backend can reach it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ApiError {
    pub(crate) code: Code,
}

impl ApiError {
    pub(crate) fn new(code: Code) -> ApiError {
        ApiError { code }
    }

    /// The answer to a storage call that failed. Only a failure the backend
    /// marks as passing is worth a retry. Whether a send that failed stored
    /// its command is not known: neither message says that it did not.
    ///
    /// A cursor that does not parse is the client's mistake. Only the backend
    /// can tell, and it says so with the error of [`bad_cursor`].
    pub(crate) fn of_storage(e: &StorageError) -> ApiError {
        ApiError::new(match e {
            StorageError::RecordTooLarge => Code::PayloadTooLarge,
            StorageError::Abortable(_) => Code::StorageUnavailable,
            StorageError::Config(text) if is_bad_cursor(text) => Code::BadRequest,
            StorageError::LayoutMismatch { .. }
            | StorageError::Fenced
            | StorageError::Fatal(_)
            | StorageError::Config(_) => Code::StorageError,
        })
    }

    pub(crate) fn status(self) -> StatusCode {
        self.parts().0
    }

    /// The value of the body's `error` field.
    pub(crate) fn object(self) -> Value {
        let (_, code, message) = self.parts();
        json!({"code": code, "message": message})
    }

    /// The status, the `code` and the `message`.
    fn parts(self) -> (StatusCode, &'static str, &'static str) {
        use StatusCode as S;
        match self.code {
            Code::BadRequest => (S::BAD_REQUEST, "bad_request", "the request is not valid"),
            Code::Unauthorized => (
                S::UNAUTHORIZED,
                "unauthorized",
                "missing or invalid bearer token",
            ),
            Code::Forbidden => (
                S::FORBIDDEN,
                "forbidden",
                "the token does not allow this request",
            ),
            Code::NotFound => (S::NOT_FOUND, "not_found", "not found"),
            Code::WaitNotOpen => (S::CONFLICT, "wait_not_open", "the wait is not open"),
            Code::PayloadTooLarge => (
                S::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "the request body is too large",
            ),
            Code::Rejected => (
                S::UNPROCESSABLE_ENTITY,
                "rejected",
                "the agent rejected the command",
            ),
            Code::Overloaded => (
                S::SERVICE_UNAVAILABLE,
                "overloaded",
                "the gateway is at capacity; retry later",
            ),
            Code::NotReady => (
                S::SERVICE_UNAVAILABLE,
                "not_ready",
                "the gateway is not ready",
            ),
            Code::StorageUnavailable => (
                S::SERVICE_UNAVAILABLE,
                "storage_unavailable",
                "storage is unavailable; retry later",
            ),
            Code::StorageError => (S::INTERNAL_SERVER_ERROR, "storage_error", "storage failed"),
        }
    }
}

/// Whether `text` is that of [`bad_cursor`]'s error.
fn is_bad_cursor(text: &str) -> bool {
    matches!(bad_cursor(), StorageError::Config(bad) if bad == text)
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = Json(json!({"error": self.object()}));
        let mut response = (self.status(), body).into_response();
        let header = match self.code {
            Code::Unauthorized => Some((header::WWW_AUTHENTICATE, "Bearer")),
            Code::Overloaded => Some((header::RETRY_AFTER, RETRY_AFTER_SECONDS)),
            _ => None,
        };
        if let Some((name, value)) = header {
            let value = HeaderValue::from_static(value);
            response.headers_mut().insert(name, value);
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_code_has_its_status_and_the_fixed_body() {
        let cases = [
            (Code::BadRequest, 400, "bad_request"),
            (Code::Unauthorized, 401, "unauthorized"),
            (Code::Forbidden, 403, "forbidden"),
            (Code::NotFound, 404, "not_found"),
            (Code::WaitNotOpen, 409, "wait_not_open"),
            (Code::PayloadTooLarge, 413, "payload_too_large"),
            (Code::Rejected, 422, "rejected"),
            (Code::Overloaded, 503, "overloaded"),
            (Code::NotReady, 503, "not_ready"),
            (Code::StorageUnavailable, 503, "storage_unavailable"),
            (Code::StorageError, 500, "storage_error"),
        ];
        for (code, status, name) in cases {
            let response = ApiError::new(code).into_response();
            assert_eq!(response.status().as_u16(), status, "{name}");
            let retry = response.headers().get(header::RETRY_AFTER);
            let expected = (code == Code::Overloaded).then_some("1");
            assert_eq!(retry.map(|v| v.to_str().unwrap()), expected, "{name}");
            let scheme = response.headers().get(header::WWW_AUTHENTICATE);
            let expected = (code == Code::Unauthorized).then_some("Bearer");
            assert_eq!(scheme.map(|v| v.to_str().unwrap()), expected, "{name}");
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let message = body["error"]["message"].as_str().unwrap();
            assert!(!message.is_empty());
            assert_eq!(body, json!({"error": {"code": name, "message": message}}));
        }
    }

    #[test]
    fn storage_errors_map_by_variant() {
        let text = || "backend-said-this".to_owned();
        let mismatch = StorageError::LayoutMismatch {
            object: text(),
            setting: text(),
            expected: text(),
            found: text(),
        };
        let cases = [
            (StorageError::RecordTooLarge, Code::PayloadTooLarge),
            (StorageError::Abortable(text()), Code::StorageUnavailable),
            (StorageError::Fenced, Code::StorageError),
            (StorageError::Fatal(text()), Code::StorageError),
            (StorageError::Config(text()), Code::StorageError),
            (mismatch, Code::StorageError),
            (bad_cursor(), Code::BadRequest),
        ];
        for (e, code) in cases {
            assert_eq!(ApiError::of_storage(&e).code, code, "{e:?}");
        }
    }

    /// The category is, for whoever starts the gateway.
    #[test]
    fn storage_error_text_is_not_printed() {
        let text = || "backend-said-this".to_owned();
        let mismatch = StorageError::LayoutMismatch {
            object: text(),
            setting: text(),
            expected: text(),
            found: text(),
        };
        let cases = [
            (StorageError::Config(text()), "configuration"),
            (mismatch, "layout"),
            (StorageError::Abortable(text()), "unavailable"),
            (StorageError::Fatal(text()), "failed"),
            (StorageError::Fenced, "failed"),
            (StorageError::RecordTooLarge, "failed"),
        ];
        for (e, category) in cases {
            let e = GatewayError::Storage(e);
            assert!(e.to_string().contains(category), "{e}: no {category}");
            let shown = format!("{e} {e:?}");
            assert!(!shown.contains("backend-said-this"), "{shown}");
            assert!(std::error::Error::source(&e).is_none());
        }
    }
}
