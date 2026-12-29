//! What a call fails with.
//!
//! No `Display` or `Debug` of an error holds anything of a request or of the
//! body of an answer, apart from a code that looks like one of the gateway's,
//! and the place of a rejected command. The rest is read by name.
//!
//! [`Error::maybe_stored`] is true if the call failed without an answer to
//! whether its command or order was stored: it may have been, by this or an
//! earlier attempt. It is false for every read. False does not say that
//! nothing was stored: a rejected command always was, and so was the reply to
//! a wait that is not open.

use std::fmt;
use std::time::Duration;

use crate::models::ErrorCode;

/// What a call fails with.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The gateway answered with an error.
    #[error(transparent)]
    Api(#[from] ApiError),
    /// There was no answer.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// An answer this client cannot read.
    #[error(transparent)]
    Unexpected(#[from] UnexpectedResponse),
    /// The client refused the call and sent nothing.
    #[error(transparent)]
    Invalid(#[from] InvalidInput),
}

impl Error {
    /// Whether it is unknown if the command was stored.
    pub fn maybe_stored(&self) -> bool {
        match self {
            Self::Api(e) => e.maybe_stored,
            Self::Transport(e) => e.maybe_stored,
            Self::Unexpected(e) => e.maybe_stored,
            Self::Invalid(_) => false,
        }
    }

    /// The key of the `send` or `reply` that failed: every error after its
    /// request was built has it. [`Error::Invalid`] has none, as nothing was
    /// sent, and no other call has one. Sent again with it, the command is the
    /// same one and not a second, within the agent's dedupe window.
    pub fn idempotency_key(&self) -> Option<&str> {
        match self {
            Self::Api(e) => e.detail.key.as_deref(),
            Self::Transport(e) => e.key.as_deref(),
            Self::Unexpected(e) => e.key.as_deref(),
            Self::Invalid(_) => None,
        }
    }

    /// Whether no attempt of the call made a connection: nothing of it was
    /// sent. False does not say that one was made. For a stream it speaks of
    /// the last attempt only, and earlier connections may have been made.
    /// [`Self::maybe_stored`] does not take this into account.
    pub fn is_connect(&self) -> bool {
        matches!(
            self,
            Self::Transport(e) if e.kind == TransportKind::Connect && !e.connected_before
        )
    }

    /// The HTTP status of the answer, if there was one.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api(e) => Some(e.status),
            Self::Unexpected(e) => Some(e.status),
            Self::Transport(_) | Self::Invalid(_) => None,
        }
    }

    pub(crate) fn set_maybe_stored(&mut self) {
        match self {
            Self::Api(e) => e.maybe_stored = true,
            Self::Transport(e) => e.maybe_stored = true,
            Self::Unexpected(e) => e.maybe_stored = true,
            // Nothing was sent.
            Self::Invalid(_) => {}
        }
    }

    /// An earlier attempt of the call did not fail to connect.
    pub(crate) fn set_connected_before(&mut self) {
        if let Self::Transport(e) = self {
            e.connected_before = true;
        }
    }

    pub(crate) fn set_idempotency_key(&mut self, key: Option<String>) {
        match self {
            Self::Api(e) => e.detail.key = key,
            Self::Transport(e) => e.key = key,
            Self::Unexpected(e) => e.key = key,
            Self::Invalid(_) => {}
        }
    }
}

/// Which of the gateway's errors an [`ApiError`] is, by its code.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ApiErrorKind {
    /// `bad_request`: the request is not valid.
    BadRequest,
    /// `unauthorized`: the token is missing or not known.
    Unauthorized,
    /// `forbidden`: the token does not allow this request.
    Forbidden,
    /// `not_found`: the agent type is not served.
    NotFound,
    /// `wait_not_open`: the reply was stored, and its wait is not open.
    WaitNotOpen {
        /// Whether this answered a retry: an earlier attempt may then have
        /// closed the wait.
        after_retry: bool,
    },
    /// `payload_too_large`: the request body is too large.
    PayloadTooLarge,
    /// `rejected`: the command was stored and the agent rejected it.
    Rejected {
        /// The runtime's code for why; `agent` if the agent rejected it or
        /// failed on it.
        reason: String,
        /// The partition the command is stored in.
        partition: i32,
        /// The command's offset in the partition.
        offset: i64,
    },
    /// `storage_error`: storage failed.
    StorageError,
    /// `overloaded`: the gateway is at capacity. Nothing was stored.
    Overloaded,
    /// `not_ready`: the gateway is not ready. Nothing was stored.
    NotReady,
    /// `storage_unavailable`: storage is away.
    StorageUnavailable,
    /// A code this client does not know; see [`ApiError::code`].
    Other,
}

impl fmt::Debug for ApiErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::BadRequest => "BadRequest",
            Self::Unauthorized => "Unauthorized",
            Self::Forbidden => "Forbidden",
            Self::NotFound => "NotFound",
            Self::PayloadTooLarge => "PayloadTooLarge",
            Self::StorageError => "StorageError",
            Self::Overloaded => "Overloaded",
            Self::NotReady => "NotReady",
            Self::StorageUnavailable => "StorageUnavailable",
            Self::Other => "Other",
            Self::WaitNotOpen { after_retry } => {
                return f
                    .debug_struct("WaitNotOpen")
                    .field("after_retry", after_retry)
                    .finish();
            }
            // The reason is text of the answer.
            Self::Rejected {
                partition, offset, ..
            } => {
                return f
                    .debug_struct("Rejected")
                    .field("partition", partition)
                    .field("offset", offset)
                    .finish_non_exhaustive();
            }
        };
        f.write_str(name)
    }
}

/// The gateway answered with an error.
#[derive(Clone, thiserror::Error)]
#[error("status {status}, code {}", printable(&detail.code))]
pub struct ApiError {
    /// The HTTP status.
    pub status: u16,
    /// Which error it is.
    pub kind: ApiErrorKind,
    /// The `Retry-After` header, if it held a number of seconds.
    pub retry_after: Option<Duration>,
    maybe_stored: bool,
    // Boxed, so that a `Result` with an [`Error`] stays small.
    detail: Box<Detail>,
}

#[derive(Clone)]
struct Detail {
    code: ErrorCode,
    message: String,
    key: Option<String>,
}

/// The code, if it looks like one of the gateway's.
fn printable(code: &ErrorCode) -> &str {
    let code = code.as_str();
    let plain =
        (1..=64).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_');
    if plain { code } else { "?" }
}

impl ApiError {
    pub(crate) fn new(
        status: u16,
        code: ErrorCode,
        message: String,
        kind: ApiErrorKind,
        retry_after: Option<Duration>,
        maybe_stored: bool,
    ) -> Self {
        let detail = Box::new(Detail {
            code,
            message,
            key: None,
        });
        Self {
            status,
            kind,
            retry_after,
            maybe_stored,
            detail,
        }
    }

    /// The gateway's error code; a newer gateway may send one that is not
    /// listed.
    pub fn code(&self) -> &ErrorCode {
        &self.detail.code
    }

    /// The gateway's message, as it was sent. It is not part of `Display`.
    pub fn message(&self) -> &str {
        &self.detail.message
    }
}

impl fmt::Debug for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiError")
            .field("status", &self.status)
            .field("code", &printable(&self.detail.code))
            .field("kind", &self.kind)
            .field("maybe_stored", &self.maybe_stored)
            .finish_non_exhaustive()
    }
}

/// What kept an answer from arriving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransportKind {
    /// No connection was made.
    Connect,
    /// The attempt took too long.
    Timeout,
    /// The body of the request or of the answer broke off.
    Body,
    /// Anything else.
    Other,
}

impl TransportKind {
    fn sentence(self) -> &'static str {
        match self {
            Self::Connect => "no answer: no connection was made",
            Self::Timeout => "no answer: the attempt timed out",
            Self::Body => "no answer: the body broke off",
            Self::Other => "no answer: the request failed",
        }
    }
}

/// No answer. What the HTTP library raised is not kept: it may hold the URL of
/// the request.
#[derive(Clone, thiserror::Error)]
#[error("{}", kind.sentence())]
pub struct TransportError {
    /// What kept the answer of the last attempt from arriving.
    pub kind: TransportKind,
    maybe_stored: bool,
    connected_before: bool,
    key: Option<String>,
}

impl TransportError {
    pub(crate) fn new(kind: TransportKind, maybe_stored: bool) -> Self {
        Self {
            kind,
            maybe_stored,
            connected_before: false,
            key: None,
        }
    }
}

impl fmt::Debug for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportError")
            .field("kind", &self.kind)
            .field("maybe_stored", &self.maybe_stored)
            .finish_non_exhaustive()
    }
}

/// An answer this client cannot read, from the gateway or from something in
/// between. Nothing of its body is kept.
#[derive(Clone, thiserror::Error)]
#[error("status {status}, an answer that cannot be read")]
pub struct UnexpectedResponse {
    /// The HTTP status.
    pub status: u16,
    maybe_stored: bool,
    key: Option<String>,
}

impl UnexpectedResponse {
    pub(crate) fn new(status: u16, maybe_stored: bool) -> Self {
        Self {
            status,
            maybe_stored,
            key: None,
        }
    }
}

impl fmt::Debug for UnexpectedResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnexpectedResponse")
            .field("status", &self.status)
            .field("maybe_stored", &self.maybe_stored)
            .finish_non_exhaustive()
    }
}

/// The JSON of a [`Json`](crate::models::Json) cannot be read as what was
/// asked for. Nothing of it is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the JSON cannot be read as the type asked for")]
pub struct JsonError;

/// What the client refuses before sending: a bad id, option or payload. The
/// value is not kept.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct InvalidInput {
    reason: &'static str,
}

impl InvalidInput {
    pub(crate) fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::*;
    use crate::core::{parse_error, parse_send};
    use crate::models::ErrorCode;

    const CODES: [(&str, u16); 11] = [
        ("bad_request", 400),
        ("unauthorized", 401),
        ("forbidden", 403),
        ("not_found", 404),
        ("wait_not_open", 409),
        ("payload_too_large", 413),
        ("rejected", 422),
        ("storage_error", 500),
        ("overloaded", 503),
        ("not_ready", 503),
        ("storage_unavailable", 503),
    ];

    fn body(code: &str, message: &str) -> Value {
        let mut body = json!({"error": {"code": code, "message": message}});
        if code == "rejected" || code == "wait_not_open" {
            body["status"] = json!("rejected");
            body["reason"] = json!("agent");
            body["partition"] = json!(2);
            body["offset"] = json!(5);
        }
        body
    }

    fn parse(status: u16, body: &Value, mutating: bool) -> Error {
        parse_error(status, None, body.to_string().as_bytes(), mutating)
    }

    fn api(error: Error) -> ApiError {
        match error {
            Error::Api(api) => api,
            other => panic!("{other:?}"),
        }
    }

    fn kind_of(code: &str) -> ApiErrorKind {
        match code {
            "bad_request" => ApiErrorKind::BadRequest,
            "unauthorized" => ApiErrorKind::Unauthorized,
            "forbidden" => ApiErrorKind::Forbidden,
            "not_found" => ApiErrorKind::NotFound,
            "wait_not_open" => ApiErrorKind::WaitNotOpen { after_retry: false },
            "payload_too_large" => ApiErrorKind::PayloadTooLarge,
            "rejected" => ApiErrorKind::Rejected {
                reason: "agent".to_owned(),
                partition: 2,
                offset: 5,
            },
            "storage_error" => ApiErrorKind::StorageError,
            "overloaded" => ApiErrorKind::Overloaded,
            "not_ready" => ApiErrorKind::NotReady,
            "storage_unavailable" => ApiErrorKind::StorageUnavailable,
            _ => ApiErrorKind::Other,
        }
    }

    #[test]
    fn each_code_is_its_kind() {
        for (code, status) in CODES {
            let text = body(code, "why").to_string();
            let error = api(parse_error(status, Some("1"), text.as_bytes(), true));
            assert_eq!(error.status, status);
            assert_eq!(error.kind, kind_of(code));
            assert_eq!(error.code(), &ErrorCode::from(code.to_owned()));
            assert_eq!(error.message(), "why");
            assert_eq!(error.retry_after, Some(Duration::from_secs(1)));
            assert_eq!(api(parse(status, &body(code, "m"), true)).retry_after, None);
        }
    }

    #[test]
    fn retry_after_is_whole_seconds_or_nothing() {
        let read = |header| {
            let text = body("overloaded", "m").to_string();
            api(parse_error(503, header, text.as_bytes(), false)).retry_after
        };
        let seconds = |s| Some(Duration::from_secs(s));
        assert_eq!(read(Some("0")), seconds(0));
        assert_eq!(read(Some(" 2 ")), seconds(2));
        assert_eq!(read(Some("31")), seconds(31));
        // Huge, and still a finite number of seconds.
        let long = ["9".repeat(400), "9".repeat(5000)];
        for huge in ["999999999999", &long[0], &long[1]] {
            assert_eq!(read(Some(huge)), seconds(1 << 31));
        }
        for garbage in [
            "",
            " ",
            "soon",
            "-1",
            "+1",
            "1.5",
            "1, 1",
            "nan",
            "inf",
            "1e999",
            "١",
            "²",
            "Wed, 21 Oct 2026 07:28:00 GMT",
        ] {
            assert_eq!(read(Some(garbage)), None, "{garbage}");
        }
        assert_eq!(read(None), None);
    }

    #[test]
    fn a_409_says_whether_it_answered_a_retry() {
        let text = body("wait_not_open", "m").to_string();
        for (attempt, after_retry) in [(0, false), (1, true), (2, true)] {
            let error =
                parse_send(409, None, text.as_bytes(), Some("k"), attempt).expect_err("an error");
            assert!(!error.maybe_stored());
            let error = api(error);
            assert_eq!(error.status, 409);
            assert_eq!(error.kind, ApiErrorKind::WaitNotOpen { after_retry });
        }
    }

    #[test]
    fn a_422_is_rejected_with_its_reason_and_place() {
        let text = body("rejected", "m").to_string();
        let error = parse_send(422, None, text.as_bytes(), Some("k"), 0).expect_err("an error");
        assert_eq!(error.status(), Some(422));
        assert!(!error.maybe_stored());
        assert_eq!(api(error).kind, kind_of("rejected"));
    }

    #[test]
    fn a_reason_is_any_string_of_the_runtime() {
        for reason in ["sealed", "unknown", "wait_not_open", "over-limit 3"] {
            let mut value = body("rejected", "m");
            value["reason"] = json!(reason);
            let kind = api(parse(422, &value, true)).kind;
            assert!(
                matches!(&kind, ApiErrorKind::Rejected { reason: read, .. } if read == reason),
                "{reason}"
            );
            assert!(!format!("{kind:?}").contains(reason));
        }
    }

    #[test]
    fn maybe_stored_only_on_mutating_ambiguous_failures() {
        for (code, status) in CODES {
            for mutating in [true, false] {
                let error = parse(status, &body(code, "m"), mutating);
                let ambiguous = matches!(code, "storage_error" | "storage_unavailable");
                assert_eq!(error.maybe_stored(), mutating && ambiguous, "{code}");
            }
        }
    }

    #[test]
    fn an_unknown_code_is_kept_as_text() {
        for (status, maybe) in [(400, false), (429, false), (500, true), (503, true)] {
            for mutating in [true, false] {
                let error = parse(status, &body("brand_new_code", "m"), mutating);
                assert_eq!(error.maybe_stored(), maybe && mutating);
                assert_eq!(
                    error.to_string(),
                    format!("status {status}, code brand_new_code")
                );
                let error = api(error);
                assert_eq!(error.kind, ApiErrorKind::Other);
                assert_eq!(error.code().as_str(), "brand_new_code");
            }
        }
    }

    #[test]
    fn a_known_code_under_another_status_keeps_the_status_rule() {
        let error = parse(500, &body("overloaded", "m"), true);
        assert!(error.maybe_stored());
        assert_eq!(api(error).kind, ApiErrorKind::Overloaded);
    }

    #[test]
    fn what_is_not_the_gateways_error_is_unexpected() {
        let cases: Vec<(u16, Vec<u8>)> = vec![
            (502, b"<html>SENTINEL Bad Gateway</html>".to_vec()),
            (502, b"".to_vec()),
            (500, br#"{"error": {"code": "SENTINEL"#.to_vec()),
            (400, b"SENTINEL".to_vec()),
            (400, br#"["SENTINEL"]"#.to_vec()),
            (400, br#"{"error": "SENTINEL"}"#.to_vec()),
            (
                400,
                br#"{"error": {"code": 7, "message": "SENTINEL"}}"#.to_vec(),
            ),
            (400, br#"{"error": {"code": "SENTINEL"}}"#.to_vec()),
            (503, b"\xff\xfeSENTINEL".to_vec()),
            (500, vec![b'['; 100_000]),
            (
                422,
                br#"{"error": {"code": "rejected", "message": "SENTINEL"}}"#.to_vec(),
            ),
            (
                422,
                br#"{"error": {"code": "rejected", "message": "m"}, "reason": "SENTINEL",
                    "partition": "1", "offset": 2}"#
                    .to_vec(),
            ),
            (
                200,
                body("bad_request", "SENTINEL").to_string().into_bytes(),
            ),
        ];
        for (status, raw) in cases {
            for mutating in [true, false] {
                let error = parse_error(status, Some("7"), &raw, mutating);
                assert!(matches!(error, Error::Unexpected(_)), "{error:?}");
                assert_eq!(error.status(), Some(status));
                assert_eq!(
                    error.maybe_stored(),
                    mutating && !(400..500).contains(&status)
                );
                assert!(std::error::Error::source(&error).is_none());
                assert!(!format!("{error} {error:?} {error:#?}").contains("SENTINEL"));
            }
        }
    }

    #[test]
    fn a_transport_error_has_its_kind_and_a_fixed_sentence() {
        for kind in [
            TransportKind::Connect,
            TransportKind::Timeout,
            TransportKind::Body,
            TransportKind::Other,
        ] {
            let error = Error::from(TransportError::new(kind, true));
            assert_eq!(error.is_connect(), kind == TransportKind::Connect);
            assert_eq!((error.status(), error.maybe_stored()), (None, true));
            assert!(error.to_string().starts_with("no answer"), "{error}");
        }
    }

    #[test]
    fn what_the_gateway_wrote_is_not_printed() {
        for (code, status) in CODES.into_iter().chain([("SENTINELCODE", 400)]) {
            let mut value = body(code, "SENTINELMESSAGE");
            value["extra"] = json!("SENTINELEXTRA");
            if value.get("reason").is_some() {
                value["reason"] = json!("SENTINELREASON");
            }
            let error = parse(status, &value, true);
            let shown = format!("{error} {error:?} {error:#?}");
            assert!(!shown.contains("SENTINEL"), "{shown}");
        }
    }

    #[test]
    fn an_api_error_shows_its_status_and_code() {
        let error = parse(404, &body("not_found", "m"), true);
        assert_eq!(error.to_string(), "status 404, code not_found");
        for code in ["a/b", "A", &"a".repeat(65)] {
            let error = parse(400, &body(code, "m"), true);
            assert_eq!(error.to_string(), "status 400, code ?");
        }
    }
}
