//! What the HTTP LLM providers share: the setup error, base-URL checks, the
//! bearer header, sending one request and mapping its answer to an
//! [`LlmOutput`] or an [`LlmError`] (each provider supplies its own retry
//! rule and body parser), and keeping the API key out of every error.

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{RequestBuilder, StatusCode, Url};
use serde_json::Value;
use truso_blob::MAX_BLOB_BYTES;
use truso_core::LlmOutput;

use crate::http_tool::{Body, describe, read_body};
use crate::llm::LlmError;
use crate::registry::truncate_reason;

/// The most bytes of an error reason.
pub(crate) const MAX_REASON: usize = 2048;

/// The most bytes of an error answer's body read.
const MAX_ERROR_READ: usize = 64 * 1024;

/// What replaces the API key wherever text from outside could carry it.
pub(crate) const REDACTED: &str = "[redacted]";

/// Failure to create an LLM provider ([`AnthropicProvider`],
/// [`OpenAiProvider`]). Never holds the API key.
///
/// [`AnthropicProvider`]: crate::AnthropicProvider
/// [`OpenAiProvider`]: crate::OpenAiProvider
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProviderError {
    /// No API key: the named environment variable is unset, empty or not
    /// UTF-8, or an empty key was given (named by the argument).
    #[error("no API key: {0} is unset or empty")]
    MissingKey(&'static str),
    /// The base URL was refused.
    #[error("invalid base URL {url:?}: {reason}")]
    InvalidUrl {
        /// The URL given, with any credentials removed (`[redacted]` in
        /// place of a URL that does not parse and holds `@`).
        url: String,
        /// Why it was refused.
        reason: String,
    },
    /// The HTTP client could not be built, or the key cannot be sent in a
    /// header.
    #[error("cannot build the HTTP client: {0}")]
    Client(String),
}

/// `Bearer <key>` as a header value marked sensitive.
pub(crate) fn bearer(key: &str) -> Result<HeaderValue, ProviderError> {
    let mut auth = HeaderValue::from_str(&format!("Bearer {key}")).map_err(|_| {
        ProviderError::Client("the API key is not a valid HTTP header value".to_owned())
    })?;
    auth.set_sensitive(true);
    Ok(auth)
}

/// `<base>/<path>`, if `base` is an absolute `http` or `https` URL with a
/// host and without credentials, query or fragment; the refusal names
/// `base` without its credentials otherwise.
pub(crate) fn endpoint(base: &str, path: &str) -> Result<Url, ProviderError> {
    endpoint_url(base, path).map_err(|reason| ProviderError::InvalidUrl {
        url: without_credentials(base),
        reason,
    })
}

/// [`endpoint`] with the reason of a refusal only.
fn endpoint_url(base: &str, path: &str) -> Result<Url, String> {
    let mut url = checked_url(base)?;
    let path = format!("{}/{path}", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

/// `url` parsed, if it is an absolute `http` or `https` URL with a host and
/// without credentials, query or fragment; why not otherwise (the reason
/// never quotes the URL).
pub(crate) fn checked_url(url: &str) -> Result<Url, String> {
    let url = Url::parse(url).map_err(|e| e.to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(format!("scheme {:?} is not http or https", url.scheme()));
    }
    if !url.has_host() {
        return Err("no host".to_owned());
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("credentials in the URL are not allowed".to_owned());
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err("a query or fragment is not allowed".to_owned());
    }
    Ok(url)
}

/// `url` without its user name and password; `[redacted]` if it does not
/// parse and holds `@`, which may set off credentials.
pub(crate) fn without_credentials(url: &str) -> String {
    match Url::parse(url) {
        Ok(mut parsed) => {
            // Both fail only for URLs that cannot hold credentials.
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.to_string()
        }
        Err(_) if url.contains('@') => REDACTED.to_owned(),
        Err(_) => url.to_owned(),
    }
}

/// How a provider reads answers: which error answers are worth retrying
/// and how a successful body becomes an output.
pub(crate) struct Answers {
    /// Whether an error answer with this status, these headers and this
    /// body (at most 64 KiB of it) is transient.
    pub(crate) retryable: fn(StatusCode, &HeaderMap, &[u8]) -> bool,
    /// The output of a successful answer's body; why it is not one
    /// otherwise.
    pub(crate) parse: fn(&[u8]) -> Result<LlmOutput, String>,
}

/// Sends `request` (which carries `timeout`) and maps the answer.
///
/// A transport failure, including a timeout, is transient. An error status
/// is transient when `answers.retryable` says so, with the `retry-after`
/// header's delay; permanent otherwise. Its reason is [`error_text`]. A
/// success whose body does not parse, or is over [`MAX_BLOB_BYTES`], is
/// permanent. Every reason has each copy of `key` replaced by `[redacted]`
/// and is cut to 2048 bytes.
pub(crate) async fn send(
    request: RequestBuilder,
    key: Option<&str>,
    timeout: Duration,
    answers: &Answers,
) -> Result<LlmOutput, LlmError> {
    let transport = |e: reqwest::Error| {
        let reason = if e.is_timeout() {
            format!("timed out after {timeout:?}")
        } else {
            describe(e)
        };
        LlmError::Transient {
            reason: redact(key, &reason),
            retry_after: None,
        }
    };
    let mut response = request.send().await.map_err(transport)?;
    let status = response.status();
    if status.is_success() {
        return match read_body(&mut response, MAX_BLOB_BYTES, true).await {
            Ok(Body::Whole(body)) => (answers.parse)(&body).map_err(|reason| {
                LlmError::Permanent(redact(key, &format!("{} {reason}", status.as_u16())))
            }),
            Ok(Body::Cut(_)) => Err(LlmError::Permanent(format!(
                "response too large: over {MAX_BLOB_BYTES} bytes"
            ))),
            Err(e) => Err(transport(e)),
        };
    }
    let headers = response.headers().clone();
    let retry_after = retry_after(&headers);
    // An error answer whose body cannot be read is still classified by its
    // status.
    let body = read_body(&mut response, MAX_ERROR_READ, false)
        .await
        .map(|body| body.bytes().to_vec())
        .unwrap_or_default();
    let reason = redact(key, &error_text(status, &body));
    if (answers.retryable)(status, &headers, &body) {
        Err(LlmError::Transient {
            reason,
            retry_after,
        })
    } else {
        Err(LlmError::Permanent(reason))
    }
}

/// `text` with every copy of `key` replaced, cut to [`MAX_REASON`] bytes.
pub(crate) fn redact(key: Option<&str>, text: &str) -> String {
    let text = match key {
        Some(key) if !key.is_empty() => text.replace(key, REDACTED),
        _ => text.to_owned(),
    };
    truncate_reason(&text, MAX_REASON).into_owned()
}

/// The delay a `retry-after` header of seconds asks for; `None` without
/// one, or for one that is not a non-negative number (such as a date).
fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let seconds: f64 = headers
        .get(RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()?;
    Duration::try_from_secs_f64(seconds).ok()
}

/// The `error` object of an error answer's JSON body, if it has one.
pub(crate) fn api_error(body: &[u8]) -> Option<Value> {
    serde_json::from_slice::<Value>(body)
        .ok()?
        .get_mut("error")
        .map(Value::take)
}

/// `<status> <error.type>: <error.message>` from the body's error JSON
/// (`<status> <error.message>` when it has no string `type`), else `<status>
/// <body text>`, or just the status if the body is empty.
fn error_text(status: StatusCode, body: &[u8]) -> String {
    let code = status.as_u16();
    let error = api_error(body).and_then(|error| {
        let message = error.get("message")?.as_str()?.to_owned();
        let kind = error.get("type").and_then(Value::as_str).map(str::to_owned);
        Some((kind, message))
    });
    match error {
        Some((Some(kind), message)) => format!("{code} {kind}: {message}"),
        Some((None, message)) => format!("{code} {message}"),
        None if body.is_empty() => code.to_string(),
        None => format!("{code} {}", String::from_utf8_lossy(body)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_that_is_not_a_header_value_is_refused_without_echoing_it() {
        let err = bearer("bad\nkey").unwrap_err();
        assert!(matches!(err, ProviderError::Client(_)), "{err}");
        assert!(!format!("{err} {err:?}").contains("bad\nkey"));
    }

    #[test]
    fn retry_after_takes_seconds_only() {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers), None);
        for (value, expected) in [
            ("7", Some(Duration::from_secs(7))),
            (" 1.5 ", Some(Duration::from_millis(1500))),
            ("0", Some(Duration::ZERO)),
            ("-1", None),
            ("NaN", None),
            ("Wed, 21 Oct 2026 07:28:00 GMT", None),
        ] {
            headers.insert(RETRY_AFTER, HeaderValue::from_static(value));
            assert_eq!(retry_after(&headers), expected, "{value}");
        }
    }

    #[test]
    fn without_credentials_strips_userinfo() {
        assert_eq!(
            without_credentials("http://user:pass@127.0.0.1:8080/x"),
            "http://127.0.0.1:8080/x"
        );
        assert_eq!(without_credentials("http://user:pass@[::1"), "[redacted]");
        assert_eq!(without_credentials("not a url"), "not a url");
    }

    #[test]
    fn endpoint_appends_the_path() {
        assert_eq!(
            endpoint("https://h/v1/", "chat/completions")
                .unwrap()
                .as_str(),
            "https://h/v1/chat/completions"
        );
        assert_eq!(
            endpoint("https://h", "v1/messages").unwrap().as_str(),
            "https://h/v1/messages"
        );
    }

    #[test]
    fn redact_without_a_key_only_truncates() {
        assert_eq!(redact(None, "abc"), "abc");
        assert_eq!(redact(Some("b"), "abc"), "a[redacted]c");
    }

    #[test]
    fn error_text_forms() {
        let s = StatusCode::BAD_REQUEST;
        assert_eq!(
            error_text(s, br#"{"error":{"type":"t","message":"m"}}"#),
            "400 t: m"
        );
        assert_eq!(error_text(s, br#"{"error":{"message":"m"}}"#), "400 m");
        assert_eq!(error_text(s, b"plain"), "400 plain");
        assert_eq!(error_text(s, b""), "400");
    }
}
