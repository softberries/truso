//! Remote tools reached over HTTP (decision 003).

use std::error::Error as _;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::header::CONTENT_TYPE;
use reqwest::{Response, StatusCode, Url};

use crate::registry::truncate_reason;
use crate::tool::{Semantics, Tool, ToolCall, ToolError, ToolStatus};

/// The most bytes of a response body quoted in a [`ToolError::Failed`]
/// reason, after the status code.
const MAX_FAILED_TEXT: usize = 1024;

/// The bytes of an error answer's body read: [`MAX_FAILED_TEXT`] and room
/// for the last character to be complete.
const MAX_FAILED_READ: usize = MAX_FAILED_TEXT + 4;

/// Bytes of an id sent as they are in a header: unreserved ASCII
/// (`A-Z a-z 0-9 - . _ ~`) and `:`. Every other byte is `%XX`.
const ID_KEPT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b':');

/// The most bytes of a response body an [`HttpTool`] reads unless
/// [`HttpTool::max_response_bytes`] sets another limit: a longer successful
/// call answer is [`ToolError::Failed`] (`response_too_large`), a longer
/// status answer [`ToolStatus::Unknown`].
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// The timeout of an [`HttpTool`] unless [`HttpTool::timeout`] sets one;
/// the default of [`Tool::timeout`].
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Failure to create an [`HttpTool`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HttpToolError {
    /// The call URL is not an absolute `http` or `https` URL.
    #[error("invalid tool URL {url:?}: {reason}")]
    InvalidUrl {
        /// The URL given.
        url: String,
        /// Why it was refused.
        reason: String,
    },
    /// The HTTP client could not be built.
    #[error("cannot build the HTTP client: {0}")]
    Client(String),
}

/// A tool served over HTTP, so tools can be written in any language
/// (decision 003).
///
/// # Wire protocol
///
/// **Call.** `POST <url>`; the body is the call's arguments as JSON (any
/// JSON value, not only an object), with the headers
/// `Content-Type: application/json`, `Idempotency-Key: <call id>`,
/// `Truso-Call-Id: <call id>` and `Truso-Agent-Id: <agent id>`.
///
/// Ids in headers are percent-encoded UTF-8: every byte except unreserved
/// ASCII (`A-Z a-z 0-9 - . _ ~`) and `:` is sent as `%XX` (`%` itself
/// included), so `agent-1:44` travels unchanged and `zamówienie-7` as
/// `zam%C3%B3wienie-7`. A receiver percent-decodes the header to get the
/// id. `Idempotency-Key` carries [`ToolCall::idempotency_key`], which is the
/// call id, so the same encoded value as `Truso-Call-Id`.
///
/// The answer maps to the call's outcome:
///
/// | Answer | Outcome |
/// |---|---|
/// | `2xx` with a JSON body | `Ok(body)` |
/// | `2xx` with an empty body | `Ok(null)` |
/// | `2xx` with any other body | [`ToolError::Ambiguous`] |
/// | `2xx` with a body over the limit ([`MAX_RESPONSE_BYTES`] unless [`HttpTool::max_response_bytes`] sets another) | [`ToolError::Failed`]`("response_too_large: over <limit> bytes; the tool ran")`; reading stops at the limit |
/// | `429` | [`ToolError::NotExecuted`] |
/// | `3xx` (never followed), other `4xx` | [`ToolError::Failed`]`("<status> <body>")`, the body cut to its first 1 KiB (no more is read) |
/// | `5xx`, any other status | [`ToolError::Ambiguous`] |
/// | no answer within the timeout | [`ToolError::Ambiguous`] |
/// | connection refused, DNS failure, any failure to connect | [`ToolError::NotExecuted`] |
/// | the connection failing once the request may have left | [`ToolError::Ambiguous`] |
///
/// **Status** (asked for a [`Semantics::Queryable`] tool's call whose
/// outcome was not recorded). `GET <status url>?call_id=<call id>`. A `200`
/// answer with the JSON body `{"status":"done","result":<value>}`,
/// `{"status":"failed","error":"<text>"}` or `{"status":"not_done"}` maps to
/// [`ToolStatus::Done`]`(Ok(value))`, [`ToolStatus::Done`]`(Err(text))` or
/// [`ToolStatus::NotDone`]; any other answer, or none, is
/// [`ToolStatus::Unknown`], a body over the same limit included.
/// The `call_id` parameter is form-urlencoded like any query parameter.
///
/// The server must honour [`Semantics`]: an `Idempotent` tool drops a
/// repeated `Idempotency-Key`; a `Queryable` tool answers the status
/// request for every call id it has seen, and never performs a call once
/// the tool's timeout has passed since the request was sent.
///
/// # Client
///
/// One request timeout, [`HttpTool::timeout`], bounds the whole request
/// (connecting, sending, the answer and its body) and is also the tool's
/// [`Tool::timeout`], so the runtime's timeout and the request's are the
/// same. Redirects are not followed: a redirected `POST` could deliver the
/// arguments to another host. HTTP/1.1 only. TLS is rustls (aws-lc-rs
/// provider) with the platform's certificate verifier. Proxies named by the
/// `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` environment variables are
/// used. Error reasons never contain the URL, which can carry credentials.
pub struct HttpTool {
    name: String,
    url: Url,
    status_url: Option<String>,
    semantics: Semantics,
    schema: serde_json::Value,
    timeout: Duration,
    max_response_bytes: usize,
    client: reqwest::Client,
}

impl HttpTool {
    /// A tool named `name`, called at `url` (an absolute `http` or `https`
    /// URL), with the given semantics and JSON Schema of its arguments. Its
    /// timeout is 30 s until [`HttpTool::timeout`] sets another.
    ///
    /// A [`Semantics::Queryable`] tool also needs
    /// [`HttpTool::status_url`]; without one it fails to register.
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        semantics: Semantics,
        schema: serde_json::Value,
    ) -> Result<HttpTool, HttpToolError> {
        let url = url.into();
        let parsed = parse_http_url(&url).map_err(|reason| HttpToolError::InvalidUrl {
            url: url.clone(),
            reason,
        })?;
        Ok(HttpTool {
            name: name.into(),
            url: parsed,
            status_url: None,
            semantics,
            schema,
            timeout: DEFAULT_TIMEOUT,
            max_response_bytes: MAX_RESPONSE_BYTES,
            client: client().map_err(HttpToolError::Client)?,
        })
    }

    /// Sets the URL status requests are sent to (see the wire protocol on
    /// [`HttpTool`]). It is checked when the tool is registered.
    pub fn status_url(mut self, url: impl Into<String>) -> Self {
        self.status_url = Some(url.into());
        self
    }

    /// Sets the timeout of every request, which is also the tool's
    /// [`Tool::timeout`] (call that one as `Tool::timeout(&tool)`). A zero
    /// timeout fails to register.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the most bytes of a response body the tool reads, in place of
    /// [`MAX_RESPONSE_BYTES`]: a longer successful call answer is
    /// [`ToolError::Failed`] (`response_too_large`), a longer status answer
    /// [`ToolStatus::Unknown`]. A result larger than the runtime delivers is
    /// still refused by the runtime (`result_too_large`); with a blob store
    /// the runtime delivers results up to the blob store's limit.
    pub fn max_response_bytes(mut self, n: usize) -> Self {
        self.max_response_bytes = n;
        self
    }

    /// Sends the call and maps the answer to its outcome.
    async fn post(&self, call: &ToolCall) -> Result<serde_json::Value, ToolError> {
        let sent = self
            .client
            .post(self.url.clone())
            .timeout(self.timeout)
            .header(CONTENT_TYPE, "application/json")
            .header("Idempotency-Key", encode_id(call.idempotency_key()))
            .header("Truso-Call-Id", encode_id(call.call_id.as_str()))
            .header("Truso-Agent-Id", encode_id(call.agent_id.as_str()))
            .body(call.args.to_string())
            .send()
            .await;
        let mut response = match sent {
            Ok(response) => response,
            Err(e) if e.is_timeout() => return Err(self.timed_out()),
            Err(e) if e.is_connect() => return Err(ToolError::NotExecuted(describe(e))),
            Err(e) => return Err(ToolError::Ambiguous(describe(e))),
        };
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(ToolError::NotExecuted(status.as_u16().to_string()));
        }
        // A successful answer is the result: whole or nothing. Of an error
        // answer only the start is quoted.
        let read = if status.is_success() {
            read_body(&mut response, self.max_response_bytes, true).await
        } else {
            read_body(&mut response, MAX_FAILED_READ, false).await
        };
        let body = match read {
            Ok(body) => body,
            Err(e) if e.is_timeout() => return Err(self.timed_out()),
            Err(e) => return Err(ToolError::Ambiguous(describe(e))),
        };
        if status.is_success() {
            let Body::Whole(body) = body else {
                return Err(ToolError::Failed(format!(
                    "response_too_large: over {} bytes; the tool ran",
                    self.max_response_bytes
                )));
            };
            if body.is_empty() {
                return Ok(serde_json::Value::Null);
            }
            return serde_json::from_slice(&body).map_err(|e| {
                ToolError::Ambiguous(format!(
                    "{} with a body that is not JSON: {e}",
                    status.as_u16()
                ))
            });
        }
        let text = status_and_text(status, body.bytes());
        if status.is_redirection() || status.is_client_error() {
            Err(ToolError::Failed(text))
        } else {
            Err(ToolError::Ambiguous(text))
        }
    }

    /// Asks the status endpoint about `call`.
    async fn query(&self, call: &ToolCall) -> ToolStatus {
        let Some(url) = &self.status_url else {
            return ToolStatus::Unknown("no status URL".to_owned());
        };
        let mut url = match parse_http_url(url) {
            Ok(url) => url,
            Err(reason) => return ToolStatus::Unknown(format!("invalid status URL: {reason}")),
        };
        url.query_pairs_mut()
            .append_pair("call_id", call.call_id.as_str());
        let mut response = match self.client.get(url).timeout(self.timeout).send().await {
            Ok(response) => response,
            Err(e) => return ToolStatus::Unknown(describe(e)),
        };
        let status = response.status();
        if status != StatusCode::OK {
            return ToolStatus::Unknown(format!("status endpoint answered {}", status.as_u16()));
        }
        let body = match read_body(&mut response, self.max_response_bytes, true).await {
            Ok(Body::Whole(body)) => body,
            Ok(Body::Cut(_)) => return ToolStatus::Unknown("status response too large".to_owned()),
            Err(e) => return ToolStatus::Unknown(describe(e)),
        };
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(answer) => status_of(answer),
            Err(e) => ToolStatus::Unknown(format!("status answer is not JSON: {e}")),
        }
    }

    /// The outcome of a request that ran out of time.
    fn timed_out(&self) -> ToolError {
        ToolError::Ambiguous(format!("timed out after {:?}", self.timeout))
    }
}

impl Tool for HttpTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn semantics(&self) -> Semantics {
        self.semantics
    }

    fn schema(&self) -> serde_json::Value {
        self.schema.clone()
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }

    /// A [`Semantics::Queryable`] tool needs a status URL; a status URL, if
    /// set, must be an absolute `http` or `https` URL.
    fn validate(&self) -> Result<(), String> {
        match &self.status_url {
            Some(url) => parse_http_url(url)
                .map(drop)
                .map_err(|reason| format!("invalid status URL {url:?}: {reason}")),
            None if self.semantics == Semantics::Queryable => {
                Err("a Queryable HTTP tool needs a status URL".to_owned())
            }
            None => Ok(()),
        }
    }

    fn call<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, ToolError>> + Send + 'a>> {
        Box::pin(self.post(call))
    }

    fn status<'a>(
        &'a self,
        call: &'a ToolCall,
    ) -> Pin<Box<dyn Future<Output = ToolStatus> + Send + 'a>> {
        Box::pin(self.query(call))
    }
}

/// `url` parsed, if it is an absolute `http` or `https` URL with a host.
fn parse_http_url(url: &str) -> Result<Url, String> {
    let parsed = Url::parse(url).map_err(|e| e.to_string())?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("scheme {:?} is not http or https", parsed.scheme()));
    }
    if !parsed.has_host() {
        return Err("no host".to_owned());
    }
    Ok(parsed)
}

/// The HTTP client of one tool or provider: no redirects, no retries; TLS is rustls
/// with the aws-lc-rs provider and the platform's certificate verifier.
pub(crate) fn client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(describe)
}

/// `id` as it is sent in a header: percent-encoded UTF-8, see the wire
/// protocol on [`HttpTool`].
fn encode_id(id: &str) -> String {
    utf8_percent_encode(id, ID_KEPT).to_string()
}

/// A response body read up to a limit.
pub(crate) enum Body {
    /// The whole body, at most the limit.
    Whole(Vec<u8>),
    /// The body is longer than the limit: its first bytes, at most the
    /// limit (none if its `Content-Length` already said it was longer).
    Cut(Vec<u8>),
}

impl Body {
    /// The bytes read.
    pub(crate) fn bytes(&self) -> &[u8] {
        match self {
            Body::Whole(bytes) | Body::Cut(bytes) => bytes,
        }
    }
}

/// Reads `response`'s body, chunk by chunk, stopping once more than `limit`
/// bytes have arrived; with `skip_long`, a body whose `Content-Length` is
/// over `limit` is not read at all. Dropping the response then closes the
/// connection.
pub(crate) async fn read_body(
    response: &mut Response,
    limit: usize,
    skip_long: bool,
) -> Result<Body, reqwest::Error> {
    if skip_long
        && response
            .content_length()
            .is_some_and(|length| length > limit as u64)
    {
        return Ok(Body::Cut(Vec::new()));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        let room = limit - body.len();
        if chunk.len() > room {
            body.extend_from_slice(&chunk[..room]);
            return Ok(Body::Cut(body));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Body::Whole(body))
}

/// `e` and its sources, without the URL.
pub(crate) fn describe(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut text = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// `<status code> <body>`, the body read as UTF-8 (invalid sequences
/// replaced) and cut to [`MAX_FAILED_TEXT`] bytes; just the code if the body
/// is empty.
fn status_and_text(status: StatusCode, body: &[u8]) -> String {
    let code = status.as_u16();
    if body.is_empty() {
        return code.to_string();
    }
    let text = String::from_utf8_lossy(body);
    format!("{code} {}", truncate_reason(&text, MAX_FAILED_TEXT))
}

/// The status a `200` answer of the status endpoint reports.
fn status_of(answer: serde_json::Value) -> ToolStatus {
    let field = |name: &str| answer.get(name);
    match field("status").and_then(serde_json::Value::as_str) {
        Some("done") => match field("result") {
            Some(result) => ToolStatus::Done(Ok(result.clone())),
            None => ToolStatus::Unknown("status done without a result".to_owned()),
        },
        Some("failed") => match field("error").and_then(serde_json::Value::as_str) {
            Some(error) => ToolStatus::Done(Err(error.to_owned())),
            None => ToolStatus::Unknown("status failed without an error text".to_owned()),
        },
        Some("not_done") => ToolStatus::NotDone,
        _ => ToolStatus::Unknown("unrecognised status answer".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn new_accepts_only_absolute_http_urls() {
        for url in [
            "http://127.0.0.1:8080/tools/lookup",
            "https://tools.example/lookup",
        ] {
            let tool = HttpTool::new("lookup", url, Semantics::Idempotent, json!({})).unwrap();
            assert_eq!(tool.name(), "lookup");
            assert_eq!(tool.semantics(), Semantics::Idempotent);
            assert_eq!(tool.schema(), json!({}));
        }
        for url in [
            "",
            "not a url",
            "/tools/lookup",
            "ftp://tools.example/lookup",
        ] {
            let err = HttpTool::new("lookup", url, Semantics::Idempotent, json!({}))
                .err()
                .unwrap();
            assert!(
                matches!(err, HttpToolError::InvalidUrl { .. }),
                "{url}: {err}"
            );
        }
    }

    #[test]
    fn timeout_defaults_to_30_s() {
        let tool = HttpTool::new(
            "lookup",
            "http://127.0.0.1/",
            Semantics::AtMostOnce,
            json!({}),
        )
        .unwrap();
        assert_eq!(Tool::timeout(&tool), Duration::from_secs(30));
        let tool = tool.timeout(Duration::from_millis(1500));
        assert_eq!(Tool::timeout(&tool), Duration::from_millis(1500));
    }
}
