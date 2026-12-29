//! The part of the client that does no I/O: it turns a call into a
//! [`Request`] and an HTTP answer into an outcome or an error.
//!
//! An answer is read with explicit checks of the fields that are used. No error
//! of the JSON parser is kept: it can quote what it refused.

use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use url::Url;
use uuid::Uuid;

use crate::error::{
    ApiError, ApiErrorKind, Error, InvalidInput, TransportError, TransportKind, UnexpectedResponse,
};
use crate::models::{ErrorCode, Output, Owners, Wait};
use crate::outcome::{
    AcceptedOutcome, DuplicateOutcome, PendingOutcome, SendOutcome, StoredOutcome,
};
use crate::sse::SseEvent;
use crate::stream::StreamItem;

const USER_AGENT: &str = "truso-rust/0.0.0";
const TIMEOUT: Duration = Duration::from_secs(30);
const IDLE_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_RETRIES: u32 = 3;
/// The gateway's request timeout, which storing a waiting command is given.
const STORE: Duration = Duration::from_secs(30);
/// The gateway's default wait.
const DEFAULT_WAIT_MS: u64 = 30_000;
/// So that the gateway answers before the client gives up.
const MARGIN: Duration = Duration::from_secs(5);
/// Far above any wait, and keeps a huge `Retry-After` a number.
const RETRY_AFTER_READ_CAP: u64 = 1 << 31;
/// The longest URL the `http` crate, under `reqwest`, takes.
const MAX_URL: usize = u16::MAX as usize - 1;

/// A payload of `send`: JSON, or bytes sent as they are, as
/// `application/octet-stream`.
#[derive(Clone, PartialEq, Eq)]
pub enum Payload {
    /// Sent as `application/json`.
    Json(Value),
    /// Sent as `application/octet-stream`.
    Bytes(Vec<u8>),
}

impl From<Value> for Payload {
    fn from(value: Value) -> Self {
        Self::Json(value)
    }
}

impl From<Vec<u8>> for Payload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

impl fmt::Debug for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Json(_) => "Json(..)",
            Self::Bytes(_) => "Bytes(..)",
        })
    }
}

/// What can be a header value as it is: visible ASCII, with spaces inside. An
/// HTTP library refuses other values.
fn is_header_value(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|b| (b' '..=b'~').contains(&b))
        && !value.starts_with(' ')
        && !value.ends_with(' ')
}

/// A bearer token, which is never printed.
#[derive(Clone)]
pub struct Token(pub String);

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(..)")
    }
}

/// `url` without a trailing slash, if requests can be made below it. It is not
/// quoted by the error: it may hold a password.
fn base_url(url: &str) -> Result<String, InvalidInput> {
    let refused =
        InvalidInput::new("the base URL is http:// or https://, a host, and at most a path");
    // Anywhere: with an unencoded `/` in a password the `@` is not in the host
    // part.
    if url.contains('@') {
        return Err(InvalidInput::new(
            "the base URL may not hold a user or a password: pass a token",
        ));
    }
    // `Url` reads `http:host`, backslashes and surrounding spaces as what was
    // probably meant.
    let lower = url.to_ascii_lowercase();
    let after = lower
        .strip_prefix("http://")
        .or_else(|| lower.strip_prefix("https://"));
    let usable = after.is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'))
        && !url
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || "\\?#".contains(c))
        && Url::parse(url).is_ok();
    if usable {
        Ok(url.trim_end_matches('/').to_owned())
    } else {
        Err(refused)
    }
}

/// How a client calls the gateway. [`Options::new`] and the setters check what
/// they are given.
#[derive(Clone)]
pub struct Options {
    /// Without a trailing slash.
    pub base_url: String,
    /// The longest an attempt of an ordinary call takes. A waiting command is
    /// given more.
    pub timeout: Duration,
    /// The most attempts of a call after the first one.
    pub max_retries: u32,
    /// Of a stream; `None` for no limit.
    pub max_reconnects: Option<u32>,
    /// The longest a stream is silent before it reconnects.
    pub idle_timeout: Duration,
    /// The `User-Agent` header.
    pub user_agent: &'static str,
    token: Option<Token>,
}

impl Options {
    /// The defaults, without a token, for the gateway at `url`.
    pub fn new(url: &str) -> Result<Self, InvalidInput> {
        Ok(Self {
            base_url: base_url(url)?,
            timeout: TIMEOUT,
            max_retries: MAX_RETRIES,
            max_reconnects: None,
            idle_timeout: IDLE_TIMEOUT,
            user_agent: USER_AGENT,
            token: None,
        })
    }

    /// With a bearer token.
    pub fn token(mut self, token: &str) -> Result<Self, InvalidInput> {
        if !is_header_value(token) {
            return Err(InvalidInput::new(
                "the token must be visible ASCII, without surrounding spaces",
            ));
        }
        self.token = Some(Token(token.to_owned()));
        Ok(self)
    }

    /// With another [`Self::timeout`], which is not zero.
    pub fn timeout(mut self, timeout: Duration) -> Result<Self, InvalidInput> {
        if timeout.is_zero() {
            return Err(InvalidInput::new("the timeout may not be zero"));
        }
        self.timeout = timeout;
        Ok(self)
    }

    /// With another [`Self::idle_timeout`], which is not zero.
    pub fn idle_timeout(mut self, idle_timeout: Duration) -> Result<Self, InvalidInput> {
        if idle_timeout.is_zero() {
            return Err(InvalidInput::new("the idle timeout may not be zero"));
        }
        self.idle_timeout = idle_timeout;
        Ok(self)
    }

    /// With another [`Self::max_retries`].
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// With another [`Self::max_reconnects`].
    pub fn max_reconnects(mut self, max_reconnects: Option<u32>) -> Self {
        self.max_reconnects = max_reconnects;
        self
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("timeout", &self.timeout)
            .field("max_retries", &self.max_retries)
            .field("max_reconnects", &self.max_reconnects)
            .field("idle_timeout", &self.idle_timeout)
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

/// One HTTP request, to be sent as it is, and again on a retry. It holds the
/// token, the payload and ids, so `Debug` prints the method only.
#[derive(Clone)]
pub struct Request {
    /// `GET` or `POST`.
    pub method: &'static str,
    /// Below the base URL, already percent-encoded.
    pub path: String,
    /// The query, not yet encoded.
    pub query: Vec<(&'static str, String)>,
    /// The headers, each name once.
    pub headers: Vec<(&'static str, String)>,
    /// The body, if there is one.
    pub body: Option<Vec<u8>>,
    /// The longest the attempt takes; of a stream, the longest silence.
    pub timeout: Duration,
    /// Whether it may store a command or an order.
    pub mutating: bool,
    /// Whether it has an `Idempotency-Key`, so that a repeat is not applied
    /// twice.
    pub keyed: bool,
}

impl Request {
    /// The `Idempotency-Key` header.
    pub fn idempotency_key(&self) -> Option<&str> {
        let mut headers = self.headers.iter();
        headers
            .find(|(name, _)| *name == "Idempotency-Key")
            .map(|(_, key)| key.as_str())
    }
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("method", &self.method)
            .finish_non_exhaustive()
    }
}

/// `/v1/` and the segments, each percent-encoded so that it stays one segment.
pub fn path(segments: &[&str]) -> Result<String, InvalidInput> {
    let mut path = String::from("/v1");
    for segment in segments {
        if segment.is_empty() {
            return Err(InvalidInput::new(
                "an agent type, an agent id and a wait id may not be empty",
            ));
        }
        // A URL resolves these away, and resolves `%2E` as it does `.`, so
        // they cannot be sent.
        if matches!(*segment, "." | "..") {
            return Err(InvalidInput::new(
                "an agent type, an agent id and a wait id may not be a single or a double dot",
            ));
        }
        path.push('/');
        for byte in segment.bytes() {
            if byte.is_ascii_alphanumeric() || b"_.-~".contains(&byte) {
                path.push(char::from(byte));
            } else {
                path.push_str(&format!("%{byte:02X}"));
            }
        }
    }
    Ok(path)
}

fn headers(options: &Options, accept: &str) -> Vec<(&'static str, String)> {
    let mut headers = vec![
        ("Accept", accept.to_owned()),
        ("User-Agent", options.user_agent.to_owned()),
    ];
    if let Some(Token(token)) = &options.token {
        headers.push(("Authorization", format!("Bearer {token}")));
    }
    headers
}

/// Where `request` is sent: its path and query below `base_url`.
pub fn url_of(base_url: &str, request: &Request) -> Option<Url> {
    let mut url = Url::parse(&format!("{base_url}{}", request.path)).ok()?;
    if !request.query.is_empty() {
        url.query_pairs_mut().extend_pairs(&request.query);
    }
    Some(url)
}

/// `request`, if its URL is not too long to be sent.
fn sendable(request: Request, options: &Options) -> Result<Request, Error> {
    match url_of(&options.base_url, &request) {
        Some(url) if url.as_str().len() <= MAX_URL => Ok(request),
        _ => Err(InvalidInput::new("the URL of the request is too long").into()),
    }
}

/// `GET /readyz`, which needs no token.
pub fn ready_request(options: &Options) -> Request {
    Request {
        method: "GET",
        path: "/readyz".to_owned(),
        query: Vec::new(),
        headers: vec![("User-Agent", options.user_agent.to_owned())],
        body: None,
        timeout: options.timeout,
        mutating: false,
        keyed: false,
    }
}

/// How a command or an order is waited for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Waiting {
    /// The `wait` of the query.
    pub wait: Option<Wait>,
    /// How long the gateway waits, if `wait` is not `stored`: its `timeout_ms`.
    pub timeout_ms: Option<u64>,
}

/// What differs between the commands and orders.
struct Command<'a> {
    segments: &'a [&'a str],
    body: Option<(Vec<u8>, &'static str)>,
    key: Option<String>,
    generator: Option<&'a str>,
}

fn command(command: Command<'_>, waiting: Waiting, options: &Options) -> Result<Request, Error> {
    let mut query = Vec::new();
    if let Some(wait) = waiting.wait {
        let wait = match wait {
            Wait::Stored => "stored",
            Wait::Processed => "processed",
            Wait::Output => "output",
        };
        query.push(("wait", wait.to_owned()));
    }
    if let Some(timeout_ms) = waiting.timeout_ms {
        query.push(("timeout_ms", timeout_ms.to_string()));
    }
    if let Some(generator) = command.generator {
        query.push(("generator", generator.to_owned()));
    }
    let mut headers = headers(options, "application/json");
    let body = command.body.map(|(body, content_type)| {
        headers.push(("Content-Type", content_type.to_owned()));
        body
    });
    let keyed = command.key.is_some();
    if let Some(key) = command.key {
        headers.push(("Idempotency-Key", key));
    }
    let mut timeout = options.timeout;
    if matches!(waiting.wait, Some(Wait::Processed | Wait::Output)) {
        let waited = Duration::from_millis(waiting.timeout_ms.unwrap_or(DEFAULT_WAIT_MS));
        timeout = timeout.max(waited.saturating_add(STORE + MARGIN));
    }
    let request = Request {
        method: "POST",
        path: path(command.segments)?,
        query,
        headers,
        body,
        timeout,
        mutating: true,
        keyed,
    };
    sendable(request, options)
}

/// The given key, or a new one.
fn key_of(given: Option<&str>) -> Result<String, InvalidInput> {
    match given {
        None => Ok(Uuid::new_v4().to_string()),
        Some(key) if key.len() <= 256 && is_header_value(key) => Ok(key.to_owned()),
        Some(_) => Err(InvalidInput::new(
            "an idempotency key is 1 to 256 visible ASCII characters, with spaces only inside",
        )),
    }
}

fn encode(value: &Value) -> Vec<u8> {
    // A `Value` has only string keys and finite numbers, and writing it to
    // memory cannot fail.
    value.to_string().into_bytes()
}

/// `sendCommand`.
pub fn send_request(
    agent_type: &str,
    id: &str,
    payload: &Payload,
    waiting: Waiting,
    idempotency_key: Option<&str>,
    options: &Options,
) -> Result<Request, Error> {
    let body = match payload {
        Payload::Json(value) => (encode(value), "application/json"),
        Payload::Bytes(bytes) => (bytes.clone(), "application/octet-stream"),
    };
    command(
        Command {
            segments: &["types", agent_type, "agents", id, "commands"],
            body: Some(body),
            key: Some(key_of(idempotency_key)?),
            generator: None,
        },
        waiting,
        options,
    )
}

/// `reply`. The body is JSON.
pub fn reply_request(
    agent_type: &str,
    id: &str,
    wait_id: &str,
    body: &Value,
    waiting: Waiting,
    idempotency_key: Option<&str>,
    options: &Options,
) -> Result<Request, Error> {
    command(
        Command {
            segments: &["types", agent_type, "agents", id, "waits", wait_id, "reply"],
            body: Some((encode(body), "application/json")),
            key: Some(key_of(idempotency_key)?),
            generator: None,
        },
        waiting,
        options,
    )
}

/// `erase`, which takes no body and no key.
pub fn erase_request(
    agent_type: &str,
    id: &str,
    waiting: Waiting,
    options: &Options,
) -> Result<Request, Error> {
    command(
        Command {
            segments: &["types", agent_type, "agents", id, "erase"],
            body: None,
            key: None,
            generator: None,
        },
        waiting,
        options,
    )
}

/// `regenerate`, which takes no body and no key.
pub fn regenerate_request(
    agent_type: &str,
    id: &str,
    generator: Option<&str>,
    waiting: Waiting,
    options: &Options,
) -> Result<Request, Error> {
    command(
        Command {
            segments: &["types", agent_type, "agents", id, "regenerate"],
            body: None,
            key: None,
            generator,
        },
        waiting,
        options,
    )
}

fn get(
    segments: &[&str],
    query: Vec<(&'static str, String)>,
    options: &Options,
) -> Result<Request, Error> {
    let request = Request {
        method: "GET",
        path: path(segments)?,
        query,
        headers: headers(options, "application/json"),
        body: None,
        timeout: options.timeout,
        mutating: false,
        keyed: false,
    };
    sendable(request, options)
}

/// Which listing a page is of.
#[derive(Clone, Copy)]
pub enum Listing<'a> {
    /// The outputs of the agent with this id.
    Outputs(&'a str),
    /// The journal of the agent with this id.
    Journal(&'a str),
    /// The dead letters of the agent type.
    Dead,
}

/// A page of a listing.
pub fn page_request(
    listing: Listing<'_>,
    agent_type: &str,
    cursor: Option<&str>,
    limit: Option<u32>,
    options: &Options,
) -> Result<Request, Error> {
    let mut query = Vec::new();
    if let Some(cursor) = cursor {
        query.push(("cursor", cursor.to_owned()));
    }
    if let Some(limit) = limit {
        query.push(("limit", limit.to_string()));
    }
    match listing {
        Listing::Outputs(id) => get(
            &["types", agent_type, "agents", id, "outputs"],
            query,
            options,
        ),
        Listing::Journal(id) => get(
            &["types", agent_type, "agents", id, "journal"],
            query,
            options,
        ),
        Listing::Dead => get(&["types", agent_type, "dead"], query, options),
    }
}

/// `owners`.
pub fn owners_request(agent_type: &str, options: &Options) -> Result<Request, Error> {
    get(&["types", agent_type, "owners"], Vec::new(), options)
}

/// The output stream of an agent, or with no `id` of a whole type. A type's
/// stream has no event ids, so it cannot be resumed.
pub fn stream_request(
    agent_type: &str,
    id: Option<&str>,
    last_seq: Option<u64>,
    options: &Options,
) -> Result<Request, Error> {
    let mut request = match id {
        Some(id) => get(
            &["types", agent_type, "agents", id, "outputs"],
            Vec::new(),
            options,
        )?,
        None if last_seq.is_some() => {
            return Err(InvalidInput::new("the stream of an agent type cannot be resumed").into());
        }
        None => get(&["types", agent_type, "outputs"], Vec::new(), options)?,
    };
    request.headers = headers(options, "text/event-stream");
    if let Some(last_seq) = last_seq {
        request
            .headers
            .push(("Last-Event-ID", last_seq.to_string()));
    }
    request.timeout = options.idle_timeout;
    Ok(request)
}

/// Whether an answer is the stream that was asked for.
pub fn is_event_stream(status: u16, content_type: Option<&str>) -> bool {
    let essence = content_type.and_then(|value| value.split(';').next());
    status == 200 && essence.is_some_and(|e| e.trim().eq_ignore_ascii_case("text/event-stream"))
}

/// What an event of an output stream says; `None` for a kind not known here.
pub fn parse_event(event: &SseEvent) -> Result<Option<StreamItem>, Error> {
    match event.event.as_str() {
        "gap" => Ok(Some(StreamItem::Gap)),
        "output" => {
            let data = event.data.as_str();
            // The error of the parser is dropped: it can quote the data.
            let output = is_object(data.as_bytes())
                .then(|| serde_json::from_str(data).ok())
                .flatten();
            // Skipped, it would be missing without a word.
            let output = output.ok_or_else(|| unexpected(200, false))?;
            Ok(Some(StreamItem::Output(output)))
        }
        _ => Ok(None),
    }
}

/// The failure of an attempt of `request` that had no answer.
pub fn transport_error(kind: TransportKind, request: &Request) -> Error {
    TransportError::new(kind, request.mutating).into()
}

/// Marks `failure` as `maybe_stored` if an `earlier` attempt of its call was.
/// Returns whether any attempt up to this one was.
pub fn carry_maybe_stored(failure: &mut Error, earlier: bool) -> bool {
    if earlier {
        failure.set_maybe_stored();
    }
    earlier || failure.maybe_stored()
}

/// Gives `failure` the key of `request`, if it has one, so that the same
/// command can be sent again.
pub fn attach_key(failure: &mut Error, request: &Request) {
    failure.set_idempotency_key(request.idempotency_key().map(str::to_owned));
}

/// The body as a JSON object, or `None`.
fn object(body: &[u8]) -> Option<Map<String, Value>> {
    match serde_json::from_slice(body) {
        Ok(Value::Object(object)) => Some(object),
        _ => None,
    }
}

/// The seconds of `Retry-After`. A date is not read: there is no clock here.
fn retry_after_of(header: Option<&str>) -> Option<Duration> {
    let seconds = header?.trim();
    if seconds.is_empty() || !seconds.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // Only too many digits fail to parse.
    let seconds = seconds.parse().unwrap_or(u64::MAX);
    Some(Duration::from_secs(seconds.min(RETRY_AFTER_READ_CAP)))
}

fn unexpected(status: u16, mutating: bool) -> Error {
    // Only a 4xx says that nothing was done.
    UnexpectedResponse::new(status, mutating && !(400..500).contains(&status)).into()
}

fn partition_of(value: &Map<String, Value>) -> Option<i32> {
    i32::try_from(value.get("partition")?.as_i64()?).ok()
}

/// The error of the gateway in `body`, or `None` if it holds none.
fn api_error(
    status: u16,
    retry_after: Option<&str>,
    body: &[u8],
    mutating: bool,
) -> Option<ApiError> {
    if status < 400 {
        return None;
    }
    let value = object(body)?;
    let error = value.get("error")?;
    let code = ErrorCode::from(error.get("code")?.as_str()?.to_owned());
    let message = error.get("message")?.as_str()?.to_owned();
    let kind = match &code {
        ErrorCode::BadRequest => ApiErrorKind::BadRequest,
        ErrorCode::Unauthorized => ApiErrorKind::Unauthorized,
        ErrorCode::Forbidden => ApiErrorKind::Forbidden,
        ErrorCode::NotFound => ApiErrorKind::NotFound,
        ErrorCode::WaitNotOpen => ApiErrorKind::WaitNotOpen { after_retry: false },
        ErrorCode::PayloadTooLarge => ApiErrorKind::PayloadTooLarge,
        ErrorCode::Rejected => ApiErrorKind::Rejected {
            reason: value.get("reason")?.as_str()?.to_owned(),
            partition: partition_of(&value)?,
            offset: value.get("offset")?.as_i64()?,
        },
        ErrorCode::StorageError => ApiErrorKind::StorageError,
        ErrorCode::Overloaded => ApiErrorKind::Overloaded,
        ErrorCode::NotReady => ApiErrorKind::NotReady,
        ErrorCode::StorageUnavailable => ApiErrorKind::StorageUnavailable,
        ErrorCode::Other(_) => ApiErrorKind::Other,
    };
    // These two are answered before anything is sent to storage.
    let nothing_stored =
        status == 503 && matches!(kind, ApiErrorKind::Overloaded | ApiErrorKind::NotReady);
    Some(ApiError::new(
        status,
        code,
        message,
        kind,
        retry_after_of(retry_after),
        mutating && status >= 500 && !nothing_stored,
    ))
}

/// The error of an answer that is not a success. `retry_after` is the header
/// of that name.
pub fn parse_error(status: u16, retry_after: Option<&str>, body: &[u8], mutating: bool) -> Error {
    match api_error(status, retry_after, body, mutating) {
        Some(error) => error.into(),
        None => unexpected(status, mutating),
    }
}

/// Whether `json` starts as an object. A derived `Deserialize` takes an array
/// for a struct too, which the gateway never sends.
fn is_object(json: &[u8]) -> bool {
    json.iter().find(|b| !b" \t\r\n".contains(b)) == Some(&b'{')
}

/// What is read of a 200 or 202. The output is kept as text, for its payload.
#[derive(Deserialize)]
struct Envelope {
    status: String,
    partition: i32,
    offset: i64,
    seq: Option<u64>,
    output: Option<Box<RawValue>>,
}

/// The outcome of a 200 or 202, or `None` if it cannot be read.
fn outcome(status: u16, body: &[u8], key: Option<&str>, attempt: u32) -> Option<SendOutcome> {
    if !is_object(body) {
        return None;
    }
    // The error of the parser is dropped: it can quote the body.
    let Envelope {
        status: kind,
        partition,
        offset,
        seq,
        output,
    } = serde_json::from_slice(body).ok()?;
    let key = key.map(str::to_owned);
    Some(match (status, kind.as_str()) {
        (202, "stored") => SendOutcome::Stored(StoredOutcome {
            partition,
            offset,
            key,
        }),
        (202, "pending") => SendOutcome::Pending(PendingOutcome {
            partition,
            offset,
            seq,
            key,
        }),
        (200, "duplicate") => SendOutcome::Duplicate(DuplicateOutcome {
            partition,
            offset,
            after_retry: attempt > 0,
            key,
        }),
        (200, "accepted") => SendOutcome::Accepted(AcceptedOutcome {
            partition,
            offset,
            seq: seq?,
            output: match output {
                None => None,
                Some(output) if is_object(output.get().as_bytes()) => {
                    Some(serde_json::from_str::<Output>(output.get()).ok()?)
                }
                Some(_) => return None,
            },
            key,
        }),
        _ => return None,
    })
}

/// The outcome of `send`, `reply`, `erase` or `regenerate`. `attempt` counts
/// from 0.
pub fn parse_send(
    status: u16,
    retry_after: Option<&str>,
    body: &[u8],
    key: Option<&str>,
    attempt: u32,
) -> Result<SendOutcome, Error> {
    if matches!(status, 200 | 202) {
        return outcome(status, body, key, attempt).ok_or_else(|| unexpected(status, true));
    }
    let mut error = parse_error(status, retry_after, body, true);
    if let Error::Api(api) = &mut error
        && let ApiErrorKind::WaitNotOpen { after_retry } = &mut api.kind
    {
        *after_retry = attempt > 0;
    }
    Err(error)
}

/// A page of a listing, read as `T`, which is one of the page types.
pub fn parse_page<T: DeserializeOwned>(
    status: u16,
    retry_after: Option<&str>,
    body: &[u8],
) -> Result<T, Error> {
    if status != 200 {
        return Err(parse_error(status, retry_after, body, false));
    }
    if !is_object(body) {
        return Err(unexpected(status, false));
    }
    // The error of the parser is dropped: it can quote the body.
    serde_json::from_slice(body).map_err(|_| unexpected(status, false))
}

/// The answer of `owners`.
pub fn parse_owners(status: u16, retry_after: Option<&str>, body: &[u8]) -> Result<Owners, Error> {
    parse_page(status, retry_after, body)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use serde_json::{Value, json};
    use url::Url;

    use super::*;
    use crate::error::{Error, TransportKind};
    use crate::models::{DeadLetterPage, Json, OutputPage, RecordPage, Wait};
    use crate::outcome::SendOutcome;

    pub(crate) fn options() -> Options {
        Options::new("http://gateway")
            .and_then(|o| o.token("SECRET-TOKEN"))
            .expect("options")
    }

    fn send(payload: impl Into<Payload>, waiting: Waiting, key: Option<&str>) -> Request {
        send_request("counter", "a", &payload.into(), waiting, key, &options()).expect("a request")
    }

    fn plain_send() -> Request {
        send(json!(1), Waiting::default(), None)
    }

    fn waiting(wait: Wait, timeout_ms: Option<u64>) -> Waiting {
        Waiting {
            wait: Some(wait),
            timeout_ms,
        }
    }

    fn header<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
        let mut found = request.headers.iter().filter(|(n, _)| *n == name);
        let value = found.next().map(|(_, v)| v.as_str());
        assert!(found.next().is_none(), "{name} twice");
        value
    }

    fn unquote(part: &str) -> String {
        let mut bytes = Vec::new();
        let mut rest = part.bytes();
        while let Some(byte) = rest.next() {
            if byte == b'%' {
                let hex = [rest.next().expect("hex"), rest.next().expect("hex")];
                let hex = std::str::from_utf8(&hex).expect("ASCII");
                bytes.push(u8::from_str_radix(hex, 16).expect("hex"));
            } else {
                bytes.push(byte);
            }
        }
        String::from_utf8(bytes).expect("UTF-8")
    }

    #[test]
    fn ids_reach_the_gateway_as_one_segment() {
        for id in [
            "a/b",
            "50%",
            "x y",
            "zażółć",
            "q?#",
            "a%2Fb",
            "%2E",
            "%2e%2E",
            "...",
            ".a",
            "a\\b",
            "a\tb\nc",
            "!'()*",
            "a+b&c=d;e",
        ] {
            let built = path(&["types", "counter", "agents", id, "journal"]).expect("a path");
            let parts: Vec<&str> = built.split('/').collect();
            assert_eq!(parts[..5], ["", "v1", "types", "counter", "agents"]);
            assert_eq!(parts[6..], ["journal"], "{id}");
            assert_eq!(unquote(parts[5]), id);
            assert!(
                parts[5]
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-~%".contains(&b)),
                "{}",
                parts[5]
            );
            // What an HTTP client makes of it is the same path.
            let url = Url::parse(&format!("http://gateway{built}")).expect("a URL");
            assert_eq!(url.path(), built, "{id}");
            assert_eq!((url.query(), url.fragment()), (None, None));
        }
    }

    #[test]
    fn a_segment_that_cannot_be_sent_is_refused_without_showing_it() {
        let o = options();
        for bad in ["", ".", ".."] {
            let refused = [
                path(&["types", bad]).err(),
                send_request(bad, "a", &json!(1).into(), Waiting::default(), None, &o)
                    .err()
                    .and_then(invalid),
                send_request("t", bad, &json!(1).into(), Waiting::default(), None, &o)
                    .err()
                    .and_then(invalid),
                reply_request("t", "a", bad, &json!(1), Waiting::default(), None, &o)
                    .err()
                    .and_then(invalid),
                erase_request("t", bad, Waiting::default(), &o)
                    .err()
                    .and_then(invalid),
                regenerate_request("t", bad, None, Waiting::default(), &o)
                    .err()
                    .and_then(invalid),
                page_request(Listing::Journal(bad), "t", None, None, &o)
                    .err()
                    .and_then(invalid),
                owners_request(bad, &o).err().and_then(invalid),
                stream_request("t", Some(bad), None, &o)
                    .err()
                    .and_then(invalid),
            ];
            for error in refused {
                let shown = error.expect("refused").to_string();
                assert!(!shown.contains(".."), "{shown}");
            }
        }
    }

    fn invalid(error: Error) -> Option<crate::InvalidInput> {
        match error {
            Error::Invalid(invalid) => Some(invalid),
            _ => None,
        }
    }

    #[test]
    fn a_url_too_long_for_the_http_library_is_refused_without_showing_it() {
        let o = options();
        let long = "SENTINEL".repeat(10_000);
        for error in [
            owners_request(&long, &o).expect_err("a long id"),
            page_request(Listing::Dead, "t", Some(&long), None, &o).expect_err("a long cursor"),
        ] {
            assert!(matches!(error, Error::Invalid(_)));
            assert!(!format!("{error} {error:?}").contains("SENTINEL"));
        }
    }

    #[test]
    fn every_route_has_its_method_path_and_query() {
        let o = options();
        let empty = Waiting::default;
        /// A request, and the method, path and query it should have.
        type Route<'a> = (Request, &'a str, &'a str, Vec<(&'a str, &'a str)>);
        let cases: Vec<Route> = vec![
            (
                plain_send(),
                "POST",
                "/v1/types/counter/agents/a/commands",
                vec![],
            ),
            (
                send(json!(1), waiting(Wait::Output, Some(5)), None),
                "POST",
                "/v1/types/counter/agents/a/commands",
                vec![("wait", "output"), ("timeout_ms", "5")],
            ),
            (
                reply_request("t", "a", "w/1", &json!(1), empty(), None, &o).unwrap(),
                "POST",
                "/v1/types/t/agents/a/waits/w%2F1/reply",
                vec![],
            ),
            (
                erase_request("t", "a", waiting(Wait::Stored, None), &o).unwrap(),
                "POST",
                "/v1/types/t/agents/a/erase",
                vec![("wait", "stored")],
            ),
            (
                regenerate_request("t", "a", Some("g"), waiting(Wait::Processed, None), &o)
                    .unwrap(),
                "POST",
                "/v1/types/t/agents/a/regenerate",
                vec![("wait", "processed"), ("generator", "g")],
            ),
            (
                page_request(Listing::Outputs("a"), "t", None, None, &o).unwrap(),
                "GET",
                "/v1/types/t/agents/a/outputs",
                vec![],
            ),
            (
                page_request(Listing::Journal("a"), "t", Some("c"), Some(2), &o).unwrap(),
                "GET",
                "/v1/types/t/agents/a/journal",
                vec![("cursor", "c"), ("limit", "2")],
            ),
            (
                page_request(Listing::Dead, "t", Some(""), None, &o).unwrap(),
                "GET",
                "/v1/types/t/dead",
                vec![("cursor", "")],
            ),
            (
                owners_request("t", &o).unwrap(),
                "GET",
                "/v1/types/t/owners",
                vec![],
            ),
            (
                stream_request("t", Some("a"), None, &o).unwrap(),
                "GET",
                "/v1/types/t/agents/a/outputs",
                vec![],
            ),
            (
                stream_request("t", None, None, &o).unwrap(),
                "GET",
                "/v1/types/t/outputs",
                vec![],
            ),
        ];
        for (request, method, path, query) in cases {
            let sent: Vec<(&str, &str)> = request
                .query
                .iter()
                .map(|(n, v)| (*n, v.as_str()))
                .collect();
            assert_eq!(
                (request.method, request.path.as_str(), sent),
                (method, path, query)
            );
            assert_eq!(request.mutating, method == "POST");
        }
    }

    #[test]
    fn json_and_bytes_payloads() {
        for payload in [
            json!({"a": [1, "ż"]}),
            json!([1]),
            json!("text"),
            json!(3),
            json!(true),
            json!(null),
        ] {
            let request = send(payload.clone(), Waiting::default(), None);
            assert_eq!(header(&request, "Content-Type"), Some("application/json"));
            let body = request.body.as_deref().expect("a body");
            assert_eq!(serde_json::from_slice::<Value>(body).unwrap(), payload);
        }
        let request = send(vec![0u8, 255], Waiting::default(), None);
        assert_eq!(
            header(&request, "Content-Type"),
            Some("application/octet-stream")
        );
        assert_eq!(request.body.as_deref(), Some(&[0u8, 255][..]));
    }

    #[test]
    fn send_and_reply_set_a_uuid4_key_and_keep_a_given_one() {
        let o = options();
        let reply = |key| {
            reply_request("t", "a", "w", &json!(1), Waiting::default(), key, &o).expect("a reply")
        };
        for request in [plain_send(), reply(None)] {
            let key = request.idempotency_key().expect("a key");
            assert_eq!(header(&request, "Idempotency-Key"), Some(key));
            let parsed = uuid::Uuid::parse_str(key).expect("a UUID");
            assert_eq!(parsed.get_version_num(), 4);
            assert_eq!(parsed.to_string(), key);
            assert!(request.keyed);
        }
        assert_ne!(
            plain_send().idempotency_key(),
            plain_send().idempotency_key()
        );
        let long = "k".repeat(256);
        for key in ["my key 1", &long] {
            let request = send(json!(1), Waiting::default(), Some(key));
            assert_eq!(request.idempotency_key(), Some(key));
        }
        assert_eq!(reply(Some("r")).idempotency_key(), Some("r"));
    }

    #[test]
    fn a_key_or_token_that_cannot_be_a_header_is_refused_without_showing_it() {
        let long = "SENTINEL ".repeat(40);
        for bad in [
            "",
            "SENTINEL\n",
            "SENTINELż",
            " SENTINEL",
            "SENTINEL ",
            &long,
        ] {
            let error = send_request(
                "t",
                "a",
                &json!(1).into(),
                Waiting::default(),
                Some(bad),
                &options(),
            )
            .expect_err("a bad key");
            assert!(matches!(error, Error::Invalid(_)));
            assert!(!format!("{error} {error:?}").contains("SENTINEL"));
        }
        for bad in ["", "SENTINEL\n", "SENTINELż", "SENTINEL ", " SENTINEL"] {
            let error = Options::new("http://g")
                .and_then(|o| o.token(bad))
                .expect_err("a bad token");
            assert!(!format!("{error} {error:?}").contains("SENTINEL"));
        }
    }

    #[test]
    fn a_waiting_attempt_is_given_30_plus_wait_plus_5_or_the_timeout_if_longer() {
        let seconds = Duration::from_secs;
        let with = |timeout| options().timeout(seconds(timeout)).expect("a timeout");
        let slow = with(7);
        let patient = with(100);
        for wait in [Wait::Processed, Wait::Output] {
            let timeout = |ms| send(json!(1), waiting(wait, ms), None).timeout;
            assert_eq!(timeout(None), seconds(65));
            assert_eq!(timeout(Some(1500)), Duration::from_millis(36_500));
            assert_eq!(timeout(Some(120_000)), seconds(155));
            assert!(timeout(Some(u64::MAX)) > seconds(u64::MAX / 1000));
            let all = |o: &Options, ms| {
                let w = waiting(wait, ms);
                [
                    send_request("t", "a", &json!(1).into(), w, None, o),
                    reply_request("t", "a", "w", &json!(1), w, None, o),
                    erase_request("t", "a", w, o),
                    regenerate_request("t", "a", None, w, o),
                ]
                .map(|request| request.expect("a request").timeout)
            };
            assert_eq!(all(&slow, None), [seconds(65); 4]);
            // A longer timeout of the client's is not cut.
            assert_eq!(all(&patient, None), [seconds(100); 4]);
            assert_eq!(all(&patient, Some(120_000)), [seconds(155); 4]);
        }
        for wait in [None, Some(Wait::Stored)] {
            let w = Waiting {
                wait,
                timeout_ms: Some(1500),
            };
            assert_eq!(send(json!(1), w, None).timeout, seconds(30));
            let request = erase_request("t", "a", w, &slow).unwrap();
            assert_eq!(request.timeout, seconds(7));
        }
        assert_eq!(owners_request("t", &slow).unwrap().timeout, seconds(7));
        let dead = page_request(Listing::Dead, "t", None, None, &slow).unwrap();
        assert_eq!(dead.timeout, seconds(7));
    }

    #[test]
    fn erase_and_regenerate_carry_no_key_and_no_body() {
        let o = options();
        for request in [
            erase_request("t", "a", Waiting::default(), &o).unwrap(),
            regenerate_request("t", "a", None, Waiting::default(), &o).unwrap(),
        ] {
            assert_eq!(request.idempotency_key(), None);
            assert_eq!(header(&request, "Content-Type"), None);
            assert_eq!(request.body, None);
            assert!(request.mutating && !request.keyed);
        }
    }

    #[test]
    fn stream_request_headers() {
        let o = options();
        let first = stream_request("t", Some("a"), None, &o).unwrap();
        assert_eq!(header(&first, "Accept"), Some("text/event-stream"));
        assert_eq!(header(&first, "Last-Event-ID"), None);
        assert_eq!(first.timeout, Duration::from_secs(45));
        assert!(!first.mutating && !first.keyed);
        for last in [0, 12, u64::MAX] {
            let resumed = stream_request("t", Some("a"), Some(last), &o).unwrap();
            assert_eq!(header(&resumed, "Last-Event-ID"), Some(&*last.to_string()));
        }
        // The gateway answers 400 to a resumption of a type's stream.
        assert!(stream_request("t", None, Some(1), &o).is_err());
    }

    #[test]
    fn only_a_200_of_its_media_type_is_a_stream() {
        for (status, content_type, expected) in [
            (200, Some("text/event-stream"), true),
            (200, Some("Text/Event-Stream ; charset=utf-8"), true),
            (200, Some("text/event-stream-x"), false),
            (200, Some("application/json"), false),
            (200, None, false),
            (204, Some("text/event-stream"), false),
            (503, Some("text/event-stream"), false),
        ] {
            let found = is_event_stream(status, content_type);
            assert_eq!(found, expected, "{status} {content_type:?}");
        }
    }

    #[test]
    fn authorization_and_user_agent_headers() {
        let o = options();
        for request in [
            plain_send(),
            owners_request("t", &o).unwrap(),
            stream_request("t", Some("a"), None, &o).unwrap(),
        ] {
            assert_eq!(
                header(&request, "Authorization"),
                Some("Bearer SECRET-TOKEN")
            );
            assert_eq!(header(&request, "User-Agent"), Some("truso-rust/0.0.0"));
        }
        let anonymous = Options::new("http://gateway").unwrap();
        let request = owners_request("t", &anonymous).unwrap();
        assert_eq!(header(&request, "Authorization"), None);
        assert_eq!(header(&request, "Accept"), Some("application/json"));
    }

    #[test]
    fn defaults_and_limits_of_the_options() {
        let options = Options::new("http://gateway").unwrap();
        assert_eq!(options.timeout, Duration::from_secs(30));
        assert_eq!(options.idle_timeout, Duration::from_secs(45));
        assert_eq!(options.max_retries, 3);
        assert_eq!(options.max_reconnects, None);
        assert_eq!(options.user_agent, "truso-rust/0.0.0");
        let set = options
            .max_retries(0)
            .max_reconnects(Some(2))
            .idle_timeout(Duration::from_secs(1))
            .unwrap();
        assert_eq!((set.max_retries, set.max_reconnects), (0, Some(2)));
        assert_eq!(set.idle_timeout, Duration::from_secs(1));
        assert!(set.clone().timeout(Duration::ZERO).is_err());
        assert!(set.idle_timeout(Duration::ZERO).is_err());
    }

    #[test]
    fn a_base_url_is_taken_or_refused_without_showing_it() {
        for (given, kept) in [
            ("http://h", "http://h"),
            ("https://h:8080/", "https://h:8080"),
            ("HTTP://h/a/b//", "HTTP://h/a/b"),
            ("http://[::1]:1", "http://[::1]:1"),
        ] {
            assert_eq!(Options::new(given).expect(given).base_url, kept);
        }
        for bad in [
            "",
            "sentinel",
            "ftp://sentinel",
            "http:sentinel",
            "http:///sentinel",
            "http://",
            "http://user:sentinel@h",
            "http://h/sentinel@",
            "http://h?sentinel",
            "http://h#sentinel",
            "http://h:sentinel",
            "http://h:99999",
            "http://sentinel h",
            "http://h/sentinel ",
            " http://sentinel",
            "http://h\\sentinel",
            "http://h/\nsentinel",
        ] {
            let error = Options::new(bad).expect_err(bad);
            assert!(!format!("{error} {error:?}").contains("sentinel"), "{bad}");
        }
    }

    const PLACE: &str = r#""partition": 3, "offset": 41"#;
    const OUTPUT: &str = r#"{"agent_id": "SENTINELID", "codec": "json", "seq": 9,
        "payload": {"v": "SENTINELBODY"}, "partition": 3, "offset": 41}"#;

    fn answer(status: u16, body: &str, attempt: u32) -> Result<SendOutcome, Error> {
        parse_send(status, None, body.as_bytes(), Some("SENTINELKEY"), attempt)
    }

    fn outcome(status: u16, fields: &str) -> SendOutcome {
        answer(status, &format!("{{{fields}, {PLACE}}}"), 0).expect("an outcome")
    }

    #[test]
    fn outcomes_are_read() {
        let stored = outcome(202, r#""status": "stored""#);
        assert!(matches!(stored, SendOutcome::Stored(_)));
        assert_eq!((stored.partition(), stored.offset()), (3, 41));
        assert_eq!(stored.idempotency_key(), Some("SENTINELKEY"));

        for (extra, seq) in [
            ("", None),
            (r#", "seq": null"#, None),
            (r#", "seq": 7"#, Some(7)),
        ] {
            match outcome(202, &format!(r#""status": "pending"{extra}"#)) {
                SendOutcome::Pending(pending) => assert_eq!(pending.seq, seq),
                other => panic!("{other:?}"),
            }
        }
        for extra in ["", r#", "output": null"#] {
            match outcome(200, &format!(r#""status": "accepted", "seq": 7{extra}"#)) {
                SendOutcome::Accepted(accepted) => {
                    assert_eq!((accepted.seq, accepted.output), (7, None));
                }
                other => panic!("{other:?}"),
            }
        }
        let fields = format!(r#""status": "accepted", "seq": 7, "output": {OUTPUT}"#);
        match outcome(200, &fields) {
            SendOutcome::Accepted(accepted) => {
                let output = accepted.output.expect("an output");
                assert_eq!(output.seq, 9);
                let payload = output.payload.expect("a payload");
                assert_eq!(payload.as_str(), r#"{"v": "SENTINELBODY"}"#);
            }
            other => panic!("{other:?}"),
        }
        for (attempt, after_retry) in [(0, false), (1, true), (3, true)] {
            let body = format!(r#"{{"status": "duplicate", {PLACE}}}"#);
            match answer(200, &body, attempt).expect("an outcome") {
                SendOutcome::Duplicate(duplicate) => {
                    assert_eq!(duplicate.after_retry, after_retry);
                }
                other => panic!("{other:?}"),
            }
        }
        // A command without a key, and a field this version does not know.
        let body = format!(r#"{{"status": "stored", "new": [1], {PLACE}}}"#);
        let outcome = parse_send(202, None, body.as_bytes(), None, 0).expect("an outcome");
        assert_eq!(outcome.idempotency_key(), None);
    }

    fn assert_unexpected(error: &Error, status: u16, maybe_stored: bool) {
        assert!(matches!(error, Error::Unexpected(_)), "{error:?}");
        assert_eq!(error.status(), Some(status));
        assert_eq!(error.maybe_stored(), maybe_stored, "{status}");
        assert!(std::error::Error::source(error).is_none());
        let shown = format!("{error} {error:?} {error:#?}");
        assert!(!shown.contains("SENTINEL"), "{shown}");
    }

    #[test]
    fn an_answer_this_client_does_not_know_is_unexpected() {
        let with = |fields: &str| format!("{{{fields}, {PLACE}}}");
        let cases = [
            (200, with(r#""status": "SENTINELNEW""#)),
            (202, with(r#""status": "SENTINELNEW""#)),
            // A status of the other HTTP status.
            (200, with(r#""status": "stored""#)),
            (202, with(r#""status": "accepted", "seq": 1"#)),
            (200, with(r#""status": "rejected""#)),
            (200, with(r#""x": 1"#)),
            (200, with(r#""status": ["accepted"]"#)),
            (201, with(r#""status": "stored""#)),
            (204, String::new()),
            (302, String::new()),
            (202, "[]".to_owned()),
            (
                202,
                r#"{"status": "stored", "partition": "3", "offset": 41}"#.to_owned(),
            ),
            (
                202,
                r#"{"status": "stored", "partition": true, "offset": 41}"#.to_owned(),
            ),
            (
                202,
                r#"{"status": "stored", "partition": 2147483648, "offset": 41}"#.to_owned(),
            ),
            (202, r#"{"status": "stored", "partition": 3}"#.to_owned()),
            (202, with(r#""status": "pending", "seq": "7""#)),
            (202, with(r#""status": "pending", "seq": -1"#)),
            (200, with(r#""status": "accepted""#)),
            (
                200,
                with(r#""status": "accepted", "seq": 7, "output": {"agent_id": "SENTINEL"}"#),
            ),
            (
                200,
                with(r#""status": "accepted", "seq": 7, "output": "SENTINEL""#),
            ),
        ];
        for (status, body) in cases {
            let error = answer(status, &body, 0).expect_err(&body);
            assert_unexpected(&error, status, true);
        }
    }

    fn unreadable() -> Vec<Vec<u8>> {
        vec![
            b"".to_vec(),
            b"<html>SENTINEL</html>".to_vec(),
            br#"{"items": [SENTINEL"#.to_vec(),
            br#"{"items": "SENTINEL", "next": "n", "more": false}"#.to_vec(),
            br#"["SENTINEL"]"#.to_vec(),
            b"\xff\xfeSENTINEL".to_vec(),
            vec![b'['; 100_000],
        ]
    }

    fn nested(levels: usize) -> String {
        format!("{}{}", "[".repeat(levels), "]".repeat(levels))
    }

    /// The payload of each place a payload is read from, holding `payload`.
    fn read_back(payload: &str) -> [Json; 4] {
        let item = |fields: &str| format!(r#"{{{fields}, "codec": "json", "payload": {payload}}}"#);
        let page = |item: String| format!(r#"{{"items": [{item}], "next": "n", "more": false}}"#);
        let output = item(r#""agent_id": "a", "seq": 1, "partition": 0, "offset": 0"#);
        let record = item(r#""seq": 1, "kind": "Event", "encrypted": false, "time": null"#);
        let dead = format!(
            r#"{{"partition": 0, "offset": 0, "reason": "r", "key_present": false,
                "payload_bytes": 1, "payload": {payload}}}"#
        );
        let outputs: OutputPage =
            parse_page(200, None, page(output.clone()).as_bytes()).expect("outputs");
        let records: RecordPage =
            parse_page(200, None, page(record).as_bytes()).expect("a journal");
        let dead: DeadLetterPage =
            parse_page(200, None, page(dead).as_bytes()).expect("dead letters");
        let body = format!(r#"{{"status": "accepted", "seq": 1, "output": {output}, {PLACE}}}"#);
        let SendOutcome::Accepted(accepted) = answer(200, &body, 0).expect("an outcome") else {
            panic!("not accepted");
        };
        let accepted = accepted.output.expect("an output").payload;
        [
            outputs.items.into_iter().next().and_then(|i| i.payload),
            records.items.into_iter().next().and_then(|i| i.payload),
            dead.items.into_iter().next().and_then(|i| i.payload),
            accepted,
        ]
        .map(|payload| payload.expect("a payload"))
    }

    #[test]
    fn a_payload_is_the_text_the_gateway_sent() {
        let deepest = nested(127);
        for sent in [
            deepest.as_str(),
            &nested(10_000),
            "1e400",
            "123456789012345678901234567890",
            r#"{"b": 1.50, "a":"\u0041"}"#,
            "null",
        ] {
            for payload in read_back(sent) {
                assert_eq!(payload.as_str(), sent);
                assert_eq!(format!("{payload:?}"), "Json(..)");
                assert_eq!(serde_json::to_string(&payload).expect("written"), sent);
            }
        }
    }

    #[test]
    fn a_payload_is_parsed_within_the_limits_of_serde_json() {
        let [deepest, ..] = read_back(&nested(127));
        let mut value = &deepest.to_value().expect("127 levels");
        let mut levels = 1;
        while let Some(inner) = value.get(0) {
            (value, levels) = (inner, levels + 1);
        }
        assert_eq!(levels, 127);
        for refused in [nested(128), "1e400".to_owned(), r#""SENTINEL""#.to_owned()] {
            let [payload, ..] = read_back(&refused);
            let error = payload.parse::<u64>().expect_err("not a u64");
            assert!(!format!("{error} {error:?}").contains("SENTINEL"));
        }
        for refused in [nested(128), "1e400".to_owned()] {
            let [payload, ..] = read_back(&refused);
            assert!(payload.to_value().is_err());
        }
        let [small, ..] = read_back(r#"{"v": 7}"#);
        assert_eq!(small.to_value().expect("a value"), json!({"v": 7}));
        let parsed: std::collections::HashMap<String, u8> = small.parse().expect("a map");
        assert_eq!(parsed["v"], 7);
    }

    #[test]
    fn an_array_is_not_read_as_an_object() {
        for body in [r#"[[],"n",false]"#, " \n[[],\"n\",false]"] {
            let error = parse_page::<OutputPage>(200, None, body.as_bytes()).expect_err(body);
            assert_unexpected(&error, 200, false);
        }
        let error = parse_owners(200, None, b"[4,[]]").expect_err("owners");
        assert_unexpected(&error, 200, false);
        let output = r#"["a",1,"json",0,0,7,null]"#;
        for body in [
            format!(r#"{{"status": "accepted", "seq": 1, "output": {output}, {PLACE}}}"#),
            r#"["stored",3,41,null,null]"#.to_owned(),
        ] {
            let status = if body.starts_with('[') { 202 } else { 200 };
            let error = answer(status, &body, 0).expect_err(&body);
            assert_unexpected(&error, status, true);
        }
    }

    #[test]
    fn each_page_and_the_owners_are_read() {
        let outputs = format!(r#"{{"items": [{OUTPUT}], "next": "n", "more": false, "new": 1}}"#);
        let page: OutputPage = parse_page(200, None, outputs.as_bytes()).expect("outputs");
        assert_eq!(
            (page.items.len(), page.next.as_str(), page.more),
            (1, "n", false)
        );
        let empty = br#"{"items": [], "next": "n", "more": true}"#;
        assert!(
            parse_page::<RecordPage>(200, None, empty)
                .expect("records")
                .more
        );
        assert!(
            parse_page::<DeadLetterPage>(200, None, empty)
                .expect("dead")
                .more
        );
        let owners = br#"{"owners": [], "partitions": 4}"#;
        assert_eq!(
            parse_owners(200, None, owners).expect("owners").partitions,
            4
        );
    }

    #[test]
    fn a_page_that_cannot_be_read_is_unexpected() {
        for body in unreadable() {
            let error = parse_page::<OutputPage>(200, None, &body).expect_err("a page");
            assert_unexpected(&error, 200, false);
            let error = parse_owners(200, None, &body).expect_err("owners");
            assert_unexpected(&error, 200, false);
            let error = parse_send(200, None, &body, None, 0).expect_err("an outcome");
            assert_unexpected(&error, 200, true);
        }
    }

    #[test]
    fn a_page_under_an_error_status_is_that_error() {
        let body = br#"{"error": {"code": "storage_error", "message": "m"}}"#;
        for error in [
            parse_page::<OutputPage>(500, None, body).expect_err("an error"),
            parse_owners(500, None, body).expect_err("an error"),
        ] {
            assert!(matches!(&error, Error::Api(_)));
            assert!(!error.maybe_stored());
        }
        let page = br#"{"items": [], "next": "n", "more": false}"#;
        let error = parse_page::<OutputPage>(202, None, page).expect_err("not 200");
        assert_unexpected(&error, 202, false);
    }

    #[test]
    fn maybe_stored_is_carried_and_the_key_attached() {
        let request = plain_send();
        let mut lost = transport_error(TransportKind::Timeout, &request);
        assert!(lost.maybe_stored());
        let read = owners_request("t", &options()).unwrap();
        assert!(!transport_error(TransportKind::Connect, &read).maybe_stored());

        let body = br#"{"error": {"code": "not_ready", "message": "m"}}"#;
        let mut failures = [
            parse_error(503, None, body, true),
            parse_error(404, None, b"<html>", true),
            transport_error(TransportKind::Connect, &read),
        ];
        for failure in &mut failures {
            assert!(!carry_maybe_stored(failure, false));
            assert!(!failure.maybe_stored());
            assert!(carry_maybe_stored(failure, true));
            assert!(failure.maybe_stored());
        }
        // Once an attempt may have stored, the call may have.
        let mut invalid: Error = owners_request("", &options()).unwrap_err();
        assert!(carry_maybe_stored(&mut invalid, true));
        assert!(!invalid.maybe_stored());

        assert_eq!(lost.idempotency_key(), None);
        attach_key(&mut lost, &request);
        assert_eq!(lost.idempotency_key(), request.idempotency_key());
        for failure in &mut failures {
            attach_key(failure, &request);
            assert_eq!(failure.idempotency_key(), request.idempotency_key());
            attach_key(failure, &read);
            assert_eq!(failure.idempotency_key(), None);
        }
    }

    #[test]
    fn nothing_printed_holds_a_token_key_payload_body_id_or_cursor() {
        let options = Options::new("http://SENTINELHOST/SENTINELPATH")
            .and_then(|o| o.token("SENTINELTOKEN"))
            .unwrap();
        let payload: Payload = json!({"SENTINELKEYNAME": "SENTINELPAYLOAD"}).into();
        let bytes: Payload = b"SENTINELBYTES".to_vec().into();
        let request = send_request(
            "SENTINELTYPE",
            "SENTINELID",
            &payload,
            waiting(Wait::Output, None),
            Some("SENTINELKEY"),
            &options,
        )
        .unwrap();
        let page = page_request(
            Listing::Journal("SENTINELID"),
            "SENTINELTYPE",
            Some("SENTINELCURSOR"),
            None,
            &options,
        )
        .unwrap();
        let mut lost = transport_error(TransportKind::Body, &request);
        attach_key(&mut lost, &request);
        let fields = format!(r#""status": "accepted", "seq": 7, "output": {OUTPUT}"#);
        let shown = format!(
            "{options:?} {options:#?} {request:?} {request:#?} {page:?} {payload:?} {payload:#?} \
             {bytes:?} {lost} {lost:?} {lost:#?} {:?} {:?} {:#?}",
            outcome(200, &fields),
            outcome(202, r#""status": "pending""#),
            outcome(200, r#""status": "duplicate""#),
        );
        assert!(!shown.contains("SENTINEL"), "{shown}");
        // Bytes would print as numbers.
        assert!(!shown.contains("83, 69, 78"), "{shown}");
        assert!(shown.contains("Token(..)"), "{shown}");
    }

    fn assert_send_sync_static<T: Send + Sync + 'static>() {}

    #[test]
    fn errors_and_outcomes_can_cross_threads() {
        assert_send_sync_static::<Error>();
        assert_send_sync_static::<SendOutcome>();
    }
}
