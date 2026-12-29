//! What moves the bytes of a call, and the one retry loop. What is sent, how
//! an answer is read and what is retried is decided by the core.
//!
//! What `reqwest` raises is turned into a [`TransportKind`] and dropped: it
//! prints the URL of the request.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue, RETRY_AFTER};
use reqwest::{Method, RequestBuilder, Response};
use uuid::Uuid;

use crate::core::{
    Options, Request, attach_key, carry_maybe_stored, is_event_stream, transport_error, url_of,
};
use crate::error::{Error, TransportKind};
use crate::retry::RetryPolicy;

/// An answer with its body read.
pub(crate) struct Answer {
    pub(crate) status: u16,
    /// The `Retry-After` header, if there is one and only one.
    pub(crate) retry_after: Option<String>,
    pub(crate) body: Vec<u8>,
}

/// The status only: the body may hold a payload.
impl fmt::Debug for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Answer")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

/// One attempt of a request.
pub(crate) trait Http {
    /// The answer, or what kept it from arriving.
    fn send(&self, request: &Request)
    -> impl Future<Output = Result<Answer, TransportKind>> + Send;
}

/// What a request for a stream is answered with.
pub(crate) enum Opened<B> {
    /// The body of a stream, unread.
    Events(B),
    /// Anything else.
    Other(Answer),
}

/// The body of a stream. Dropping it closes the connection.
pub(crate) trait Chunks: Send + 'static {
    /// Its next bytes, `None` at its end, or what broke it off.
    fn chunk(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>, TransportKind>> + Send;
}

/// Requests for streams. They have no timeout of their own: the caller drops
/// what takes too long.
pub(crate) trait StreamHttp: Http + Send + Sync + 'static {
    /// The body of a stream.
    type Body: Chunks;

    /// The answer, or what kept it from arriving.
    fn open(
        &self,
        request: &Request,
    ) -> impl Future<Output = Result<Opened<Self::Body>, TransportKind>> + Send;
}

/// The gateway, through `reqwest`.
#[derive(Clone)]
pub(crate) struct Reqwest {
    pub(crate) client: reqwest::Client,
    /// As [`Options::base_url`].
    pub(crate) base_url: String,
}

impl Reqwest {
    /// Through `client`, or one that follows no redirect. The connections of
    /// `reqwest` are not limited in number.
    pub(crate) fn new(
        client: Option<reqwest::Client>,
        options: &Options,
    ) -> Result<Self, reqwest::Error> {
        let client = match client {
            Some(client) => client,
            None => reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        };
        Ok(Self {
            client,
            base_url: options.base_url.clone(),
        })
    }
}

/// `Retry-After`, if it is there once: of a repeated one none is taken.
fn retry_after(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(RETRY_AFTER).iter();
    let first = values.next()?;
    match values.next() {
        None => first.to_str().ok().map(str::to_owned),
        Some(_) => None,
    }
}

/// What kind of failure `error` is; `otherwise` if it says nothing of itself.
fn kind_of(error: &reqwest::Error, otherwise: TransportKind) -> TransportKind {
    // A connection timeout is both: no connection was made.
    if error.is_connect() {
        TransportKind::Connect
    } else if error.is_timeout() {
        TransportKind::Timeout
    } else if error.is_body() {
        TransportKind::Body
    } else {
        otherwise
    }
}

impl Reqwest {
    /// `request`, given up `within` a time that covers its answer's body.
    fn built(&self, request: &Request, within: Duration) -> Result<RequestBuilder, TransportKind> {
        let url = url_of(&self.base_url, request).ok_or(TransportKind::Other)?;
        let method = match request.method {
            "GET" => Method::GET,
            _ => Method::POST,
        };
        let mut built = self.client.request(method, url).timeout(within);
        for (name, value) in &request.headers {
            let mut value = HeaderValue::from_str(value).map_err(|_| TransportKind::Other)?;
            // Kept out of what `reqwest` and `hyper` print of a request.
            value.set_sensitive(matches!(*name, "Authorization" | "Idempotency-Key"));
            built = built.header(*name, value);
        }
        if let Some(body) = &request.body {
            built = built.body(body.clone());
        }
        Ok(built)
    }
}

async fn head(request: RequestBuilder) -> Result<Response, TransportKind> {
    let sent = request.send().await;
    sent.map_err(|e| kind_of(&e, TransportKind::Other))
}

async fn answer(response: Response) -> Result<Answer, TransportKind> {
    let status = response.status().as_u16();
    let retry_after = retry_after(response.headers());
    let body = response
        .bytes()
        .await
        .map_err(|e| kind_of(&e, TransportKind::Body))?;
    Ok(Answer {
        status,
        retry_after,
        body: body.into(),
    })
}

impl Http for Reqwest {
    async fn send(&self, request: &Request) -> Result<Answer, TransportKind> {
        answer(head(self.built(request, request.timeout)?).await?).await
    }
}

impl StreamHttp for Reqwest {
    type Body = Response;

    async fn open(&self, request: &Request) -> Result<Opened<Response>, TransportKind> {
        // Longer than any stream lasts, in place of a timeout that the caller's
        // `reqwest::Client` may have.
        let response = head(self.built(request, Duration::MAX)?).await?;
        let content_type = response.headers().get(CONTENT_TYPE);
        let content_type = content_type.and_then(|value| value.to_str().ok());
        if is_event_stream(response.status().as_u16(), content_type) {
            return Ok(Opened::Events(response));
        }
        answer(response).await.map(Opened::Other)
    }
}

impl Chunks for Response {
    async fn chunk(&mut self) -> Result<Option<Vec<u8>>, TransportKind> {
        // The method of `reqwest`, which goes before that of the trait.
        let chunk = Response::chunk(self).await;
        let chunk = chunk.map_err(|e| kind_of(&e, TransportKind::Body))?;
        Ok(chunk.map(Into::into))
    }
}

/// A number from 0 to 1 for the jitter, from the random bits of a UUID: its
/// first six bytes hold none of the fixed ones.
pub(crate) fn random() -> f64 {
    let bytes = *Uuid::new_v4().as_bytes();
    let bits = bytes[..6]
        .iter()
        .fold(0u64, |bits, byte| bits << 8 | u64::from(*byte));
    bits as f64 / (1u64 << 48) as f64
}

/// Attempts `request` until `read`, which is given the number of the attempt
/// from 0, returns or the failure is not one to retry.
pub(crate) async fn call<T>(
    http: &impl Http,
    policy: RetryPolicy,
    request: &Request,
    read: impl Fn(&Answer, u32) -> Result<T, Error>,
) -> Result<T, Error> {
    let mut attempt = 0;
    let mut maybe_stored = false;
    let mut connected_before = false;
    loop {
        let mut failure = match http.send(request).await {
            Ok(answer) => match read(&answer, attempt) {
                Ok(value) => return Ok(value),
                Err(failure) => failure,
            },
            Err(kind) => transport_error(kind, request),
        };
        maybe_stored = carry_maybe_stored(&mut failure, maybe_stored);
        let Some(delay) = policy.next_delay(request, attempt, &failure, random()) else {
            if connected_before {
                failure.set_connected_before();
            }
            attach_key(&mut failure, request);
            return Err(failure);
        };
        connected_before |=
            !matches!(&failure, Error::Transport(e) if e.kind == TransportKind::Connect);
        tokio::time::sleep(delay).await;
        attempt += 1;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, timeout};

    use super::*;
    use crate::client::{Client, SendOptions};
    use crate::core::{
        Listing, Waiting, erase_request, owners_request, page_request, parse_owners, parse_page,
        parse_send, regenerate_request, reply_request, send_request,
    };
    use crate::error::ApiErrorKind;
    use crate::models::{OutputPage, Owners, Wait};
    use crate::outcome::SendOutcome;

    /// Above every delay a test sleeps, on a paused clock too.
    const T: Duration = Duration::from_secs(120);

    #[derive(Clone)]
    enum Step {
        Answer(u16, Option<&'static str>, String),
        Lost(TransportKind),
    }

    fn error(status: u16, code: &str, retry_after: Option<&'static str>) -> Step {
        let body = json!({"error": {"code": code, "message": "m"}});
        Step::Answer(status, retry_after, body.to_string())
    }

    fn now(status: u16, code: &str) -> Step {
        error(status, code, Some("0"))
    }

    /// The error of a stored command that was decided against.
    fn decided(status: u16, code: &str) -> Step {
        let body = json!({
            "status": "rejected", "partition": 0, "offset": 1, "reason": code,
            "error": {"code": code, "message": "m"},
        });
        Step::Answer(status, None, body.to_string())
    }

    fn stored() -> Step {
        let body = json!({"status": "stored", "partition": 0, "offset": 1});
        Step::Answer(202, None, body.to_string())
    }

    fn proxy(status: u16) -> Step {
        Step::Answer(status, Some("0"), "<html>".to_owned())
    }

    fn ambiguous() -> Vec<Step> {
        vec![
            Step::Lost(TransportKind::Timeout),
            Step::Lost(TransportKind::Connect),
            now(503, "storage_unavailable"),
            proxy(502),
        ]
    }

    /// Answers each request with the next step; the last one repeats.
    struct Script {
        steps: Mutex<VecDeque<Step>>,
        sent: Mutex<Vec<Request>>,
    }

    impl Script {
        fn new(steps: impl IntoIterator<Item = Step>) -> Self {
            Self {
                steps: Mutex::new(steps.into_iter().collect()),
                sent: Mutex::default(),
            }
        }

        fn sent(&self) -> Vec<Request> {
            self.sent.lock().unwrap().clone()
        }
    }

    impl Http for Script {
        async fn send(&self, request: &Request) -> Result<Answer, TransportKind> {
            self.sent.lock().unwrap().push(request.clone());
            let mut steps = self.steps.lock().unwrap();
            let step = if steps.len() > 1 {
                steps.pop_front().unwrap()
            } else {
                steps[0].clone()
            };
            match step {
                Step::Lost(kind) => Err(kind),
                Step::Answer(status, retry_after, body) => Ok(Answer {
                    status,
                    retry_after: retry_after.map(str::to_owned),
                    body: body.into_bytes(),
                }),
            }
        }
    }

    fn options() -> Options {
        Options::new("http://gateway").unwrap()
    }

    fn send(key: Option<&str>) -> Request {
        let payload = json!({"a": 1}).into();
        send_request("t", "a", &payload, Waiting::default(), key, &options()).unwrap()
    }

    fn reply(key: Option<&str>) -> Request {
        let body = json!("yes");
        reply_request("t", "a", "w", &body, Waiting::default(), key, &options()).unwrap()
    }

    /// As the client makes a command or an order.
    async fn command(
        script: &Script,
        retries: u32,
        request: Request,
    ) -> Result<SendOutcome, Error> {
        let key = request.idempotency_key();
        let read = |a: &Answer, attempt| {
            parse_send(a.status, a.retry_after.as_deref(), &a.body, key, attempt)
        };
        let called = call(script, RetryPolicy::new(retries), &request, read);
        timeout(T, called).await.expect("not in time")
    }

    async fn page(script: &Script, retries: u32) -> Result<OutputPage, Error> {
        let request = page_request(Listing::Outputs("a"), "t", None, None, &options()).unwrap();
        let read = |a: &Answer, _| parse_page(a.status, a.retry_after.as_deref(), &a.body);
        let called = call(script, RetryPolicy::new(retries), &request, read);
        timeout(T, called).await.expect("not in time")
    }

    #[tokio::test(start_paused = true)]
    async fn maybe_stored_is_carried_over_the_attempts() {
        let last = [
            (now(503, "overloaded"), ApiErrorKind::Overloaded),
            (now(503, "not_ready"), ApiErrorKind::NotReady),
            (error(400, "bad_request", None), ApiErrorKind::BadRequest),
        ];
        for first in ambiguous() {
            for (last, kind) in &last {
                let script = Script::new([first.clone(), last.clone()]);

                let failed = command(&script, 2, send(None)).await.unwrap_err();

                assert!(failed.maybe_stored(), "{failed:?}");
                assert!(matches!(&failed, Error::Api(api) if api.kind == *kind));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn is_connect_says_that_no_attempt_made_a_connection() {
        let refused = Step::Lost(TransportKind::Connect);
        for (first, never) in [
            (Step::Lost(TransportKind::Timeout), false),
            (now(503, "storage_unavailable"), false),
            (proxy(502), false),
            (refused.clone(), true),
        ] {
            let script = Script::new([first, refused.clone()]);

            let failed = command(&script, 3, send(None)).await.unwrap_err();

            assert_eq!(script.sent().len(), 4);
            assert!(matches!(&failed, Error::Transport(t) if t.kind == TransportKind::Connect));
            assert_eq!(failed.is_connect(), never, "{failed:?}");
            assert!(failed.maybe_stored());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn maybe_stored_stays_false_when_nothing_was_sent_to_storage() {
        let script = Script::new([now(503, "overloaded")]);

        let failed = command(&script, 2, send(None)).await.unwrap_err();

        assert!(!failed.maybe_stored());
        assert_eq!(script.sent().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn reads_never_have_maybe_stored() {
        let script = Script::new([Step::Lost(TransportKind::Timeout), now(503, "overloaded")]);

        let failed = page(&script, 2).await.unwrap_err();

        assert!(!failed.maybe_stored());
        assert_eq!(failed.idempotency_key(), None);
        assert_eq!(script.sent().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retried_send_keeps_its_key_and_body() {
        let script = Script::new([
            Step::Lost(TransportKind::Timeout),
            now(503, "overloaded"),
            stored(),
        ]);

        let outcome = command(&script, 3, send(None)).await.unwrap();

        let sent = script.sent();
        assert_eq!(sent.len(), 3);
        for request in &sent {
            assert_eq!(request.idempotency_key(), outcome.idempotency_key());
            assert_eq!(request.body, sent[0].body);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn every_error_of_send_and_reply_holds_the_key_and_does_not_show_it() {
        let fails = [
            Step::Lost(TransportKind::Connect),
            Step::Lost(TransportKind::Timeout),
            Step::Lost(TransportKind::Body),
            Step::Lost(TransportKind::Other),
            now(503, "storage_unavailable"),
            now(503, "not_ready"),
            now(503, "overloaded"),
            error(500, "storage_error", None),
            error(400, "bad_request", None),
            error(418, "new_code", None),
            decided(409, "wait_not_open"),
            decided(422, "rejected"),
            proxy(502),
            Step::Answer(200, None, "<html>".to_owned()),
            Step::Answer(307, None, String::new()),
        ];
        for step in fails {
            for make in [send, reply] {
                for given in [None, Some("SENTINEL-KEY")] {
                    let script = Script::new([step.clone()]);

                    let failed = command(&script, 1, make(given)).await.unwrap_err();

                    let sent = script.sent();
                    let key = sent[0].idempotency_key().unwrap();
                    assert!(given.is_none_or(|given| given == key));
                    assert!(sent.iter().all(|r| r.idempotency_key() == Some(key)));
                    assert_eq!(failed.idempotency_key(), Some(key), "{failed:?}");
                    let shown = format!("{failed} {failed:?} {failed:#?}");
                    assert!(!shown.contains(key), "{shown}");

                    // Sent again with that key, it is the same command.
                    let script = Script::new([stored()]);
                    let again = command(&script, 1, make(failed.idempotency_key()));
                    assert_eq!(again.await.unwrap().idempotency_key(), Some(key));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_of_a_call_without_a_key_holds_none() {
        let o = options();
        let w = Waiting::default();
        for step in [
            Step::Lost(TransportKind::Timeout),
            error(400, "bad_request", None),
            decided(422, "rejected"),
            proxy(502),
        ] {
            for request in [
                erase_request("t", "a", w, &o).unwrap(),
                regenerate_request("t", "a", None, w, &o).unwrap(),
            ] {
                let script = Script::new([step.clone()]);
                let failed = command(&script, 0, request).await.unwrap_err();
                assert_eq!(failed.idempotency_key(), None);
            }
            let script = Script::new([step.clone()]);
            assert_eq!(page(&script, 0).await.unwrap_err().idempotency_key(), None);
            let request = owners_request("t", &o).unwrap();
            let read = |a: &Answer, _| parse_owners(a.status, a.retry_after.as_deref(), &a.body);
            let script = Script::new([step.clone()]);
            let owners: Result<Owners, Error> =
                call(&script, RetryPolicy::new(0), &request, read).await;
            assert_eq!(owners.unwrap_err().idempotency_key(), None);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_retried_reply_that_finds_the_wait_closed_says_so() {
        let script = Script::new([
            Step::Lost(TransportKind::Timeout),
            decided(409, "wait_not_open"),
        ]);

        let failed = command(&script, 3, reply(None)).await.unwrap_err();

        assert!(failed.maybe_stored());
        let after_retry = ApiErrorKind::WaitNotOpen { after_retry: true };
        assert!(matches!(failed, Error::Api(api) if api.kind == after_retry));
    }

    #[tokio::test(start_paused = true)]
    async fn a_proxys_answer_is_retried() {
        for status in [502, 503, 504] {
            let script = Script::new([proxy(status), stored()]);
            let outcome = command(&script, 1, send(None)).await.unwrap();
            assert!(matches!(outcome, SendOutcome::Stored(_)));
            assert_eq!(script.sent().len(), 2);

            let script = Script::new([proxy(status)]);
            let failed = page(&script, 1).await.unwrap_err();
            assert!(matches!(failed, Error::Unexpected(_)), "{failed:?}");
            assert!(!failed.maybe_stored());
            assert_eq!(script.sent().len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn erase_and_regenerate_are_not_repeated() {
        let o = options();
        let w = Waiting::default();
        for first in ambiguous() {
            for request in [
                erase_request("t", "a", w, &o).unwrap(),
                regenerate_request("t", "a", None, w, &o).unwrap(),
            ] {
                let script = Script::new([first.clone(), stored()]);

                let failed = command(&script, 3, request).await.unwrap_err();

                assert_eq!(script.sent().len(), 1, "{failed:?}");
                assert!(failed.maybe_stored(), "{failed:?}");
            }
        }
        // What was answered before storage is retried for them too.
        for code in ["overloaded", "not_ready"] {
            let script = Script::new([now(503, code), stored()]);
            let request = erase_request("t", "a", w, &o).unwrap();
            command(&script, 3, request).await.unwrap();
            assert_eq!(script.sent().len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn other_server_errors_are_not_retried() {
        for step in [proxy(501), error(500, "storage_error", None)] {
            let script = Script::new([step]);

            command(&script, 3, send(None)).await.unwrap_err();

            assert_eq!(script.sent().len(), 1);
        }
    }

    /// The delays are slept on tokio's clock: paused, they take no real time,
    /// and the clock moves by exactly what was asked for.
    #[tokio::test(start_paused = true)]
    async fn the_delays_are_slept_on_tokios_clock() {
        let real = std::time::Instant::now();
        let virtual_start = Instant::now();
        let script = Script::new([
            error(503, "overloaded", Some("1")),
            error(503, "not_ready", Some("31")),
            stored(),
        ]);

        command(&script, 3, send(None)).await.unwrap();

        let slept = virtual_start.elapsed();
        assert!(slept >= Duration::from_secs(31), "{slept:?}");
        assert!(slept < Duration::from_millis(31_050), "{slept:?}");
        assert!(real.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn a_jitter_is_from_all_of_0_to_1() {
        let drawn: Vec<f64> = (0..1_000).map(|_| random()).collect();
        assert!(drawn.iter().all(|r| (0.0..1.0).contains(r)));
        assert!(drawn.iter().any(|r| *r < 0.1));
        assert!(drawn.iter().any(|r| *r > 0.9));
    }

    #[test]
    fn a_retry_after_is_read_only_if_it_is_there_once() {
        let mut headers = HeaderMap::new();
        assert_eq!(retry_after(&headers), None);
        headers.insert(RETRY_AFTER, HeaderValue::from_static("7"));
        assert_eq!(retry_after(&headers).as_deref(), Some("7"));
        headers.append(RETRY_AFTER, HeaderValue::from_static("7"));
        assert_eq!(retry_after(&headers), None);
        headers.insert(RETRY_AFTER, HeaderValue::from_bytes(b"\xff").unwrap());
        assert_eq!(retry_after(&headers), None);
    }

    /// Reads the head of one request and writes `answer`, for each connection;
    /// with no answer it says nothing and keeps the connection.
    async fn server(answer: Option<&'static str>) -> (Reqwest, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let _ = stream.read(&mut request).await;
                if let Some(answer) = answer {
                    let _ = stream.write_all(answer.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
                held.push(stream);
            }
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        (Reqwest { client, base_url }, task)
    }

    async fn ask(http: &Reqwest, within: Duration) -> Result<Answer, TransportKind> {
        let mut request = send(None);
        request.timeout = within;
        timeout(T, http.send(&request)).await.expect("not in time")
    }

    #[tokio::test]
    async fn a_repeated_retry_after_header_is_not_read() {
        let (http, task) = server(Some(
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nretry-after: 1\r\n\
             Content-Length: 2\r\nConnection: close\r\n\r\nhi",
        ))
        .await;

        let answer = ask(&http, T).await.unwrap();

        assert_eq!((answer.status, answer.retry_after), (503, None));
        assert_eq!(answer.body, b"hi");
        task.abort();
    }

    #[tokio::test]
    async fn an_attempt_that_is_not_answered_is_a_timeout() {
        let (http, task) = server(None).await;

        let failed = ask(&http, Duration::from_millis(50)).await.unwrap_err();

        assert_eq!(failed, TransportKind::Timeout);
        task.abort();
    }

    #[tokio::test]
    async fn an_answer_that_breaks_off_is_of_the_body() {
        let (http, task) = server(Some(
            "HTTP/1.1 202 Accepted\r\nContent-Length: 10\r\nConnection: close\r\n\r\nhalf",
        ))
        .await;

        assert_eq!(ask(&http, T).await.unwrap_err(), TransportKind::Body);
        task.abort();
    }

    #[tokio::test]
    async fn an_answer_that_stops_half_way_is_a_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let _ = stream.read(&mut request).await;
                let half = b"HTTP/1.1 202 Accepted\r\nContent-Length: 10\r\n\r\nhalf";
                let _ = stream.write_all(half).await;
                held.push(stream);
            }
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let http = Reqwest { client, base_url };
        let mut request = send(None);
        // Far above what the head takes to arrive.
        request.timeout = Duration::from_millis(500);
        let read = |answer: &Answer, attempt| -> Result<SendOutcome, Error> {
            parse_send(answer.status, None, &answer.body, None, attempt)
        };

        let called = call(&http, RetryPolicy::new(0), &request, read);
        let failed = timeout(T, called).await.expect("not in time").unwrap_err();

        let Error::Transport(transport) = &failed else {
            panic!("{failed:?}");
        };
        assert_eq!(transport.kind, TransportKind::Timeout);
        assert!(failed.maybe_stored());
        task.abort();
    }

    #[tokio::test]
    async fn a_connection_that_is_refused_says_so() {
        // Nothing listens there.
        let address = truso_testkit::free_address();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let base_url = format!("http://{address}");

        let failed = ask(&Reqwest { client, base_url }, T).await.unwrap_err();

        assert_eq!(failed, TransportKind::Connect);
    }

    /// The head of each request the public client writes, to a server that
    /// answers each with `answer`.
    async fn sent_by(answer: &'static str, calls: impl AsyncFnOnce(Client)) -> Vec<String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/truso/", listener.local_addr().unwrap());
        let heads = Arc::new(Mutex::new(Vec::new()));
        let seen = heads.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = Vec::new();
                let mut chunk = [0; 4096];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = stream.read(&mut chunk).await.unwrap();
                    head.extend_from_slice(&chunk[..n]);
                }
                seen.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&head).into_owned());
                stream.write_all(answer.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let client = Client::builder(&url)
            .token("SECRET")
            .http(http)
            .build()
            .unwrap();
        timeout(T, calls(client)).await.expect("not in time");
        task.abort();
        let heads = heads.lock().unwrap();
        heads.clone()
    }

    #[tokio::test]
    async fn the_path_and_the_query_are_sent_as_they_were_built() {
        let heads = sent_by(
            "HTTP/1.1 202 Accepted\r\nContent-Length: 44\r\nConnection: close\r\n\r\n\
             {\"status\":\"stored\",\"partition\":0,\"offset\":1}",
            async |client| {
                let agent = client.agent("t", "a/b ..%2F?#ż");
                let options = SendOptions::default().wait(Wait::Stored);
                agent.send(json!(1), options).await.unwrap();
            },
        )
        .await;
        let line = "POST /truso/v1/types/t/agents/a%2Fb%20..%252F%3F%23%C5%BC/commands\
                    ?wait=stored HTTP/1.1\r\n";
        assert!(heads[0].starts_with(line), "{}", heads[0]);
        let head = heads[0].to_ascii_lowercase();
        for header in [
            "authorization: bearer secret",
            "user-agent: truso-rust/0.0.0",
            "content-type: application/json",
            "accept: application/json",
            "idempotency-key: ",
        ] {
            assert_eq!(head.matches(header).count(), 1, "{header}: {head}");
        }
    }

    #[cfg(not(feature = "rustls"))]
    #[test]
    fn without_rustls_an_https_url_is_refused_unless_a_client_is_given() {
        for url in ["https://gateway", "HTTPS://gateway/truso"] {
            let refused = Client::new(url, None).unwrap_err();
            assert!(matches!(refused, Error::Invalid(_)), "{refused:?}");
            assert_eq!(
                refused.to_string(),
                "https:// needs the crate's rustls feature"
            );
            let http = reqwest::Client::builder().no_proxy().build().unwrap();
            Client::builder(url).http(http).build().unwrap();
        }
        Client::new("http://gateway", None).unwrap();
    }

    #[tokio::test]
    async fn ready_is_one_attempt_without_the_token() {
        for (answer, ready) in [
            (
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                true,
            ),
            (
                "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 0\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n",
                false,
            ),
        ] {
            let heads = sent_by(answer, async |client| {
                assert_eq!(client.ready().await, ready);
            })
            .await;
            assert_eq!(heads.len(), 1);
            assert!(heads[0].starts_with("GET /truso/readyz HTTP/1.1\r\n"));
            assert!(!heads[0].contains("SECRET"), "{}", heads[0]);
        }
    }
}
