//! The streams: what the gateway says over as many connections as it takes.
//!
//! A stream is a state machine that the caller's polls drive: no task is
//! started for it, so dropping it drops its connection and what it waits for.

use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::vec;

use futures_util::stream::try_unfold;
use futures_util::{Stream, StreamExt};
use tokio::time::{sleep, timeout};

use crate::core::{
    Listing, Options, Request, page_request, parse_error, parse_event, parse_page, stream_request,
    transport_error,
};
use crate::error::{Error, TransportKind};
use crate::follow::{FollowState, Reconnects, resume_after};
use crate::models::{Output, OutputPage};
use crate::sse::{SseEvent, SseParser};
use crate::transport::{Chunks, Opened, StreamHttp, random};

/// What an [`OutputStream`] yields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamItem {
    /// An output.
    Output(Output),
    /// Outputs may have been left out here. [`Agent::follow`] reads those.
    ///
    /// [`Agent::follow`]: crate::Agent::follow
    Gap,
}

/// Its items, one by one, until it has failed.
type Items<T> = Pin<Box<dyn Stream<Item = Result<T, Error>> + Send>>;

/// The outputs of an agent or of an agent type as they are made; see
/// [`Agent::stream`] and [`AgentType::stream`].
///
/// It ends only after an error, and drops its connection when it is dropped.
/// Its `next()` can be given up without losing an item. Its `Debug` shows
/// nothing.
///
/// [`Agent::stream`]: crate::Agent::stream
/// [`AgentType::stream`]: crate::AgentType::stream
#[must_use = "a stream does nothing unless it is polled"]
pub struct OutputStream {
    items: Items<StreamItem>,
}

/// Every output of an agent, each once and in order; see [`Agent::follow`].
///
/// It ends only after an error, and drops its connections when it is dropped.
/// Its `next()` can be given up without losing an output. Its `Debug` shows
/// nothing.
///
/// [`Agent::follow`]: crate::Agent::follow
#[must_use = "a stream does nothing unless it is polled"]
pub struct Follow {
    items: Items<Output>,
}

impl OutputStream {
    pub(crate) fn of_agent(
        http: impl StreamHttp,
        options: &Options,
        agent_type: &str,
        id: &str,
        last_seq: Option<u64>,
    ) -> Self {
        let live = Live::new(http, options, agent_type, Some(id));
        let items = try_unfold((live, last_seq), |(mut live, mut last_seq)| async move {
            let item = live.next(last_seq).await?;
            if let StreamItem::Output(output) = &item {
                last_seq = Some(output.seq);
            }
            Ok(Some((item, (live, last_seq))))
        });
        Self {
            items: Box::pin(items.fuse()),
        }
    }

    pub(crate) fn of_type(http: impl StreamHttp, options: &Options, agent_type: &str) -> Self {
        let live = Live::new(http, options, agent_type, None);
        let items = try_unfold(live, |mut live| async move {
            let item = live.next(None).await?;
            Ok(Some((item, live)))
        });
        Self {
            items: Box::pin(items.fuse()),
        }
    }
}

impl Follow {
    pub(crate) fn new(
        http: impl StreamHttp,
        options: &Options,
        agent_type: &str,
        id: &str,
        cursor: Option<String>,
    ) -> Self {
        let following = Following {
            live: Live::new(http, options, agent_type, Some(id)),
            id: id.to_owned(),
            state: FollowState::new(cursor),
            paged: Vec::new().into_iter(),
        };
        let items = try_unfold(following, |mut following| async move {
            let output = following.next().await?;
            Ok(Some((output, following)))
        });
        Self {
            items: Box::pin(items.fuse()),
        }
    }
}

impl Stream for OutputStream {
    type Item = Result<StreamItem, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.items.as_mut().poll_next(cx)
    }
}

impl Stream for Follow {
    type Item = Result<Output, Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.items.as_mut().poll_next(cx)
    }
}

impl fmt::Debug for OutputStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutputStream").finish_non_exhaustive()
    }
}

impl fmt::Debug for Follow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Follow").finish_non_exhaustive()
    }
}

/// What a stream says, over as many connections as it takes.
struct Live<H: StreamHttp> {
    http: H,
    options: Options,
    agent_type: String,
    /// `None` for the stream of a whole type.
    id: Option<String>,
    reconnects: Reconnects,
    /// Whether a connection was open before.
    connected: bool,
    connection: Option<Connection<H::Body>>,
}

/// An open stream.
struct Connection<B> {
    request: Request,
    body: B,
    parser: SseParser,
    /// Read and not yet yielded.
    events: VecDeque<SseEvent>,
}

impl<H: StreamHttp> Live<H> {
    fn new(http: H, options: &Options, agent_type: &str, id: Option<&str>) -> Self {
        Self {
            http,
            options: options.clone(),
            agent_type: agent_type.to_owned(),
            id: id.map(str::to_owned),
            reconnects: Reconnects::new(options.max_reconnects),
            connected: false,
            connection: None,
        }
    }

    /// The next item. `last_seq` is that of the last output the caller has, to
    /// connect after. After an error it is not asked again.
    async fn next(&mut self, last_seq: Option<u64>) -> Result<StreamItem, Error> {
        loop {
            let (request, failure) = match self.connection.take() {
                Some(mut connection) => match connection.next(&mut self.reconnects).await {
                    Ok(item) => {
                        self.connection = Some(connection);
                        return Ok(item);
                    }
                    // The connection is closed here, before the wait.
                    Err(failure) => (connection.request, failure),
                },
                None => {
                    let id = self.id.as_deref();
                    let after = id.and_then(|_| resume_after(last_seq, self.connected));
                    let request = stream_request(&self.agent_type, id, after, &self.options)?;
                    match open(&self.http, &request).await {
                        Ok(body) => {
                            self.connection = Some(Connection {
                                request,
                                body,
                                parser: SseParser::default(),
                                events: VecDeque::new(),
                            });
                            let again = std::mem::replace(&mut self.connected, true);
                            if again && self.id.is_none() {
                                // It could not say where to go on from.
                                return Ok(StreamItem::Gap);
                            }
                            continue;
                        }
                        Err(failure) => (request, failure),
                    }
                }
            };
            pause(&mut self.reconnects, &request, failure).await?;
        }
    }
}

/// Waits before the next attempt, or fails with `failure` if there is to be
/// none.
async fn pause(
    reconnects: &mut Reconnects,
    request: &Request,
    failure: Error,
) -> Result<(), Error> {
    match reconnects.next_delay(request, &failure, random()) {
        Some(delay) => {
            sleep(delay).await;
            Ok(())
        }
        None => Err(failure),
    }
}

/// `wait`, unless it takes longer than the silence `request` allows.
async fn heard<T>(
    request: &Request,
    wait: impl Future<Output = Result<T, TransportKind>>,
) -> Result<T, Error> {
    let heard = timeout(request.timeout, wait).await;
    heard
        .unwrap_or(Err(TransportKind::Timeout))
        .map_err(|kind| transport_error(kind, request))
}

/// Asks for a stream, once.
async fn open<H: StreamHttp>(http: &H, request: &Request) -> Result<H::Body, Error> {
    match heard(request, http.open(request)).await? {
        Opened::Events(body) => Ok(body),
        Opened::Other(answer) => Err(parse_error(
            answer.status,
            answer.retry_after.as_deref(),
            &answer.body,
            false,
        )),
    }
}

impl<B: Chunks> Connection<B> {
    /// The next item, or why there is none on this connection.
    async fn next(&mut self, reconnects: &mut Reconnects) -> Result<StreamItem, Error> {
        loop {
            while let Some(event) = self.events.pop_front() {
                reconnects.received();
                if let Some(item) = parse_event(&event)? {
                    return Ok(item);
                }
            }
            match heard(&self.request, self.body.chunk()).await? {
                // A comment is heard too, and is no event.
                Some(chunk) => self.events = self.parser.feed(&chunk).into(),
                None => return Err(transport_error(TransportKind::Body, &self.request)),
            }
        }
    }
}

/// Every output of an agent, from the listing and from its stream.
struct Following<H: StreamHttp> {
    /// Connects when it is first read, after the first pages.
    live: Live<H>,
    id: String,
    state: FollowState,
    /// Of the last page, not yet yielded.
    paged: vec::IntoIter<Output>,
}

impl<H: StreamHttp> Following<H> {
    async fn next(&mut self) -> Result<Output, Error> {
        loop {
            if let Some(output) = self.paged.next() {
                return Ok(output);
            }
            if self.state.paging {
                let page = self.page().await?;
                self.paged = self.state.paged(page).into_iter();
                continue;
            }
            // All that was paged is yielded, so nothing before the seq is
            // missing.
            let last_seq = self.state.last_event_id();
            match self.live.next(Some(last_seq)).await? {
                StreamItem::Gap => self.state.gap(),
                StreamItem::Output(output) if self.state.take(&output) => return Ok(output),
                StreamItem::Output(_) => {}
            }
        }
    }

    /// The next page, which waits out what a stream would.
    async fn page(&mut self) -> Result<OutputPage, Error> {
        let Live {
            http,
            options,
            agent_type,
            reconnects,
            ..
        } = &mut self.live;
        let listing = Listing::Outputs(&self.id);
        let cursor = self.state.cursor.as_deref();
        let request = page_request(listing, agent_type, cursor, None, options)?;
        loop {
            let read = match http.send(&request).await {
                Ok(answer) => {
                    parse_page(answer.status, answer.retry_after.as_deref(), &answer.body)
                }
                Err(kind) => Err(transport_error(kind, &request)),
            };
            match read {
                Ok(page) => {
                    reconnects.received();
                    return Ok(page);
                }
                Err(failure) => pause(reconnects, &request, failure).await?,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::pending;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures_util::{FutureExt, Stream, StreamExt};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, advance, sleep, timeout};

    use super::*;
    use crate::client::{Client, FollowOptions, StreamOptions};
    use crate::core::{Options, Request};
    use crate::error::{ApiErrorKind, Error, TransportKind};
    use crate::transport::{Answer, Chunks, Http, Opened, StreamHttp};

    /// Above every wait of a test, on a paused clock too.
    const T: Duration = Duration::from_secs(600);
    const ID: &str = "SENTINEL-ID";
    const GAP: &str = "event: gap\ndata: {}\n\n";

    /// As the gateway writes it; the payload shows whether its text is kept.
    fn data(seq: u64) -> String {
        format!(
            "{{\"agent_type\":\"t\",\"agent_id\":\"{ID}\",\"seq\":{seq},\"partition\":0,\
             \"offset\":{seq},\"codec\":\"json\",\"payload\":[\"SENTINEL-PAYLOAD\", 1.50]}}"
        )
    }

    fn output(seq: u64) -> String {
        format!("event: output\nid: {seq}\ndata: {}\n\n", data(seq))
    }

    /// What follows the chunks of a stream.
    #[derive(Clone, Copy)]
    enum End {
        Closed,
        Fails,
        Stays,
    }

    #[derive(Clone)]
    enum Step {
        /// An answer that is not a stream.
        Answer(u16, Option<&'static str>, String),
        /// A stream of chunks, each after a silence.
        Events(Vec<(Duration, String)>, End),
        Lost(TransportKind),
        /// Never answered.
        Silent,
    }

    fn page(seqs: &[u64], next: &str, more: bool) -> Step {
        let items: Vec<String> = seqs.iter().copied().map(data).collect();
        let items = items.join(",");
        let body = format!("{{\"items\":[{items}],\"next\":\"{next}\",\"more\":{more}}}");
        Step::Answer(200, None, body)
    }

    /// One chunk of all the events.
    fn events(events: &[String], end: End) -> Step {
        let chunk = events.concat();
        let chunks = if chunk.is_empty() {
            Vec::new()
        } else {
            vec![(Duration::ZERO, chunk)]
        };
        Step::Events(chunks, end)
    }

    fn refusal(status: u16, code: &str) -> Step {
        let body = json!({"error": {"code": code, "message": "m"}});
        Step::Answer(status, None, body.to_string())
    }

    fn html(status: u16) -> Step {
        Step::Answer(status, None, "<html>".to_owned())
    }

    const LOST: Step = Step::Lost(TransportKind::Connect);

    #[derive(Default)]
    struct Shared {
        steps: Mutex<VecDeque<Step>>,
        sent: Mutex<Vec<Request>>,
        /// The bodies that are not dropped yet.
        open: AtomicUsize,
    }

    /// Answers each request with the next step; the last one repeats.
    #[derive(Clone)]
    struct Script(Arc<Shared>);

    impl Script {
        fn new(steps: impl IntoIterator<Item = Step>) -> Self {
            let shared = Shared {
                steps: Mutex::new(steps.into_iter().collect()),
                ..Shared::default()
            };
            Self(Arc::new(shared))
        }

        fn step(&self, request: &Request) -> Step {
            self.0.sent.lock().unwrap().push(request.clone());
            let mut steps = self.0.steps.lock().unwrap();
            if steps.len() > 1 {
                steps.pop_front().unwrap()
            } else {
                steps[0].clone()
            }
        }

        fn requests(&self) -> usize {
            self.0.sent.lock().unwrap().len()
        }

        fn open(&self) -> usize {
            self.0.open.load(Ordering::SeqCst)
        }

        /// The `Last-Event-ID` of every request for a stream.
        fn resumed_after(&self) -> Vec<Option<String>> {
            let sent = self.0.sent.lock().unwrap();
            let header = |request: &Request, name: &str| {
                let mut headers = request.headers.iter();
                headers.find(|(n, _)| *n == name).map(|(_, v)| v.clone())
            };
            sent.iter()
                .filter(|r| header(r, "Accept").as_deref() == Some("text/event-stream"))
                .map(|r| header(r, "Last-Event-ID"))
                .collect()
        }

        /// The cursor of every request.
        fn cursors(&self) -> Vec<Option<String>> {
            let sent = self.0.sent.lock().unwrap();
            let cursor = |request: &Request| {
                let mut query = request.query.iter();
                query.find(|(n, _)| *n == "cursor").map(|(_, v)| v.clone())
            };
            sent.iter().map(cursor).collect()
        }
    }

    struct Body {
        chunks: VecDeque<(Duration, String)>,
        end: End,
        shared: Arc<Shared>,
    }

    impl Drop for Body {
        fn drop(&mut self) {
            self.shared.open.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Chunks for Body {
        async fn chunk(&mut self) -> Result<Option<Vec<u8>>, TransportKind> {
            if let Some((silence, _)) = self.chunks.front() {
                sleep(*silence).await;
                let (_, chunk) = self.chunks.pop_front().unwrap();
                return Ok(Some(chunk.into_bytes()));
            }
            match self.end {
                End::Closed => Ok(None),
                End::Fails => Err(TransportKind::Body),
                End::Stays => pending().await,
            }
        }
    }

    fn answer(status: u16, retry_after: Option<&str>, body: String) -> Answer {
        Answer {
            status,
            retry_after: retry_after.map(str::to_owned),
            body: body.into_bytes(),
        }
    }

    impl Http for Script {
        async fn send(&self, request: &Request) -> Result<Answer, TransportKind> {
            match self.step(request) {
                Step::Answer(status, after, body) => Ok(answer(status, after, body)),
                Step::Lost(kind) => Err(kind),
                Step::Silent => pending().await,
                Step::Events(..) => panic!("a stream for what is not asked for as one"),
            }
        }
    }

    impl StreamHttp for Script {
        type Body = Body;

        async fn open(&self, request: &Request) -> Result<Opened<Body>, TransportKind> {
            match self.step(request) {
                Step::Answer(status, after, body) => Ok(Opened::Other(answer(status, after, body))),
                Step::Lost(kind) => Err(kind),
                Step::Silent => pending().await,
                Step::Events(chunks, end) => {
                    self.0.open.fetch_add(1, Ordering::SeqCst);
                    Ok(Opened::Events(Body {
                        chunks: chunks.into(),
                        end,
                        shared: self.0.clone(),
                    }))
                }
            }
        }
    }

    fn options() -> Options {
        Options::new("http://gateway")
            .and_then(|o| o.token("SENTINEL-TOKEN"))
            .unwrap()
    }

    fn at_most(max_reconnects: u32) -> Options {
        options().max_reconnects(Some(max_reconnects))
    }

    fn stream_with(script: &Script, options: &Options, last_seq: Option<u64>) -> OutputStream {
        OutputStream::of_agent(script.clone(), options, "t", ID, last_seq)
    }

    fn stream(script: &Script) -> OutputStream {
        stream_with(script, &options(), None)
    }

    fn type_stream(script: &Script, options: &Options) -> OutputStream {
        OutputStream::of_type(script.clone(), options, "t")
    }

    fn follow_with(script: &Script, options: &Options, cursor: Option<&str>) -> Follow {
        Follow::new(script.clone(), options, "t", ID, cursor.map(str::to_owned))
    }

    fn follow(script: &Script) -> Follow {
        follow_with(script, &options(), None)
    }

    async fn pull<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
        timeout(T, stream.next()).await.expect("not in time")
    }

    /// The seq of an output, and `None` for a gap.
    trait Seq {
        fn seq(&self) -> Option<u64>;
    }

    impl Seq for StreamItem {
        fn seq(&self) -> Option<u64> {
            match self {
                StreamItem::Output(output) => Some(output.seq),
                StreamItem::Gap => None,
            }
        }
    }

    impl Seq for Output {
        fn seq(&self) -> Option<u64> {
            Some(self.seq)
        }
    }

    async fn take<S, T>(stream: &mut S, count: usize) -> Vec<Option<u64>>
    where
        S: Stream<Item = Result<T, Error>> + Unpin,
        T: Seq,
    {
        let mut seqs = Vec::new();
        for _ in 0..count {
            let item = pull(stream).await.expect("an item").expect("no error");
            seqs.push(item.seq());
        }
        seqs
    }

    /// The error a stream ends with, after which it stays at its end.
    async fn failure<S, T>(stream: &mut S) -> Error
    where
        S: Stream<Item = Result<T, Error>> + Unpin,
        T: std::fmt::Debug,
    {
        let failed = pull(stream).await.expect("an item").expect_err("an error");
        let shown = format!("{failed} {failed:?} {failed:#?}");
        assert!(!shown.contains("SENTINEL"), "{shown}");
        assert!(!failed.maybe_stored());
        assert_eq!(failed.idempotency_key(), None);
        for _ in 0..3 {
            assert!(pull(stream).await.is_none());
        }
        failed
    }

    fn texts<const N: usize>(texts: [Option<&str>; N]) -> Vec<Option<String>> {
        texts.map(|text| text.map(str::to_owned)).into()
    }

    #[tokio::test(start_paused = true)]
    async fn a_reconnect_resumes_after_the_last_output() {
        let script = Script::new([
            events(&[], End::Closed),
            events(&[GAP.to_owned(), output(4)], End::Closed),
            events(&[output(9)], End::Fails),
            events(&[output(12)], End::Stays),
        ]);
        let mut stream = stream(&script);

        assert_eq!(
            take(&mut stream, 4).await,
            [None, Some(4), Some(9), Some(12)]
        );
        // None at first; 0 as long as no output was yielded.
        assert_eq!(
            script.resumed_after(),
            texts([None, Some("0"), Some("4"), Some("9")])
        );
        // Only the last connection is still there.
        assert_eq!(script.open(), 1);
        drop(stream);
        assert_eq!(script.open(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn last_seq_is_sent_until_an_output_is_yielded() {
        let script = Script::new([
            events(&[], End::Closed),
            events(&[output(8)], End::Closed),
            events(&[output(9)], End::Stays),
        ]);
        let mut stream = stream_with(&script, &options(), Some(7));

        assert_eq!(take(&mut stream, 2).await, [Some(8), Some(9)]);
        assert_eq!(
            script.resumed_after(),
            texts([Some("7"), Some("7"), Some("8")])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_least_and_the_greatest_last_seq_are_sent() {
        for last_seq in [0, u64::MAX] {
            let script = Script::new([events(&[output(1)], End::Stays)]);
            let mut stream = stream_with(&script, &options(), Some(last_seq));
            take(&mut stream, 1).await;
            assert_eq!(script.resumed_after(), [Some(last_seq.to_string())]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_type_stream_yields_a_gap_after_a_reconnect_only() {
        // The first attempt gets no answer: nothing was followed, so nothing
        // was missed.
        let script = Script::new([
            LOST,
            events(&[output(1)], End::Closed),
            events(&[output(2)], End::Stays),
        ]);
        let mut stream = type_stream(&script, &options());

        assert_eq!(take(&mut stream, 3).await, [Some(1), None, Some(2)]);
        assert_eq!(script.resumed_after(), [None, None, None]);
        let path = script.0.sent.lock().unwrap()[0].path.clone();
        assert_eq!(path, "/v1/types/t/outputs");
    }

    #[tokio::test(start_paused = true)]
    async fn an_unknown_event_is_ignored() {
        let unknown = "event: later\ndata: {not json\n\n".to_owned();
        let script = Script::new([events(&[unknown, output(1)], End::Stays)]);

        assert_eq!(take(&mut stream(&script), 1).await, [Some(1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_output_keeps_the_text_of_its_payload_and_prints_nothing_of_it() {
        let script = Script::new([events(&[GAP.to_owned(), output(1)], End::Stays)]);
        let mut stream = stream(&script);

        let gap = pull(&mut stream).await.unwrap().unwrap();
        let item = pull(&mut stream).await.unwrap().unwrap();

        assert_eq!(gap, StreamItem::Gap);
        assert_eq!(format!("{gap:?}"), "Gap");
        let shown = format!("{item:?} {stream:?}");
        assert!(!shown.contains("SENTINEL"), "{shown}");
        let StreamItem::Output(output) = item else {
            panic!("a second gap");
        };
        assert_eq!(output.agent_id, ID);
        let payload = output.payload.unwrap();
        assert_eq!(payload.as_str(), "[\"SENTINEL-PAYLOAD\", 1.50]");
    }

    #[tokio::test(start_paused = true)]
    async fn the_streams_print_nothing_of_the_client_or_the_agent() {
        let script = Script::new([page(&[1], "SENTINEL-CURSOR", false)]);
        let mut follow = follow_with(&script, &options(), Some("SENTINEL-CURSOR"));
        take(&mut follow, 1).await;
        for shown in [
            format!("{:?}", stream(&script)),
            format!("{:?}", type_stream(&script, &options())),
            format!("{follow:?} {follow:#?}"),
        ] {
            assert!(!shown.contains("SENTINEL"), "{shown}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_output_that_cannot_be_read_ends_the_stream() {
        let array = format!("[{}]", data(2));
        for bad in ["{not json", "{\"seq\": \"SENTINEL-ID\"}", "[1]", &array] {
            let bad = format!("event: output\ndata: {bad}\n\n");
            let script = Script::new([events(&[output(1), bad], End::Stays)]);
            let mut stream = stream(&script);

            // What came before it is yielded.
            assert_eq!(take(&mut stream, 1).await, [Some(1)]);
            let failed = failure(&mut stream).await;

            assert!(matches!(failed, Error::Unexpected(_)), "{failed:?}");
            assert_eq!((script.requests(), script.open()), (1, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reconnects_are_not_bounded_by_max_retries() {
        for step in [
            refusal(503, "not_ready"),
            Step::Answer(
                503,
                Some("0"),
                json!({"error": {"code": "overloaded", "message": "m"}}).to_string(),
            ),
            refusal(503, "storage_unavailable"),
            html(502),
            html(504),
            LOST,
            Step::Lost(TransportKind::Timeout),
        ] {
            let script = Script::new([
                step.clone(),
                step.clone(),
                step,
                events(&[output(1)], End::Stays),
            ]);
            let mut stream = stream_with(&script, &options().max_retries(0), None);

            assert_eq!(take(&mut stream, 1).await, [Some(1)]);
            assert_eq!(script.requests(), 4);
        }
    }

    /// What ends a stream at once, by its status and its kind if the gateway
    /// gave one.
    fn refusals() -> Vec<(Step, u16, Option<ApiErrorKind>)> {
        let coded = |status, code, kind| (refusal(status, code), status, Some(kind));
        vec![
            coded(400, "bad_request", ApiErrorKind::BadRequest),
            coded(401, "unauthorized", ApiErrorKind::Unauthorized),
            coded(403, "forbidden", ApiErrorKind::Forbidden),
            coded(404, "not_found", ApiErrorKind::NotFound),
            coded(500, "storage_error", ApiErrorKind::StorageError),
            (html(302), 302, None),
            // Something that answers, but not with a stream.
            (html(200), 200, None),
        ]
    }

    fn assert_refused(failed: &Error, status: u16, kind: Option<&ApiErrorKind>) {
        assert_eq!(failed.status(), Some(status));
        match (failed, kind) {
            (Error::Api(api), Some(kind)) => assert_eq!(api.kind, *kind),
            (Error::Unexpected(_), None) => {}
            _ => panic!("{failed:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_ends_stream_and_follow_without_a_reconnect() {
        for (step, status, kind) in refusals() {
            let script = Script::new([step.clone()]);
            let failed = failure(&mut stream(&script)).await;
            assert_refused(&failed, status, kind.as_ref());
            assert_eq!(script.requests(), 1);

            let script = Script::new([step.clone()]);
            let failed = failure(&mut type_stream(&script, &options())).await;
            assert_refused(&failed, status, kind.as_ref());
            assert_eq!(script.requests(), 1);

            let script = Script::new([page(&[], "n", false), step.clone()]);
            let failed = failure(&mut follow(&script)).await;
            assert_refused(&failed, status, kind.as_ref());
            assert_eq!(script.requests(), 2);

            // A page that is refused, the first one or one after a gap.
            let script = Script::new([step.clone()]);
            let failed = failure(&mut follow(&script)).await;
            assert_refused(&failed, status, kind.as_ref());
            assert_eq!(script.requests(), 1);

            let gap = events(&[GAP.to_owned()], End::Stays);
            let script = Script::new([page(&[], "n", false), gap, step]);
            let failed = failure(&mut follow(&script)).await;
            assert_refused(&failed, status, kind.as_ref());
            assert_eq!((script.requests(), script.open()), (3, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn max_reconnects_returns_the_last_error() {
        let script = Script::new([LOST]);
        let failed = failure(&mut stream_with(&script, &at_most(2), None)).await;
        assert!(failed.is_connect(), "{failed:?}");
        assert_eq!(script.requests(), 3);

        let script = Script::new([LOST, refusal(503, "not_ready")]);
        let failed = failure(&mut stream_with(&script, &at_most(2), None)).await;
        assert_refused(&failed, 503, Some(&ApiErrorKind::NotReady));
        assert_eq!(script.requests(), 3);

        // Of the pages of a `follow` too.
        let script = Script::new([LOST]);
        let failed = failure(&mut follow_with(&script, &at_most(1), None)).await;
        assert!(failed.is_connect(), "{failed:?}");
        assert_eq!(script.requests(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_that_ends_counts_as_a_transport_error() {
        let script = Script::new([events(&[], End::Closed)]);

        let failed = failure(&mut stream_with(&script, &at_most(0), None)).await;

        assert!(
            matches!(&failed, Error::Transport(t) if t.kind == TransportKind::Body),
            "{failed:?}"
        );
        assert_eq!((script.requests(), script.open()), (1, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn an_event_starts_the_count_of_reconnects_again() {
        let script = Script::new([
            LOST,
            events(&[output(1)], End::Closed),
            LOST,
            events(&[output(2)], End::Closed),
            LOST,
        ]);
        let mut stream = stream_with(&script, &at_most(2), None);

        assert_eq!(take(&mut stream, 2).await, [Some(1), Some(2)]);
        assert!(failure(&mut stream).await.is_connect());
        assert_eq!(script.requests(), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn a_gap_of_the_gateway_starts_the_count_of_reconnects_again() {
        let script = Script::new([events(
            &[": heartbeat\n\n".to_owned(), GAP.to_owned()],
            End::Closed,
        )]);
        let mut stream = stream_with(&script, &at_most(1), None);

        assert_eq!(take(&mut stream, 6).await, [None; 6]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_gap_the_client_makes_and_a_comment_do_not() {
        let script = Script::new([events(&[": heartbeat\n\n".to_owned()], End::Closed)]);
        let mut stream = type_stream(&script, &at_most(2));

        assert_eq!(take(&mut stream, 2).await, [None, None]);
        let failed = failure(&mut stream).await;
        assert!(matches!(failed, Error::Transport(_)), "{failed:?}");
        assert_eq!(script.requests(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn follow_pages_then_streams_from_the_newest_seq_and_drops_repeats() {
        let script = Script::new([
            page(&[2, 3], "c1", true),
            page(&[5], "c2", false),
            events(&[output(3), output(5), output(6)], End::Stays),
        ]);
        let mut follow = follow(&script);

        assert_eq!(
            take(&mut follow, 4).await,
            [Some(2), Some(3), Some(5), Some(6)]
        );
        assert_eq!(script.cursors(), texts([None, Some("c1"), None]));
        // The hand-over: after the newest output of the pages.
        assert_eq!(script.resumed_after(), texts([Some("5")]));
    }

    #[tokio::test(start_paused = true)]
    async fn follow_pages_after_a_gap_and_reads_on_from_the_same_stream() {
        let script = Script::new([
            page(&[], "c1", false),
            events(
                &[GAP.to_owned(), output(2), output(3), output(4)],
                End::Stays,
            ),
            page(&[1, 2, 3], "c2", false),
        ]);
        let mut follow = follow_with(&script, &options(), Some("c0"));

        assert_eq!(
            take(&mut follow, 4).await,
            [Some(1), Some(2), Some(3), Some(4)]
        );
        assert_eq!(script.cursors(), texts([Some("c0"), None, Some("c1")]));
        assert_eq!(script.resumed_after(), texts([Some("0")]));
        assert_eq!(script.open(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn follow_waits_out_a_gateway_that_is_away_while_it_pages() {
        let script = Script::new([
            LOST,
            refusal(503, "storage_unavailable"),
            page(&[1], "c1", false),
            events(&[GAP.to_owned(), output(2)], End::Stays),
            LOST,
            LOST,
            page(&[1, 2], "c2", false),
        ]);
        // Two in a row are allowed: a page and an event each start the count
        // again.
        let options = at_most(2).max_retries(0);
        let mut follow = follow_with(&script, &options, None);

        assert_eq!(take(&mut follow, 2).await, [Some(1), Some(2)]);
        assert_eq!(script.requests(), 7);
    }

    #[tokio::test(start_paused = true)]
    async fn follow_catches_up_after_a_gap_while_its_stream_dies() {
        let script = Script::new([
            page(&[1], "c1", false),
            events(&[GAP.to_owned()], End::Fails),
            page(&[2], "c2", true),
            page(&[3, 4], "c3", false),
            events(&[output(3), output(4), output(5), output(6)], End::Stays),
        ]);
        let mut follow = follow(&script);

        let expected = [1, 2, 3, 4, 5, 6].map(Some);
        assert_eq!(take(&mut follow, 6).await, expected);
        assert_eq!(
            script.cursors(),
            texts([None, None, Some("c1"), Some("c2"), None])
        );
        // It resumes from what the pages held.
        assert_eq!(script.resumed_after(), texts([Some("1"), Some("4")]));
        // Nothing more: the next is not one that was yielded.
        let more = timeout(Duration::from_secs(1), follow.next()).await;
        assert!(more.is_err(), "{more:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn follow_reconnects_after_the_last_output() {
        let script = Script::new([
            page(&[1], "c1", false),
            events(&[output(2)], End::Fails),
            events(&[output(3)], End::Stays),
        ]);
        let mut follow = follow(&script);

        assert_eq!(take(&mut follow, 3).await, [1, 2, 3].map(Some));
        assert_eq!(script.resumed_after(), texts([Some("1"), Some("2")]));
    }

    #[tokio::test(start_paused = true)]
    async fn follow_refuses_a_page_of_what_are_not_outputs() {
        let body = "{\"items\":[{}],\"next\":\"n\",\"more\":false}".to_owned();
        let script = Script::new([Step::Answer(200, None, body)]);

        let failed = failure(&mut follow(&script)).await;

        assert!(matches!(failed, Error::Unexpected(_)), "{failed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn what_cannot_be_sent_is_refused_and_nothing_is_asked() {
        let script = Script::new([refusal(403, "forbidden")]);
        let o = options();
        let long = format!("SENTINEL{}", "x".repeat(70_000));
        let agent = |id| OutputStream::of_agent(script.clone(), &o, "t", id, None);
        for refused in [
            failure(&mut agent("")).await,
            failure(&mut agent(".")).await,
            failure(&mut agent(&long)).await,
            failure(&mut OutputStream::of_type(script.clone(), &o, "")).await,
            failure(&mut Follow::new(script.clone(), &o, "t", "..", None)).await,
            failure(&mut follow_with(&script, &o, Some(&long))).await,
        ] {
            assert!(matches!(refused, Error::Invalid(_)), "{refused:?}");
        }
        assert_eq!(script.requests(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_that_is_not_read_asks_for_nothing() {
        let script = Script::new([refusal(403, "forbidden")]);

        drop((
            stream(&script),
            type_stream(&script, &options()),
            follow(&script),
        ));

        assert_eq!(script.requests(), 0);
    }

    /// Reads all there is now, then drops the stream while it waits, after
    /// `requests` requests, and sees that nothing of it is left.
    async fn dropped_while_waiting<S: Stream + Unpin>(
        script: Script,
        mut stream: S,
        requests: usize,
    ) {
        while let Ok(Some(_)) = timeout(Duration::from_millis(1), stream.next()).await {}
        assert_eq!(script.requests(), requests);

        drop(stream);

        assert_eq!(script.open(), 0);
        advance(Duration::from_secs(120)).await;
        assert_eq!(script.requests(), requests);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_stream_leaves_nothing_behind() {
        let none = || page(&[], "n", false);
        let one = || events(&[output(1)], End::Stays);
        let gap = || events(&[GAP.to_owned()], End::Stays);
        let busy = {
            let body = json!({"error": {"code": "not_ready", "message": "m"}});
            Step::Answer(503, Some("20"), body.to_string())
        };
        // While it waits for an event.
        let script = Script::new([one()]);
        dropped_while_waiting(script.clone(), stream(&script), 1).await;
        let script = Script::new([one()]);
        dropped_while_waiting(script.clone(), type_stream(&script, &options()), 1).await;
        let script = Script::new([none(), one()]);
        dropped_while_waiting(script.clone(), follow(&script), 2).await;
        // For an answer to a request for a stream.
        let script = Script::new([Step::Silent]);
        dropped_while_waiting(script.clone(), stream(&script), 1).await;
        let script = Script::new([none(), Step::Silent]);
        dropped_while_waiting(script.clone(), follow(&script), 2).await;
        // For a page, the first one and one after a gap.
        let script = Script::new([Step::Silent]);
        dropped_while_waiting(script.clone(), follow(&script), 1).await;
        let script = Script::new([none(), gap(), Step::Silent]);
        dropped_while_waiting(script.clone(), follow(&script), 3).await;
        // To connect again.
        let script = Script::new([busy.clone()]);
        dropped_while_waiting(script.clone(), stream(&script), 1).await;
        let script = Script::new([busy]);
        dropped_while_waiting(script.clone(), follow(&script), 1).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_next_that_is_given_up_loses_nothing() {
        let later = (Duration::from_secs(10), output(2));
        let script = Script::new([Step::Events(
            vec![(Duration::ZERO, output(1)), later],
            End::Stays,
        )]);
        let mut stream = stream(&script);
        assert_eq!(take(&mut stream, 1).await, [Some(1)]);

        for _ in 0..5 {
            let given_up = timeout(Duration::from_secs(1), stream.next()).await;
            assert!(given_up.is_err());
        }

        assert_eq!(take(&mut stream, 1).await, [Some(2)]);
        assert_eq!(script.requests(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_idle_timeout_is_45_s_and_a_comment_is_heard() {
        let beat = (Duration::from_secs(44), ":\n\n".to_owned());
        let script = Script::new([
            Step::Events(vec![beat; 5], End::Stays),
            events(&[output(1)], End::Stays),
        ]);
        let start = Instant::now();
        let mut stream = stream(&script);

        assert_eq!(take(&mut stream, 1).await, [Some(1)]);

        let waited = start.elapsed();
        let silent = Duration::from_secs(5 * 44 + 45);
        assert!(waited >= silent, "{waited:?}");
        // The backoff, and what the clock rounds up.
        assert!(waited <= silent + Duration::from_millis(150), "{waited:?}");
        assert_eq!((script.requests(), script.open()), (2, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn silence_is_a_timeout_before_the_headers_and_after_them() {
        for silent in [Step::Silent, events(&[], End::Stays)] {
            let script = Script::new([silent]);

            let failed = failure(&mut stream_with(&script, &at_most(1), None)).await;

            assert!(
                matches!(&failed, Error::Transport(t) if t.kind == TransportKind::Timeout),
                "{failed:?}"
            );
            assert_eq!((script.requests(), script.open()), (2, 0));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn no_time_passes_for_a_stream_that_is_not_read_nor_does_timeout_apply() {
        let script = Script::new([events(&[output(1), output(2)], End::Stays)]);
        let short = options().timeout(Duration::from_millis(1)).unwrap();
        let mut stream = stream_with(&script, &short, None);
        assert_eq!(take(&mut stream, 1).await, [Some(1)]);

        advance(T).await;

        assert_eq!(take(&mut stream, 1).await, [Some(2)]);
        // It waits for the next event from now on.
        assert!(
            timeout(Duration::from_secs(44), stream.next())
                .await
                .is_err()
        );
        assert_eq!(script.requests(), 1);
    }

    /// Hands each connection, with the head of its first request, to `serve`.
    async fn server<F>(serve: impl Fn(TcpStream, String) -> F + Send + 'static) -> Server
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut head = vec![0; 4096];
                let n = stream.read(&mut head).await.unwrap_or(0);
                head.truncate(n);
                counted.fetch_add(1, Ordering::SeqCst);
                let head = String::from_utf8_lossy(&head).into_owned();
                tokio::spawn(serve(stream, head));
            }
        });
        Server { url, asked, task }
    }

    struct Server {
        url: String,
        asked: Arc<AtomicUsize>,
        task: JoinHandle<()>,
    }

    impl Server {
        /// A client of it, made with `http` or with one that uses no proxy.
        fn client(&self, http: Option<reqwest::ClientBuilder>, idle: Duration) -> Client {
            let http = http.unwrap_or_else(reqwest::Client::builder);
            Client::builder(&self.url)
                .token("SENTINEL-TOKEN")
                .max_reconnects(1)
                .idle_timeout(idle)
                .http(http.no_proxy().build().unwrap())
                .build()
                .unwrap()
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    const HEAD: &str = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\n\r\n";

    #[tokio::test]
    async fn a_server_that_falls_silent_is_left_for_the_idle_timeout() {
        for written in [
            "",
            HEAD,
            // An error whose body never ends.
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\n\r\n{",
        ] {
            let server = server(move |mut stream, _| async move {
                let _ = stream.write_all(written.as_bytes()).await;
                pending::<()>().await;
            })
            .await;
            let client = server.client(None, Duration::from_millis(200));

            let failed = failure(&mut client.agent("t", ID).stream(StreamOptions::default())).await;

            assert!(
                matches!(&failed, Error::Transport(t) if t.kind == TransportKind::Timeout),
                "{failed:?}"
            );
            assert_eq!(server.asked.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn a_timeout_of_the_callers_http_client_does_not_end_a_stream() {
        let server = server(|mut stream, _| async move {
            let _ = stream.write_all(HEAD.as_bytes()).await;
            let _ = stream.write_all(output(1).as_bytes()).await;
            sleep(Duration::from_secs(1)).await;
            let _ = stream.write_all(output(2).as_bytes()).await;
            pending::<()>().await;
        })
        .await;
        let http = reqwest::Client::builder().timeout(Duration::from_millis(500));
        let client = server.client(Some(http), T);
        let mut stream = client.agent("t", "a").stream(StreamOptions::default());

        assert_eq!(take(&mut stream, 2).await, [Some(1), Some(2)]);
        assert_eq!(server.asked.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_dropped_stream_closes_its_connection() {
        let closed = Arc::new(AtomicUsize::new(0));
        let counted = closed.clone();
        let server = server(move |mut stream, head| {
            let counted = counted.clone();
            async move {
                if !head.to_ascii_lowercase().contains("text/event-stream") {
                    let page = "{\"items\":[],\"next\":\"n\",\"more\":false}";
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        page.len()
                    );
                    let _ = stream.write_all((head + page).as_bytes()).await;
                    return;
                }
                let _ = stream
                    .write_all((HEAD.to_owned() + &output(1)).as_bytes())
                    .await;
                let mut byte = [0; 1];
                while !matches!(stream.read(&mut byte).await, Ok(0) | Err(_)) {}
                counted.fetch_add(1, Ordering::SeqCst);
            }
        })
        .await;
        let client = server.client(None, T);
        let agent = client.agent("t", "a");
        let closes = async |count: usize| {
            let closed = async {
                while closed.load(Ordering::SeqCst) < count {
                    sleep(Duration::from_millis(5)).await;
                }
            };
            timeout(Duration::from_secs(20), closed)
                .await
                .expect("not closed");
        };

        let mut stream = agent.stream(StreamOptions::default());
        take(&mut stream, 1).await;
        assert!(stream.next().now_or_never().is_none());
        assert_eq!(closed.load(Ordering::SeqCst), 0);
        drop(stream);
        closes(1).await;

        let mut follow = agent.follow(FollowOptions::default());
        take(&mut follow, 1).await;
        drop(follow);
        closes(2).await;

        let mut stream = client.agent_type("t").stream();
        take(&mut stream, 1).await;
        drop(stream);
        closes(3).await;
    }

    #[test]
    fn the_streams_are_send() {
        fn send<T: Send + Unpin>() {}
        send::<OutputStream>();
        send::<Follow>();
    }
}
