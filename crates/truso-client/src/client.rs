//! The client and what it calls on: agents and agent types.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::core::{
    Options, Payload, Request, Token, Waiting, erase_request, owners_request, parse_owners,
    parse_send, ready_request, regenerate_request, reply_request, send_request,
};
use crate::error::{Error, InvalidInput};
use crate::models::{
    DeadLetter, DeadLetterPage, Output, OutputPage, Owners, Record, RecordPage, Wait,
};
use crate::outcome::SendOutcome;
use crate::pager::{Of, Pager};
use crate::retry::RetryPolicy;
use crate::stream::{Follow, OutputStream};
use crate::transport::{Answer, Http, Reqwest, call};

/// A client of one gateway. It is cheap to clone: clones share their
/// connections.
///
/// A call is tried again as far as that does no harm: a `send` or `reply`
/// keeps its `Idempotency-Key` over the attempts, and `erase` and `regenerate`
/// are repeated only if the gateway said that nothing was stored.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    options: Options,
    http: Reqwest,
}

/// How a [`Client`] is made; see [`Client::builder`].
#[derive(Clone)]
#[must_use]
pub struct ClientBuilder {
    base_url: String,
    token: Option<Token>,
    timeout: Option<Duration>,
    max_retries: Option<u32>,
    max_reconnects: Option<u32>,
    idle_timeout: Option<Duration>,
    http: Option<reqwest::Client>,
}

impl ClientBuilder {
    /// The bearer token. Without one the calls carry none.
    pub fn token(mut self, token: &str) -> Self {
        self.token = Some(Token(token.to_owned()));
        self
    }

    /// The longest an attempt of a call takes, its answer's body included; 30 s
    /// unless set, and not zero. A command that is waited for is given longer
    /// than its wait, and never less than this. It does not apply to a stream.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The most attempts of a call after the first one; 3 unless set.
    pub fn max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = Some(max_retries);
        self
    }

    /// How often in a row a stream tries again without an event, and a `follow`
    /// without an event or a page. Without this there is no limit, and with a
    /// wrong host a stream then retries silently for ever.
    ///
    /// With it, a quiet stream that a proxy closes regularly fails once the
    /// limit is reached. A gap the gateway sends is an event; the comments it
    /// sends on a silent stream, and the gap a type's stream yields after a
    /// reconnect, are none.
    pub fn max_reconnects(mut self, max_reconnects: u32) -> Self {
        self.max_reconnects = Some(max_reconnects);
        self
    }

    /// The longest a stream is silent before it connects again; 45 s unless
    /// set, and not zero. A comment of the gateway breaks the silence. It is
    /// counted from when the next item is asked for.
    pub fn idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = Some(idle_timeout);
        self
    }

    /// Sends the requests through `http` in place of a client made here.
    ///
    /// Configure it to follow no redirect, with
    /// `redirect(reqwest::redirect::Policy::none())`: `reqwest` follows them by
    /// default, and would send a payload where the answer points. Give it no
    /// retry policy beyond `reqwest`'s default either: `erase` and `regenerate`
    /// are not safe to repeat, and [`Error::maybe_stored`] would not know of an
    /// attempt made in there. It needs no limit on connections, nor a timeout
    /// over all requests: each request gets its own, and a stream none. Its
    /// default headers, its proxies, and its timeouts of connecting and of
    /// reading apply.
    pub fn http(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// The client. Fails with [`Error::Invalid`] if the base URL, the token or
    /// a duration cannot be used.
    pub fn build(self) -> Result<Client, Error> {
        let mut options = Options::new(&self.base_url)?.max_reconnects(self.max_reconnects);
        if let Some(Token(token)) = &self.token {
            options = options.token(token)?;
        }
        if let Some(timeout) = self.timeout {
            options = options.timeout(timeout)?;
        }
        if let Some(max_retries) = self.max_retries {
            options = options.max_retries(max_retries);
        }
        if let Some(idle_timeout) = self.idle_timeout {
            options = options.idle_timeout(idle_timeout)?;
        }
        // Without TLS the client made here would fail every request.
        if cfg!(not(feature = "rustls"))
            && self.http.is_none()
            && options
                .base_url
                .to_ascii_lowercase()
                .starts_with("https://")
        {
            return Err(InvalidInput::new("https:// needs the crate's rustls feature").into());
        }
        // The error of `reqwest` is dropped, as everywhere.
        let http = Reqwest::new(self.http, &options)
            .map_err(|_| InvalidInput::new("the HTTP client cannot be built"))?;
        Ok(Client {
            inner: Arc::new(Inner { options, http }),
        })
    }
}

impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not the base URL: unchecked, it may hold a password.
        f.debug_struct("ClientBuilder")
            .field("token", &self.token)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client of the gateway at `base_url`, with the defaults of
    /// [`Client::builder`].
    ///
    /// The base URL is `http://` or `https://`, a host and at most a path.
    /// `https://` needs the crate's `rustls` feature, which is on by default;
    /// without it such a URL is refused, unless [`ClientBuilder::http`] gives a
    /// client.
    /// The requests follow no redirect, and go through the proxy the
    /// environment names (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`,
    /// `NO_PROXY`), if any.
    pub fn new(base_url: &str, token: Option<&str>) -> Result<Self, Error> {
        let builder = Self::builder(base_url);
        match token {
            Some(token) => builder.token(token),
            None => builder,
        }
        .build()
    }

    /// Makes a client of the gateway at `base_url`.
    pub fn builder(base_url: &str) -> ClientBuilder {
        ClientBuilder {
            base_url: base_url.to_owned(),
            token: None,
            timeout: None,
            max_retries: None,
            max_reconnects: None,
            idle_timeout: None,
            http: None,
        }
    }

    /// Whether the gateway answers that it is ready. One attempt, without the
    /// token; `false` also if there is no answer.
    pub async fn ready(&self) -> bool {
        let request = ready_request(&self.inner.options);
        let answer = self.inner.http.send(&request).await;
        answer.is_ok_and(|answer| answer.status == 200)
    }

    /// One agent. Nothing is asked of the gateway, and a type or an id that
    /// cannot be sent is refused by the call that would send it.
    pub fn agent(&self, agent_type: &str, id: &str) -> Agent {
        Agent {
            client: self.clone(),
            agent_type: agent_type.to_owned(),
            id: id.to_owned(),
        }
    }

    /// An agent type. Nothing is asked of the gateway.
    pub fn agent_type(&self, name: &str) -> AgentType {
        AgentType {
            client: self.clone(),
            name: name.to_owned(),
        }
    }

    pub(crate) fn options(&self) -> &Options {
        &self.inner.options
    }

    /// Makes `request`, with retries.
    pub(crate) async fn call<T>(
        &self,
        request: &Request,
        read: impl Fn(&Answer, u32) -> Result<T, Error> + Send,
    ) -> Result<T, Error> {
        let policy = RetryPolicy::new(self.inner.options.max_retries);
        call(&self.inner.http, policy, request, read).await
    }

    /// A command or an order.
    async fn command(&self, request: Result<Request, Error>) -> Result<SendOutcome, Error> {
        let request = request?;
        let key = request.idempotency_key();
        self.call(&request, |answer, attempt| {
            parse_send(
                answer.status,
                answer.retry_after.as_deref(),
                &answer.body,
                key,
                attempt,
            )
        })
        .await
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("options", &self.inner.options)
            .finish()
    }
}

/// Declares the setters of the options of a command or an order.
macro_rules! waited {
    ($name:ident) => {
        impl $name {
            /// When the gateway is to answer.
            pub fn wait(mut self, wait: Wait) -> Self {
                self.wait = Some(wait);
                self
            }

            /// How long the gateway waits.
            pub fn wait_timeout(mut self, wait_timeout: Duration) -> Self {
                self.wait_timeout = Some(wait_timeout);
                self
            }
        }
    };
}

/// Declares the options of `send` or `reply`, whose `Debug` hides the key.
macro_rules! keyed_options {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Default)]
        #[non_exhaustive]
        #[must_use]
        pub struct $name {
            /// When the gateway answers: once the command is stored, unless
            /// set.
            pub wait: Option<Wait>,
            /// How long the gateway waits, if `wait` is not `Stored`, in whole
            /// milliseconds; its default is 30 s.
            pub wait_timeout: Option<Duration>,
            /// The `Idempotency-Key`, 1 to 256 visible ASCII characters; a new
            /// UUID unless set. The same key on a second call makes it the same
            /// command, within the agent's dedupe window.
            pub idempotency_key: Option<String>,
        }

        waited!($name);

        impl $name {
            /// Sends it with this key.
            pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
                self.idempotency_key = Some(key.into());
                self
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("wait", &self.wait)
                    .field("wait_timeout", &self.wait_timeout)
                    .finish_non_exhaustive()
            }
        }
    };
}

keyed_options!(
    /// Of [`Agent::send`].
    SendOptions
);
keyed_options!(
    /// Of [`Agent::reply`].
    ReplyOptions
);

/// Of [`Agent::erase`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct EraseOptions {
    /// When the gateway answers: once the order is stored, unless set.
    pub wait: Option<Wait>,
    /// How long the gateway waits, if `wait` is not `Stored`, in whole
    /// milliseconds; its default is 30 s.
    pub wait_timeout: Option<Duration>,
}

waited!(EraseOptions);

/// Of [`Agent::regenerate`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct RegenerateOptions {
    /// When the gateway answers: once the order is stored, unless set.
    pub wait: Option<Wait>,
    /// How long the gateway waits, if `wait` is not `Stored`, in whole
    /// milliseconds; its default is 30 s.
    pub wait_timeout: Option<Duration>,
    /// Which generator rebuilds the view; the agent type's own unless set.
    pub generator: Option<String>,
}

waited!(RegenerateOptions);

impl RegenerateOptions {
    /// With this generator.
    pub fn generator(mut self, generator: impl Into<String>) -> Self {
        self.generator = Some(generator.into());
        self
    }
}

/// Of a listing.
#[derive(Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct PageOptions {
    /// Where to read on from: a page's `next`, or [`Pager::cursor`]. From the
    /// start unless set.
    pub cursor: Option<String>,
    /// The most items of one page; the gateway's default unless set.
    pub limit: Option<u32>,
}

impl PageOptions {
    /// Reading on from `cursor`.
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }

    /// With pages of at most `limit` items.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }
}

impl fmt::Debug for PageOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PageOptions")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

/// Of [`Agent::stream`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct StreamOptions {
    /// The `seq` of the output to start after. Only new outputs unless set.
    pub last_seq: Option<u64>,
}

impl StreamOptions {
    /// Starting after the output with this `seq`.
    pub fn last_seq(mut self, last_seq: u64) -> Self {
        self.last_seq = Some(last_seq);
        self
    }
}

/// Of [`Agent::follow`].
#[derive(Clone, Default)]
#[non_exhaustive]
#[must_use]
pub struct FollowOptions {
    /// Where to start: the `next` of a page of [`Agent::outputs`], or its
    /// [`Pager::cursor`]. From the first output still held unless set. With
    /// nothing stored after it, outputs from just before it may come once
    /// more; a caller for whom that matters compares `seq`.
    pub cursor: Option<String>,
}

impl FollowOptions {
    /// Starting at `cursor`.
    pub fn cursor(mut self, cursor: impl Into<String>) -> Self {
        self.cursor = Some(cursor.into());
        self
    }
}

impl fmt::Debug for FollowOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FollowOptions").finish_non_exhaustive()
    }
}

/// The wait of a command or an order, as it is sent.
fn waiting(wait: Option<Wait>, wait_timeout: Option<Duration>) -> Waiting {
    Waiting {
        wait,
        timeout_ms: wait_timeout.map(|t| u64::try_from(t.as_millis()).unwrap_or(u64::MAX)),
    }
}

/// One agent of a type. Its `Debug` shows neither.
///
/// Every method fails with [`Error::Invalid`], and sends nothing, if the type
/// or the id is empty, `.` or `..`, or the URL of the request is too long.
#[derive(Clone)]
pub struct Agent {
    client: Client,
    agent_type: String,
    id: String,
}

impl Agent {
    /// Sends a command: a [`serde_json::Value`] as JSON, or a `Vec<u8>` as the
    /// bytes they are.
    ///
    /// An error holds the key the command was sent with,
    /// [`Error::idempotency_key`]; sent again with it, it is the same command.
    /// A future that is dropped may have stored the command, and the key made
    /// for it is then lost: give one in `options` to be able to repeat it.
    pub fn send(
        &self,
        payload: impl Into<Payload>,
        options: SendOptions,
    ) -> impl Future<Output = Result<SendOutcome, Error>> + Send {
        let request = send_request(
            &self.agent_type,
            &self.id,
            &payload.into(),
            waiting(options.wait, options.wait_timeout),
            options.idempotency_key.as_deref(),
            self.client.options(),
        );
        self.client.command(request)
    }

    /// Answers an open wait of the agent with JSON. Errors and keys are as of
    /// [`Self::send`].
    pub async fn reply(
        &self,
        wait_id: &str,
        body: Value,
        options: ReplyOptions,
    ) -> Result<SendOutcome, Error> {
        let request = reply_request(
            &self.agent_type,
            &self.id,
            wait_id,
            &body,
            waiting(options.wait, options.wait_timeout),
            options.idempotency_key.as_deref(),
            self.client.options(),
        );
        self.client.command(request).await
    }

    /// Erases the agent's data. It is not repeated if it may have been stored:
    /// see [`Error::maybe_stored`].
    pub async fn erase(&self, options: EraseOptions) -> Result<SendOutcome, Error> {
        let request = erase_request(
            &self.agent_type,
            &self.id,
            waiting(options.wait, options.wait_timeout),
            self.client.options(),
        );
        self.client.command(request).await
    }

    /// Rebuilds the context view. It is not repeated if it may have been
    /// stored.
    pub async fn regenerate(&self, options: RegenerateOptions) -> Result<SendOutcome, Error> {
        let request = regenerate_request(
            &self.agent_type,
            &self.id,
            options.generator.as_deref(),
            waiting(options.wait, options.wait_timeout),
            self.client.options(),
        );
        self.client.command(request).await
    }

    /// What the agent put out.
    pub fn outputs(&self, options: PageOptions) -> Pager<Output> {
        let of = Of::Outputs(self.id.clone());
        Pager::new::<OutputPage>(self.client.clone(), of, &self.agent_type, options)
    }

    /// The agent's outputs as they are made.
    ///
    /// With [`StreamOptions::last_seq`] it first replays the later ones, but
    /// only if the gateway still holds an output of the agent at or below it;
    /// otherwise it yields a [`StreamItem::Gap`] and replays nothing. When its
    /// connection is lost it connects again, after the last output it yielded.
    /// A gap says that outputs may have been left out; [`Self::follow`] reads
    /// those.
    ///
    /// Without `last_seq` it starts when its first connection is open: outputs
    /// made before that, also while it is still trying to connect, are not
    /// reported as a gap. `follow` has them.
    ///
    /// It connects when it is first polled, and ends only after an error, which
    /// a 4xx or a 500 is at once. Dropping it closes its connection. It
    /// connects again without limit unless
    /// [`ClientBuilder::max_reconnects`] sets one: with a wrong host it then
    /// retries silently for ever.
    ///
    /// ```no_run
    /// # async fn run(agent: truso_client::Agent) -> Result<(), truso_client::Error> {
    /// use futures_util::StreamExt;
    /// use truso_client::{StreamItem, StreamOptions};
    ///
    /// let mut stream = agent.stream(StreamOptions::default());
    /// while let Some(item) = stream.next().await {
    ///     match item? {
    ///         StreamItem::Output(output) => println!("output {}", output.seq),
    ///         StreamItem::Gap => println!("outputs may be missing here"),
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`StreamItem::Gap`]: crate::StreamItem::Gap
    pub fn stream(&self, options: StreamOptions) -> OutputStream {
        OutputStream::of_agent(
            self.client.inner.http.clone(),
            self.client.options(),
            &self.agent_type,
            &self.id,
            options.last_seq,
        )
    }

    /// Every output that storage still holds after
    /// [`FollowOptions::cursor`], and then each new one: each once, in the
    /// order of its `seq`.
    ///
    /// It pages through what is stored, reads the stream, and pages again after
    /// a gap. "Once" is of one `Follow`: a new one starts at its cursor. With
    /// nothing stored after the cursor, outputs from just before it may come
    /// once more; a caller for whom that matters compares
    /// [`Output::seq`](crate::models::Output::seq).
    ///
    /// It asks for the first page when it is first polled, and ends only after
    /// an error, which a 4xx or a 500 is at once. Dropping it closes its
    /// connections. It tries again without limit unless
    /// [`ClientBuilder::max_reconnects`] sets one: with a wrong host it then
    /// retries silently for ever. That limit, and not
    /// [`ClientBuilder::max_retries`], is also the one of its pages.
    pub fn follow(&self, options: FollowOptions) -> Follow {
        Follow::new(
            self.client.inner.http.clone(),
            self.client.options(),
            &self.agent_type,
            &self.id,
            options.cursor,
        )
    }

    /// The agent's journal.
    pub fn journal(&self, options: PageOptions) -> Pager<Record> {
        let of = Of::Journal(self.id.clone());
        Pager::new::<RecordPage>(self.client.clone(), of, &self.agent_type, options)
    }
}

impl fmt::Debug for Agent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Agent").finish_non_exhaustive()
    }
}

/// An agent type.
#[derive(Clone)]
pub struct AgentType {
    client: Client,
    name: String,
}

impl AgentType {
    /// The outputs of every agent of the type as they are made.
    ///
    /// It cannot be resumed: after a reconnect it yields a
    /// [`StreamItem::Gap`], for outputs may have been left out. It connects,
    /// fails and tries again as [`Agent::stream`] does: without limit unless
    /// [`ClientBuilder::max_reconnects`] sets one, so with a wrong host it
    /// retries silently for ever.
    ///
    /// It starts when its first connection is open: outputs made before that,
    /// also while it is still trying to connect, are not reported as a gap.
    ///
    /// [`StreamItem::Gap`]: crate::StreamItem::Gap
    pub fn stream(&self) -> OutputStream {
        let http = self.client.inner.http.clone();
        OutputStream::of_type(http, self.client.options(), &self.name)
    }

    /// The type's dead letters.
    pub fn dead(&self, options: PageOptions) -> Pager<DeadLetter> {
        Pager::new::<DeadLetterPage>(self.client.clone(), Of::Dead, &self.name, options)
    }

    /// Which node runs each partition.
    pub async fn owners(&self) -> Result<Owners, Error> {
        let request = owners_request(&self.name, self.client.options())?;
        self.client
            .call(&request, |answer, _| {
                parse_owners(answer.status, answer.retry_after.as_deref(), &answer.body)
            })
            .await
    }
}

impl fmt::Debug for AgentType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentType").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::time::Duration;

    use serde_json::json;
    use tokio::time::timeout;

    use super::*;

    const T: Duration = Duration::from_secs(30);

    async fn bounded<F: Future>(future: F) -> F::Output {
        timeout(T, future).await.expect("not in time")
    }

    /// One whose gateway is never asked anything.
    fn client() -> Client {
        Client::new("http://gateway.invalid", Some("SENTINEL-TOKEN")).unwrap()
    }

    fn invalid<T: std::fmt::Debug>(result: Result<T, Error>) {
        let error = result.expect_err("refused");
        assert!(matches!(error, Error::Invalid(_)), "{error:?}");
        assert_eq!(error.idempotency_key(), None);
        let shown = format!("{error} {error:?}");
        assert!(!shown.contains("SENTINEL"), "{shown}");
    }

    fn send<T: Send>(_: T) {}

    #[test]
    fn the_client_and_its_futures_are_send_and_the_client_is_sync() {
        fn shared<T: Clone + Send + Sync>() {}
        shared::<Client>();
        let client = client();
        let agent = client.agent("t", "a");
        let kind = client.agent_type("t");
        send(client.ready());
        send(agent.send(json!(1), SendOptions::default()));
        send(agent.send(vec![1], SendOptions::default()));
        send(agent.reply("w", json!(1), ReplyOptions::default()));
        send(agent.erase(EraseOptions::default()));
        send(agent.regenerate(RegenerateOptions::default()));
        send(kind.owners());
        let mut pager = agent.outputs(PageOptions::default());
        send(pager.next_page());
        send(agent.journal(PageOptions::default()).into_stream());
        send(kind.dead(PageOptions::default()).into_stream());
        send(agent.stream(StreamOptions::default()));
        send(agent.follow(FollowOptions::default()));
        send(kind.stream());
    }

    #[tokio::test]
    async fn what_cannot_be_sent_is_refused_by_the_call() {
        let client = client();
        for (kind, id) in [("", "a"), ("t", ""), ("t", ".")] {
            let agent = client.agent(kind, id);
            invalid(bounded(agent.send(json!(1), SendOptions::default())).await);
            invalid(bounded(agent.erase(EraseOptions::default())).await);
            invalid(bounded(agent.outputs(PageOptions::default()).next_page()).await);
        }
        let agent = client.agent("t", "a");
        invalid(bounded(agent.reply("", json!(1), ReplyOptions::default())).await);
        invalid(bounded(client.agent_type("").owners()).await);

        // Too long for a URL, as an id, a wait id or a cursor.
        let long = format!("SENTINEL{}", "x".repeat(70_000));
        let big = client.agent("t", &long);
        invalid(bounded(big.send(json!(1), SendOptions::default())).await);
        invalid(bounded(agent.reply(&long, json!(1), ReplyOptions::default())).await);
        let cursor = PageOptions::default().cursor(&long);
        invalid(bounded(agent.outputs(cursor).next_page()).await);
        let key = SendOptions::default().idempotency_key(long.clone());
        invalid(bounded(agent.send(json!(1), key)).await);
    }

    #[test]
    fn a_base_url_or_a_token_that_cannot_be_used_is_refused() {
        for url in [
            "http://user:SENTINEL@g",
            "http://SENTINEL@g/x",
            "g:8080",
            "ftp://g",
            "http://",
            "http://g?a=1",
            "http://[g",
            "http://g:port",
        ] {
            invalid(Client::new(url, None));
        }
        invalid(Client::new("http://g", Some("SENTINEL\nTOKEN")));
        invalid(Client::builder("http://g").timeout(Duration::ZERO).build());
        invalid(
            Client::builder("http://g")
                .idle_timeout(Duration::ZERO)
                .build(),
        );
    }

    #[test]
    fn the_builder_sets_what_it_is_given() {
        let built = Client::builder("http://g/")
            .token("token")
            .timeout(Duration::from_secs(1))
            .max_retries(7)
            .max_reconnects(2)
            .idle_timeout(Duration::from_secs(3))
            .http(reqwest::Client::new())
            .build()
            .unwrap();
        let options = &built.inner.options;
        assert_eq!(options.base_url, "http://g");
        assert_eq!(options.timeout, Duration::from_secs(1));
        assert_eq!(options.max_retries, 7);
        assert_eq!(options.max_reconnects, Some(2));
        assert_eq!(options.idle_timeout, Duration::from_secs(3));

        let plain = client();
        let options = &plain.inner.options;
        assert_eq!(options.timeout, Duration::from_secs(30));
        assert_eq!(options.max_retries, 3);
        assert_eq!(options.max_reconnects, None);
        assert_eq!(options.idle_timeout, Duration::from_secs(45));
    }

    #[test]
    fn a_waited_call_is_given_the_time_of_its_wait() {
        let options = SendOptions::default()
            .wait(Wait::Output)
            .wait_timeout(Duration::from_millis(1_500));
        let waiting = waiting(options.wait, options.wait_timeout);
        let client = client();
        let request =
            send_request("t", "a", &json!(1).into(), waiting, None, client.options()).unwrap();
        let timeout_ms = ("timeout_ms", "1500".to_owned());
        assert!(request.query.contains(&timeout_ms), "{:?}", request.query);
        // 30 s to store it, the wait, and 5 s for the answer.
        assert_eq!(request.timeout, Duration::from_millis(36_500));
    }

    #[test]
    fn debug_shows_no_token_id_key_or_cursor() {
        let client = client();
        let agent = client.agent("t", "SENTINEL-ID");
        let kind = client.agent_type("t");
        let cursor = || PageOptions::default().cursor("SENTINEL-CURSOR");
        let shown = [
            format!("{client:?}"),
            format!("{:?}", Client::builder("http://g").token("SENTINEL-TOKEN")),
            format!("{agent:?}"),
            format!("{kind:?}"),
            format!("{:?}", cursor()),
            format!("{:?}", SendOptions::default().idempotency_key("SENTINEL")),
            format!("{:?}", ReplyOptions::default().idempotency_key("SENTINEL")),
            format!("{:?}", agent.outputs(cursor())),
            format!("{:?}", agent.journal(cursor())),
            format!("{:?}", kind.dead(cursor())),
            format!("{:?}", agent.stream(StreamOptions::default().last_seq(1))),
            format!("{:?}", kind.stream()),
            {
                let options = FollowOptions::default().cursor("SENTINEL-CURSOR");
                format!("{options:?} {:?}", agent.follow(options.clone()))
            },
        ];
        for shown in shown {
            assert!(!shown.contains("SENTINEL"), "{shown}");
        }
    }
}
