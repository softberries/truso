//! The streams against a real gateway and node.
//!
//! What the gateway sends is what its own tests show, in
//! `crates/truso-gateway/tests/read.rs`. A tap says when a stream was answered,
//! so that an output is one that is made while the stream is open.

use std::fmt::Debug;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{FutureExt, Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use truso_client::models::Output;
use truso_client::{
    Agent, ApiErrorKind, Client, Error, FollowOptions, PageOptions, SendOptions, SendOutcome,
    StreamItem, StreamOptions, Wait,
};

use crate::support::env::{Env, Info, shared};
use crate::support::tap::Tap;
use crate::support::{LONG, bounded, unique};

/// How long a closed stream is watched for asking anything.
const QUIET: Duration = Duration::from_secs(2);

/// A counter reached through `url`.
fn counter_at(url: &str, token: &str, env: &Info, id: &str) -> Agent {
    let client = Client::new(url, Some(token)).expect("a client");
    client.agent(&env.types.counter, id)
}

/// One reached without a tap.
fn counter(env: &Info, id: &str) -> Agent {
    counter_at(&env.base_url, &env.tokens.all, env, id)
}

fn through(tap: &Tap, env: &Info, id: &str) -> Agent {
    counter_at(&tap.url, &env.tokens.all, env, id)
}

fn add_1() -> Value {
    json!({"Add": {"amount": 1}})
}

/// Adds 1 to the counter and returns the seq of its output.
async fn add(agent: &Agent) -> u64 {
    let options = SendOptions::default().wait(Wait::Output).wait_timeout(LONG);
    match bounded(agent.send(add_1(), options)).await {
        Ok(SendOutcome::Accepted(accepted)) => accepted.output.expect("an output").seq,
        other => panic!("{other:?}"),
    }
}

/// The counter's value in an output.
fn count(output: &Output) -> u64 {
    let payload = output.payload.as_ref().expect("JSON");
    let payload = payload.to_value().expect("JSON");
    payload["value"].as_u64().expect("a count")
}

async fn listed(agent: &Agent) -> Vec<u64> {
    let mut outputs = agent.outputs(PageOptions::default()).into_stream();
    let mut seqs = Vec::new();
    while let Some(output) = bounded(outputs.next()).await {
        seqs.push(output.expect("a listing").seq);
    }
    seqs
}

/// A stream read by a task as fast as it can be, so that it connects and
/// reconnects while the test does something else.
struct Reading<T> {
    items: UnboundedReceiver<Result<T, Error>>,
    task: JoinHandle<()>,
}

impl<T: Debug + Send + 'static> Reading<T> {
    fn start(mut stream: impl Stream<Item = Result<T, Error>> + Send + Unpin + 'static) -> Self {
        let (read, items) = unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(item) = stream.next().await {
                if read.send(item).is_err() {
                    return;
                }
            }
        });
        Self { items, task }
    }

    async fn next(&mut self) -> T {
        let item = bounded(self.items.recv()).await.expect("the stream ended");
        item.expect("no error")
    }

    async fn take(&mut self, count: usize) -> Vec<T> {
        let mut items = Vec::new();
        for _ in 0..count {
            items.push(self.next().await);
        }
        items
    }

    /// The items up to the first that is `done`.
    async fn until(&mut self, done: impl Fn(&T) -> bool) -> Vec<T> {
        let read = async {
            let mut items = vec![self.next().await];
            while !done(items.last().expect("an item")) {
                items.push(self.next().await);
            }
            items
        };
        bounded(read).await
    }

    /// Drops the stream in the middle of a `next()`.
    async fn cancel(mut self) {
        self.task.abort();
        let ended = bounded(&mut self.task).await;
        assert!(ended.expect_err("it ran").is_cancelled());
    }
}

impl<T> Drop for Reading<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn output(item: &StreamItem) -> Option<&Output> {
    match item {
        StreamItem::Output(output) => Some(output),
        StreamItem::Gap => None,
    }
}

/// The counts of the outputs, `None` for a gap.
fn counts(items: &[StreamItem]) -> Vec<Option<u64>> {
    items.iter().map(|item| output(item).map(count)).collect()
}

fn seqs(items: &[StreamItem]) -> Vec<u64> {
    items.iter().filter_map(output).map(|o| o.seq).collect()
}

fn from(seq: u64) -> impl Fn(&StreamItem) -> bool {
    move |item| output(item).is_some_and(|output| output.seq >= seq)
}

fn live() -> StreamOptions {
    StreamOptions::default()
}

fn all() -> FollowOptions {
    FollowOptions::default()
}

#[tokio::test]
async fn stream_yields_new_outputs_in_order() {
    let env = shared().await;
    let id = unique();
    let agent = counter(env, &id);
    let tap = Tap::start(&env.base_url).await;
    add(&agent).await;
    let mut stream = Reading::start(through(&tap, env, &id).stream(live()));
    bounded(tap.opened(1)).await;

    let sent = [add(&agent).await, add(&agent).await, add(&agent).await];

    let got = stream.take(3).await;
    assert_eq!(seqs(&got), sent);
    assert_eq!(counts(&got), [2, 3, 4].map(Some));
}

#[tokio::test]
async fn follow_yields_history_then_what_is_new() {
    let env = shared().await;
    let id = unique();
    let agent = counter(env, &id);
    let tap = Tap::start(&env.base_url).await;
    let mut sent = vec![add(&agent).await, add(&agent).await, add(&agent).await];
    let mut follow = Reading::start(through(&tap, env, &id).follow(all()));
    bounded(tap.opened(1)).await;

    sent.extend([add(&agent).await, add(&agent).await]);

    let got = follow.take(5).await;
    let got: Vec<u64> = got.iter().map(|output| output.seq).collect();
    assert_eq!(got, sent);
}

#[tokio::test]
async fn follow_starts_at_its_cursor() {
    let env = shared().await;
    let agent = counter(env, &unique());
    add(&agent).await;
    let mut pager = agent.outputs(PageOptions::default());
    let page = bounded(pager.next_page()).await.expect("a page");
    let cursor = page.expect("a page").next;
    let later = add(&agent).await;

    let mut follow = Reading::start(agent.follow(all().cursor(cursor)));

    assert_eq!(follow.next().await.seq, later);
}

#[tokio::test]
async fn follow_on_an_agent_without_outputs_gets_the_first_one() {
    let env = shared().await;
    let id = unique();
    let tap = Tap::start(&env.base_url).await;
    let mut follow = Reading::start(through(&tap, env, &id).follow(all()));
    bounded(tap.opened(1)).await;

    let sent = add(&counter(env, &id)).await;

    assert_eq!(follow.next().await.seq, sent);
}

/// The client closed one connection, and asks nothing for 2 s, new output or
/// not.
async fn assert_closed(tap: &Tap, writer: &Agent) {
    let closed = async {
        while tap.closed_by_client() == 0 {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(10), closed)
        .await
        .expect("not closed");
    let before = (tap.requests(), tap.connections());
    add(writer).await;
    sleep(QUIET).await;
    assert_eq!((tap.requests(), tap.connections()), before);
}

/// Drops a stream after an item, and one that waits for its next item.
async fn dropped<S, T>(open: impl Fn(&Agent) -> S)
where
    S: Stream<Item = Result<T, Error>> + Send + Unpin + 'static,
    T: Debug + Send + 'static,
{
    let env = shared().await;
    for waiting in [false, true] {
        let id = unique();
        let agent = counter(env, &id);
        let tap = Tap::start(&env.base_url).await;
        // Holds the client, whose idle connections are closed with it.
        let reader = through(&tap, env, &id);
        if waiting {
            let mut reading = Reading::start(open(&reader));
            bounded(tap.opened(1)).await;
            add(&agent).await;
            reading.next().await;
            assert_eq!(tap.closed_by_client(), 0);
            reading.cancel().await;
        } else {
            let mut stream = open(&reader);
            let first = async { stream.next().await.expect("an item").expect("no error") };
            let made = async {
                tap.opened(1).await;
                add(&agent).await;
            };
            bounded(async { tokio::join!(first, made) }).await;
            assert_eq!(tap.closed_by_client(), 0);
            drop(stream);
        }
        assert_closed(&tap, &agent).await;
    }
}

#[tokio::test]
async fn a_dropped_stream_closes_its_connection_and_asks_nothing() {
    dropped(|agent| agent.stream(live())).await;
}

#[tokio::test]
async fn a_dropped_follow_closes_its_connection_and_asks_nothing() {
    dropped(|agent| agent.follow(all())).await;
}

#[tokio::test]
async fn a_stream_replays_what_it_missed_when_only_its_connection_is_cut() {
    let env = shared().await;
    let id = unique();
    let agent = counter(env, &id);
    let tap = Tap::start(&env.base_url).await;
    let mut stream = Reading::start(through(&tap, env, &id).stream(live()));
    bounded(tap.opened(1)).await;
    add(&agent).await;
    add(&agent).await;
    let mut got = stream.take(2).await;

    tap.cut();
    // Made while the client has no connection; the gateway stays up.
    let mut missed = vec![add(&agent).await, add(&agent).await, add(&agent).await];
    assert_eq!(tap.streams(), 1);
    tap.restore();
    bounded(tap.opened(2)).await;
    missed.push(add(&agent).await);

    got.extend(stream.take(4).await);
    // No gap, nothing lost and nothing twice.
    assert_eq!(counts(&got), [1, 2, 3, 4, 5, 6].map(Some));
    assert_eq!(seqs(&got[2..]), missed);
}

#[tokio::test]
async fn a_stream_needs_only_the_reader_token() {
    let env = shared().await;
    let id = unique();
    let tap = Tap::start(&env.base_url).await;
    let reader = counter_at(&tap.url, &env.tokens.reader, env, &id);
    let mut stream = Reading::start(reader.stream(live()));
    bounded(tap.opened(1)).await;

    let sent = add(&counter(env, &id)).await;

    assert_eq!(seqs(&[stream.next().await]), [sent]);
}

#[tokio::test]
async fn a_forbidden_stream_fails_and_does_not_reconnect() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let sender = counter_at(&tap.url, &env.tokens.sender, env, &unique());

    let mut stream = sender.stream(live());
    let refused = bounded(stream.next()).await.expect("an item").err();
    assert!(bounded(stream.next()).await.is_none());
    assert_eq!(tap.requests(), 1);
    let mut follow = sender.follow(all());
    let refused_too = bounded(follow.next()).await.expect("an item").err();
    assert!(bounded(follow.next()).await.is_none());
    assert_eq!(tap.requests(), 2);

    for refused in [refused, refused_too] {
        let Some(Error::Api(api)) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(api.kind, ApiErrorKind::Forbidden);
    }
}

#[tokio::test]
async fn open_streams_do_not_block_a_send() {
    let env = shared().await;
    let client = Client::builder(&env.base_url)
        .token(&env.tokens.all)
        .timeout(Duration::from_secs(20))
        .max_retries(0)
        .build()
        .expect("a client");
    // More than the 100 connections that the Python SDK's HTTP library pools.
    let mut streams: Vec<_> = (0..110)
        .map(|_| {
            // After 0 there is always a gap first, which shows that it is open.
            let agent = client.agent(&env.types.counter, &unique());
            agent.stream(live().last_seq(0))
        })
        .collect();
    for stream in &mut streams {
        let first = bounded(stream.next()).await.expect("an item");
        assert_eq!(first.expect("no error"), StreamItem::Gap);
    }

    let agent = client.agent(&env.types.counter, &unique());
    let sent = timeout(
        Duration::from_secs(20),
        agent.send(add_1(), SendOptions::default()),
    )
    .await;

    let sent = sent.expect("not in time").expect("stored");
    assert!(matches!(sent, SendOutcome::Stored(_)), "{sent:?}");
    // They are all still open.
    for stream in &mut streams {
        let more = stream.next().now_or_never();
        assert!(more.is_none(), "{more:?}");
    }
}

async fn restart_gateway(env: &mut Env) {
    env.stop_gateway().await;
    env.start_gateway().await;
}

/// What stops parts of the environment, so it has one of its own; one test, so
/// that there is one such environment.
#[tokio::test]
async fn streams_over_a_restart_of_the_gateway() {
    let mut env = Env::start(&[]).await;
    a_stream_resumes_after_a_restart_without_loss_or_repeat(&mut env).await;
    a_stream_disconnected_before_its_first_output_yields_a_gap(&mut env).await;
    a_type_stream_yields_a_gap_after_a_reconnect(&mut env).await;
}

async fn a_stream_resumes_after_a_restart_without_loss_or_repeat(env: &mut Env) {
    let info = env.info.clone();
    let id = unique();
    let agent = counter(&info, &id);
    let tap = Tap::start(&info.base_url).await;
    let mut stream = Reading::start(through(&tap, &info, &id).stream(live()));
    bounded(tap.opened(1)).await;
    add(&agent).await;
    add(&agent).await;
    let mut got = stream.take(2).await;

    // Commands stored while no node runs are processed once the gateway is
    // gone.
    env.stop_node().await;
    for _ in 0..3 {
        let sent = bounded(agent.send(add_1(), SendOptions::default())).await;
        sent.expect("stored");
    }
    env.stop_gateway().await;
    env.start_node().await;
    env.start_gateway().await;

    // One made after the stream is back arrives.
    bounded(tap.opened(2)).await;
    let last = add(&agent).await;
    got.extend(stream.until(from(last)).await);
    // And two more, so that there are neighbours after the reconnect.
    add(&agent).await;
    let last = add(&agent).await;
    got.extend(stream.until(from(last)).await);

    let seqs = seqs(&got);
    assert!(
        seqs.is_sorted_by(|earlier, later| earlier < later),
        "{seqs:?}"
    );
    let counts = counts(&got);
    assert_eq!(counts[..2], [Some(1), Some(2)]);
    // The counter adds 1 each time: only a gap may stand where a count is
    // skipped.
    for pair in counts.windows(2) {
        if let [Some(earlier), Some(later)] = pair {
            assert_eq!(*later, earlier + 1, "{counts:?}");
        }
    }
}

async fn a_stream_disconnected_before_its_first_output_yields_a_gap(env: &mut Env) {
    let info = env.info.clone();
    let tap = Tap::start(&info.base_url).await;
    let mut stream = Reading::start(through(&tap, &info, &unique()).stream(live()));
    bounded(tap.opened(1)).await;

    restart_gateway(env).await;

    assert_eq!(stream.next().await, StreamItem::Gap);
}

async fn a_type_stream_yields_a_gap_after_a_reconnect(env: &mut Env) {
    let info = env.info.clone();
    let tap = Tap::start(&info.base_url).await;
    let client = Client::new(&tap.url, Some(&info.tokens.all)).expect("a client");
    let mut stream = Reading::start(client.agent_type(&info.types.counter).stream());
    bounded(tap.opened(1)).await;

    restart_gateway(env).await;

    // Outputs of the type from before the restart may come first.
    stream.until(|item| *item == StreamItem::Gap).await;
    let id = unique();
    let sent = add(&counter(&info, &id)).await;
    let mine = |item: &StreamItem| output(item).is_some_and(|output| output.agent_id == id);
    let got = stream.until(mine).await;
    assert_eq!(seqs(&got).last(), Some(&sent));
}

const COMMANDS: u64 = 200;
/// One more command is sent while the stream is held.
const OUTPUTS: u64 = COMMANDS + 1;
const RESTART_AT: [u64; 2] = [60, 130];
/// How many commands are sent at most before the stream is asked for, and
/// before it is open.
const HOLD_BY: u64 = 60;
const OPEN_BY: u64 = 100;

/// Sends the command until it is stored; the gateway may be away.
async fn send_until_stored(agent: &Agent, number: u64) {
    loop {
        let options = SendOptions::default().idempotency_key(format!("add-{number}"));
        match agent.send(add_1(), options).await {
            Ok(_) => return,
            Err(Error::Transport(_)) => {}
            Err(Error::Api(api))
                if matches!(
                    api.kind,
                    ApiErrorKind::NotReady | ApiErrorKind::StorageUnavailable
                ) => {}
            Err(error) => panic!("{error:?}"),
        }
        sleep(Duration::from_millis(50)).await;
    }
}

/// The hand-over from the pages to the stream is made while outputs are: there
/// is something to page through, and more outputs than the window holds are
/// made between the last page and the stream. Without it the stream would be
/// open before the first output, and nothing would be handed over. Outputs are
/// waited for, not stored commands, which may be processed later.
///
/// The first restart comes after the stream has yielded an output that was made
/// after the hand-over. Before that, the gap after the restart would have the
/// pages read again from where they ended, and make good what a wrong hand-over
/// had lost.
#[tokio::test]
async fn follow_is_complete_under_restart_and_gap() {
    let mut env = Env::start(&["--window-records", "5"]).await;
    let info = env.info.clone();
    let id = unique();
    let writer = counter(&info, &id);
    let tap = Tap::start(&info.base_url).await;
    let mut held = tap.hold_next_stream();
    let sent = AtomicU64::new(0);
    let reaches = async |number: &AtomicU64, least: u64| {
        while number.load(Ordering::SeqCst) < least {
            sleep(Duration::from_millis(5)).await;
        }
    };
    // 1 once the pages are read and the stream is asked for.
    let arrived = AtomicU64::new(0);
    // The seq of the newest output known when the stream was let go.
    let handed_over = AtomicU64::new(0);
    let newest_read = AtomicU64::new(0);
    let streams = 1 + RESTART_AT.len();

    let write = async {
        for number in 0..COMMANDS {
            // However fast commands are sent, enough are left for the hold, and
            // then for what is made after it.
            if number == HOLD_BY {
                reaches(&arrived, 1).await;
            }
            if number == OPEN_BY {
                tap.opened(1).await;
            }
            if number == COMMANDS - 1 {
                // So that the end is not read from a page before the last
                // reconnect.
                tap.opened(streams).await;
            }
            send_until_stored(&writer, number).await;
            sent.store(number + 1, Ordering::SeqCst);
        }
    };
    let restart = async {
        for (restarts, at) in RESTART_AT.into_iter().enumerate() {
            reaches(&sent, at).await;
            // Each restart ends an open stream.
            tap.opened(restarts + 1).await;
            reaches(&newest_read, handed_over.load(Ordering::SeqCst) + 1).await;
            restart_gateway(&mut env).await;
        }
    };
    let hold = async {
        held.arrived().await;
        let wanted = listed(&writer).await.len() + 20;
        arrived.store(1, Ordering::SeqCst);
        while listed(&writer).await.len() < wanted {
            sleep(Duration::from_millis(20)).await;
        }
        // The gateway answers this one from what it follows. What is listed it
        // may not have come to yet, and would pass on to a stream as new.
        handed_over.store(add(&writer).await, Ordering::SeqCst);
        held.release();
    };
    let read = async {
        // Something to page through.
        while listed(&writer).await.len() < 20 {
            sleep(Duration::from_millis(5)).await;
        }
        let mut follow = through(&tap, &info, &id).follow(all());
        let mut seqs = Vec::new();
        loop {
            let output = follow.next().await.expect("an end").expect("no error");
            seqs.push(output.seq);
            newest_read.store(output.seq, Ordering::SeqCst);
            // The counter's last value: every command was applied once.
            if count(&output) == OUTPUTS {
                break seqs;
            }
        }
    };
    let ((), (), (), got) = bounded(async { tokio::join!(write, restart, hold, read) }).await;

    assert!(tap.streams() >= streams, "{} streams", tap.streams());
    let listed = listed(&writer).await;
    assert_eq!(listed.len() as u64, OUTPUTS);
    let missing: Vec<&u64> = listed.iter().filter(|seq| !got.contains(seq)).collect();
    assert!(missing.is_empty(), "missing {missing:?}");
    assert_eq!(got, listed);
}
