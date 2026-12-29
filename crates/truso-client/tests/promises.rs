//! Attempts to break what the client promises, against a real gateway and node.
//!
//! A command sent with a key is applied once however often it is retried,
//! `erase` and `regenerate` are never repeated, a repeated reply says that it
//! was one, and nothing that is printed holds a secret.
//!
//! The cuts are made by the tap: it lets the request reach the gateway, reads
//! the answer, which shows that the command is stored, and then closes the
//! connection in place of relaying it.

use std::collections::{BTreeSet, HashSet};
use std::fmt::Debug;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};
use truso_client::models::Output;
use truso_client::{
    Agent, ApiErrorKind, Client, EraseOptions, Error, FollowOptions, PageOptions, Pager, Payload,
    RegenerateOptions, ReplyOptions, SendOptions, SendOutcome, StreamItem, StreamOptions, Wait,
};
use truso_testkit::free_address;

use crate::support::env::{Env, Info, shared};
use crate::support::tap::{Tap, listen, message_length};
use crate::support::{LONG, bounded, unique};

fn add(amount: u64) -> Value {
    json!({"Add": {"amount": amount}})
}

fn waited(wait: Wait) -> SendOptions {
    SendOptions::default().wait(wait).wait_timeout(LONG)
}

fn replied(wait: Wait) -> ReplyOptions {
    ReplyOptions::default().wait(wait).wait_timeout(LONG)
}

fn client_at(url: &str, token: &str) -> Client {
    Client::new(url, Some(token)).expect("a client")
}

async fn send(agent: &Agent, payload: Value, options: SendOptions) -> SendOutcome {
    bounded(agent.send(payload, options)).await.expect("sent")
}

/// The output of a command that is accepted with one.
fn output_of(outcome: &SendOutcome) -> &Output {
    match outcome {
        SendOutcome::Accepted(accepted) => accepted.output.as_ref().expect("an output"),
        other => panic!("{other:?}"),
    }
}

fn payload(output: &Output) -> Value {
    let payload = output.payload.as_ref().expect("JSON");
    payload.to_value().expect("JSON")
}

async fn items<T: Send + 'static>(pager: Pager<T>) -> Vec<T> {
    let mut stream = pager.into_stream();
    let mut all = Vec::new();
    while let Some(item) = bounded(stream.next()).await {
        all.push(item.expect("a listing"));
    }
    all
}

/// The value of the header of that name in a request's head.
fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (found, value) = line.split_once(':')?;
        found.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

/// The `Idempotency-Key` of every request that had one.
fn keys(heads: &[String]) -> Vec<&str> {
    let keys = heads.iter();
    keys.filter_map(|head| header(head, "idempotency-key"))
        .collect()
}

const WORKERS: usize = 8;
const COMMANDS: usize = 50;
const ALL: usize = WORKERS * COMMANDS;
/// Of all commands of all workers: when they are this far, this is done.
const RESTARTS: [(usize, Restart); 5] = [
    (50, Restart::Gateway),
    (110, Restart::StopNode),
    (170, Restart::Gateway),
    (230, Restart::StartNode),
    (290, Restart::Gateway),
];
/// For all commands, restarts included.
const RUN: Duration = Duration::from_secs(400);

#[derive(Clone, Copy)]
enum Restart {
    Gateway,
    StopNode,
    StartNode,
}

/// How many answers of the command of that number are lost.
fn drops_for(number: usize) -> usize {
    if number.is_multiple_of(5) {
        1 // One retry of the client gets through.
    } else if number % 10 == 3 {
        4 // All attempts: the call fails and the test repeats it.
    } else {
        0
    }
}

/// Sends the commands of one worker, each until it succeeds; returns how many
/// calls failed. A failed one is repeated with the key of its error.
async fn work(
    agent: Agent,
    tap: Arc<Tap>,
    sent: Arc<AtomicUsize>,
    last: Arc<Mutex<Option<String>>>,
) -> usize {
    let mut raised = 0;
    for number in 0..COMMANDS {
        tap.lose_next_answers(drops_for(number));
        let mut key: Option<String> = None;
        loop {
            let lost_before = tap.lost().len();
            // The first call has the key the client makes.
            let mut options = SendOptions::default();
            options.idempotency_key = key.clone();
            let Err(error) = bounded(agent.send(add(1), options)).await else {
                break;
            };
            *last.lock().expect("lock") = Some(format!("{error:?}"));
            // Only these say that nothing was stored, and not if an earlier
            // attempt of the call lost the answer to a stored command.
            let nothing_stored = match &error {
                Error::Api(api) => {
                    matches!(api.kind, ApiErrorKind::NotReady | ApiErrorKind::Overloaded)
                        && tap.lost().len() == lost_before
                }
                Error::Transport(_) => false,
                other => panic!("{other:?}"),
            };
            assert!(error.maybe_stored() || nothing_stored, "{error:?}");
            raised += 1;
            key = Some(error.idempotency_key().expect("a key").to_owned());
            sleep(Duration::from_millis(50)).await;
        }
        sent.fetch_add(1, Ordering::SeqCst);
    }
    raised
}

/// What stops parts of the environment, so it has one of its own.
#[tokio::test]
async fn sends_with_retries_through_restarts_are_applied_once() {
    let mut env = Env::start(&[]).await;
    let info = env.info.clone();
    let sent = Arc::new(AtomicUsize::new(0));
    let last = Arc::new(Mutex::new(None::<String>));
    let mut workers = Vec::new();
    for _ in 0..WORKERS {
        let tap = Arc::new(Tap::start(&info.base_url).await);
        let agent = client_at(&tap.url, &info.tokens.all).agent(&info.types.counter, &unique());
        workers.push((agent, tap));
    }
    let mut working = JoinSet::new();
    for (agent, tap) in &workers {
        working.spawn(work(agent.clone(), tap.clone(), sent.clone(), last.clone()));
    }
    let restarts = async {
        let mut restarted_at = Vec::new();
        for (at, what) in RESTARTS {
            while sent.load(Ordering::SeqCst) < at {
                sleep(Duration::from_millis(5)).await;
            }
            restarted_at.push(sent.load(Ordering::SeqCst));
            match what {
                Restart::StopNode => env.stop_node().await,
                Restart::StartNode => env.start_node().await,
                Restart::Gateway => {
                    env.stop_gateway().await;
                    env.start_gateway().await;
                }
            }
        }
        restarted_at
    };
    let finished = async {
        let mut raised = 0;
        while let Some(worker) = working.join_next().await {
            match worker {
                Ok(count) => raised += count,
                Err(failed) => std::panic::resume_unwind(failed.into_panic()),
            }
        }
        raised
    };

    let run = timeout(RUN, async { tokio::join!(restarts, finished) }).await;

    let seen = last.lock().expect("lock").clone();
    let Ok((restarted_at, raised)) = run else {
        let sent = sent.load(Ordering::SeqCst);
        panic!("{sent} of {ALL} sent in time; the last error: {seen:?}");
    };
    let lost: Vec<u16> = workers.iter().flat_map(|(_, tap)| tap.lost()).collect();
    let requests: usize = workers.iter().map(|(_, tap)| tap.requests()).sum();
    let refused: usize = workers.iter().map(|(_, tap)| tap.refused()).sum();
    println!(
        "{requests} requests, {refused} connections refused, {} answers lost after storing, \
         {raised} calls failed, restarts at {restarted_at:?}",
        lost.len()
    );
    // Every planned cut was made, on a command the gateway said it had stored.
    let cuts = WORKERS * (0..COMMANDS).map(drops_for).sum::<usize>();
    assert!(cuts > 0);
    assert_eq!(lost, vec![202; cuts], "the last error: {seen:?}");
    // One attempt for each command and one for each cut; the rest met a
    // restart.
    assert!(
        requests + refused > ALL + cuts,
        "no restart disrupted a request: {requests} and {refused}; the last error: {seen:?}"
    );
    assert!(restarted_at.iter().all(|at| *at < ALL), "{restarted_at:?}");

    let mut finals = Vec::new();
    for (agent, _) in &workers {
        // Processed after every command before it: its output is the last.
        let outcome = send(agent, add(0), waited(Wait::Output)).await;
        finals.push(payload(output_of(&outcome))["value"].clone());
    }
    assert_eq!(
        finals,
        vec![json!(COMMANDS); WORKERS],
        "the last error: {seen:?}"
    );
    let expected: Vec<Value> = (1..=COMMANDS).chain([COMMANDS]).map(|v| json!(v)).collect();
    for (agent, _) in &workers {
        let outputs = items(agent.outputs(PageOptions::default())).await;
        let values: Vec<Value> = outputs
            .iter()
            .map(|o| payload(o)["value"].clone())
            .collect();
        assert_eq!(values, expected, "the last error: {seen:?}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Order {
    Erase,
    Regenerate,
}

async fn an_order_is_not_repeated(order: Order) {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let client = Client::builder(&tap.url)
        .token(&env.tokens.all)
        .max_retries(10)
        .build()
        .expect("a client");
    let agent = client.agent(&env.types.sealed, &unique());
    send(&agent, add(1), waited(Wait::Processed)).await;
    let before = tap.requests();
    tap.lose_next_answers(1);

    let lost = match order {
        Order::Erase => bounded(agent.erase(EraseOptions::default())).await,
        Order::Regenerate => bounded(agent.regenerate(RegenerateOptions::default())).await,
    };

    let lost = lost.expect_err("no answer");
    assert!(matches!(lost, Error::Transport(_)), "{order:?}: {lost:?}");
    assert_eq!(tap.requests() - before, 1, "{order:?}");
    assert_eq!(tap.lost(), [202], "{order:?}");
    assert!(lost.maybe_stored());
    assert_eq!(lost.idempotency_key(), None);
    if let Order::Erase = order {
        // It was stored: the agent takes no more commands.
        let options = waited(Wait::Processed).wait_timeout(Duration::from_secs(3));
        let later = send(&agent, add(1), options).await;
        let SendOutcome::Pending(pending) = later else {
            panic!("{later:?}");
        };
        assert_eq!(pending.seq, None);
    }
}

#[tokio::test]
async fn erase_is_not_repeated_after_a_cut_connection() {
    an_order_is_not_repeated(Order::Erase).await;
}

#[tokio::test]
async fn regenerate_is_not_repeated_after_a_cut_connection() {
    an_order_is_not_repeated(Order::Regenerate).await;
}

/// Has the clerk open a wait and returns its id.
async fn asked_wait(agent: &Agent, question: &str) -> String {
    let asked = send(agent, json!({ "Ask": question }), waited(Wait::Output)).await;
    let payload = payload(output_of(&asked));
    payload["wait"].as_str().expect("a wait").to_owned()
}

/// How many outputs say that the wait was answered with `yes`.
async fn answered(agent: &Agent) -> usize {
    let outputs = items(agent.outputs(PageOptions::default())).await;
    let yes = json!({"answered": "yes"});
    outputs.iter().filter(|o| payload(o) == yes).count()
}

#[tokio::test]
async fn reply_repeated_after_success_is_wait_not_open_after_retry() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let agent = client_at(&tap.url, &env.tokens.all).agent(&env.types.clerk, &unique());
    let wait = asked_wait(&agent, "sure?").await;
    let before = tap.heads().len();
    tap.lose_next_answers(1);

    let failed = bounded(agent.reply(&wait, json!("yes"), replied(Wait::Processed))).await;

    let failed = failed.expect_err("the wait is closed");
    let Error::Api(api) = &failed else {
        panic!("{failed:?}");
    };
    assert_eq!(api.kind, ApiErrorKind::WaitNotOpen { after_retry: true });
    assert!(failed.maybe_stored());
    // The first attempt was accepted, and the second was the same command.
    assert_eq!(tap.lost(), [200]);
    let key = failed.idempotency_key().expect("a key");
    assert_eq!(keys(&tap.heads()[before..]), [key, key]);
    assert_eq!(answered(&agent).await, 1);
}

#[tokio::test]
async fn a_reply_repeated_after_success_without_a_wait_is_answered_as_stored() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let agent = client_at(&tap.url, &env.tokens.all).agent(&env.types.clerk, &unique());
    let wait = asked_wait(&agent, "sure?").await;
    let before = tap.heads().len();
    tap.lose_next_answers(1);

    let outcome = bounded(agent.reply(&wait, json!("yes"), ReplyOptions::default())).await;

    // The gateway does not look at the wait of a command it only stores.
    let outcome = outcome.expect("stored");
    assert!(matches!(outcome, SendOutcome::Stored(_)), "{outcome:?}");
    assert_eq!(tap.lost(), [202]);
    let key = outcome.idempotency_key().expect("a key");
    assert_eq!(keys(&tap.heads()[before..]), [key, key]);
    // Processed after both replies.
    send(&agent, json!("Hush"), waited(Wait::Processed)).await;
    assert_eq!(answered(&agent).await, 1);
}

/// The future is dropped once the gateway has answered, which shows that the
/// command is stored, and before the client has read the answer.
#[tokio::test]
async fn dropped_send_repeated_with_the_same_key_is_applied_once() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let id = unique();
    let through = client_at(&tap.url, &env.tokens.all).agent(&env.types.counter, &id);
    let keyed = || SendOptions::default().idempotency_key("given-by-the-caller");
    let mut held = tap.hold_next_answer();
    let mut first = Box::pin(through.send(add(1), keyed()));

    bounded(async {
        tokio::select! {
            outcome = &mut first => panic!("answered: {outcome:?}"),
            () = held.arrived() => {}
        }
    })
    .await;
    assert_eq!(tap.requests(), 1);
    drop(first);

    let agent = client_at(&env.base_url, &env.tokens.all).agent(&env.types.counter, &id);
    let options = keyed().wait(Wait::Processed).wait_timeout(LONG);
    let again = send(&agent, add(1), options).await;

    assert!(matches!(again, SendOutcome::Duplicate(_)), "{again:?}");
    let after = send(&agent, add(0), waited(Wait::Output)).await;
    assert_eq!(payload(output_of(&after)), json!({"value": 1}));
}

const AGENT: &str = "SENTINEL-AGENT";
const WAIT: &str = "SENTINEL-WAIT";
const CURSOR: &str = "SENTINEL-CURSOR";
const MARKER: &str = "SENTINEL-PAYLOAD";
const STRANGER: &str = "SENTINEL-TOKEN";
const MESSAGE: &str = "SENTINEL-MESSAGE";
const GIVEN_KEY: &str = "SENTINEL-KEY";

/// Everything a caller could print.
#[derive(Default)]
struct Seen {
    /// What holds no secret at all.
    texts: Vec<String>,
    /// Wire data as JSON, which keeps its fields: it holds no token and no key.
    wire_json: Vec<String>,
    /// Which errors there were.
    errors: BTreeSet<String>,
    /// The idempotency keys the errors and outcomes hold.
    keys: HashSet<String>,
}

impl Seen {
    /// An object of the client.
    fn object(&mut self, value: &impl Debug) {
        self.texts.push(format!("{value:?}"));
        self.texts.push(format!("{value:#?}"));
    }

    /// What the gateway sent, handed to the caller.
    fn wire(&mut self, value: &(impl Debug + Serialize)) {
        self.object(value);
        let json = serde_json::to_string(value).expect("JSON");
        self.wire_json.push(json);
    }

    fn outcome(&mut self, outcome: &SendOutcome) {
        self.object(outcome);
        self.keys
            .extend(outcome.idempotency_key().map(str::to_owned));
    }

    fn printed(&mut self, value: &(impl std::fmt::Display + Debug)) {
        self.object(value);
        self.texts.push(format!("{value}"));
        self.texts.push(format!("{value:#}"));
    }

    /// The error of a call that must fail as `expected`.
    fn error<T: Debug>(&mut self, expected: &str, result: Result<T, Error>) {
        let error = result.expect_err(expected);
        self.printed(&error);
        let name = match &error {
            Error::Api(api) => {
                self.printed(api);
                self.object(&api.kind);
                let kind = format!("{:?}", api.kind);
                kind.split(' ').next().expect("a name").to_owned()
            }
            Error::Transport(transport) => {
                self.printed(transport);
                format!("Transport{:?}", transport.kind)
            }
            Error::Unexpected(unexpected) => {
                self.printed(unexpected);
                "Unexpected".to_owned()
            }
            Error::Invalid(invalid) => {
                self.printed(invalid);
                "Invalid".to_owned()
            }
            other => panic!("{expected}: {other:?}"),
        };
        // `Transport` stands for whichever kind a cut connection is.
        let transport = expected == "Transport" && name.starts_with("Transport");
        assert!(name == expected || transport, "{expected}: {error:?}");
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            self.printed(&cause);
            source = cause.source();
        }
        self.keys.extend(error.idempotency_key().map(str::to_owned));
        self.errors.insert(expected.to_owned());
    }
}

/// A server that gives every request the same answer, as no healthy gateway
/// does on demand.
struct Canned {
    url: String,
    heads: Arc<Mutex<Vec<String>>>,
    accept: JoinHandle<()>,
}

impl Canned {
    async fn start(status: u16, body: String) -> Canned {
        let (listener, address) = listen().await;
        let heads = Arc::new(Mutex::new(Vec::new()));
        let seen = heads.clone();
        let accept = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = Vec::new();
                while message_length(&request).is_none() {
                    let mut chunk = [0; 4096];
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&chunk[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&request).into_owned();
                seen.lock().expect("lock").push(head);
                let answer = format!(
                    "HTTP/1.1 {status} Canned\r\nContent-Length: {}\r\nRetry-After: 0\r\n\
                     Connection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        Canned {
            url: format!("http://{address}"),
            heads,
            accept,
        }
    }
}

impl Drop for Canned {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

/// `text` as it is in a URL.
fn encoded(text: &str) -> String {
    let plain = |b: u8| b.is_ascii_alphanumeric() || b"_.-~".contains(&b);
    text.bytes()
        .map(|b| {
            if plain(b) {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

/// The next item of a stream, which is made by `make` once it is polled.
async fn next_while<S: StreamExt + Unpin>(stream: &mut S, make: impl Future) -> S::Item {
    let both = async { tokio::join!(stream.next(), make) };
    bounded(both).await.0.expect("the stream ended")
}

/// The body limit of the gateway, as in `calls`.
fn body_limit() -> usize {
    let postgres = std::env::var("TRUSO_TEST_STORAGE").as_deref() == Ok("postgres");
    let record = if postgres {
        16 * 1024 * 1024
    } else {
        1_000_000
    };
    record - 4_096
}

/// Every outcome, the retried one among them; returns the wait id that was
/// answered.
async fn outcomes(seen: &mut Seen, tap: &Tap, client: &Client, env: &Info, id: &str) -> String {
    let counter = client.agent(&env.types.counter, id);
    let clerk = client.agent(&env.types.clerk, id);
    tap.lose_next_answers(1);
    let duplicate = send(&counter, add(1), waited(Wait::Processed)).await;
    assert!(
        matches!(&duplicate, SendOutcome::Duplicate(d) if d.after_retry),
        "{duplicate:?}"
    );
    let accepted = send(&counter, add(1), waited(Wait::Output)).await;
    let noted = json!({"Add": {"amount": 1, "note": MARKER}});
    let options = SendOptions::default().idempotency_key(GIVEN_KEY);
    seen.object(&options);
    let stored = send(&counter, noted, options).await;
    assert_eq!(stored.idempotency_key(), Some(GIVEN_KEY));
    let idle = client.agent(&env.types.idle, id);
    let options = waited(Wait::Processed).wait_timeout(Duration::from_millis(100));
    let pending = send(&idle, json!({ "note": MARKER }), options).await;
    assert!(matches!(stored, SendOutcome::Stored(_)), "{stored:?}");
    assert!(matches!(pending, SendOutcome::Pending(_)), "{pending:?}");
    let wait = asked_wait(&clerk, MARKER).await;
    let options = replied(Wait::Output);
    seen.object(&options);
    seen.object(&ReplyOptions::default().idempotency_key(GIVEN_KEY));
    seen.object(&Payload::from(json!(MARKER)));
    seen.object(&Payload::from(MARKER.as_bytes().to_vec()));
    let replied = bounded(clerk.reply(&wait, json!(MARKER), options)).await;
    let replied = replied.expect("accepted");
    for outcome in [&duplicate, &accepted, &stored, &pending, &replied] {
        seen.outcome(outcome);
    }
    seen.wire(output_of(&accepted));
    let emitted = output_of(&replied);
    seen.wire(emitted);
    // By name the data is there.
    assert_eq!(payload(emitted), json!({ "answered": MARKER }));
    assert_eq!(emitted.agent_id, id);
    let written = serde_json::to_string(emitted).expect("JSON");
    assert!(written.contains(MARKER) && written.contains(id));
    wait
}

/// Pagers, pages and what is in them; returns the cursor of each listing, that
/// of the counter's outputs first.
async fn listings(seen: &mut Seen, client: &Client, env: &Info, id: &str) -> Vec<String> {
    let counter = client.agent(&env.types.counter, id);
    let clerk = client.agent(&env.types.clerk, id);
    let sealed = client.agent(&env.types.sealed, id);
    let sealed_type = client.agent_type(&env.types.sealed);
    // A dead letter.
    send(&sealed, add(1), waited(Wait::Processed)).await;
    let options = EraseOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(LONG);
    seen.object(&options);
    seen.outcome(&bounded(sealed.erase(options)).await.expect("erased"));
    let options = waited(Wait::Processed).wait_timeout(Duration::from_secs(3));
    let dead = send(&sealed, json!({ "note": MARKER }), options).await;
    let letter = async {
        loop {
            let letters = items(sealed_type.dead(PageOptions::default())).await;
            let found = letters
                .into_iter()
                .find(|l| (l.partition, l.offset) == (dead.partition(), dead.offset()));
            if let Some(found) = found {
                break found;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    let letter = bounded(letter).await;
    seen.wire(&letter);

    // Each listing: its pager, its pages and their items.
    let mut cursors = Vec::new();
    macro_rules! listing {
        ($pager:expr) => {{
            let mut pager = $pager;
            seen.object(&pager);
            let mut found = Vec::new();
            while let Some(page) = bounded(pager.next_page()).await.expect("a page") {
                seen.object(&page);
                seen.object(&pager);
                found.extend(page.items);
            }
            assert!(!found.is_empty());
            seen.wire(&found);
            for item in &found {
                seen.wire(item);
            }
            cursors.push(pager.cursor().expect("a cursor").to_owned());
            serde_json::to_string(&found).expect("JSON")
        }};
    }
    let limit = || PageOptions::default().limit(1);
    listing!(counter.outputs(limit()));
    listing!(clerk.outputs(PageOptions::default()));
    listing!(counter.journal(PageOptions::default()));
    let journal = listing!(clerk.journal(PageOptions::default()));
    listing!(sealed_type.dead(PageOptions::default()));
    // The marker is looked for in the debug text of what did hold it.
    assert!(journal.contains(MARKER), "no marker in the journal");
    // The dead letter cannot hold it: of an erased agent's command the payload
    // is dropped, and only its length is kept.
    assert!(letter.payload.is_none() && letter.truncated.is_some());
    // `o<offset>` and `j<offset>` on Kafka, which are short and still in no
    // text by chance.
    assert!(
        cursors.iter().all(|c| c.len() >= 2),
        "too short to look for"
    );
    let options = PageOptions::default().cursor(&cursors[0]);
    seen.object(&options);

    let owners = bounded(client.agent_type(&env.types.counter).owners()).await;
    seen.wire(&owners.expect("owners"));
    cursors
}

/// Every error: the gateway's own, those that have to be put in the way, and
/// the client's refusals.
async fn errors(seen: &mut Seen, canned_keys: &mut Vec<String>, tap: &Tap, env: &Info, id: &str) {
    let client = client_at(&tap.url, &env.tokens.all);
    let counter = client.agent(&env.types.counter, id);
    let clerk = client.agent(&env.types.clerk, id);
    let stored = SendOptions::default;
    let processed = || waited(Wait::Processed);

    let cursor = PageOptions::default().cursor(CURSOR);
    let listed = bounded(counter.outputs(cursor).next_page()).await;
    seen.error("BadRequest", listed);
    for token in [None, Some(STRANGER)] {
        let other = Client::new(&tap.url, token).expect("a client");
        seen.object(&other);
        let other = other.agent(&env.types.counter, id);
        seen.error("Unauthorized", bounded(other.send(add(1), stored())).await);
    }
    for token in [&env.tokens.reader, &env.tokens.elsewhere] {
        let other = client_at(&tap.url, token).agent(&env.types.counter, id);
        let erased = bounded(other.erase(EraseOptions::default())).await;
        seen.error("Forbidden", erased);
    }
    let sender = client_at(&tap.url, &env.tokens.sender).agent(&env.types.counter, id);
    let mut pager = sender.outputs(PageOptions::default());
    seen.error("Forbidden", bounded(pager.next_page()).await);
    seen.object(&pager);
    let nothing = client.agent("nothing", id);
    seen.error(
        "NotFound",
        bounded(nothing.send(json!(MARKER), stored())).await,
    );
    let reply = bounded(clerk.reply(WAIT, json!(MARKER), replied(Wait::Processed))).await;
    seen.error("WaitNotOpen", reply);
    let large: Vec<u8> = MARKER.bytes().cycle().take(body_limit() + 1).collect();
    seen.error(
        "PayloadTooLarge",
        bounded(counter.send(large, stored())).await,
    );
    let refused = bounded(clerk.send(json!({ "Nope": MARKER }), processed())).await;
    seen.error("Rejected", refused);

    // What has to be put in the way. Each is retried to the last attempt.
    let canned = [
        (500, "storage_error", "StorageError"),
        (503, "overloaded", "Overloaded"),
        (503, "not_ready", "NotReady"),
        (503, "storage_unavailable", "StorageUnavailable"),
        (418, MESSAGE, "Other"),
        (200, "", "Unexpected"),
    ];
    for (status, code, expected) in canned {
        let body = match code {
            "" => MESSAGE.to_owned(),
            code => json!({"error": {"code": code, "message": MESSAGE}}).to_string(),
        };
        let server = Canned::start(status, body).await;
        let other = client_at(&server.url, &env.tokens.all);
        seen.object(&other);
        let agent = other.agent(&env.types.counter, id);
        let failed = bounded(agent.send(json!(MARKER), stored())).await;
        if let Err(Error::Api(api)) = &failed {
            assert_eq!(api.message(), MESSAGE);
        }
        seen.error(expected, failed);
        let heads = server.heads.lock().expect("lock");
        canned_keys.extend(keys(&heads).into_iter().map(str::to_owned));
    }

    // No answer: nothing listens, nothing is answered, and an answer is lost.
    let nowhere = client_at(&format!("http://{}", free_address()), &env.tokens.all);
    let agent = nowhere.agent(&env.types.counter, id);
    let failed = bounded(agent.send(json!(MARKER), stored())).await;
    seen.error("TransportConnect", failed);
    let silent = Tap::start(&env.base_url).await;
    silent.cut();
    let impatient = Client::builder(&silent.url)
        .token(&env.tokens.all)
        .timeout(Duration::from_millis(100))
        .max_retries(0)
        .build()
        .expect("a client");
    let agent = impatient.agent(&env.types.counter, id);
    let failed = bounded(agent.send(json!(MARKER), stored())).await;
    seen.error("TransportTimeout", failed);
    tap.lose_next_answers(1);
    let sealed = client.agent(&env.types.sealed, id);
    let lost = bounded(sealed.erase(EraseOptions::default())).await;
    seen.error("Transport", lost);

    // What the client refuses itself.
    let newline = stored().idempotency_key(format!("{MARKER}\n"));
    seen.object(&newline);
    seen.error("Invalid", bounded(counter.send(add(1), newline)).await);
    let long = client.agent(
        &env.types.counter,
        &format!("{AGENT}{}", "x".repeat(70_000)),
    );
    seen.error("Invalid", bounded(long.send(add(1), stored())).await);
    let dots = client.agent(&env.types.counter, "..");
    let reply = bounded(dots.reply(WAIT, json!(MARKER), ReplyOptions::default())).await;
    seen.error("Invalid", reply);
    seen.error(
        "Invalid",
        Client::new(&tap.url, Some(&format!("{STRANGER}\n"))),
    );
    let with_password = format!("http://u:{STRANGER}@g");
    let builder = Client::builder(&with_password).token(STRANGER);
    seen.object(&builder);
    seen.error("Invalid", builder.build());

    // The payload that cannot be read as asked for.
    let outputs = items(counter.outputs(PageOptions::default().limit(1))).await;
    let json = outputs.iter().find_map(|o| o.payload.as_ref());
    let json = json.expect("a payload");
    seen.object(json);
    seen.printed(&json.parse::<String>().expect_err("not a string"));

    let all = [
        "BadRequest",
        "Unauthorized",
        "Forbidden",
        "NotFound",
        "WaitNotOpen",
        "PayloadTooLarge",
        "Rejected",
        "StorageError",
        "Overloaded",
        "NotReady",
        "StorageUnavailable",
        "Other",
        "Unexpected",
        "TransportConnect",
        "TransportTimeout",
        "Transport",
        "Invalid",
    ];
    assert_eq!(seen.errors, all.map(str::to_owned).into());
}

/// Streams: refused, reconnected, a gap, and given up.
async fn streams(seen: &mut Seen, tap: &Tap, env: &Info, id: &str, cursor: &str) {
    let writer = client_at(&env.base_url, &env.tokens.all).agent(&env.types.counter, id);
    let write = || send(&writer, add(1), waited(Wait::Output));
    let client = client_at(&tap.url, &env.tokens.all);
    let counter = client.agent(&env.types.counter, id);

    let sender = client_at(&tap.url, &env.tokens.sender).agent(&env.types.counter, id);
    let mut refused = sender.stream(StreamOptions::default());
    seen.object(&refused);
    let first = bounded(refused.next()).await.expect("an item");
    seen.error("Forbidden", first);
    seen.object(&refused);

    let options = FollowOptions::default().cursor(cursor);
    seen.object(&options);
    let mut follow = counter.follow(options);
    seen.object(&follow);
    // The first comes from a page, the second from the stream.
    write().await;
    let paged = bounded(follow.next()).await.expect("an item");
    seen.wire(&paged.expect("an output"));
    let opened = tap.streams();
    let made = async {
        tap.opened(opened + 1).await;
        write().await;
    };
    let live = next_while(&mut follow, made).await;
    seen.wire(&live.expect("an output"));
    // The third is made while the stream has no connection.
    tap.cut();
    let made = async {
        write().await;
        tap.restore();
    };
    let third = next_while(&mut follow, made).await.expect("an output");
    seen.wire(&third);
    assert_eq!(third.agent_id, id);
    assert!(serde_json::to_string(&third).expect("JSON").contains(id));
    // The connection made again says what was seen.
    let heads = tap.heads();
    let resumed = heads.last().expect("a request");
    assert!(header(resumed, "last-event-id").is_some(), "no resume");

    let options = StreamOptions::default().last_seq(0);
    seen.object(&options);
    let mut gapped = counter.stream(options);
    seen.object(&gapped);
    let gap = bounded(gapped.next()).await.expect("an item");
    let gap = gap.expect("a gap");
    assert_eq!(gap, StreamItem::Gap);
    seen.object(&gap);
    // And an output of this agent, after the gap.
    write().await;
    let item = bounded(gapped.next()).await.expect("an item");
    let item = item.expect("an output");
    assert!(
        matches!(&item, StreamItem::Output(o) if o.agent_id == id),
        "not an output of this agent"
    );
    seen.object(&item);

    let mut typed = client.agent_type(&env.types.counter).stream();
    let opened = tap.streams();
    let made = async {
        tap.opened(opened + 1).await;
        write().await;
    };
    let mut item = next_while(&mut typed, made).await.expect("an item");
    // Other tests write to the type too: read on to one of this agent.
    let mine = async {
        while !matches!(&item, StreamItem::Output(o) if o.agent_id == id) {
            item = typed.next().await.expect("an item").expect("no error");
        }
        item
    };
    let item = bounded(mine).await;
    seen.object(&item);
    seen.object(&follow);
    seen.object(&gapped);
    seen.object(&typed);
    drop((follow, gapped, typed));

    let brittle = Client::builder(&tap.url)
        .token(&env.tokens.all)
        .max_reconnects(0)
        .build()
        .expect("a client");
    seen.object(&brittle);
    let mut ending = brittle
        .agent(&env.types.idle, id)
        .stream(StreamOptions::default());
    seen.object(&ending);
    let opened = tap.streams();
    let cut = async {
        tap.opened(opened + 1).await;
        tap.cut();
    };
    let failed = next_while(&mut ending, cut).await;
    seen.error("Transport", failed);
    tap.restore();
    seen.object(&ending);
}

#[tokio::test]
async fn token_never_appears() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let mut seen = Seen::default();
    // With characters that a URL encodes.
    let id = format!("{AGENT} /{}", unique());
    let builder = Client::builder(&tap.url).token(&env.tokens.all);
    seen.object(&builder);
    let client = builder.build().expect("a client");
    seen.object(&client);
    seen.object(&client.agent(&env.types.counter, &id));
    seen.object(&client.agent_type(&env.types.counter));
    seen.object(&RegenerateOptions::default());

    let wait_id = outcomes(&mut seen, &tap, &client, env, &id).await;
    let cursors = listings(&mut seen, &client, env, &id).await;
    let mut canned_keys = Vec::new();
    errors(&mut seen, &mut canned_keys, &tap, env, &id).await;
    streams(&mut seen, &tap, env, &id, &cursors[0]).await;

    let heads = tap.heads();
    let sent: HashSet<&str> = keys(&heads).into_iter().collect();
    assert!(sent.contains(GIVEN_KEY) && sent.len() > 5, "{}", sent.len());
    assert!(!canned_keys.is_empty() && !seen.keys.is_empty());
    let mut credentials = vec![
        env.tokens.all.as_str(),
        env.tokens.sender.as_str(),
        env.tokens.reader.as_str(),
        env.tokens.elsewhere.as_str(),
        STRANGER,
    ];
    credentials.extend(sent);
    credentials.extend(canned_keys.iter().map(String::as_str));
    credentials.extend(seen.keys.iter().map(String::as_str));
    let mut all = credentials.clone();
    all.extend([&id, AGENT, &wait_id, WAIT, CURSOR, MARKER, MESSAGE]);
    all.extend(cursors.iter().map(String::as_str));
    // A derived `Debug` prints bytes as their numbers.
    let bytes = format!("{:?}", MARKER.as_bytes());
    all.push(bytes.trim_matches(['[', ']']));
    for (what, texts, secrets) in [
        ("printed", &seen.texts, all),
        ("wire data as JSON", &seen.wire_json, credentials),
    ] {
        assert!(!texts.is_empty());
        let secrets: Vec<String> = secrets
            .iter()
            .flat_map(|s| [(*s).to_owned(), encoded(s)])
            .collect();
        // By number, so that the failure does not repeat more than it has to.
        let leaked: Vec<String> = texts
            .iter()
            .flat_map(|text| {
                let found = secrets.iter().enumerate();
                found
                    .filter(|(_, secret)| text.contains(secret.as_str()))
                    .map(move |(number, _)| {
                        let shown: String = text.chars().take(300).collect();
                        format!("secret {number} in {shown}")
                    })
            })
            .take(5)
            .collect();
        assert!(leaked.is_empty(), "{what}: {leaked:?}");
    }
    // By name the data is there, so the marker was looked for in what had it.
    let written = seen.wire_json.concat();
    assert!(written.contains(MARKER) && written.contains(&id));
}
