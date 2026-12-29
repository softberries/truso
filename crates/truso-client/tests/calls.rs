//! Every call but the streams, against a real gateway and node.
//!
//! What the gateway answers is what its own tests show, in
//! `crates/truso-gateway/tests`.

mod support;

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};
use support::env::{Env, Info, shared};
use support::tap::{Tap, listen};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{sleep, timeout};
use truso_client::models::{DeadLetter, Output};
use truso_client::{
    Agent, AgentType, ApiErrorKind, Client, EraseOptions, Error, PageOptions, Pager,
    RegenerateOptions, ReplyOptions, SendOptions, SendOutcome, TransportKind, Wait,
};
use uuid::Uuid;

/// Upper bound on any wait of a test.
const T: Duration = Duration::from_secs(200);
/// Waits that must not time out, on a loaded machine neither.
const LONG: Duration = Duration::from_secs(120);

async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(T, future).await.expect("not in time")
}

fn add_2() -> Value {
    json!({"Add": {"amount": 2}})
}

fn unique() -> String {
    Uuid::new_v4().simple().to_string()
}

fn client(env: &Info, token: &str) -> Client {
    Client::new(&env.base_url, Some(token)).expect("a client")
}

fn counter(env: &Info, id: &str) -> Agent {
    client(env, &env.tokens.all).agent(&env.types.counter, id)
}

fn clerk(env: &Info) -> Agent {
    client(env, &env.tokens.all).agent(&env.types.clerk, &unique())
}

fn sealed(env: &Info) -> (Agent, AgentType) {
    let client = client(env, &env.tokens.all);
    (
        client.agent(&env.types.sealed, &unique()),
        client.agent_type(&env.types.sealed),
    )
}

fn waiting(wait: Wait) -> SendOptions {
    SendOptions::default().wait(wait).wait_timeout(LONG)
}

async fn send(agent: &Agent, payload: Value, options: SendOptions) -> Result<SendOutcome, Error> {
    bounded(agent.send(payload, options)).await
}

/// The outcome and output of a command that is accepted with an output.
async fn output(agent: &Agent, payload: Value) -> Output {
    let outcome = send(agent, payload, waiting(Wait::Output)).await;
    match outcome.expect("accepted") {
        SendOutcome::Accepted(accepted) => accepted.output.expect("an output"),
        other => panic!("{other:?}"),
    }
}

/// The wait a clerk's `Ask` opens.
async fn asked(agent: &Agent) -> String {
    let output = output(agent, json!({"Ask": "sure?"})).await;
    let payload = output.payload.expect("JSON").to_value().expect("JSON");
    payload["wait"].as_str().expect("a wait").to_owned()
}

async fn items<T: Send + 'static>(pager: Pager<T>) -> Result<Vec<T>, Error> {
    let mut stream = pager.into_stream();
    let mut all = Vec::new();
    while let Some(item) = bounded(stream.next()).await {
        all.push(item?);
    }
    Ok(all)
}

async fn all<T: Send + 'static>(pager: Pager<T>) -> Vec<T> {
    items(pager).await.expect("a listing")
}

fn value(output: &Output) -> Value {
    let payload = output.payload.as_ref().expect("JSON");
    payload.to_value().expect("JSON")
}

#[tokio::test]
async fn ready() {
    let env = shared().await;
    let anonymous = Client::new(&env.base_url, None).expect("a client");

    assert!(bounded(anonymous.ready()).await.expect("an answer"));
}

#[tokio::test]
async fn send_is_stored() {
    let env = shared().await;

    let outcome = send(&counter(env, &unique()), add_2(), SendOptions::default()).await;

    let SendOutcome::Stored(stored) = outcome.expect("stored") else {
        panic!("not stored");
    };
    let key = stored.idempotency_key().expect("a key");
    assert_eq!(Uuid::parse_str(key).expect("a UUID").get_version_num(), 4);
    assert!(stored.offset >= 0);
}

#[tokio::test]
async fn send_processed_is_accepted_with_a_seq() {
    let env = shared().await;
    let agent = counter(env, &unique());

    let outcome = send(&agent, add_2(), waiting(Wait::Processed)).await;

    let SendOutcome::Accepted(accepted) = outcome.expect("accepted") else {
        panic!("not accepted");
    };
    assert!(accepted.output.is_none());
    let records = all(agent.journal(PageOptions::default())).await;
    assert!(records.iter().any(|record| record.seq == accepted.seq));
}

#[tokio::test]
async fn send_with_wait_output_returns_the_output() {
    let env = shared().await;
    let id = unique();

    let output = output(&counter(env, &id), add_2()).await;

    assert_eq!(value(&output), json!({"value": 2}));
    assert_eq!(output.agent_id, id);
}

#[tokio::test]
async fn the_same_key_twice_is_a_duplicate() {
    let env = shared().await;
    let agent = counter(env, &unique());
    let keyed = || waiting(Wait::Processed).idempotency_key("key-1");

    let first = send(&agent, add_2(), keyed()).await.expect("sent");
    let second = send(&agent, add_2(), keyed()).await.expect("sent");

    assert!(matches!(first, SendOutcome::Accepted(_)), "{first:?}");
    let SendOutcome::Duplicate(second) = second else {
        panic!("{second:?}");
    };
    assert!(!second.after_retry);
    assert_eq!(second.idempotency_key(), Some("key-1"));
}

#[tokio::test]
async fn send_to_the_idle_type_is_pending() {
    let env = shared().await;
    let agent = client(env, &env.tokens.all).agent(&env.types.idle, &unique());
    let options = SendOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(Duration::from_millis(300));

    let outcome = send(&agent, add_2(), options).await.expect("sent");

    let SendOutcome::Pending(pending) = outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(pending.seq, None);
}

fn rejection(error: &Error) -> (&str, i64) {
    let Error::Api(api) = error else {
        panic!("{error:?}");
    };
    let ApiErrorKind::Rejected { reason, offset, .. } = &api.kind else {
        panic!("{error:?}");
    };
    (reason, *offset)
}

#[tokio::test]
async fn a_rejection_is_an_error_with_its_reason() {
    let env = shared().await;
    let agent = clerk(env);

    // Not a command of the clerk (tests/send.rs: rejected_command_is_422_with_its_reason).
    let refused = send(&agent, json!({"Nope": 1}), waiting(Wait::Processed)).await;
    let refused = refused.expect_err("rejected");

    assert_eq!(refused.status(), Some(422));
    assert!(!refused.maybe_stored());
    assert!(refused.idempotency_key().is_some());
    let (reason, offset) = rejection(&refused);
    assert_eq!(reason, "decode_failed");
    assert!(offset >= 0);

    // A reply the agent refuses.
    let wait = asked(&agent).await;
    let options = ReplyOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(LONG);
    let refused = bounded(agent.reply(&wait, json!("no"), options)).await;
    assert_eq!(rejection(&refused.expect_err("rejected")).0, "agent");
}

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let mut group = [0; 3];
        group[..chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes([0, group[0], group[1], group[2]]);
        for i in 0..4 {
            if i <= chunk.len() {
                text.push(char::from(ALPHABET[(bits >> (18 - 6 * i)) as usize & 63]));
            } else {
                text.push('=');
            }
        }
    }
    text
}

#[tokio::test]
async fn a_bytes_payload_comes_back_as_base64_in_the_journal() {
    let env = shared().await;
    // A command of the counter that is not valid JSON as a whole: the byte that
    // is not UTF-8 is in a field the counter skips. So the agent accepts it, and
    // the journal can only show it as base64.
    let payload = b"{\"Add\":{\"amount\":2,\"note\":\"\xff\"}}".to_vec();
    let agent = counter(env, &unique());

    let outcome = bounded(agent.send(payload.clone(), waiting(Wait::Output))).await;

    let SendOutcome::Accepted(accepted) = outcome.expect("accepted") else {
        panic!("not accepted");
    };
    assert_eq!(value(&accepted.output.expect("out")), json!({"value": 2}));
    let records = all(agent.journal(PageOptions::default())).await;
    let received: Vec<_> = records
        .iter()
        .filter(|record| record.kind == "InputReceived")
        .collect();
    assert_eq!(received.len(), 1);
    assert!(received[0].payload.is_none());
    assert_eq!(received[0].payload_base64, Some(base64(&payload)));
}

#[tokio::test]
async fn a_reply_is_accepted_and_emits() {
    let env = shared().await;
    let agent = clerk(env);
    let wait = asked(&agent).await;
    let options = ReplyOptions::default()
        .wait(Wait::Output)
        .wait_timeout(LONG);

    let outcome = bounded(agent.reply(&wait, json!("yes"), options)).await;

    let SendOutcome::Accepted(accepted) = outcome.expect("accepted") else {
        panic!("not accepted");
    };
    let output = accepted.output.expect("an output");
    assert_eq!(value(&output), json!({"answered": "yes"}));
}

#[tokio::test]
async fn a_reply_to_a_closed_wait_is_wait_not_open() {
    let env = shared().await;
    let agent = clerk(env);
    let wait = asked(&agent).await;
    let options = || {
        ReplyOptions::default()
            .wait(Wait::Processed)
            .wait_timeout(LONG)
    };
    let first = bounded(agent.reply(&wait, json!("yes"), options())).await;
    first.expect("accepted");

    let second = bounded(agent.reply(&wait, json!("yes"), options())).await;

    let Error::Api(api) = second.expect_err("closed") else {
        panic!("not an API error");
    };
    assert_eq!(api.status, 409);
    assert_eq!(api.kind, ApiErrorKind::WaitNotOpen { after_retry: false });
}

/// The dead letter at `outcome`'s place, which may take a moment.
async fn dead_letter_of(kind: &AgentType, outcome: &SendOutcome) -> DeadLetter {
    let found = async {
        loop {
            let letters = all(kind.dead(PageOptions::default().limit(1))).await;
            let letter = letters.into_iter().find(|letter| {
                (letter.partition, letter.offset) == (outcome.partition(), outcome.offset())
            });
            if let Some(letter) = letter {
                break letter;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    bounded(found).await
}

/// Makes and erases a sealed agent's data.
async fn erased(agent: &Agent) {
    send(agent, add_2(), waiting(Wait::Processed))
        .await
        .expect("accepted");
    let options = EraseOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(LONG);
    let erased = bounded(agent.erase(options)).await.expect("erased");
    assert!(matches!(erased, SendOutcome::Accepted(_)), "{erased:?}");
    assert_eq!(erased.idempotency_key(), None);
}

#[tokio::test]
async fn after_an_erase_a_send_is_pending_and_dead_lettered() {
    let env = shared().await;
    let (agent, kind) = sealed(env);
    erased(&agent).await;
    let options = SendOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(Duration::from_secs(3));

    let later = send(&agent, add_2(), options).await.expect("stored");

    let SendOutcome::Pending(pending) = &later else {
        panic!("{later:?}");
    };
    assert_eq!(pending.seq, None);
    let letter = dead_letter_of(&kind, &later).await;
    assert!(!letter.reason.is_empty());
}

#[tokio::test]
async fn dead_letters_are_listed_page_by_page() {
    let env = shared().await;
    let (agent, kind) = sealed(env);
    erased(&agent).await;

    for _ in 0..2 {
        let sent = send(&agent, add_2(), SendOptions::default()).await;
        dead_letter_of(&kind, &sent.expect("stored")).await;
    }
}

#[tokio::test]
async fn regenerate_on_a_type_without_a_view_is_rejected() {
    let env = shared().await;
    let agent = counter(env, &unique());
    send(&agent, add_2(), waiting(Wait::Processed))
        .await
        .expect("accepted");
    let options = RegenerateOptions::default()
        .wait(Wait::Processed)
        .wait_timeout(LONG);

    // The counter has no conversation policy, so no generator.
    let refused = bounded(agent.regenerate(options)).await;
    let refused = refused.expect_err("rejected");

    assert_eq!(rejection(&refused).0, "unknown_generator");
    assert_eq!(refused.idempotency_key(), None);

    // A named one is sent along.
    let named = RegenerateOptions::default()
        .generator("no such generator")
        .wait(Wait::Processed)
        .wait_timeout(LONG);
    let refused = bounded(agent.regenerate(named)).await;
    assert_eq!(
        rejection(&refused.expect_err("rejected")).0,
        "unknown_generator"
    );
}

#[tokio::test]
async fn the_outputs_pager_reads_to_the_end_in_seq_order() {
    let env = shared().await;
    let agent = counter(env, &unique());
    for _ in 0..7 {
        output(&agent, add_2()).await;
    }

    let found = all(agent.outputs(PageOptions::default().limit(2))).await;
    let mut pager = agent.outputs(PageOptions::default().limit(2));
    let mut paged = Vec::new();
    let mut more = Vec::new();
    while let Some(page) = bounded(pager.next_page()).await.expect("a page") {
        assert!(page.items.len() <= 2);
        assert_eq!(pager.cursor(), Some(page.next.as_str()));
        more.push(page.more);
        paged.extend(page.items);
    }

    let values: Vec<Value> = found.iter().map(|o| value(o)["value"].clone()).collect();
    assert_eq!(values, [2, 4, 6, 8, 10, 12, 14].map(Value::from));
    assert!(found.is_sorted_by_key(|o| o.seq));
    // The stream stays at its end.
    let mut stream = agent.outputs(PageOptions::default()).into_stream();
    for _ in 0..7 {
        bounded(stream.next())
            .await
            .expect("an item")
            .expect("an output");
    }
    assert!(bounded(stream.next()).await.is_none());
    assert!(bounded(stream.next()).await.is_none());
    assert_eq!(found, paged);
    assert_eq!(more.pop(), Some(false));
    assert!(more.iter().all(|more| *more));
    // It stays at its end, and keeps the cursor.
    assert!(bounded(pager.next_page()).await.expect("none").is_none());
    assert!(pager.cursor().is_some());
}

#[tokio::test]
async fn a_pagers_cursor_resumes_after_more_false() {
    let env = shared().await;
    let agent = counter(env, &unique());
    output(&agent, add_2()).await;
    let mut pager = agent.outputs(PageOptions::default());
    assert_eq!(pager.cursor(), None);
    let page = bounded(pager.next_page()).await.expect("a page");
    assert_eq!(page.expect("a page").items.len(), 1);
    let cursor = pager.cursor().expect("a cursor").to_owned();

    output(&agent, add_2()).await;

    let mut later = agent.outputs(PageOptions::default().cursor(&cursor));
    assert_eq!(later.cursor(), Some(cursor.as_str()));
    let page = bounded(later.next_page()).await.expect("a page");
    let values: Vec<Value> = page.expect("a page").items.iter().map(value).collect();
    assert_eq!(values, [json!({"value": 4})]);
    assert_ne!(later.cursor(), Some(cursor.as_str()));
}

#[tokio::test]
async fn the_journal_pager() {
    let env = shared().await;
    let agent = counter(env, &unique());
    for _ in 0..3 {
        output(&agent, add_2()).await;
    }

    let records = all(agent.journal(PageOptions::default().limit(2))).await;

    assert_eq!(records, all(agent.journal(PageOptions::default())).await);
    assert!(records.len() >= 9);
    let first = records[0].seq;
    assert!(
        (first..)
            .zip(&records)
            .all(|(seq, record)| record.seq == seq)
    );
    let received = records.iter().filter(|r| r.kind == "InputReceived");
    assert_eq!(received.count(), 3);
}

#[tokio::test]
async fn owners() {
    let env = shared().await;
    let kind = client(env, &env.tokens.all).agent_type(&env.types.counter);

    // A ready gateway does not say that the node has announced itself yet.
    let announced = async {
        loop {
            let owners = bounded(kind.owners()).await.expect("owners");
            if !owners.owners.is_empty() {
                break owners;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    let owners = bounded(announced).await;

    assert_eq!(owners.partitions, 4);
    assert!(owners.owners.iter().all(|o| o.node_id == "sdk-env-node"));
}

#[tokio::test]
async fn an_id_with_reserved_and_non_ascii_characters_reaches_the_same_agent() {
    let env = shared().await;
    let id = format!("acct/1 ż?#%2F!'()*+&=;:@,/..{}", unique());
    let agent = counter(env, &id);
    output(&agent, add_2()).await;
    output(&agent, add_2()).await;

    let found = all(agent.outputs(PageOptions::default())).await;

    let found: Vec<(&str, Value)> = found
        .iter()
        .map(|o| (o.agent_id.as_str(), value(o)["value"].clone()))
        .collect();
    assert_eq!(found, [(id.as_str(), json!(2)), (id.as_str(), json!(4))]);
}

#[tokio::test]
async fn the_ids_of_dots_are_refused() {
    let env = shared().await;
    let client = client(env, &env.tokens.all);

    for id in [".", ".."] {
        let agent = client.agent(&env.types.idle, id);
        let refused = send(&agent, add_2(), SendOptions::default()).await;
        assert!(matches!(refused, Err(Error::Invalid(_))), "{refused:?}");
    }
}

#[tokio::test]
async fn no_token_is_unauthorized() {
    let env = shared().await;
    let agent = Client::new(&env.base_url, None)
        .expect("a client")
        .agent(&env.types.counter, &unique());

    let sent = send(&agent, add_2(), SendOptions::default()).await;
    let listed = items(agent.outputs(PageOptions::default())).await;

    assert_eq!(sent.expect_err("refused").status(), Some(401));
    assert_eq!(listed.expect_err("refused").status(), Some(401));
    // The stream of a listing ends after its error.
    let mut stream = agent.outputs(PageOptions::default()).into_stream();
    assert!(bounded(stream.next()).await.expect("an item").is_err());
    assert!(bounded(stream.next()).await.is_none());
}

fn kind_of<T: std::fmt::Debug>(result: Result<T, Error>) -> ApiErrorKind {
    match result {
        Err(Error::Api(api)) => api.kind,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_sender_token_cannot_read() {
    let env = shared().await;
    let agent = client(env, &env.tokens.sender).agent(&env.types.counter, &unique());

    let listed = items(agent.outputs(PageOptions::default())).await;
    assert_eq!(kind_of(listed), ApiErrorKind::Forbidden);

    let reader = client(env, &env.tokens.reader).agent(&env.types.counter, &unique());
    let sent = send(&reader, add_2(), SendOptions::default()).await;
    assert_eq!(kind_of(sent), ApiErrorKind::Forbidden);
}

#[tokio::test]
async fn a_token_of_another_type_is_forbidden() {
    let env = shared().await;
    // tests/send.rs, role_and_type_checks_on_every_write_route: 403, for a type
    // it is not of, served or not.
    let elsewhere = client(env, &env.tokens.elsewhere);

    for name in [env.types.counter.as_str(), "nothing"] {
        let agent = elsewhere.agent(name, &unique());
        let sent = send(&agent, add_2(), SendOptions::default()).await;
        assert_eq!(kind_of(sent), ApiErrorKind::Forbidden);
        let owners = bounded(elsewhere.agent_type(name).owners()).await;
        assert_eq!(kind_of(owners), ApiErrorKind::Forbidden);
    }
}

#[tokio::test]
async fn an_unknown_type_is_not_found() {
    let env = shared().await;
    let client = client(env, &env.tokens.all);

    let agent = client.agent("nothing", &unique());
    let sent = send(&agent, add_2(), SendOptions::default()).await;
    assert_eq!(kind_of(sent), ApiErrorKind::NotFound);
    let owners = bounded(client.agent_type("nothing").owners()).await;
    assert_eq!(kind_of(owners), ApiErrorKind::NotFound);
}

#[tokio::test]
async fn an_oversized_body_is_payload_too_large() {
    let env = shared().await;
    // One byte over the backend's record limit less the gateway's headroom, as
    // in tests/send.rs: body_over_the_limit_is_413_and_nothing_is_stored. Far
    // over it, the gateway closes the connection while the body is still being
    // written, and the 413 can be lost.
    let postgres = std::env::var("TRUSO_TEST_STORAGE").as_deref() == Ok("postgres");
    let limit = if postgres {
        16 * 1024 * 1024
    } else {
        1_000_000
    } - 4_096;
    let agent = counter(env, &unique());

    let refused = bounded(agent.send(vec![0; limit + 1], SendOptions::default())).await;

    let refused = refused.expect_err("refused");
    assert_eq!(
        (refused.status(), refused.maybe_stored()),
        (Some(413), false)
    );
}

#[tokio::test]
async fn a_lost_answer_is_retried_with_the_same_key_and_applied_once() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let id = unique();
    let through = Client::new(&tap.url, Some(&env.tokens.all))
        .expect("a client")
        .agent(&env.types.counter, &id);
    tap.lose_next_answers(1);

    let outcome = send(&through, add_2(), waiting(Wait::Processed)).await;

    let SendOutcome::Duplicate(duplicate) = outcome.expect("sent") else {
        panic!("not a duplicate");
    };
    assert!(duplicate.after_retry);
    assert_eq!(tap.requests(), 2);
    let outputs = all(counter(env, &id).outputs(PageOptions::default())).await;
    assert_eq!(outputs.len(), 1);
}

#[tokio::test]
async fn an_order_whose_answer_is_lost_is_not_repeated() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let through = Client::new(&tap.url, Some(&env.tokens.all)).expect("a client");
    let agent = through.agent(&env.types.sealed, &unique());
    // So that the connection is one that is used again.
    bounded(through.agent_type(&env.types.sealed).owners())
        .await
        .expect("owners");
    tap.lose_next_answers(1);

    let lost = bounded(agent.erase(EraseOptions::default())).await;

    let lost = lost.expect_err("no answer");
    assert!(matches!(lost, Error::Transport(_)), "{lost:?}");
    assert!(lost.maybe_stored());
    assert_eq!(lost.idempotency_key(), None);
    assert_eq!(tap.requests(), 2);
}

#[tokio::test]
async fn an_attempt_that_takes_too_long_is_a_timeout_and_is_retried() {
    let env = shared().await;
    let tap = Tap::start(&env.base_url).await;
    let through = Client::builder(&tap.url)
        .token(&env.tokens.all)
        .timeout(Duration::from_millis(100))
        .build()
        .expect("a client");
    let agent = through.agent(&env.types.counter, &unique());
    tap.cut();

    let silent = send(&agent, add_2(), SendOptions::default()).await;

    let silent = silent.expect_err("no answer");
    let Error::Transport(transport) = &silent else {
        panic!("{silent:?}");
    };
    assert_eq!(transport.kind, TransportKind::Timeout);
    assert!(silent.maybe_stored());
    assert!(silent.idempotency_key().is_some());
    assert_eq!((tap.connections(), tap.requests()), (4, 0));

    tap.restore();
    let patient = Client::new(&tap.url, Some(&env.tokens.all)).expect("a client");
    assert!(bounded(patient.ready()).await.expect("an answer"));
    // The requests of the attempts given up may arrive late too: that they can
    // is why the send may have been stored.
    assert!(tap.requests() >= 1);
}

#[tokio::test]
async fn a_redirect_is_not_followed_and_its_location_is_not_kept() {
    let (listener, address) = listen().await;
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await;
            counted.fetch_add(1, Ordering::SeqCst);
            let answer = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{address}/SENTINEL\r\n\
                 Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    let client = Client::new(&format!("http://{address}"), Some("token")).expect("a client");

    let refused = send(&client.agent("t", "a"), add_2(), SendOptions::default()).await;

    let refused = refused.expect_err("a redirect");
    assert!(matches!(refused, Error::Unexpected(_)), "{refused:?}");
    assert_eq!(refused.status(), Some(307));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    assert!(!format!("{refused} {refused:?} {refused:#?}").contains("SENTINEL"));
    server.abort();
}

/// What stops parts of the environment, so it has one of its own; one test, so
/// that there is one such environment.
#[tokio::test]
async fn a_gateway_or_a_node_that_is_away() {
    let mut env = Env::start(&[]).await;
    let info = env.info.clone();
    let tap = Tap::start(&info.base_url).await;
    let through = |max_retries| {
        Client::builder(&tap.url)
            .token(&info.tokens.all)
            .max_retries(max_retries)
            .build()
            .expect("a client")
    };

    // While the node is stopped, a command is stored and not processed.
    let stopped = counter(&info, &unique());
    env.stop_node().await;
    let outcome = send(&stopped, add_2(), SendOptions::default()).await;
    assert!(matches!(outcome, Ok(SendOutcome::Stored(_))), "{outcome:?}");
    assert!(
        all(stopped.outputs(PageOptions::default()))
            .await
            .is_empty()
    );
    env.start_node().await;
    let processed = async {
        while all(stopped.outputs(PageOptions::default()))
            .await
            .is_empty()
        {
            sleep(Duration::from_millis(100)).await;
        }
    };
    bounded(processed).await;

    env.stop_gateway().await;

    // A send is retried until the gateway is back.
    let patient = Client::builder(&info.base_url)
        .token(&info.tokens.all)
        .max_retries(1_000)
        .build()
        .expect("a client");
    let agent = patient.agent(&info.types.counter, &unique());
    let sending = tokio::spawn(async move { agent.send(add_2(), SendOptions::default()).await });

    // A refused connection on erase is not retried, and may have been stored.
    let direct = client(&info, &info.tokens.all);
    let refused = direct.agent(&info.types.sealed, &unique());
    let refused = bounded(refused.erase(EraseOptions::default())).await;
    let refused = refused.expect_err("no gateway");
    assert!(refused.is_connect(), "{refused:?}");
    assert!(refused.maybe_stored());
    assert_eq!(refused.idempotency_key(), None);
    assert!(!bounded(direct.ready()).await.expect("false"));

    // One attempt of the erase, one of `ready`, one of a send without retries.
    let once = through(0);
    let erase = once.agent(&info.types.sealed, &unique());
    bounded(erase.erase(EraseOptions::default()))
        .await
        .expect_err("no gateway");
    assert_eq!(tap.connections(), 1);
    assert!(!bounded(once.ready()).await.expect("false"));
    assert_eq!(tap.connections(), 2);
    let again = once.agent(&info.types.counter, &unique());
    let failed = send(&again, add_2(), SendOptions::default()).await;
    let failed = failed.expect_err("no gateway");
    assert_eq!(tap.connections(), 3);
    assert!(!sending.is_finished());

    env.start_gateway().await;

    let outcome = bounded(sending).await.expect("no panic").expect("stored");
    assert!(matches!(outcome, SendOutcome::Stored(_)), "{outcome:?}");

    // Sent again with the key of the failure, it is one command.
    let again = client(&info, &info.tokens.all).agent(&info.types.counter, &unique());
    let key = failed.idempotency_key().expect("a key");
    let keyed = || waiting(Wait::Processed).idempotency_key(key);
    let first = send(&again, add_2(), keyed()).await.expect("accepted");
    let second = send(&again, add_2(), keyed()).await.expect("duplicate");
    assert!(matches!(first, SendOutcome::Accepted(_)), "{first:?}");
    assert!(matches!(second, SendOutcome::Duplicate(_)), "{second:?}");
}
