//! The write routes, through HTTP, with a real node on the storage of
//! `TRUSO_TEST_STORAGE`.

use std::io;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::time::timeout;
use truso_core::Kind;
use truso_storage::{CommandRecord, headers, partition_for};
use truso_testkit::StorageFixture;

mod support;
use support::{ALL_ROLES, Answer, Gw, PARTITIONS, Runs, T, Token, fixture, journal};

/// An `Add` command for the counter.
const ADD_2: &str = r#"{"Add":{"amount":2}}"#;
const JSON: (&str, &[u8]) = ("content-type", b"application/json");
const RAW: (&str, &[u8]) = ("content-type", b"application/octet-stream");
/// Queries of waits that must not time out, on a loaded machine neither.
const PROCESSED: &str = "wait=processed&timeout_ms=120000";
const OUTPUT: &str = "wait=output&timeout_ms=120000";

/// `rest` below agent `id` of type `name`.
fn at(name: &str, id: &str, rest: &str) -> String {
    format!("/v1/types/{name}/agents/{id}/{rest}")
}

/// A gateway serving one new agent type to the token `app`, which may do
/// everything.
async fn one(prefix: &str, runs: Runs) -> (&'static StorageFixture, String, Gw) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let app = Token {
        name: "app",
        roles: ALL_ROLES,
        types: &["*"],
    };
    let gw = Gw::start(f, &[(&name, runs)], &[app]).await;
    (f, name, gw)
}

/// Sends `body` as JSON to agent `id`, with `Idempotency-Key: key` unless
/// `key` is empty.
async fn send(gw: &Gw, name: &str, id: &str, query: &str, key: &str, body: &str) -> Answer {
    let mut headers = vec![JSON];
    if !key.is_empty() {
        headers.push(("idempotency-key", key.as_bytes()));
    }
    let path = at(name, id, &format!("commands?{query}"));
    gw.post(&path, "app", &headers, body).await
}

/// Every command stored for the agent type, in all partitions.
async fn commands(f: &StorageFixture, name: &str) -> Vec<CommandRecord> {
    let reader = f.storage().reader();
    let mut all = Vec::new();
    for p in 0..PARTITIONS {
        let read = timeout(T, reader.read_commands(name, p)).await;
        all.extend(read.unwrap().unwrap().into_iter().map(|r| r.unwrap()));
    }
    all
}

/// The names of the fields of `answer`, sorted.
fn fields(answer: &Answer) -> Vec<&str> {
    let mut names: Vec<_> = answer.body.as_object().expect("an object").keys().collect();
    names.sort();
    names.into_iter().map(String::as_str).collect()
}

/// Asserts that `answer` is the fixed error body with `code`.
fn assert_error(answer: &Answer, status: u16, code: &str) {
    assert_eq!(answer.status, status, "{answer:?}");
    assert_eq!(fields(answer), ["error"]);
    assert_error_object(answer, code);
}

fn assert_error_object(answer: &Answer, code: &str) {
    let error = answer.body["error"].as_object().expect("an error object");
    assert_eq!(error["code"], code, "{answer:?}");
    assert!(error["message"].is_string());
    assert_eq!(error.len(), 2);
}

/// Asserts the answer to a rejected command.
fn assert_rejected(answer: &Answer, status: u16, code: &str, reason: &str) {
    assert_eq!(answer.status, status, "{answer:?}");
    let expected = ["error", "offset", "partition", "reason", "status"];
    assert_eq!(fields(answer), expected);
    assert_eq!(answer.body["status"], "rejected");
    assert_eq!(answer.body["reason"], reason);
    assert_error_object(answer, code);
}

fn assert_accepted(answer: &Answer) -> u64 {
    assert_eq!(answer.status, 200, "{answer:?}");
    assert_eq!(answer.body["status"], "accepted");
    answer.body["seq"].as_u64().expect("a seq")
}

#[tokio::test]
async fn stored_answers_202_with_partition_and_offset() {
    let (f, name, gw) = one("gw-stored", Runs::Nothing).await;
    let partition = partition_for("a", PARTITIONS);
    for (offset, query) in ["", "wait=stored"].into_iter().enumerate() {
        let answer = send(&gw, &name, "a", query, "key-1", ADD_2).await;
        assert_eq!(answer.status, 202);
        let expected = json!({"status": "stored", "partition": partition, "offset": offset});
        assert_eq!(answer.body, expected);
    }
    let stored = commands(f, &name).await;
    assert_eq!(stored.len(), 2);
    for (offset, record) in stored.iter().enumerate() {
        assert_eq!(
            (record.partition, record.offset),
            (partition, offset as i64)
        );
        assert_eq!(record.agent_id, "a");
        assert_eq!(record.payload, ADD_2.as_bytes());
        // Nothing else of the request.
        let mut headers = record.headers.clone();
        headers.sort();
        let expected = [
            (headers::CODEC.to_owned(), b"json".to_vec()),
            (headers::COMMAND_ID.to_owned(), b"key-1".to_vec()),
        ];
        assert_eq!(headers, expected);
    }
    gw.stop().await;
}

#[tokio::test]
async fn processed_answers_accepted_with_the_seq_in_the_journal() {
    let (f, name, gw) = one("gw-processed", Runs::Counter).await;
    // An id that needs escaping in a path.
    let (id, escaped) = ("acct/1 ż", "acct%2F1%20%C5%BC");
    for _ in 0..2 {
        let answer = send(&gw, &name, escaped, PROCESSED, "", ADD_2).await;
        let seq = assert_accepted(&answer);
        assert_eq!(fields(&answer), ["offset", "partition", "seq", "status"]);
        assert_eq!(answer.body["partition"], partition_for(id, PARTITIONS));
        let records = journal(f, &name, id).await;
        let record = records.iter().find(|env| env.seq == seq).unwrap();
        assert_eq!(record.kind(), Kind::InputReceived);
        let cause = record.cause.as_ref().unwrap();
        assert_eq!(answer.body["partition"], cause.partition);
        assert_eq!(answer.body["offset"], cause.offset);
    }
    gw.stop().await;
}

#[tokio::test]
async fn output_wait_returns_the_agents_next_output() {
    let (_, name, gw) = one("gw-output", Runs::Counter).await;
    for value in [2, 4] {
        // Another agent's outputs are not it.
        assert_accepted(&send(&gw, &name, "b", PROCESSED, "", ADD_2).await);
        let answer = send(&gw, &name, "a", OUTPUT, "", ADD_2).await;
        let seq = assert_accepted(&answer);
        let output = &answer.body["output"];
        assert!(output["offset"].is_i64(), "{answer:?}");
        let expected = json!({
            "agent_id": "a",
            "seq": seq + 2,
            "codec": "json",
            "partition": partition_for("a", PARTITIONS),
            "offset": output["offset"],
            "payload": {"value": value},
        });
        assert_eq!(*output, expected);
    }
    gw.stop().await;
}

#[tokio::test]
async fn retry_of_an_accepted_command_is_a_duplicate() {
    let (_, name, gw) = one("gw-retry", Runs::Counter).await;
    assert_accepted(&send(&gw, &name, "a", PROCESSED, "key-1", ADD_2).await);
    let retry = send(&gw, &name, "a", PROCESSED, "key-1", ADD_2).await;
    assert_eq!(retry.status, 200);
    assert_eq!(retry.body["status"], "duplicate");
    assert_eq!(fields(&retry), ["offset", "partition", "status"]);
    let next = send(&gw, &name, "a", OUTPUT, "key-2", ADD_2).await;
    assert_eq!(next.body["output"]["payload"], json!({"value": 4}));
    gw.stop().await;
}

#[tokio::test]
async fn duplicate_on_output_wait_carries_no_output() {
    let (_, name, gw) = one("gw-dup-output", Runs::Counter).await;
    let first = send(&gw, &name, "a", OUTPUT, "key-1", ADD_2).await;
    assert!(first.body["output"].is_object(), "{first:?}");
    let asked = Instant::now();
    let retry = send(&gw, &name, "a", OUTPUT, "key-1", ADD_2).await;
    assert_eq!(
        (retry.status, &retry.body["status"]),
        (200, &json!("duplicate"))
    );
    assert_eq!(fields(&retry), ["offset", "partition", "status"]);
    // It did not wait for one.
    assert!(asked.elapsed().as_secs() < 60);
    gw.stop().await;
}

#[tokio::test]
async fn rejected_command_is_422_with_its_reason() {
    let (_, name, gw) = one("gw-rejected", Runs::Counter).await;
    for query in [PROCESSED, OUTPUT] {
        let answer = send(&gw, &name, "a", query, "", r#"{"Nope":1}"#).await;
        assert_rejected(&answer, 422, "rejected", "decode_failed");
    }
    gw.stop().await;
}

#[tokio::test]
async fn retry_of_a_rejected_command_is_evaluated_again() {
    let (_, name, gw) = one("gw-retry-rejected", Runs::Counter).await;
    for _ in 0..2 {
        let answer = send(&gw, &name, "a", PROCESSED, "key-1", r#"{"Nope":1}"#).await;
        assert_rejected(&answer, 422, "rejected", "decode_failed");
    }
    assert_accepted(&send(&gw, &name, "a", PROCESSED, "key-1", ADD_2).await);
    gw.stop().await;
}

#[tokio::test]
async fn timeout_answers_pending() {
    let (f, name, gw) = one("gw-pending", Runs::Nothing).await;
    for wait in ["processed", "output"] {
        let query = format!("wait={wait}&timeout_ms=300");
        let answer = send(&gw, &name, "a", &query, "", ADD_2).await;
        assert_eq!(answer.status, 202);
        assert_eq!(answer.body["status"], "pending");
        assert_eq!(fields(&answer), ["offset", "partition", "status"]);
    }
    assert_eq!(commands(f, &name).await.len(), 2);
    gw.stop().await;
}

#[tokio::test]
async fn output_timeout_answers_pending_with_the_seq() {
    let (f, name, gw) = one("gw-no-output", Runs::Clerk).await;
    // The node is up once this is answered.
    assert_accepted(&send(&gw, &name, "a", PROCESSED, "", r#""Hush""#).await);
    let query = "wait=output&timeout_ms=5000";
    let answer = send(&gw, &name, "a", query, "", r#""Hush""#).await;
    assert_eq!(answer.status, 202, "{answer:?}");
    assert_eq!(answer.body["status"], "pending");
    assert_eq!(fields(&answer), ["offset", "partition", "seq", "status"]);
    let last = journal(f, &name, "a").await.pop().unwrap();
    assert_eq!(answer.body["seq"], last.seq);
    gw.stop().await;
}

#[tokio::test]
async fn timeout_above_the_maximum_is_400() {
    let (f, name, gw) = one("gw-query", Runs::Nothing).await;
    let bad = [
        "timeout_ms=120001",
        "wait=processed&timeout_ms=120001",
        "timeout_ms=0",
        "timeout_ms=-1",
        "timeout_ms=",
        "timeout_ms=1s",
        "timeout_ms=99999999999999999999999",
        "wait=done",
        "wait=",
        "wait=stored&wait=processed",
        "timeout=5",
        // Of the regenerate route only.
        "generator=other",
    ];
    for query in bad {
        let answer = send(&gw, &name, "a", query, "", ADD_2).await;
        assert_error(&answer, 400, "bad_request");
    }
    assert!(commands(f, &name).await.is_empty());
    let answer = send(&gw, &name, "a", "timeout_ms=120000", "", ADD_2).await;
    assert_eq!(answer.status, 202);
    gw.stop().await;
}

#[tokio::test]
async fn reply_closes_the_wait_and_a_repeat_is_409_wait_not_open() {
    let (f, name, gw) = one("gw-reply", Runs::Clerk).await;
    let asked = send(&gw, &name, "a", OUTPUT, "", r#"{"Ask":"sure?"}"#).await;
    let wait = asked.body["output"]["payload"]["wait"].as_str();
    let wait = wait.expect("a wait id").to_owned();
    let path = |query: &str| at(&name, "a", &format!("waits/{wait}/reply?{query}"));
    let key: (&str, &[u8]) = ("idempotency-key", b"reply-1");

    // Not JSON: nothing is sent.
    for body in ["", "{", "yes"] {
        let answer = gw.post(&path(""), "app", &[JSON], body).await;
        assert_error(&answer, 400, "bad_request");
    }
    let answer = gw.post(&path(""), "app", &[RAW], r#""yes""#).await;
    assert_error(&answer, 400, "bad_request");
    // One the agent refuses leaves the wait open.
    let answer = gw.post(&path(PROCESSED), "app", &[JSON], r#""no""#).await;
    assert_rejected(&answer, 422, "rejected", "agent");

    let answer = gw
        .post(&path(OUTPUT), "app", &[JSON, key], r#""yes""#)
        .await;
    assert_accepted(&answer);
    assert_eq!(answer.body["output"]["payload"], json!({"answered": "yes"}));
    let closed = journal(f, &name, "a").await;
    assert!(closed.iter().any(|env| env.kind() == Kind::WaitClosed));

    let answer = gw
        .post(&path(PROCESSED), "app", &[JSON, key], r#""yes""#)
        .await;
    assert_rejected(&answer, 409, "wait_not_open", "wait_not_open");

    // As the CLI's `reply` sends it, and the command id.
    let stored = commands(f, &name).await;
    assert_eq!(stored.len(), 4);
    let mut headers = stored[2].headers.clone();
    headers.sort();
    let expected = [
        (headers::COMMAND_ID.to_owned(), b"reply-1".to_vec()),
        (headers::KIND.to_owned(), b"human_input".to_vec()),
        (headers::WAIT_ID.to_owned(), wait.into_bytes()),
    ];
    assert_eq!(headers, expected);
    gw.stop().await;
}

#[tokio::test]
async fn erase_wait_processed_is_accepted_and_a_later_command_ends_pending() {
    let (f, name, gw) = one("gw-erase", Runs::EncryptedCounter).await;
    for (id, query) in [("a", PROCESSED), ("b", OUTPUT)] {
        assert_accepted(&send(&gw, &name, id, PROCESSED, "", ADD_2).await);
        let path = at(&name, id, &format!("erase?{query}"));
        let asked = Instant::now();
        let answer = gw.post(&path, "app", &[], "").await;
        let seq = assert_accepted(&answer);
        // Nothing is put out after an erase, so nothing is waited for.
        assert_eq!(fields(&answer), ["offset", "partition", "seq", "status"]);
        assert!(asked.elapsed().as_secs() < 60);
        let last = journal(f, &name, id).await.pop().unwrap();
        assert_eq!((last.kind(), last.seq), (Kind::Erased, seq));
    }
    let query = "wait=processed&timeout_ms=3000";
    let later = send(&gw, &name, "a", query, "", ADD_2).await;
    assert_eq!(
        (later.status, &later.body["status"]),
        (202, &json!("pending"))
    );
    gw.stop().await;
}

#[tokio::test]
async fn regenerate_twice_is_rejected_compaction_running() {
    let (f, name, gw) = one("gw-regenerate", Runs::Talker).await;
    let regenerate = async |query: &str| {
        let path = at(&name, "a", &format!("regenerate?{query}"));
        gw.post(&path, "app", &[], "").await
    };
    let answer = regenerate(PROCESSED).await;
    assert_rejected(&answer, 422, "rejected", "no_view");
    for _ in 0..3 {
        let answer = send(&gw, &name, "a", OUTPUT, "", r#""hello""#).await;
        assert_eq!(answer.body["output"]["payload"], "fine", "{answer:?}");
    }
    let records = journal(f, &name, "a").await;
    let views = records.iter().map(|env| env.kind());
    assert_eq!(views.filter(|k| *k == Kind::ContextViewUpdated).count(), 1);

    let answer = regenerate(&format!("{PROCESSED}&generator=other")).await;
    assert_rejected(&answer, 422, "rejected", "unknown_generator");
    // Its summary call never ends. No output is waited for: it causes none.
    let answer = regenerate(OUTPUT).await;
    assert_accepted(&answer);
    assert_eq!(fields(&answer), ["offset", "partition", "seq", "status"]);
    let answer = regenerate(&format!("{PROCESSED}&generator=rolling")).await;
    assert_rejected(&answer, 422, "rejected", "compaction_running");
    assert_error(&regenerate("generator=").await, 400, "bad_request");
    gw.stop().await;
}

#[tokio::test]
async fn idempotency_key_on_erase_or_regenerate_is_400() {
    let (f, name, gw) = one("gw-key-control", Runs::Nothing).await;
    for route in ["erase", "regenerate"] {
        let path = at(&name, "a", route);
        let key: (&str, &[u8]) = ("idempotency-key", b"key-1");
        let answer = gw.post(&path, "app", &[key], "").await;
        assert_error(&answer, 400, "bad_request");
        // Neither takes a body.
        let answer = gw.post(&path, "app", &[JSON], "{}").await;
        assert_error(&answer, 400, "bad_request");
    }
    assert!(commands(f, &name).await.is_empty());
    // Without either: the CLI's records.
    for route in ["erase", "regenerate", "regenerate?generator=other"] {
        let answer = gw.post(&at(&name, "a", route), "app", &[], "").await;
        assert_eq!(answer.status, 202);
        assert_eq!(answer.body["status"], "stored");
    }
    let stored = commands(f, &name).await;
    let control = |value: &str| (headers::CONTROL.to_owned(), value.as_bytes().to_vec());
    assert_eq!(stored[0].headers, [control("erase")]);
    assert_eq!(stored[1].headers, [control("regenerate")]);
    let generator = (headers::GENERATOR.to_owned(), b"other".to_vec());
    assert_eq!(stored[2].headers, [control("regenerate"), generator]);
    assert!(stored.iter().all(|record| record.payload.is_empty()));
    gw.stop().await;
}

#[tokio::test]
async fn client_truso_headers_are_refused_and_nothing_is_stored() {
    let (f, name, gw) = one("gw-headers", Runs::Nothing).await;
    // Each but for the header a request its route takes.
    let routes = [
        ("commands", ADD_2),
        ("waits/w/reply", ADD_2),
        ("erase", ""),
        ("regenerate", ""),
    ];
    for (route, body) in routes {
        for header in ["truso-control", "Truso-Kind", "truso-command-id", "TRUSO-X"] {
            let headers: [(&str, &[u8]); 2] = [JSON, (header, b"erase")];
            let answer = gw.post(&at(&name, "a", route), "app", &headers, body).await;
            assert_error(&answer, 400, "bad_request");
        }
    }
    assert!(commands(f, &name).await.is_empty());
    gw.stop().await;
}

#[tokio::test]
async fn bad_idempotency_keys_are_refused() {
    let (f, name, gw) = one("gw-bad-key", Runs::Nothing).await;
    let path = at(&name, "a", "commands");
    let long = [b'k'; 257];
    let bad: [&[u8]; 4] = [b"", &long, b"a\tb", "klucz-ż".as_bytes()];
    for key in bad {
        let headers = [JSON, ("idempotency-key", key)];
        let answer = gw.post(&path, "app", &headers, ADD_2).await;
        assert_error(&answer, 400, "bad_request");
    }
    let two: [(&str, &[u8]); 3] = [JSON, ("idempotency-key", b"a"), ("idempotency-key", b"b")];
    let answer = gw.post(&path, "app", &two, ADD_2).await;
    assert_error(&answer, 400, "bad_request");
    assert!(commands(f, &name).await.is_empty());
    let headers = [JSON, ("idempotency-key", &long[..256])];
    assert_eq!(gw.post(&path, "app", &headers, ADD_2).await.status, 202);
    gw.stop().await;
}

#[tokio::test]
async fn content_type_decides_what_a_command_may_hold() {
    let (f, name, gw) = one("gw-content-type", Runs::Nothing).await;
    let path = at(&name, "a", "commands");
    let bad: [&[(&str, &[u8])]; 5] = [
        &[],
        &[("content-type", b"text/plain")],
        &[("content-type", b"application/jsonx")],
        &[("content-type", b"application/\xff")],
        &[JSON, RAW],
    ];
    for headers in bad {
        let answer = gw.post(&path, "app", headers, ADD_2).await;
        assert_error(&answer, 400, "bad_request");
    }
    // Declared as JSON, but it is not.
    let answer = gw.post(&path, "app", &[JSON], "{not json").await;
    assert_error(&answer, 400, "bad_request");
    assert!(commands(f, &name).await.is_empty());
    let with_charset: (&str, &[u8]) = ("content-type", b"Application/JSON; charset=utf-8");
    let answer = gw.post(&path, "app", &[with_charset], ADD_2).await;
    assert_eq!(answer.status, 202);
    gw.stop().await;
}

#[tokio::test]
async fn body_over_the_limit_is_413_and_nothing_is_stored() {
    let (f, name, gw) = one("gw-large", Runs::Nothing).await;
    let limit = f.storage().max_record_bytes() - 4_096;
    for route in ["commands", "waits/w/reply", "erase"] {
        let answer = gw
            .post(
                &at(&name, "a", route),
                "app",
                &[JSON],
                vec![b'1'; limit + 1],
            )
            .await;
        assert_error(&answer, 413, "payload_too_large");
    }
    assert!(commands(f, &name).await.is_empty());
    let path = at(&name, "a", "commands");
    // The key counts too: storage refuses the record.
    let long = at(&name, &"a".repeat(5_000), "commands");
    let answer = gw.post(&long, "app", &[RAW], vec![b'1'; limit]).await;
    assert_error(&answer, 413, "payload_too_large");
    let answer = gw.post(&path, "app", &[RAW], vec![b'1'; limit]).await;
    assert_eq!(answer.status, 202, "{answer:?}");
    assert_eq!(commands(f, &name).await.len(), 1);
    gw.stop().await;
}

#[tokio::test]
async fn raw_body_round_trips_as_the_clis_raw() {
    let (f, name, gw) = one("gw-raw", Runs::Nothing).await;
    let body = b"{not json \x00\xff\n";
    let path = at(&name, "a", "commands");
    assert_eq!(gw.post(&path, "app", &[RAW], *body).await.status, 202);
    let stored = commands(f, &name).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].payload, body);
    // `truso send --raw` sets none.
    assert!(stored[0].headers.is_empty(), "{:?}", stored[0].headers);
    gw.stop().await;
}

#[tokio::test]
async fn bad_agent_id_is_400() {
    let (f, name, gw) = one("gw-bad-id", Runs::Nothing).await;
    for id in ["%00", "a%00b", "%FF"] {
        for route in ["commands", "waits/w/reply", "erase", "regenerate"] {
            let body = if route.starts_with(['e', 'r']) {
                ""
            } else {
                ADD_2
            };
            let answer = gw.post(&at(&name, id, route), "app", &[JSON], body).await;
            assert_error(&answer, 400, "bad_request");
        }
    }
    assert!(commands(f, &name).await.is_empty());
    gw.stop().await;
}

#[tokio::test]
async fn role_and_type_checks_on_every_write_route() {
    let f = fixture().await;
    let (name, other) = (f.unique_name("gw-roles"), f.unique_name("gw-roles-other"));
    let routes = [
        ("commands", "send", ADD_2),
        ("waits/w/reply", "reply", "1"),
        ("erase", "erase", ""),
        ("regenerate", "admin", ""),
    ];
    // Per route, a token with every other role.
    let without = routes.map(|(_, role, _)| {
        let others = ALL_ROLES.iter().copied().filter(|r| *r != role);
        (format!("no-{role}"), others.collect::<Vec<_>>())
    });
    let mut tokens = Vec::new();
    for ((_, role, _), (name, others)) in routes.iter().zip(&without) {
        tokens.push(Token {
            name,
            roles: others,
            types: &["*"],
        });
        tokens.push(Token {
            name: role,
            roles: std::slice::from_ref(role),
            types: &["*"],
        });
    }
    let only_other = [other.as_str()];
    tokens.push(Token {
        name: "elsewhere",
        roles: ALL_ROLES,
        types: &only_other,
    });
    let types = [(name.as_str(), Runs::Nothing), (&other, Runs::Nothing)];
    let gw = Gw::start(f, &types, &tokens).await;
    for ((route, role, body), (lacking, _)) in routes.iter().zip(&without) {
        let path = at(&name, "a", route);
        let post = async |path: &str, token: &str| gw.post(path, token, &[JSON], *body).await;
        assert_error(&post(&path, "nobody").await, 401, "unauthorized");
        assert_error(&post(&path, lacking).await, 403, "forbidden");
        assert_error(&post(&path, "elsewhere").await, 403, "forbidden");
        let unserved = at("nothing", "a", route);
        assert_error(&post(&unserved, "elsewhere").await, 403, "forbidden");
        assert_error(&post(&unserved, role).await, 404, "not_found");
        assert!(commands(f, &name).await.is_empty());
        // A known path with another method.
        assert_error(&gw.get(&path, role, &[]).await, 404, "not_found");
        // Exactly the one role is enough.
        let there = at(&other, "a", route);
        assert_eq!(post(&there, role).await.status, 202, "{route}");
    }
    assert_eq!(commands(f, &other).await.len(), routes.len());
    gw.stop().await;
}

#[tokio::test]
async fn encrypted_type_retry_is_a_duplicate() {
    let (_, name, gw) = one("gw-encrypted", Runs::EncryptedCounter).await;
    assert_accepted(&send(&gw, &name, "a", PROCESSED, "key-1", ADD_2).await);
    let retry = send(&gw, &name, "a", PROCESSED, "key-1", ADD_2).await;
    assert_eq!(
        (retry.status, &retry.body["status"]),
        (200, &json!("duplicate"))
    );
    let bad = send(&gw, &name, "a", PROCESSED, "", r#"{"Nope":1}"#).await;
    assert_rejected(&bad, 422, "rejected", "decode_failed");
    gw.stop().await;
}

/// What the whole test process logs: the gateway everything, others from
/// `INFO` on.
#[derive(Clone, Default)]
struct Logged(Arc<Mutex<Vec<u8>>>);

impl Logged {
    fn global() -> &'static Logged {
        use tracing_subscriber::filter::{LevelFilter, Targets};
        use tracing_subscriber::prelude::*;
        static GLOBAL: OnceLock<Logged> = OnceLock::new();
        GLOBAL.get_or_init(|| {
            let logged = Logged::default();
            let writer = logged.clone();
            let layer = tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(move || writer.clone());
            let filter = Targets::new()
                .with_default(LevelFilter::INFO)
                .with_target("truso_gateway", LevelFilter::TRACE);
            tracing_subscriber::registry()
                .with(layer)
                .with(filter)
                .init();
            logged
        })
    }

    /// What was logged so far, by every test of this process.
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl io::Write for Logged {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The client closes its connection while its request waits.
#[tokio::test]
async fn request_whose_client_disconnects_logs_one_line() {
    let logged = Logged::global();
    let (f, name, gw) = one("gw-gone", Runs::Nothing).await;
    let stored = async {
        while commands(f, &name).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let erase = at(&name, "a", &format!("erase?{PROCESSED}"));
    tokio::select! {
        answer = gw.post(&erase, "app", &[], "") => panic!("{answer:?}"),
        () = stored => {}
    }
    let of_type = |text: String| -> Vec<String> {
        let events = text.lines().filter(|line| line.contains(&name));
        let events = events.filter_map(|line| line.split_once("INFO truso_gateway::routes: "));
        events.map(|(_, event)| event.to_owned()).collect()
    };
    // The gateway still runs: it is the client that ends the wait.
    let started = Instant::now();
    while of_type(logged.text()).is_empty() && started.elapsed() < Duration::from_secs(20) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let line = format!(
        "write request token=\"app\" role=\"erase\" agent_type={name:?} \
         route=\"/v1/types/{{type}}/agents/{{id}}/erase\" status=disconnected"
    );
    assert_eq!(of_type(logged.text()), [line.as_str()]);
    gw.stop().await;
    assert_eq!(of_type(logged.text()), [line]);
}

#[tokio::test]
async fn mutating_requests_log_no_ids_or_payload() {
    let logged = Logged::global();
    let f = fixture().await;
    let name = f.unique_name("gw-logs");
    let types = [name.as_str()];
    let tokens = [
        Token {
            name: "log-app",
            roles: ALL_ROLES,
            types: &types,
        },
        Token {
            name: "log-reader",
            roles: &["read"],
            types: &types,
        },
    ];
    let gw = Gw::start(f, &[(&name, Runs::Clerk)], &tokens).await;
    let key: (&str, &[u8]) = ("idempotency-key", b"secret-key");
    let commands = at(&name, "secret-agent", &format!("commands?{PROCESSED}"));
    let ask = r#"{"Ask":"secret-payload"}"#;
    let first = gw.post(&commands, "log-app", &[JSON, key], ask).await;
    assert_accepted(&first);
    let retry = gw.post(&commands, "log-app", &[JSON, key], ask).await;
    assert_eq!(retry.body["status"], "duplicate");
    let reply = format!("waits/secret-wait/reply?{PROCESSED}");
    let reply = at(&name, "secret-agent", &reply);
    let answer = gw
        .post(&reply, "log-app", &[JSON, key], r#""secret-reply""#)
        .await;
    assert_eq!(answer.status, 409);
    let erase = at(&name, "secret-agent", "erase");
    assert_eq!(gw.post(&erase, "log-reader", &[], "").await.status, 403);
    assert_eq!(gw.post(&erase, "nobody", &[], "").await.status, 401);
    let refused: (&str, &[u8]) = ("truso-secret-header", b"secret-value");
    let regenerate = at(
        &name,
        "secret-agent",
        "regenerate?generator=secret-generator",
    );
    let answer = gw.post(&regenerate, "log-app", &[refused], "").await;
    assert_eq!(answer.status, 400);
    // A type that is not served is the client's text.
    let unserved = at("secret-type", "a", "erase");
    assert_eq!(gw.post(&unserved, "log-app", &[], "").await.status, 403);
    gw.stop().await;

    let text = logged.text();
    assert!(!text.contains("secret-"), "an id or a payload was logged");
    let mut after_prefix = text.split("truso_").skip(1);
    let is_token = |rest: &str| rest.bytes().take_while(u8::is_ascii_hexdigit).count() >= 64;
    assert!(!after_prefix.any(is_token), "a token was logged");
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(&name) || line.contains("log-app"))
        .filter_map(|line| line.split_once("INFO truso_gateway::routes: "))
        .map(|(_, event)| event)
        .collect();
    let route = "/v1/types/{type}/agents/{id}";
    let line = |token: &str, role: &str, name: &str, rest: &str, status: u16| {
        format!(
            "write request token={token:?} role={role:?} agent_type={name:?} \
             route=\"{route}/{rest}\" status={status}"
        )
    };
    let expected = [
        line("log-app", "send", &name, "commands", 200),
        line("log-app", "send", &name, "commands", 200),
        line("log-app", "reply", &name, "waits/{wait_id}/reply", 409),
        line("log-reader", "erase", &name, "erase", 403),
        line("-", "erase", &name, "erase", 401),
        line("log-app", "admin", &name, "regenerate", 400),
        line("log-app", "erase", "-", "erase", 403),
    ];
    assert_eq!(lines, expected);
}
