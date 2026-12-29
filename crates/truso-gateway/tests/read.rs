//! The read routes, through HTTP, with a real node on the storage of
//! `TRUSO_TEST_STORAGE`.
//!
//! What the CLI prints is compared through what it prints it from: the same
//! reads of the same storage. Its binary is not built for these tests.

use std::time::Duration;

use reqwest::{Method, Response};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};
use truso_core::envelope::BlobRef;
use truso_core::{Envelope, Kind};
use truso_gateway::GatewayConfig;
use truso_storage::{ConsumerEvent, DeadRecord, OutputMessage, headers, partition_for};
use truso_testkit::StorageFixture;

mod support;
use support::{ALL_ROLES, Answer, Gw, PARTITIONS, Runs, T, Token, fixture, journal};

const ADD_2: &str = r#"{"Add":{"amount":2}}"#;
const APP: Token<'static> = Token {
    name: "app",
    roles: ALL_ROLES,
    types: &["*"],
};
const EVENTS: (&str, &[u8]) = ("accept", b"text/event-stream");

/// `rest` below agent `id` of type `name`.
fn at(name: &str, id: &str, rest: &str) -> String {
    format!("/v1/types/{name}/agents/{id}/{rest}")
}

/// A gateway serving one new agent type to the token `app`, which may do
/// everything.
async fn one(prefix: &str, runs: Runs) -> (&'static StorageFixture, String, Gw) {
    one_with(prefix, runs, GatewayConfig::default()).await
}

async fn one_with(
    prefix: &str,
    runs: Runs,
    config: GatewayConfig,
) -> (&'static StorageFixture, String, Gw) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let gw = Gw::start_with(f, &[(&name, runs)], &[APP], config).await;
    (f, name, gw)
}

/// Sends a JSON command to agent `id` with command id `key`, unless empty,
/// and waits for `until`.
async fn send(gw: &Gw, name: &str, id: &str, until: &str, key: &str, body: &str) -> Value {
    let mut headers: Vec<(&str, &[u8])> = vec![("content-type", b"application/json")];
    if !key.is_empty() {
        headers.push(("idempotency-key", key.as_bytes()));
    }
    let path = format!("commands?wait={until}&timeout_ms=120000");
    let answer = gw.post(&at(name, id, &path), "app", &headers, body).await;
    assert_ne!(answer.status, 202, "{answer:?}");
    answer.body
}

/// Adds 2 to counter `id`; its output is delivered. Returns the output.
async fn add(gw: &Gw, name: &str, id: &str) -> Value {
    let answer = send(gw, name, id, "output", "", ADD_2).await;
    assert!(answer["output"].is_object(), "{answer}");
    answer["output"].clone()
}

/// Every page of the listing at `path`, `limit` items each, read to its end;
/// the items and the last cursor.
async fn pages(gw: &Gw, path: &str, limit: usize) -> (Vec<Value>, String) {
    let mut items = Vec::new();
    let mut cursor = String::new();
    loop {
        let answer = gw
            .get(&format!("{path}?limit={limit}{cursor}"), "app", &[])
            .await;
        assert_eq!(answer.status, 200, "{answer:?}");
        let page = answer.body.as_object().unwrap();
        assert_eq!(page.len(), 3, "{page:?}");
        let found = page["items"].as_array().unwrap();
        assert!(found.len() <= limit, "{} items", found.len());
        items.extend(found.iter().cloned());
        let next = page["next"].as_str().unwrap();
        if !page["more"].as_bool().unwrap() {
            return (items, next.to_owned());
        }
        cursor = format!("&cursor={next}");
    }
}

/// Asserts that `answer` is the fixed error body with `code`.
fn assert_error(answer: &Answer, status: u16, code: &str) {
    assert_eq!(answer.status, status, "{answer:?}");
    let error = answer.body["error"].as_object().expect("an error object");
    assert_eq!(error["code"], code, "{answer:?}");
    assert!(error["message"].is_string());
    assert_eq!(
        (answer.body.as_object().unwrap().len(), error.len()),
        (1, 2)
    );
}

/// What `truso outputs` prints for `agent`.
async fn listed_outputs(f: &StorageFixture, name: &str, agent: &str) -> Vec<OutputMessage> {
    let p = partition_for(agent, PARTITIONS);
    let mut outputs = f.storage().reader().read_outputs(name, p).await.unwrap();
    outputs.retain(|out| out.agent_id == agent);
    outputs
}

#[tokio::test]
async fn outputs_page_through_equals_the_clis_listing() {
    let (f, name, gw) = one("gw-outputs", Runs::Counter).await;
    for id in ["a", "b", "a", "a", "b", "a", "a"] {
        add(&gw, &name, id).await;
    }
    for (id, count) in [("a", 5), ("b", 2), ("nobody", 0)] {
        let expected: Vec<Value> = listed_outputs(f, &name, id)
            .await
            .iter()
            .map(|out| {
                let payload: Value = serde_json::from_slice(&out.payload).unwrap();
                json!({
                    "agent_id": id, "seq": out.seq, "codec": "json", "payload": payload,
                    "partition": out.partition, "offset": out.offset,
                })
            })
            .collect();
        assert_eq!(expected.len(), count);
        let path = at(&name, id, "outputs");
        for limit in [1, 2, 1_000] {
            assert_eq!(pages(&gw, &path, limit).await.0, expected, "{limit}");
        }
        // Without a limit.
        let all = gw.get(&path, "app", &[]).await;
        assert_eq!(all.body["items"], json!(expected));
        assert_eq!(all.body["more"], false);
    }
    gw.stop().await;
}

#[tokio::test]
async fn outputs_cursor_returns_only_later_outputs() {
    let (_, name, gw) = one("gw-cursor", Runs::Counter).await;
    let path = at(&name, "a", "outputs");
    let (none, cursor) = pages(&gw, &path, 2).await;
    assert!(none.is_empty());
    let first = add(&gw, &name, "a").await;
    let later = async |cursor: &str| {
        let answer = gw.get(&format!("{path}?cursor={cursor}"), "app", &[]).await;
        assert_eq!((answer.status, &answer.body["more"]), (200, &json!(false)));
        let next = answer.body["next"].as_str().unwrap().to_owned();
        (answer.body["items"].clone(), next)
    };
    let (items, cursor) = later(&cursor).await;
    assert_eq!(items, json!([first]));
    let second = add(&gw, &name, "a").await;
    add(&gw, &name, "b").await;
    let (items, cursor) = later(&cursor).await;
    assert_eq!(items, json!([second]));
    assert_eq!(later(&cursor).await.0, json!([]));
    gw.stop().await;
}

#[tokio::test]
async fn journal_page_through_equals_the_clis_journal() {
    let f = fixture().await;
    let (counter, talker) = (f.unique_name("gw-journal"), f.unique_name("gw-talk"));
    let types = [(counter.as_str(), Runs::Counter), (&talker, Runs::Talker)];
    let gw = Gw::start(f, &types, &[APP]).await;
    for id in ["a", "b", "a"] {
        add(&gw, &counter, id).await;
    }
    for (key, body) in [("k", ADD_2), ("k", ADD_2), ("", r#"{"Nope":1}"#)] {
        send(&gw, &counter, "a", "processed", key, body).await;
    }
    send(&gw, &talker, "a", "output", "", r#""hello""#).await;

    for name in [&counter, &talker] {
        let records = journal(f, name, "a").await;
        let path = at(name, "a", "journal");
        let (items, _) = pages(&gw, &path, 2).await;
        assert_eq!(items.len(), records.len());
        for (item, env) in items.iter().zip(&records) {
            assert_eq!(item["seq"], env.seq);
            // The CLI's names are the variants'.
            assert_eq!(item["kind"], format!("{:?}", env.kind()));
            assert_eq!(
                item.get("reason"),
                env.reason.clone().map(Value::from).as_ref()
            );
            assert_eq!(
                item.get("call"),
                env.call_id.clone().map(Value::from).as_ref()
            );
            let cause = env.cause.as_ref().unwrap();
            let cause = json!({"partition": cause.partition, "offset": cause.offset});
            assert_eq!(item["cause"], cause);
            assert_eq!(item["encrypted"], false);
            assert_eq!(item["codec"], env.payload_codec);
            assert!(item["time"].as_str().unwrap().ends_with('Z'), "{item}");
            match serde_json::from_slice::<Value>(&env.payload) {
                Ok(payload) => assert_eq!(item["payload"], payload),
                Err(_) => assert!(item["payload_base64"].is_string(), "{item}"),
            }
        }
        let all = pages(&gw, &path, 1_000).await.0;
        assert_eq!(all, items);
    }
    let of = |records: Vec<Envelope>| records.into_iter().filter_map(|env| env.reason);
    let reasons: Vec<_> = of(journal(f, &counter, "a").await).collect();
    assert_eq!(reasons, ["duplicate_command", "decode_failed"]);
    let calls = journal(f, &talker, "a").await;
    assert!(calls.iter().any(|env| env.call_id.is_some()));

    // The last cursor goes on where the journal ended.
    let path = at(&counter, "a", "journal");
    let (_, cursor) = pages(&gw, &path, 100).await;
    let added = add(&gw, &counter, "a").await;
    let later = gw.get(&format!("{path}?cursor={cursor}"), "app", &[]).await;
    let later = later.body["items"].as_array().unwrap().clone();
    assert_eq!(later.len(), 3, "{later:?}");
    assert_eq!(later[2]["seq"], added["seq"]);
    gw.stop().await;
}

/// As after the partition was deleted and set up again, or truncated.
#[tokio::test]
async fn journal_cursor_past_the_end_or_below_the_start_is_taken() {
    let (f, name, gw) = one("gw-far", Runs::Counter).await;
    for _ in 0..3 {
        add(&gw, &name, "a").await;
    }
    let path = at(&name, "a", "journal");
    let (all, end) = pages(&gw, &path, 100).await;
    let far = format!("j{}", end[1..].parse::<i64>().unwrap() + 1_000);
    for cursor in [far.as_str(), "j9223372036854775807"] {
        let answer = gw.get(&format!("{path}?cursor={cursor}"), "app", &[]).await;
        assert_eq!(answer.status, 200, "{answer:?}");
        let empty = json!({"items": [], "next": cursor, "more": false});
        assert_eq!(answer.body, empty);
    }

    // Kafka's journal is only cut by its admin client, which is not here.
    if let Some(postgres) = f.postgres() {
        let p = partition_for("a", PARTITIONS);
        let reader = f.storage().reader();
        let first = reader.read_partition(&name, p, 0).await.unwrap()[0].0;
        postgres.psql(
            r#"DELETE FROM truso.journal
               WHERE agent_type = :'t' AND partition = :'p' AND "offset" <= :'o'"#,
            &[
                ("t", &name),
                ("p", &p.to_string()),
                ("o", &first.to_string()),
            ],
        );
        let answer = gw.get(&format!("{path}?cursor=j0"), "app", &[]).await;
        assert_eq!(answer.status, 200, "{answer:?}");
        assert_eq!(answer.body["items"], json!(all[1..]));
    }
    gw.stop().await;
}

#[tokio::test]
async fn journal_of_an_encrypted_type_hides_payloads_and_shows_rejection_codes() {
    let (_, name, gw) = one("gw-sealed", Runs::EncryptedCounter).await;
    let body = r#"{"Add":{"amount":987654321}}"#;
    for _ in 0..2 {
        send(&gw, &name, "a", "processed", "key-1", body).await;
    }
    let (items, _) = pages(&gw, &at(&name, "a", "journal"), 2).await;
    let shown = json!(items).to_string();
    assert!(!shown.contains("987654321"), "{shown}");
    let duplicate = items.last().unwrap();
    assert_eq!(duplicate["kind"], "InputRejected");
    assert_eq!(duplicate["reason"], "duplicate_command");
    let sealed: Vec<_> = items.iter().filter(|i| i["encrypted"] == true).collect();
    assert!(sealed.len() >= 3, "{shown}");
    for item in sealed {
        for field in ["payload", "payload_base64", "blob"] {
            assert!(item.get(field).is_none(), "{item}");
        }
    }
    gw.stop().await;
}

#[tokio::test]
async fn journal_blob_payload_is_returned_as_a_reference() {
    let (f, name, gw) = one("gw-blob", Runs::Nothing).await;
    let storage = f.storage();
    let source = storage.commands(&name).await.unwrap();
    let mut assigned = 0;
    while assigned < PARTITIONS as usize {
        if let ConsumerEvent::Assigned(new) = timeout(T, source.next()).await.unwrap().unwrap() {
            assigned += new.len();
        }
    }
    let writer = source.open_partition(partition_for("a", PARTITIONS));
    let writer = writer.await.unwrap();
    writer.begin().unwrap();
    let env = Envelope {
        agent_id: "a".to_owned(),
        seq: 1,
        kind: Kind::LlmResult as i32,
        payload_codec: "json".to_owned(),
        blob: Some(BlobRef {
            hash: vec![0xab; 32],
            size: 70_000,
            media_type: "application/json".to_owned(),
        }),
        ..Envelope::default()
    };
    writer.append_journal(&env).unwrap();
    writer.commit(0).await.unwrap();
    drop(writer);
    source.close().await;

    let (items, _) = pages(&gw, &at(&name, "a", "journal"), 10).await;
    let expected = json!([{
        "seq": 1, "kind": "LlmResult", "time": "1970-01-01T00:00:00Z", "encrypted": false,
        "codec": "json", "blob": {
            "hash": "ab".repeat(32), "size": 70_000, "media_type": "application/json",
        },
    }]);
    assert_eq!(json!(items), expected);
    gw.stop().await;
}

#[tokio::test]
async fn command_ids_are_never_returned() {
    let f = fixture().await;
    let (counter, clerk) = (f.unique_name("gw-ids"), f.unique_name("gw-ids-clerk"));
    let types = [(counter.as_str(), Runs::Counter), (&clerk, Runs::Clerk)];
    let gw = Gw::start(f, &types, &[APP]).await;
    for (name, body) in [(&counter, ADD_2), (&clerk, r#"{"Ask":"sure?"}"#)] {
        send(&gw, name, "a", "output", "secret-key", body).await;
        send(&gw, name, "a", "processed", "secret-key", body).await;
        let stored = journal(f, name, "a").await;
        assert!(stored.iter().any(|env| env.command_id.is_some()));
        for route in ["journal", "outputs"] {
            let shown = json!(pages(&gw, &at(name, "a", route), 100).await.0).to_string();
            assert!(!shown.contains("secret-key"), "{shown}");
            assert!(!shown.contains("command_id"), "{shown}");
        }
    }
    gw.stop().await;
}

/// An event of a stream.
#[derive(Debug, PartialEq)]
struct Event {
    name: String,
    id: Option<String>,
    data: Value,
}

/// An open stream.
struct Events {
    response: Response,
    read: String,
}

impl Events {
    async fn open(gw: &Gw, path: &str, last_id: Option<&str>) -> Events {
        let response = Events::ask(gw, path, last_id).await;
        assert_eq!(response.status().as_u16(), 200);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        Events {
            response,
            read: String::new(),
        }
    }

    async fn ask(gw: &Gw, path: &str, last_id: Option<&str>) -> Response {
        let mut request = gw
            .request(Method::GET, path, "app")
            .header(EVENTS.0, EVENTS.1);
        if let Some(id) = last_id {
            request = request.header("last-event-id", id);
        }
        timeout(T, request.send()).await.unwrap().unwrap()
    }

    /// The next event; `None` once the stream has ended.
    async fn next(&mut self) -> Option<Event> {
        loop {
            while let Some((block, rest)) = self.read.split_once("\n\n") {
                let mut event = Event {
                    name: String::new(),
                    id: None,
                    data: Value::Null,
                };
                for line in block.lines() {
                    let (field, value) = line.split_once(':').unwrap();
                    let value = value.trim_start();
                    match field {
                        "event" => event.name = value.to_owned(),
                        "id" => event.id = Some(value.to_owned()),
                        "data" => event.data = serde_json::from_str(value).unwrap(),
                        "" => {}
                        _ => panic!("{line}"),
                    }
                }
                self.read = rest.to_owned();
                if !event.name.is_empty() {
                    return Some(event);
                }
            }
            let chunk = timeout(T, self.response.chunk()).await.expect("no event");
            let chunk = chunk.expect("the stream broke")?;
            self.read += std::str::from_utf8(&chunk).unwrap();
        }
    }
}

/// The event that carries `output` on the stream of its agent.
fn event_of(output: &Value) -> Event {
    Event {
        name: "output".to_owned(),
        id: Some(output["seq"].to_string()),
        data: output.clone(),
    }
}

#[tokio::test]
async fn agent_stream_delivers_live_outputs_in_order() {
    let (_, name, gw) = one("gw-live", Runs::Counter).await;
    add(&gw, &name, "a").await;
    let mut events = Events::open(&gw, &at(&name, "a", "outputs"), None).await;
    for _ in 0..3 {
        add(&gw, &name, "b").await;
        let output = add(&gw, &name, "a").await;
        assert_eq!(events.next().await, Some(event_of(&output)));
    }
    // It ends with the gateway.
    let (ended, ()) = tokio::join!(events.next(), gw.stop());
    assert_eq!(ended, None);
}

#[tokio::test]
async fn agent_stream_resumes_after_last_event_id() {
    let (_, name, gw) = one("gw-resume", Runs::Counter).await;
    let mut outputs = Vec::new();
    for _ in 0..3 {
        outputs.push(add(&gw, &name, "a").await);
        add(&gw, &name, "b").await;
    }
    let last = outputs[0]["seq"].to_string();
    let mut events = Events::open(&gw, &at(&name, "a", "outputs"), Some(&last)).await;
    outputs.push(add(&gw, &name, "a").await);
    for output in &outputs[1..] {
        assert_eq!(events.next().await, Some(event_of(output)));
    }
    drop(events);
    gw.stop().await;
}

/// The event that says outputs may be missing.
fn gap() -> Event {
    Event {
        name: "gap".to_owned(),
        id: None,
        data: json!({}),
    }
}

/// The stream of agent `a` of type `name`, resumed from 0.
async fn from_zero(gw: &Gw, name: &str) -> Events {
    Events::open(gw, &at(name, "a", "outputs"), Some("0")).await
}

// Client SDKs rely on the three below to hand over from the list to the stream.

#[tokio::test]
async fn stream_resumed_from_zero_starts_with_a_gap() {
    let (_, name, gw) = one("gw-gap", Runs::Counter).await;
    add(&gw, &name, "a").await;
    add(&gw, &name, "a").await;
    let mut events = from_zero(&gw, &name).await;
    assert_eq!(events.next().await, Some(gap()));
    drop(events);
    gw.stop().await;
}

#[tokio::test]
async fn stream_resumed_from_zero_without_outputs_starts_with_a_gap() {
    let (_, name, gw) = one("gw-gap-none", Runs::Counter).await;
    let mut events = from_zero(&gw, &name).await;
    assert_eq!(events.next().await, Some(gap()));
    // The agent's first output ever arrives on the same stream.
    let output = add(&gw, &name, "a").await;
    assert_eq!(events.next().await, Some(event_of(&output)));
    drop(events);
    gw.stop().await;
}

#[tokio::test]
async fn outputs_made_after_a_gap_are_delivered() {
    let (_, name, gw) = one("gw-gap-live", Runs::Counter).await;
    add(&gw, &name, "a").await;
    let mut events = from_zero(&gw, &name).await;
    assert_eq!(events.next().await, Some(gap()));
    // The one made before is not sent again.
    let output = add(&gw, &name, "a").await;
    assert_eq!(events.next().await, Some(event_of(&output)));
    drop(events);
    gw.stop().await;
}

#[tokio::test]
async fn type_stream_delivers_outputs_of_several_agents() {
    let (_, name, gw) = one("gw-type", Runs::Counter).await;
    let path = format!("/v1/types/{name}/outputs");
    let mut events = Events::open(&gw, &path, None).await;
    for id in ["a", "b", "c", "a"] {
        let output = add(&gw, &name, id).await;
        let expected = Event {
            id: None,
            ..event_of(&output)
        };
        assert_eq!(events.next().await, Some(expected));
    }
    drop(events);
    gw.stop().await;
}

#[tokio::test]
async fn type_outputs_without_event_stream_accept_is_400() {
    let (_, name, gw) = one("gw-accept", Runs::Nothing).await;
    let path = format!("/v1/types/{name}/outputs");
    let bad: [&[(&str, &[u8])]; 4] = [
        &[],
        &[("accept", b"*/*")],
        &[("accept", b"application/json")],
        &[("accept", b"text/event-streams")],
    ];
    for headers in bad {
        assert_error(&gw.get(&path, "app", headers).await, 400, "bad_request");
    }
    let request = gw.request(Method::GET, &path, "app");
    let request = request.header("accept", "application/json, Text/Event-Stream; q=0.9");
    assert_eq!(request.send().await.unwrap().status().as_u16(), 200);
    gw.stop().await;
}

/// The place of a client that disconnects is free again, on a quiet stream
/// too.
#[tokio::test]
async fn stream_cap_answers_503_with_retry_after() {
    let config = GatewayConfig {
        max_streams: 1,
        ..GatewayConfig::default()
    };
    let (_, name, gw) = one_with("gw-cap", Runs::Nothing, config).await;
    let paths = [
        at(&name, "a", "outputs"),
        format!("/v1/types/{name}/outputs"),
    ];
    for path in &paths {
        let open = Events::open(&gw, path, None).await;
        for other in &paths {
            let refused = Events::ask(&gw, other, None).await;
            assert_eq!(refused.status().as_u16(), 503);
            assert_eq!(refused.headers()["retry-after"], "1");
            let body: Value = serde_json::from_slice(&refused.bytes().await.unwrap()).unwrap();
            assert_eq!(body["error"]["code"], "overloaded");
        }
        // A page needs no place.
        assert_eq!(gw.get(&paths[0], "app", &[]).await.status, 200);
        drop(open);
        // Before the first heartbeat, which would find it out as well.
        let freed = async {
            while Events::ask(&gw, path, None).await.status().as_u16() == 503 {
                sleep(Duration::from_millis(20)).await;
            }
        };
        let freed = timeout(Duration::from_secs(10), freed).await;
        assert!(freed.is_ok(), "the place is still taken");
        // The one that got it is dropped, too.
        sleep(Duration::from_secs(1)).await;
    }
    gw.stop().await;
}

/// Stores a record the runtime cannot take: `key` and a header `truso-kind`
/// that is no text.
async fn send_bad(f: &StorageFixture, name: &str, p: i32, key: Option<&[u8]>, payload: &[u8]) {
    let sink = f.storage().command_sink(name).unwrap();
    let bad: [(&str, &[u8]); 1] = [(headers::KIND, b"\xff")];
    sink.send_raw(p, key, payload, &bad).await.unwrap();
}

/// What `truso dead` prints, once there are `count`.
async fn dead(f: &StorageFixture, name: &str, count: usize) -> Vec<DeadRecord> {
    let reader = f.storage().reader();
    let all = async {
        loop {
            let records = reader.read_dead(name).await.unwrap();
            if records.len() >= count {
                break records;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    timeout(T, all).await.expect("no dead letters")
}

#[tokio::test]
async fn dead_letters_page_through_equals_the_clis_listing() {
    let (f, name, gw) = one("gw-dead", Runs::Counter).await;
    let path = format!("/v1/types/{name}/dead");
    assert!(pages(&gw, &path, 2).await.0.is_empty());
    for p in 0..PARTITIONS {
        send_bad(f, &name, p, None, b"{\"n\": 1}").await;
        send_bad(f, &name, p, Some(b"\xff"), b"not json").await;
    }
    let records = dead(f, &name, 2 * PARTITIONS as usize).await;
    let expected: Vec<Value> = records
        .iter()
        .map(|rec| {
            let mut shown = json!({
                "partition": rec.partition, "offset": rec.offset,
                "reason": rec.reason.as_str(), "key_present": rec.key.is_some(),
                "payload_bytes": rec.payload.len(),
            });
            match rec.key {
                None => shown["payload"] = json!({"n": 1}),
                Some(_) => shown["payload_base64"] = json!("bm90IGpzb24="),
            }
            shown
        })
        .collect();
    for limit in [1, 2, 3, 100] {
        let (items, cursor) = pages(&gw, &path, limit).await;
        assert_eq!(items, expected, "{limit}");
        let later = gw.get(&format!("{path}?cursor={cursor}"), "app", &[]).await;
        assert_eq!(later.body["items"], json!([]));
    }
    // Later ones, in a partition the listing has passed.
    let (_, cursor) = pages(&gw, &path, 3).await;
    send_bad(f, &name, 0, None, b"2").await;
    dead(f, &name, expected.len() + 1).await;
    let later = gw.get(&format!("{path}?cursor={cursor}"), "app", &[]).await;
    assert_eq!(later.body["items"][0]["payload"], 2);
    assert_eq!(later.body["items"].as_array().unwrap().len(), 1);
    gw.stop().await;
}

#[tokio::test]
async fn sealed_dead_letter_has_no_payload_fields() {
    let (f, name, gw) = one("gw-dead-sealed", Runs::EncryptedCounter).await;
    let p = partition_for("a", PARTITIONS);
    send_bad(f, &name, p, Some(b"a"), b"\"marker-payload\"").await;
    let records = dead(f, &name, 1).await;
    let sealed = |(header, _): &(String, Vec<u8>)| header == headers::DEAD_ENC;
    assert!(records[0].headers.iter().any(sealed));
    let (items, _) = pages(&gw, &format!("/v1/types/{name}/dead"), 10).await;
    let expected = json!([{
        "partition": p, "offset": 0, "reason": "bad_header", "key_present": true,
        "payload_bytes": records[0].payload.len(),
    }]);
    assert_eq!(json!(items), expected);
    gw.stop().await;
}

#[tokio::test]
async fn owners_lists_the_running_nodes_partitions() {
    let f = fixture().await;
    let (name, other) = (f.unique_name("gw-owners"), f.unique_name("gw-owners-other"));
    let types = [(name.as_str(), Runs::Counter), (&other, Runs::Nothing)];
    let gw = Gw::start(f, &types, &[APP]).await;
    let path = format!("/v1/types/{name}/owners");
    let all = async {
        loop {
            let answer = gw.get(&path, "app", &[]).await;
            assert_eq!(answer.status, 200, "{answer:?}");
            assert_eq!(answer.body["partitions"], PARTITIONS);
            if answer.body["owners"].as_array().unwrap().len() == PARTITIONS as usize {
                break answer.body;
            }
            sleep(Duration::from_millis(100)).await;
        }
    };
    let shown = timeout(T, all).await.expect("no owners");
    let map = f.storage().owners().load().await.unwrap();
    for (p, owner) in (0..PARTITIONS).zip(shown["owners"].as_array().unwrap()) {
        let stored = &map[&(name.clone(), p)];
        assert_eq!(owner["partition"], p);
        assert_eq!(owner["node_id"], "gateway-node");
        assert_eq!(owner["address"], stored.address);
        assert!(owner["since"].as_str().unwrap().ends_with('Z'), "{owner}");
        assert_eq!(owner.as_object().unwrap().len(), 4);
    }
    let answer = gw
        .get(&format!("/v1/types/{other}/owners"), "app", &[])
        .await;
    let none = json!({"partitions": PARTITIONS, "owners": []});
    assert_eq!(answer.body, none);
    gw.stop().await;
}

#[tokio::test]
async fn bad_limit_cursor_and_last_event_id_are_400() {
    let (_, name, gw) = one("gw-bad-read", Runs::Nothing).await;
    let dead = format!("/v1/types/{name}/dead");
    let owners = format!("/v1/types/{name}/owners");
    let listings = [at(&name, "a", "outputs"), at(&name, "a", "journal"), dead];
    let bad = [
        "limit=0",
        "limit=1001",
        "limit=-1",
        "limit=",
        "limit=ten",
        "limit=99999999999999999999999",
        "limit=1&limit=1",
        "cursor=",
        "cursor=nothing",
        "cursor=j",
        "cursor=j-1",
        "cursor=o1x",
        "cursor=d1",
        "cursor=s1",
        "cursor=j9223372036854775808",
        "cursor=%FF",
        "other=1",
    ];
    for path in &listings {
        for query in bad {
            let answer = gw.get(&format!("{path}?{query}"), "app", &[]).await;
            assert_error(&answer, 400, "bad_request");
        }
        let answer = gw.get(&format!("{path}?limit=1000"), "app", &[]).await;
        assert_eq!(answer.status, 200, "{answer:?}");
    }
    let answer = gw.get(&format!("{owners}?limit=1"), "app", &[]).await;
    assert_error(&answer, 400, "bad_request");

    for id in ["", "x", "-1", "1.5", "99999999999999999999999"] {
        let headers = [EVENTS, ("last-event-id", id.as_bytes())];
        let answer = gw.get(&listings[0], "app", &headers).await;
        assert_error(&answer, 400, "bad_request");
    }
    let twice = [EVENTS, ("last-event-id", b"1"), ("last-event-id", b"2")];
    assert_error(
        &gw.get(&listings[0], "app", &twice).await,
        400,
        "bad_request",
    );
    // A stream has no pages, and that of a type no place to resume from.
    let answer = gw
        .get(&format!("{}?limit=5", listings[0]), "app", &[EVENTS])
        .await;
    assert_error(&answer, 400, "bad_request");
    let headers = [EVENTS, ("last-event-id", b"1")];
    let answer = gw
        .get(&format!("/v1/types/{name}/outputs"), "app", &headers)
        .await;
    assert_error(&answer, 400, "bad_request");
    for route in ["outputs", "journal"] {
        let answer = gw.get(&at(&name, "a%00b", route), "app", &[]).await;
        assert_error(&answer, 400, "bad_request");
    }
    gw.stop().await;
}

#[tokio::test]
async fn role_and_type_checks_on_every_read_route() {
    let f = fixture().await;
    let (name, other) = (
        f.unique_name("gw-read-roles"),
        f.unique_name("gw-read-other"),
    );
    let only_other = [other.as_str()];
    let token = |name, roles, types| Token { name, roles, types };
    let tokens = [
        token("read", &["read"], &["*"]),
        token("admin", &["admin"], &["*"]),
        token("no-read", &["send", "reply", "erase", "admin"], &["*"]),
        token("no-admin", &["send", "read", "reply", "erase"], &["*"]),
        token("elsewhere", ALL_ROLES, &only_other),
    ];
    let types = [(name.as_str(), Runs::Nothing), (&other, Runs::Nothing)];
    let gw = Gw::start(f, &types, &tokens).await;
    let events: &[(&str, &[u8])] = &[EVENTS];
    let routes = [
        ("agents/a/outputs", "read", &[][..]),
        ("agents/a/outputs", "read", events),
        ("agents/a/journal", "read", &[]),
        ("outputs", "read", events),
        ("dead", "admin", &[]),
        ("owners", "admin", &[]),
    ];
    for (route, role, headers) in routes {
        let path = format!("/v1/types/{name}/{route}");
        let get = async |path: &str, token: &str| gw.get(path, token, headers).await;
        assert_error(&get(&path, "nobody").await, 401, "unauthorized");
        assert_error(&get(&path, &format!("no-{role}")).await, 403, "forbidden");
        assert_error(&get(&path, "elsewhere").await, 403, "forbidden");
        let unserved = format!("/v1/types/nothing/{route}");
        assert_error(&get(&unserved, "elsewhere").await, 403, "forbidden");
        assert_error(&get(&unserved, role).await, 404, "not_found");
        let answer = gw.post(&path, role, headers, "").await;
        assert_error(&answer, 404, "not_found");
        // Exactly the one role is enough; a stream would not end.
        let mut request = gw.request(Method::GET, &path, role);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let status = request.send().await.unwrap().status().as_u16();
        assert_eq!(status, 200, "{route}");
    }
    gw.stop().await;
}
