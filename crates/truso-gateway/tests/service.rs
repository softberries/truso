//! What goes for every route, through HTTP, with a real node on the storage
//! of `TRUSO_TEST_STORAGE`: the OpenAPI document, the metrics and the
//! shutdown.
//!
//! The metrics are those of the test's own thread: the gateway's tasks run on
//! it, as `#[tokio::test]` has no other.

use std::collections::BTreeMap;
use std::time::Duration;

use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use reqwest::{Method, RequestBuilder};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use truso_gateway::openapi_document;
use truso_testkit::{Backend, StorageFixture};

mod support;
use support::{ALL_ROLES, Answer, Gw, Runs, T, Token, fixture, journal};

const ADD_2: &str = r#"{"Add":{"amount":2}}"#;
const APP: Token<'static> = Token {
    name: "app",
    roles: ALL_ROLES,
    types: &["*"],
};
const JSON: (&str, &[u8]) = ("content-type", b"application/json");
const OPEN_WAITS: &str = "truso_gateway_open_waits";
const OPEN_STREAMS: &str = "truso_gateway_open_streams";

/// `rest` below agent `id` of type `name`.
fn at(name: &str, id: &str, rest: &str) -> String {
    format!("/v1/types/{name}/agents/{id}/{rest}")
}

/// A gateway serving one new agent type to the token `app`, which may do
/// everything.
async fn one(prefix: &str, runs: Runs) -> (&'static StorageFixture, String, Gw) {
    let f = fixture().await;
    let name = f.unique_name(prefix);
    let gw = Gw::start(f, &[(&name, runs)], &[APP]).await;
    (f, name, gw)
}

/// Sends agent `a` a command.
async fn send(gw: &Gw, name: &str, query: &str, key: &[u8], body: &str) -> Answer {
    let path = at(name, "a", &format!("commands?{query}"));
    let headers = [JSON, ("idempotency-key", key)];
    gw.post(&path, "app", &headers, body).await
}

/// A request for a live stream, not sent yet.
fn events(gw: &Gw, path: &str) -> RequestBuilder {
    let request = gw.request(Method::GET, path, "app");
    request.header("accept", "text/event-stream")
}

/// A metric's name and its labels, sorted.
type Series = (String, Vec<(String, String)>);

fn series(name: &str, labels: &[(&str, &str)]) -> Series {
    let owned = |(name, value): &(&str, &str)| ((*name).to_owned(), (*value).to_owned());
    (name.to_owned(), labels.iter().map(owned).collect())
}

/// The sums of the counters and gauges. A snapshot takes them back to 0, so
/// what they were is kept here.
struct Metrics(Snapshotter, BTreeMap<Series, f64>);

impl Metrics {
    fn all(&mut self) -> &BTreeMap<Series, f64> {
        for (key, _, _, value) in self.0.snapshot().into_vec() {
            let change = match value {
                DebugValue::Gauge(v) => v.into_inner(),
                DebugValue::Counter(n) => n as f64,
                DebugValue::Histogram(_) => continue,
            };
            let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
            let mut series = series(key.key().name(), &labels);
            series.1.sort();
            *self.1.entry(series).or_default() += change;
        }
        &self.1
    }

    fn value(&mut self, name: &str, labels: &[(&str, &str)]) -> f64 {
        let value = self.all().get(&series(name, labels)).copied();
        value.unwrap_or_default()
    }

    /// Waits until the unlabelled metric `name` is `expected`.
    async fn reaches(&mut self, name: &str, expected: f64) {
        let reached = timeout(T, async {
            while self.value(name, &[]) != expected {
                sleep(Duration::from_millis(10)).await;
            }
        });
        reached.await.unwrap_or_else(|_| panic!("{name}"));
    }
}

#[tokio::test]
async fn openapi_needs_no_token() {
    let (_, _, gw) = one("gw-openapi", Runs::Nothing).await;
    let answer = gw.get("/openapi.json", "", &[]).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.body["openapi"], "3.1.0");
    let response = gw.request(Method::GET, "/openapi.json", "").send().await;
    assert_eq!(
        response.unwrap().headers()["content-type"],
        "application/json"
    );
    gw.stop().await;
}

/// [`openapi_document`] states the body limit of Kafka's default record size,
/// which `truso-kafka` keeps to itself.
#[tokio::test]
async fn offline_openapi_document_is_that_of_a_default_gateway_on_kafka() {
    if fixture().await.backend() != Backend::Kafka {
        return;
    }
    let (_, _, gw) = one("gw-openapi-offline", Runs::Nothing).await;
    let served = gw.get("/openapi.json", "", &[]).await.body;
    assert_eq!(served, openapi_document());
    gw.stop().await;
}

#[tokio::test]
async fn openapi_documents_the_wait_output_meaning() {
    let (_, _, gw) = one("gw-openapi-text", Runs::Nothing).await;
    let document = gw.get("/openapi.json", "", &[]).await.body;
    let command = &document["paths"]["/v1/types/{type}/agents/{id}/commands"]["post"];
    let description = command["description"].as_str().expect("a description");
    for meaning in [
        "`wait=output` returns the first output after this command was accepted; with several \
         callers on one agent it may answer another caller's command",
        "a retry that answers `duplicate` carries no output: read the agent's outputs",
    ] {
        assert!(description.contains(meaning), "{description}");
    }
    gw.stop().await;
}

#[tokio::test]
async fn request_metrics_use_route_templates() {
    const REQUESTS: &str = "truso_gateway_requests_total";
    let recorder = DebuggingRecorder::new();
    let mut metrics = Metrics(recorder.snapshotter(), BTreeMap::new());
    let _guard = metrics::set_default_local_recorder(&recorder);
    let (_, name, gw) = one("gw-requests", Runs::Counter).await;
    let agent = "secret-agent";
    let [commands, outputs] = ["commands", "outputs"].map(|rest| at(&name, agent, rest));
    let reply = at(&name, agent, "waits/secret-wait/reply");
    for _ in 0..2 {
        let answer = gw.post(&commands, "app", &[JSON], ADD_2).await;
        assert_eq!(answer.status, 202);
    }
    assert_eq!(gw.post(&commands, "", &[JSON], ADD_2).await.status, 401);
    assert_eq!(gw.post(&reply, "app", &[JSON], "1").await.status, 202);
    assert_eq!(gw.post(&outputs, "app", &[JSON], "1").await.status, 404);
    assert_eq!(gw.get(&outputs, "app", &[]).await.status, 200);
    let stream = events(&gw, &outputs).send().await.unwrap();
    assert_eq!(stream.status().as_u16(), 200);
    drop(stream);
    assert_eq!(gw.get("/healthz", "", &[]).await.status, 200);
    assert_eq!(gw.get("/openapi.json", "", &[]).await.status, 200);
    for path in ["/v1/secret-path", "/secret-path"] {
        assert_eq!(gw.get(path, "app", &[]).await.status, 404);
    }

    for (route, status, count) in [
        ("/v1/types/{type}/agents/{id}/commands", "202", 2.0),
        ("/v1/types/{type}/agents/{id}/commands", "401", 1.0),
        (
            "/v1/types/{type}/agents/{id}/waits/{wait_id}/reply",
            "202",
            1.0,
        ),
        ("/v1/types/{type}/agents/{id}/outputs", "404", 1.0),
        ("/v1/types/{type}/agents/{id}/outputs", "200", 2.0),
        ("/healthz", "200", 1.0),
        ("/openapi.json", "200", 1.0),
        ("unmatched", "404", 2.0),
    ] {
        let counted = metrics.value(REQUESTS, &[("route", route), ("status", status)]);
        assert_eq!(counted, count, "{route} {status}");
    }
    assert!(metrics.value(REQUESTS, &[("route", "/readyz"), ("status", "200")]) >= 1.0);
    for (metric, labels) in metrics.all().keys() {
        if metric == REQUESTS {
            assert_eq!(labels.len(), 2, "{labels:?}");
        }
        for (label, value) in labels {
            assert!(!value.contains("secret"), "{metric} {label}={value}");
            let names_type = value.contains(&name);
            assert!(!names_type || label == "agent_type", "{metric} {label}");
        }
    }
    gw.stop().await;
}

#[tokio::test]
async fn wait_outcome_and_gauge_metrics_move() {
    let recorder = DebuggingRecorder::new();
    let mut metrics = Metrics(recorder.snapshotter(), BTreeMap::new());
    let _guard = metrics::set_default_local_recorder(&recorder);
    let f = fixture().await;
    let names = ["gw-outcomes", "gw-outcomes-talk", "gw-outcomes-idle"];
    let [runs, talks, idle] = names.map(|name| f.unique_name(name));
    let types = [
        (runs.as_str(), Runs::EncryptedCounter),
        (&talks, Runs::Talker),
        (&idle, Runs::Nothing),
    ];
    let gw = Gw::start(f, &types, &[APP]).await;

    let long = "timeout_ms=120000";
    let output = format!("wait=output&{long}");
    let processed = format!("wait=processed&{long}");
    // (type, query, key, body, the answer's status)
    let cases: [(&str, &str, &[u8], &str, &str); 6] = [
        (&runs, &output, b"k1", ADD_2, "accepted"),
        (&runs, &processed, b"k2", ADD_2, "accepted"),
        (&runs, &processed, b"k1", ADD_2, "duplicate"),
        (&runs, &processed, b"k3", r#"{"No":1}"#, "rejected"),
        (
            &idle,
            "wait=processed&timeout_ms=50",
            b"k",
            ADD_2,
            "pending",
        ),
        // No wait: no outcome.
        (&idle, "", b"k", ADD_2, "stored"),
    ];
    for (name, query, key, body, status) in cases {
        let answer = send(&gw, name, query, key, body).await;
        assert_eq!(answer.body["status"], status, "{answer:?}");
    }
    // Every route that waits counts.
    let path = at(&talks, "a", &format!("regenerate?{processed}"));
    let answer = gw.post(&path, "app", &[], "").await;
    assert_eq!(answer.body["reason"], "no_view", "{answer:?}");
    // Refused before it waits: no outcome either.
    let answer = send(&gw, &runs, "wait=output&timeout_ms=0", b"k", ADD_2).await;
    assert_eq!(answer.status, 400);
    for (outcome, count) in [
        ("accepted", 2.0),
        ("duplicate", 1.0),
        ("rejected", 2.0),
        ("pending", 1.0),
        ("stored", 0.0),
    ] {
        let labels = [("outcome", outcome)];
        let counted = metrics.value("truso_gateway_wait_outcomes_total", &labels);
        assert_eq!(counted, count, "{outcome}");
    }

    metrics.reaches(OPEN_WAITS, 0.0).await;
    assert_eq!(metrics.value(OPEN_STREAMS, &[]), 0.0);
    let path = at(&idle, "a", &format!("commands?{processed}"));
    let waiting = gw.request(Method::POST, &path, "app");
    let waiting = waiting.header("content-type", "application/json");
    let waiting = tokio::spawn(waiting.body(ADD_2).send());
    metrics.reaches(OPEN_WAITS, 1.0).await;
    let stream = events(&gw, &at(&idle, "a", "outputs")).send().await;
    assert_eq!(metrics.value(OPEN_STREAMS, &[]), 1.0);
    // Both clients go away.
    waiting.abort();
    drop(stream);
    metrics.reaches(OPEN_WAITS, 0.0).await;
    metrics.reaches(OPEN_STREAMS, 0.0).await;
    gw.stop().await;
}

#[tokio::test]
async fn shutdown_answers_open_waits_pending_and_ends_streams() {
    let recorder = DebuggingRecorder::new();
    let mut metrics = Metrics(recorder.snapshotter(), BTreeMap::new());
    let _guard = metrics::set_default_local_recorder(&recorder);
    let f = fixture().await;
    let [runs, idle] = ["gw-stop", "gw-stop-idle"].map(|name| f.unique_name(name));
    let types = [(runs.as_str(), Runs::Clerk), (&idle, Runs::Nothing)];
    let gw = Gw::start(f, &types, &[APP]).await;

    let mut streams = Vec::new();
    for path in [
        at(&idle, "a", "outputs"),
        format!("/v1/types/{idle}/outputs"),
    ] {
        let stream = events(&gw, &path).send().await.unwrap();
        assert_eq!(stream.status().as_u16(), 200);
        streams.push(stream);
    }
    // One waits for its outcome, one, accepted, for an output.
    let waits = [
        (&idle, "wait=processed", ADD_2),
        (&runs, "wait=output", r#""Hush""#),
    ];
    let waits = waits.map(|(name, query, body)| {
        let path = at(name, "a", &format!("commands?{query}&timeout_ms=120000"));
        let request = gw.request(Method::POST, &path, "app");
        let request = request.header("content-type", "application/json");
        tokio::spawn(request.body(body).send())
    });
    metrics.reaches(OPEN_WAITS, 2.0).await;
    let accepted = timeout(T, async {
        while journal(f, &runs, "a").await.is_empty() {
            sleep(Duration::from_millis(20)).await;
        }
        // The follower gets the record as well.
        sleep(Duration::from_secs(2)).await;
    });
    accepted.await.expect("the command was not processed");
    assert!(waits.iter().all(|wait| !wait.is_finished()));

    // `serve` returns `Ok`.
    timeout(Duration::from_secs(60), gw.stop()).await.unwrap();
    let mut answers = Vec::new();
    for wait in waits {
        let response = wait.await.unwrap().expect("no answer");
        assert_eq!(response.status().as_u16(), 202);
        let body = response.bytes().await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], "pending", "{body}");
        answers.push(body);
    }
    assert_eq!(answers[0].get("seq"), None);
    assert!(answers[1]["seq"].is_u64(), "{}", answers[1]);
    for mut stream in streams {
        let ended = async {
            // An error would be a stream that broke off.
            while let Some(chunk) = stream.chunk().await.expect("the stream broke") {
                assert!(chunk.starts_with(b":"), "not a heartbeat");
            }
        };
        timeout(T, ended).await.expect("the stream goes on");
    }
    let pending = [("outcome", "pending")];
    assert_eq!(
        metrics.value("truso_gateway_wait_outcomes_total", &pending),
        2.0
    );
    assert_eq!(metrics.value(OPEN_WAITS, &[]), 0.0);
    assert_eq!(metrics.value(OPEN_STREAMS, &[]), 0.0);
}
