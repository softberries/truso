//! `ScriptedServer` against a raw HTTP/1.1 client on a TCP socket, so the
//! tests depend on no HTTP client crate.

use std::time::{Duration, Instant};

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use truso_testkit::{Reply, ScriptedServer};

/// An answer as read off the socket.
struct Answer {
    status: u16,
    /// Header lines, names lowercased.
    headers: Vec<(String, String)>,
    body: String,
}

/// Sends one request to `url` (`http://host:port`) and reads the whole
/// answer; the connection is closed after it.
async fn send(url: &str, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Answer {
    let addr = url.strip_prefix("http://").unwrap();
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    socket.read_to_end(&mut raw).await.unwrap();
    let raw = String::from_utf8(raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let mut lines = head.lines();
    let status = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers = lines
        .map(|line| {
            let (name, value) = line.split_once(':').unwrap();
            (name.trim().to_ascii_lowercase(), value.trim().to_owned())
        })
        .collect();
    Answer {
        status,
        headers,
        body: body.to_owned(),
    }
}

fn reply(status: u16, body: &str) -> Reply {
    Reply {
        status,
        headers: vec![("content-type".to_owned(), "text/plain".to_owned())],
        body: body.to_owned(),
        delay: Duration::ZERO,
    }
}

#[tokio::test]
async fn replies_are_served_in_order() {
    let server = ScriptedServer::start().await;
    server.push(reply(200, "first"));
    server.push(Reply {
        status: 429,
        headers: vec![("retry-after".to_owned(), "7".to_owned())],
        body: "second".to_owned(),
        delay: Duration::from_millis(200),
    });

    let first = send(&server.url(), "POST", "/a", &[], "{}").await;
    assert_eq!(first.status, 200);
    assert_eq!(first.body, "first");
    assert!(
        first
            .headers
            .contains(&("content-type".to_owned(), "text/plain".to_owned()))
    );

    let started = Instant::now();
    let second = send(&server.url(), "POST", "/b", &[], "{}").await;
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "delay not applied"
    );
    assert_eq!(second.status, 429);
    assert_eq!(second.body, "second");
    assert!(
        second
            .headers
            .contains(&("retry-after".to_owned(), "7".to_owned()))
    );
}

#[tokio::test]
async fn requests_are_recorded_with_headers_and_json_body() {
    let server = ScriptedServer::start().await;
    server.push(reply(200, "ok"));
    send(
        &server.url(),
        "POST",
        "/v1/messages",
        &[("X-Api-Key", "k-1"), ("Content-Type", "application/json")],
        r#"{"model":"m","n":[1,2]}"#,
    )
    .await;

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(request.path, "/v1/messages");
    assert!(
        request
            .headers
            .contains(&("x-api-key".to_owned(), "k-1".to_owned())),
        "{:?}",
        request.headers
    );
    assert!(
        request
            .headers
            .contains(&("content-type".to_owned(), "application/json".to_owned()))
    );
    assert_eq!(request.body, json!({"model": "m", "n": [1, 2]}));
}

#[tokio::test]
async fn unscripted_request_gets_599() {
    let server = ScriptedServer::start().await;
    let answer = send(&server.url(), "GET", "/nothing?x=1", &[], "").await;
    assert_eq!(answer.status, 599);
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].path, "/nothing");
    assert_eq!(requests[0].body, serde_json::Value::Null);
}

#[tokio::test]
async fn responder_answers_after_the_queue_from_the_request() {
    let server = ScriptedServer::start().await;
    server.push(reply(200, "queued"));
    server.respond_with(|request| {
        reply(
            201,
            &format!("{} {}", request.path, request.body["n"].as_u64().unwrap()),
        )
    });

    let first = send(&server.url(), "POST", "/a", &[], r#"{"n":1}"#).await;
    assert_eq!((first.status, first.body.as_str()), (200, "queued"));
    let second = send(&server.url(), "POST", "/b", &[], r#"{"n":2}"#).await;
    assert_eq!((second.status, second.body.as_str()), (201, "/b 2"));
    let third = send(&server.url(), "POST", "/c", &[], r#"{"n":3}"#).await;
    assert_eq!((third.status, third.body.as_str()), (201, "/c 3"));
    assert_eq!(server.requests().len(), 3);
}

#[tokio::test]
async fn responder_reply_that_cannot_be_sent_is_a_500() {
    let server = ScriptedServer::start().await;
    server.respond_with(|_| reply(1000, "never sent"));
    let answer = send(&server.url(), "POST", "/a", &[], "{}").await;
    assert_eq!(answer.status, 500);
    assert_eq!(answer.body, "1000 is not an HTTP status code");
    assert_eq!(server.requests().len(), 1);
}
