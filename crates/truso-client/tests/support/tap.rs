//! A loopback TCP forwarder between a client and the gateway, which can cut
//! its connections, lose answers, hold a request for a stream, and count what
//! came through.
//!
//! It reads one request and one answer at a time, as HTTP/1.1 without
//! pipelining sends them.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::sleep;

/// A listener on a loopback port, for a server of the test process. It binds
/// port 0 and keeps it: a port of `free_address()` can be taken before it is
/// bound again, by a child that another test is spawning, which on macOS can
/// inherit the socket that probed it.
pub async fn listen() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let address = listener.local_addr().expect("an address");
    (listener, address)
}

struct State {
    upstream: String,
    /// False while cut.
    passing: watch::Sender<bool>,
    connections: AtomicUsize,
    requests: AtomicUsize,
    /// Event streams that were answered.
    streams: AtomicUsize,
    closed_by_client: AtomicUsize,
    /// Answers still to lose.
    losses: Mutex<usize>,
    /// For the next request for a stream.
    hold: Mutex<Option<Hold>>,
    open: Mutex<Vec<AbortHandle>>,
}

struct Hold {
    arrived: oneshot::Sender<()>,
    released: oneshot::Receiver<()>,
}

/// A request for a stream that is not forwarded until it is released.
pub struct Held {
    arrived: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}

impl Held {
    /// Waits until the request has arrived; the caller bounds it.
    pub async fn arrived(&mut self) {
        (&mut self.arrived).await.expect("the request was given up");
    }

    pub fn release(self) {
        self.release.send(()).expect("the request was given up");
    }
}

/// A forwarder to the gateway, at [`Tap::url`].
pub struct Tap {
    pub url: String,
    state: Arc<State>,
    accept: JoinHandle<()>,
}

impl Tap {
    /// One in front of the gateway at `upstream`, an `http://` URL.
    pub async fn start(upstream: &str) -> Tap {
        let (listener, address) = listen().await;
        let state = Arc::new(State {
            upstream: upstream.trim_start_matches("http://").to_owned(),
            passing: watch::Sender::new(true),
            connections: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            streams: AtomicUsize::new(0),
            closed_by_client: AtomicUsize::new(0),
            hold: Mutex::new(None),
            losses: Mutex::new(0),
            open: Mutex::new(Vec::new()),
        });
        let shared = state.clone();
        let accept = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                shared.connections.fetch_add(1, Ordering::SeqCst);
                let task = tokio::spawn(serve(shared.clone(), client));
                shared.open.lock().expect("lock").push(task.abort_handle());
            }
        });
        Tap {
            url: format!("http://{address}"),
            state,
            accept,
        }
    }

    /// Closes every connection; new ones are held until [`Tap::restore`], and
    /// what they have written by then is forwarded, though the client may have
    /// given up on them.
    pub fn cut(&self) {
        self.state.passing.send_replace(false);
        for connection in self.state.open.lock().expect("lock").drain(..) {
            connection.abort();
        }
    }

    pub fn restore(&self) {
        self.state.passing.send_replace(true);
    }

    /// Forwards each of the next `n` requests, reads its answer and closes the
    /// connection without relaying it.
    pub fn lose_next_answers(&self, n: usize) {
        *self.state.losses.lock().expect("lock") = n;
    }

    /// Holds the next request for a stream.
    pub fn hold_next_stream(&self) -> Held {
        let (tell_arrived, arrived) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.state.hold.lock().expect("lock") = Some(Hold {
            arrived: tell_arrived,
            released,
        });
        Held { arrived, release }
    }

    /// The event streams that were answered: a refused request is not one.
    pub fn streams(&self) -> usize {
        self.state.streams.load(Ordering::SeqCst)
    }

    /// Waits until that many streams were answered; the caller bounds it.
    pub async fn opened(&self, count: usize) {
        while self.streams() < count {
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// The connections that the client closed, and not the gateway or a cut.
    pub fn closed_by_client(&self) -> usize {
        self.state.closed_by_client.load(Ordering::SeqCst)
    }

    /// The connections accepted from clients.
    pub fn connections(&self) -> usize {
        self.state.connections.load(Ordering::SeqCst)
    }

    /// The requests that were written to the gateway.
    pub fn requests(&self) -> usize {
        self.state.requests.load(Ordering::SeqCst)
    }
}

impl Drop for Tap {
    fn drop(&mut self) {
        self.accept.abort();
        self.cut();
    }
}

async fn serve(state: Arc<State>, client: TcpStream) {
    let mut passing = state.passing.subscribe();
    if passing.wait_for(|passing| *passing).await.is_err() {
        return;
    }
    // Refused while the gateway is stopped: the client's connection is closed.
    let Ok(upstream) = TcpStream::connect(&state.upstream).await else {
        return;
    };
    let (from_client, to_client) = client.into_split();
    let (from_gateway, to_gateway) = upstream.into_split();
    let losing = AtomicBool::new(false);
    let streaming = AtomicBool::new(false);
    // The end of either side closes both.
    tokio::select! {
        () = requests(&state, &losing, &streaming, from_client, to_gateway) => {}
        () = answers(&state, &losing, &streaming, from_gateway, to_client) => {}
    }
}

async fn requests(
    state: &State,
    losing: &AtomicBool,
    streaming: &AtomicBool,
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
) {
    let mut buffer = Vec::new();
    let mut chunk = vec![0; 65536];
    loop {
        while let Some(length) = message_length(&buffer) {
            let lose = {
                let mut left = state.losses.lock().expect("lock");
                let lose = *left > 0;
                *left = left.saturating_sub(1);
                lose
            };
            let head = String::from_utf8_lossy(&buffer[..length]).to_ascii_lowercase();
            if head.contains("\r\naccept: text/event-stream\r\n") {
                let hold = state.hold.lock().expect("lock").take();
                if let Some(hold) = hold {
                    let _ = hold.arrived.send(());
                    let _ = hold.released.await;
                }
                streaming.store(true, Ordering::SeqCst);
            }
            // Before the request leaves, so that no answer to it is relayed.
            losing.store(lose, Ordering::SeqCst);
            if to.write_all(&buffer[..length]).await.is_err() {
                return;
            }
            state.requests.fetch_add(1, Ordering::SeqCst);
            buffer.drain(..length);
        }
        match from.read(&mut chunk).await {
            Ok(0) | Err(_) => {
                state.closed_by_client.fetch_add(1, Ordering::SeqCst);
                return;
            }
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    }
}

async fn answers(
    state: &State,
    losing: &AtomicBool,
    streaming: &AtomicBool,
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
) {
    let mut lost = Vec::new();
    // What was relayed of the answer to a request for a stream, up to its head.
    let mut opening = Vec::new();
    let mut chunk = vec![0; 65536];
    loop {
        let n = match from.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if losing.load(Ordering::SeqCst) {
            lost.extend_from_slice(&chunk[..n]);
            if message_length(&lost).is_some() {
                return;
            }
            continue;
        }
        if to.write_all(&chunk[..n]).await.is_err() {
            return;
        }
        if streaming.load(Ordering::SeqCst) {
            opening.extend_from_slice(&chunk[..n]);
            if let Some(end) = opening.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&opening[..end]).to_ascii_lowercase();
                if head.contains("\r\ncontent-type: text/event-stream") {
                    state.streams.fetch_add(1, Ordering::SeqCst);
                }
                opening.clear();
                streaming.store(false, Ordering::SeqCst);
            }
        }
    }
}

/// The length of the HTTP message `buffer` starts with, once it is all there:
/// its head and the body of its `Content-Length`.
fn message_length(buffer: &[u8]) -> Option<usize> {
    let head = buffer.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
    let text = String::from_utf8_lossy(&buffer[..head]).to_ascii_lowercase();
    let body = text
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map_or(0, |value| value.trim().parse().expect("a length"));
    (buffer.len() >= head + body).then_some(head + body)
}
