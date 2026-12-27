//! Connections that end when their client stops reading.
//!
//! A server does not ask a response for more while the client takes nothing,
//! so a stream could not end by itself: its connection, its task and its
//! place among the open streams would be held for as long as the client
//! likes.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::serve::Listener;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Sleep, sleep};

/// How long a client may take nothing of what is written to it.
const MAX_STALL: Duration = Duration::from_secs(30);

/// Accepts connections that fail once a write has made no progress for
/// [`MAX_STALL`].
pub(crate) struct NoStall<L>(pub(crate) L);

impl<L: Listener> Listener for NoStall<L> {
    type Io = Connection<L::Io>;
    type Addr = L::Addr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (io, address) = self.0.accept().await;
        (Connection { io, stalled: None }, address)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

/// An accepted connection ([`NoStall`]).
pub(crate) struct Connection<T> {
    io: T,
    /// Ends when the write waiting now has waited too long.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<T> Connection<T> {
    /// Passes on what a write came to, or an error in place of a wait that
    /// has taken too long.
    fn check(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.stalled = None;
            return written;
        }
        let stalled = self
            .stalled
            .get_or_insert_with(|| Box::pin(sleep(MAX_STALL)));
        ready!(stalled.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Connection<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Connection<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.check(cx, written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.check(cx, written)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{Instant, timeout};

    use super::*;
    use crate::config::GatewayConfig;
    use crate::hub::Hub;
    use crate::server::{AppState, router};
    use crate::testing::Scripted;

    const TYPE: &str = "counter";

    /// Accepts the connections it is given.
    struct Given(mpsc::UnboundedReceiver<DuplexStream>);

    impl Listener for Given {
        type Io = DuplexStream;
        type Addr = ();

        async fn accept(&mut self) -> (DuplexStream, ()) {
            match self.0.recv().await {
                Some(io) => (io, ()),
                None => std::future::pending().await,
            }
        }

        fn local_addr(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A served gateway with room for one stream.
    struct Served {
        storage: Arc<Scripted>,
        hub: Arc<Hub>,
        connect: mpsc::UnboundedSender<DuplexStream>,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<io::Result<()>>,
    }

    async fn served() -> Served {
        let storage = Scripted::new(1);
        let config = GatewayConfig {
            types: vec![TYPE.to_owned()],
            max_streams: 1,
            ..GatewayConfig::default()
        };
        let hub = Hub::start(Arc::clone(&storage) as _, &config);
        let hub = hub.await.unwrap();
        sleep(Duration::from_secs(1)).await;
        let state = AppState::new(Arc::clone(&storage) as _, config, Arc::clone(&hub));
        let router = router(Arc::new(state.unwrap()));
        let (connect, connections) = mpsc::unbounded_channel();
        let (stop, stopped) = oneshot::channel();
        let stopping = Arc::clone(&hub);
        let shutdown = async move {
            let _ = stopped.await;
            stopping.shutdown().await;
        };
        let served = axum::serve(NoStall(Given(connections)), router);
        let served = served.with_graceful_shutdown(shutdown);
        Served {
            storage,
            hub,
            connect,
            stop,
            task: tokio::spawn(async move { served.await }),
        }
    }

    impl Served {
        /// A client that has asked for the type's stream.
        async fn stream(&self) -> DuplexStream {
            let (mut client, server) = duplex(256);
            self.connect.send(server).unwrap();
            let request = format!(
                "GET /v1/types/{TYPE}/outputs HTTP/1.1\r\nhost: h\r\naccept: text/event-stream\r\n\r\n"
            );
            client.write_all(request.as_bytes()).await.unwrap();
            sleep(Duration::from_secs(1)).await;
            assert!(!self.free(), "no stream was opened");
            client
        }

        fn free(&self) -> bool {
            self.hub.subscribe(TYPE, None, None).is_ok()
        }

        fn put_out(&self, count: u64) {
            for seq in 1..=count {
                self.storage.output(TYPE, 0, "a", seq);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn client_that_stops_reading_loses_its_stream() {
        let served = served().await;
        let _client = served.stream().await;
        served.put_out(20_000);
        sleep(MAX_STALL / 2).await;
        assert!(!served.free());
        sleep(MAX_STALL).await;
        assert!(served.free(), "it holds its place");
    }

    #[tokio::test(start_paused = true)]
    async fn slow_client_and_a_quiet_stream_go_on() {
        let served = served().await;
        let mut client = served.stream().await;
        // Heartbeats only: nothing is waiting to be written.
        let mut read = [0; 64];
        for _ in 0..10 {
            assert!(client.read(&mut read).await.unwrap() > 0);
        }
        served.put_out(50);
        for _ in 0..20 {
            sleep(MAX_STALL * 2 / 3).await;
            assert!(client.read(&mut read).await.unwrap() > 0);
            assert!(!served.free());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn disconnected_client_frees_its_place() {
        let served = served().await;
        drop(served.stream().await);
        sleep(Duration::from_millis(10)).await;
        assert!(served.free());
    }

    /// What is queued for a client that reads slowly does not hold it up.
    #[tokio::test(start_paused = true)]
    async fn shutdown_ends_a_stream_with_a_full_queue() {
        let served = served().await;
        let mut client = served.stream().await;
        served.put_out(1_000);
        sleep(Duration::from_secs(1)).await;
        let asked = Instant::now();
        served.stop.send(()).unwrap();
        let mut read = Vec::new();
        let ended = timeout(Duration::from_secs(5), client.read_to_end(&mut read));
        ended.await.expect("the stream goes on").unwrap();
        served.task.await.unwrap().unwrap();
        assert!(asked.elapsed() < Duration::from_secs(1));
        let events = String::from_utf8(read).unwrap();
        // What the server had buffered by then.
        assert!(events.matches("event: output").count() < 900);
        assert!(events.ends_with("0\r\n\r\n"), "not ended properly");
    }
}
