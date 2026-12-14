//! The relay's own accept loop (#614): the listener may face the internet, so every connection
//! is bounded in number and in time.
//!
//! - At most [`Limits::connections`] connections at once, separate from the playback API.
//!   Further connections are not accepted until one closes: they wait in the kernel's backlog.
//! - At most [`Limits::per_peer`] of them from one non-loopback address; more are closed at
//!   once. Behind a reverse proxy every connection comes from the proxy's (loopback) address,
//!   so this cap does not apply there and the proxy's own limits matter.
//! - At most [`MAX_REQUESTS`] requests per connection: the last reply closes it, so no client
//!   keeps a slot forever with cheap keep-alive requests. Error replies close the connection
//!   too.
//! - A request's headers must arrive within [`Limits::header`] (hyper's header-read timeout).
//! - A connection with no bytes moving either way for [`Limits::idle`] is closed. hyper keeps
//!   reading while a request is handled (to notice a client going away), so this also bounds a
//!   request in progress: it is longer than the relay's lookup and batch budgets
//!   ([`super::Budget`]), which every request finishes within.
//! - HTTP/1.1 only, with a bounded read buffer.

use hyper_util::rt::{TokioIo, TokioTimer};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tokio::time::{Instant, Sleep};

/// Bounds on the relay's connections.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) connections: usize,
    /// Connections from one non-loopback address.
    pub(crate) per_peer: usize,
    pub(crate) header: Duration,
    pub(crate) idle: Duration,
}

impl Limits {
    pub(crate) const DEFAULT: Self = Self {
        connections: 256,
        per_peer: 16,
        header: Duration::from_secs(10),
        idle: Duration::from_secs(60),
    };
}

/// Requests served on one connection before it is closed.
pub(crate) const MAX_REQUESTS: usize = 100;

/// Largest buffer hyper reads a request into: headers are small, and batch bodies are bounded
/// separately.
const MAX_BUFFER: usize = 64 * 1024;
/// After a failed accept (for example out of file descriptors), wait before the next.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);
/// How long open connections may finish their requests at shutdown.
const DRAIN: Duration = Duration::from_secs(5);

async fn stopped(cancel: &mut watch::Receiver<bool>) {
    while !*cancel.borrow_and_update() {
        if cancel.changed().await.is_err() {
            return;
        }
    }
}

/// Serve `router` on `listener` within `limits` until `cancel` turns true.
pub(crate) async fn serve(
    listener: Arc<TcpListener>,
    router: axum::Router,
    limits: Limits,
    mut cancel: watch::Receiver<bool>,
) {
    let slots = Arc::new(Semaphore::new(limits.connections));
    let peers: Arc<Mutex<HashMap<IpAddr, usize>>> = Arc::default();
    // Accept errors (for example out of file descriptors) are logged once per run of them.
    let mut accept_failing = false;
    let (stop, stopping) = watch::channel(false);
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let permit = tokio::select! {
            biased;
            () = stopped(&mut cancel) => break,
            permit = Arc::clone(&slots).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
        };
        let stream = tokio::select! {
            biased;
            () = stopped(&mut cancel) => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    accept_failing = false;
                    (stream, peer.ip())
                }
                Err(error) => {
                    if !accept_failing {
                        crate::alog!("[relay] cannot accept connections: {}", error.kind());
                        accept_failing = true;
                    }
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            },
        };
        let (stream, ip) = stream;
        let counted = !ip.is_loopback();
        if counted {
            let mut peers = peers.lock().unwrap();
            let open = peers.entry(ip).or_insert(0);
            if *open >= limits.per_peer {
                // Over its share: closed at once, the slot freed.
                continue;
            }
            *open += 1;
        }
        while connections.try_join_next().is_some() {}
        let (router, stopping, peers) = (router.clone(), stopping.clone(), Arc::clone(&peers));
        connections.spawn(async move {
            connection(stream, router, limits, stopping).await;
            if counted {
                let mut peers = peers.lock().unwrap();
                if let Some(open) = peers.get_mut(&ip) {
                    *open -= 1;
                    if *open == 0 {
                        peers.remove(&ip);
                    }
                }
            }
            drop(permit);
        });
    }
    drop(listener);
    let _ = stop.send(true);
    let drained = async { while connections.join_next().await.is_some() {} };
    let _ = tokio::time::timeout(DRAIN, drained).await;
    // Dropping the set aborts whatever did not finish.
}

async fn connection(
    stream: TcpStream,
    router: axum::Router,
    limits: Limits,
    mut stopping: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let io = TokioIo::new(IdleIo::new(stream, limits.idle));
    let served = Arc::new(AtomicUsize::new(0));
    let service =
        hyper::service::service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
            // An axum `Router` is always ready, so it is called without waiting for readiness.
            let mut router = router.clone();
            let count = served.fetch_add(1, Ordering::Relaxed) + 1;
            async move {
                let mut response = tower_service::Service::call(&mut router, request).await?;
                if count >= MAX_REQUESTS {
                    response.headers_mut().insert(
                        axum::http::header::CONNECTION,
                        axum::http::HeaderValue::from_static("close"),
                    );
                }
                Ok::<_, std::convert::Infallible>(response)
            }
        });
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header)
        .max_buf_size(MAX_BUFFER)
        .keep_alive(true);
    let connection = builder.serve_connection(io, service);
    let mut connection = std::pin::pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => {}
        () = stopped(&mut stopping) => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

/// A stream that fails once no byte has moved either way for its idle time.
struct IdleIo {
    inner: TcpStream,
    idle: Duration,
    timer: Pin<Box<Sleep>>,
}

impl IdleIo {
    fn new(inner: TcpStream, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            timer: Box::pin(tokio::time::sleep(idle)),
        }
    }

    fn moved(&mut self) {
        self.timer.as_mut().reset(Instant::now() + self.idle);
    }

    fn expired(&mut self, cx: &mut Context<'_>) -> bool {
        self.timer.as_mut().poll(cx).is_ready()
    }
}

fn idle_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "relay connection idle")
}

impl AsyncRead for IdleIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > before {
                    self.moved();
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending if self.expired(cx) => Poll::Ready(Err(idle_error())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl AsyncWrite for IdleIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                if written > 0 {
                    self.moved();
                }
                Poll::Ready(Ok(written))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Pending if self.expired(cx) => Poll::Ready(Err(idle_error())),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
