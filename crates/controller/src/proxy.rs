//! A minimal TCP proxy for local demos: spreads connections over the
//! controllers whose `/readyz` answers 200. Not a highly available component.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const PROBE_INTERVAL: Duration = Duration::from_millis(500);
const PROBE_TIMEOUT: Duration = Duration::from_millis(400);

/// Whether `GET /readyz` answers 200 within the probe timeout.
pub async fn ready(backend: SocketAddr) -> bool {
    let probe = async {
        let mut stream = TcpStream::connect(backend).await.ok()?;
        let request =
            format!("GET /readyz HTTP/1.1\r\nHost: {backend}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut head = [0u8; 16];
        let n = stream.read(&mut head).await.ok()?;
        Some(head[..n].starts_with(b"HTTP/1.1 200"))
    };
    tokio::time::timeout(PROBE_TIMEOUT, probe).await.ok().flatten().unwrap_or(false)
}

/// Serves until cancelled. Each connection goes to the next ready backend;
/// with none ready it is closed at once. Connections to a backend that stops
/// being ready are cut, so kept-alive clients move to a ready one.
pub async fn serve(
    listener: TcpListener,
    backends: Vec<SocketAddr>,
    cancel: CancellationToken,
) -> std::io::Result<()> {
    let (tx, rx) = watch::channel(Vec::<SocketAddr>::new());
    let probes = backends.clone();
    let probe_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            let mut healthy = Vec::new();
            for b in &probes {
                if ready(*b).await {
                    healthy.push(*b);
                }
            }
            if *tx.borrow() != healthy {
                info!(?healthy, "ready controllers changed");
            }
            tx.send_replace(healthy);
            tokio::select! {
                () = probe_cancel.cancelled() => break,
                () = tokio::time::sleep(PROBE_INTERVAL) => {}
            }
        }
    });
    let next = Arc::new(AtomicUsize::new(0));
    loop {
        let (mut client, peer) = tokio::select! {
            () = cancel.cancelled() => return Ok(()),
            accepted = listener.accept() => accepted?,
        };
        let healthy = rx.borrow().clone();
        if healthy.is_empty() {
            warn!(%peer, "no ready controller; connection closed");
            continue;
        }
        let backend = healthy[next.fetch_add(1, Ordering::Relaxed) % healthy.len()];
        let mut health = rx.clone();
        tokio::spawn(async move {
            let mut upstream = match TcpStream::connect(backend).await {
                Ok(upstream) => upstream,
                Err(err) => {
                    return warn!(%peer, %backend, error = %err, "backend connection failed");
                }
            };
            let unready = async {
                while health.changed().await.is_ok() {
                    if !health.borrow().contains(&backend) {
                        return;
                    }
                }
            };
            tokio::select! {
                copied = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {
                    if let Err(err) = copied {
                        debug!(%peer, %backend, error = %err, "proxied connection ended");
                    }
                }
                () = unready => debug!(%peer, %backend, "backend no longer ready; connection cut"),
            }
        });
    }
}
