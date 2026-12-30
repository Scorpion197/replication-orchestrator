//! A minimal internal HTTP listener for `GET /metrics`. It only reads; a
//! failure here never affects the process it reports on.

use std::{sync::Arc, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

/// Produces the exposition, or `None` when metrics are disabled.
pub type Render = Arc<dyn Fn() -> Option<String> + Send + Sync>;

/// Serves until cancelled. Each connection gets one response and is closed.
pub async fn serve(listener: TcpListener, render: Render, cancel: CancellationToken) {
    loop {
        let (mut stream, _) = tokio::select! {
            () = cancel.cancelled() => return,
            accepted = listener.accept() => match accepted {
                Ok(pair) => pair,
                Err(_) => continue,
            },
        };
        let render = Arc::clone(&render);
        tokio::spawn(async move {
            let mut head = [0u8; 1024];
            let Ok(Ok(len)) =
                tokio::time::timeout(Duration::from_secs(2), stream.read(&mut head)).await
            else {
                return;
            };
            let (status, body) = if head[..len].starts_with(b"GET /metrics") {
                match render() {
                    Some(text) => ("200 OK", text),
                    None => ("404 Not Found", "metrics disabled (RO_METRICS=off)\n".to_owned()),
                }
            } else {
                ("404 Not Found", "not found\n".to_owned())
            };
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: text/plain; version=0.0.4\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        });
    }
}

/// Serves the global recorder, running `before` (for example sampling
/// gauges) ahead of each render.
pub fn global_render(before: impl Fn() + Send + Sync + 'static) -> Render {
    Arc::new(move || {
        let t = crate::global()?;
        before();
        Some(t.render())
    })
}
