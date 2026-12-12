use std::{net::SocketAddr, sync::Arc, sync::atomic::Ordering};

use ro_store::Catalog;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{info, warn};

use crate::{api, config::ControllerSettings, reconciler, runtime::Runtime, service::Controller};

#[derive(Debug, Clone, Copy)]
pub struct PlaneOptions {
    /// `None` runs without an HTTP server.
    pub listen: Option<SocketAddr>,
    pub reconcile: bool,
}

/// The management components (HTTP API and reconciler). They can be stopped
/// and recreated while the worker runtime, which they do not own, keeps running.
#[derive(Debug)]
pub struct ControlPlane<S, RT> {
    controller: Arc<Controller<S, RT>>,
    cancel: CancellationToken,
    tasks: TaskTracker,
    addr: Option<SocketAddr>,
    settings: ControllerSettings,
}

impl<S: Catalog, RT: Runtime> ControlPlane<S, RT> {
    pub async fn start(
        controller: Arc<Controller<S, RT>>,
        settings: ControllerSettings,
        options: PlaneOptions,
    ) -> std::io::Result<Self> {
        let cancel = CancellationToken::new();
        let tasks = TaskTracker::new();
        let mut addr = None;
        if let Some(listen) = options.listen {
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let bound = listener.local_addr()?;
            addr = Some(bound);
            if !bound.ip().is_loopback() {
                warn!(%bound, "management API bound to a non-loopback address; it has no authentication");
            }
            let app = api::router(Arc::clone(&controller));
            let shutdown = cancel.clone();
            tasks.spawn(async move {
                info!(addr = %bound, "management API listening");
                let serve = axum::serve(listener, app)
                    .with_graceful_shutdown(async move { shutdown.cancelled().await });
                if let Err(err) = serve.await {
                    warn!(error = %err, "management API server stopped with an error");
                }
            });
        }
        if options.reconcile {
            tasks.spawn(reconciler::run(Arc::clone(&controller), settings.clone(), cancel.clone()));
        }
        tasks.close();
        Ok(Self { controller, cancel, tasks, addr, settings })
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub fn controller(&self) -> &Arc<Controller<S, RT>> {
        &self.controller
    }

    /// Stops accepting requests and reconciliation actions. Does not touch
    /// running executions or persisted intent.
    pub async fn stop(self) -> bool {
        self.controller.health.accepting.store(false, Ordering::SeqCst);
        self.cancel.cancel();
        let timeout = self.settings.component_stop_timeout();
        let stopped = tokio::time::timeout(timeout, self.tasks.wait()).await.is_ok();
        if stopped {
            info!("management components stopped");
        } else {
            warn!(
                timeout_ms = timeout.as_millis() as u64,
                "management components did not stop in time"
            );
        }
        stopped
    }
}
