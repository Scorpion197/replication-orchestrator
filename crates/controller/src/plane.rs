use std::{net::SocketAddr, sync::Arc, sync::atomic::Ordering};

use ro_protocol::WorkerApi;
use ro_store::Catalog;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{info, warn};

use crate::{
    api, fleet, handover, membership, outbox, reconciler, scheduling, service::Controller,
};

#[derive(Debug, Clone, Copy)]
pub struct PlaneOptions {
    /// `None` runs without an HTTP server.
    pub listen: Option<SocketAddr>,
    /// Runs the per-worker pollers and reconcilers.
    pub reconcile: bool,
}

/// The management components: HTTP API, worker pollers and reconcilers.
/// Stopping them leaves every worker and its executions untouched.
#[derive(Debug)]
pub struct ControlPlane<S, W> {
    controller: Arc<Controller<S, W>>,
    cancel: CancellationToken,
    tasks: TaskTracker,
    addr: Option<SocketAddr>,
}

impl<S: Catalog, W: WorkerApi> ControlPlane<S, W> {
    pub async fn start(
        controller: Arc<Controller<S, W>>,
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
            for slot in controller.fleet.slots() {
                tasks.spawn(fleet::run_poller(
                    Arc::clone(slot),
                    controller.store.clone(),
                    controller.settings.clone(),
                    cancel.clone(),
                ));
                tasks.spawn(reconciler::run(
                    Arc::clone(&controller),
                    Arc::clone(slot),
                    cancel.clone(),
                ));
            }
            tasks.spawn(scheduling::run(Arc::clone(&controller), cancel.clone()));
            tasks.spawn(handover::run(Arc::clone(&controller), cancel.clone()));
            tasks.spawn(outbox::run(Arc::clone(&controller), cancel.clone()));
            controller.health.reconciler_running.store(true, Ordering::SeqCst);
            controller.health.scheduler_running.store(true, Ordering::SeqCst);
        }
        tasks.spawn(membership::run(Arc::clone(&controller), cancel.clone()));
        tasks.close();
        Ok(Self { controller, cancel, tasks, addr })
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub fn controller(&self) -> &Arc<Controller<S, W>> {
        &self.controller
    }

    /// Stops accepting requests, claims, polling and dispatching. In-flight
    /// RPCs are abandoned; their commands stay durable and any replica
    /// recovers them. This replica's claims are released so another one need
    /// not wait for them to expire. Workers are not contacted.
    pub async fn stop(self) -> bool {
        let health = &self.controller.health;
        health.accepting.store(false, Ordering::SeqCst);
        health.reconciler_running.store(false, Ordering::SeqCst);
        health.scheduler_running.store(false, Ordering::SeqCst);
        self.cancel.cancel();
        let timeout = self.controller.settings.component_stop_timeout();
        let stopped = tokio::time::timeout(timeout, self.tasks.wait()).await.is_ok();
        let incarnation = &self.controller.incarnation;
        match self.controller.store.release_claims(incarnation).await {
            Ok(0) => {}
            Ok(n) => info!(released = n, "delivery claims released for other replicas"),
            Err(err) => warn!(error = %err, "claims not released; they expire on their own"),
        }
        if stopped {
            info!("management components stopped; workers were not contacted");
        } else {
            warn!(
                timeout_ms = timeout.as_millis() as u64,
                "management components did not stop in time"
            );
        }
        stopped
    }
}
