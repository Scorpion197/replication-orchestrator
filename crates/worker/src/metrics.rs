//! Internal `/metrics` listener of a worker. Diagnostic only: it reads local
//! state and never changes it. Without it the worker runs the same way.

use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use ro_common::LifecycleState;
use ro_replication::ReplicationRuntime;

use crate::PipelineManager;

const STATES: [(LifecycleState, &str); 6] = [
    (LifecycleState::Pending, "pending"),
    (LifecycleState::Starting, "starting"),
    (LifecycleState::Running, "running"),
    (LifecycleState::Stopping, "stopping"),
    (LifecycleState::Stopped, "stopped"),
    (LifecycleState::Failed, "failed"),
];

/// Samples local runtimes by state; each scrape sets every state, so a zero
/// is an observed zero.
pub fn sample_runs<R: ReplicationRuntime>(manager: &PipelineManager<R>) {
    let statuses = manager.list();
    for (state, label) in STATES {
        let n = statuses.iter().filter(|s| s.state == state).count();
        ro_telemetry::set(ro_telemetry::WORKER_RUNS, &[("state", label)], n as f64);
    }
}

/// Serves `GET /metrics` until cancelled.
pub async fn serve<R: ReplicationRuntime>(
    listener: TcpListener,
    manager: PipelineManager<R>,
    cancel: CancellationToken,
) {
    let render = ro_telemetry::server::global_render(move || sample_runs(&manager));
    ro_telemetry::server::serve(listener, render, cancel).await;
}
