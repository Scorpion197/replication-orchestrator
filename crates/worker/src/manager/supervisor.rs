use std::{any::Any, sync::Arc};

use ro_common::{PipelineId, PipelineSpec, RunId};
use ro_replication::{
    EffectsReport, ReadySignal, ReplicationError, ReplicationRuntime, RunContext,
};
use tokio::task::JoinError;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, warn};

use super::Inner;

#[derive(Debug)]
pub(super) enum Termination {
    Returned(Result<(), ReplicationError>),
    Panicked(String),
    Aborted { confirmed: bool },
}

const MAX_PANIC_MESSAGE: usize = 512;

fn panic_message(payload: &(dyn Any + Send)) -> String {
    let text = payload
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "<non-string panic payload>".to_owned());
    text.chars().take(MAX_PANIC_MESSAGE).collect()
}

fn from_join(result: Result<Result<(), ReplicationError>, JoinError>) -> Termination {
    match result {
        Ok(returned) => Termination::Returned(returned),
        Err(err) if err.is_panic() => Termination::Panicked(panic_message(&*err.into_panic())),
        Err(_) => Termination::Aborted { confirmed: true },
    }
}

pub(super) async fn supervise<R: ReplicationRuntime>(
    inner: Arc<Inner<R>>,
    id: PipelineId,
    run_id: RunId,
    spec: Arc<PipelineSpec>,
    token: CancellationToken,
    effects: EffectsReport,
) {
    let (ready, mut ready_rx) = ReadySignal::channel();
    let ctx = RunContext { run_id, shutdown: token.clone(), ready, effects };
    let mut handle = tokio::spawn(inner.runtime.run(spec, ctx).in_current_span());

    let grace = inner.settings.shutdown.stop_grace_period();
    let abort_timeout = inner.settings.shutdown.abort_timeout();
    // The grace period starts at the first stop request.
    let deadline = async {
        token.cancelled().await;
        tokio::time::sleep(grace).await;
    };
    tokio::pin!(deadline);
    let mut awaiting_ready = true;

    let termination = loop {
        tokio::select! {
            biased;
            joined = &mut handle => break from_join(joined),
            signal = &mut ready_rx, if awaiting_ready => {
                awaiting_ready = false;
                if signal.is_ok() {
                    inner.mark_running(&id, run_id);
                }
            }
            () = &mut deadline => {
                warn!(
                    grace_ms = grace.as_millis() as u64,
                    "execution did not stop within the grace period; aborting task"
                );
                handle.abort();
                break match tokio::time::timeout(abort_timeout, &mut handle).await {
                    Ok(Ok(returned)) => Termination::Returned(returned),
                    Ok(Err(err)) if err.is_panic() => {
                        Termination::Panicked(panic_message(&*err.into_panic()))
                    }
                    Ok(Err(_)) => Termination::Aborted { confirmed: true },
                    Err(_) => {
                        warn!(
                            abort_timeout_ms = abort_timeout.as_millis() as u64,
                            "aborted task did not terminate; leaving its capacity slot occupied"
                        );
                        Termination::Aborted { confirmed: false }
                    }
                };
            }
        }
    };

    inner.finish(&id, run_id, termination);
}
