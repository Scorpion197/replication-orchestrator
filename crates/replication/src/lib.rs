use std::{fmt, future::Future, sync::Arc};

use ro_common::{PipelineSpec, RunId};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

#[cfg(feature = "etl")]
pub mod etl_runtime;
#[cfg(feature = "fake")]
pub mod fake;
mod redact;

pub use redact::Redactor;

pub trait ReplicationRuntime: Send + Sync + fmt::Debug + 'static {
    /// Must notify `ready` once initialised and return Ok only after a requested shutdown completed.
    fn run(
        &self,
        spec: Arc<PipelineSpec>,
        ctx: RunContext,
    ) -> impl Future<Output = Result<(), ReplicationError>> + Send + 'static;
}

#[derive(Debug)]
pub struct RunContext {
    pub run_id: RunId,
    pub shutdown: CancellationToken,
    pub ready: ReadySignal,
}

#[derive(Debug)]
pub struct ReadySignal(oneshot::Sender<()>);

impl ReadySignal {
    pub fn channel() -> (Self, oneshot::Receiver<()>) {
        let (tx, rx) = oneshot::channel();
        (Self(tx), rx)
    }

    pub fn notify(self) {
        let _ = self.0.send(());
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Startup,
    Execution,
    Shutdown,
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Startup => "startup",
            Self::Execution => "execution",
            Self::Shutdown => "shutdown",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Config,
    Secret,
    Source,
    Destination,
    Engine,
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{phase} failed ({kind}): {message}")]
pub struct ReplicationError {
    pub phase: Phase,
    pub kind: ErrorKind,
    pub message: String,
}

impl ReplicationError {
    pub fn new(phase: Phase, kind: ErrorKind, message: impl Into<String>) -> Self {
        Self { phase, kind, message: message.into() }
    }
}
