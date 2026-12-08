pub mod console;
pub mod logging;
pub mod manager;

pub use manager::{
    ManagerError, PipelineManager, ShutdownOutcome, ShutdownReport, StartAccepted, StopOutcome,
    WaitError, WorkerStatus,
};
