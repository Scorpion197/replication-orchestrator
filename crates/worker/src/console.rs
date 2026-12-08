use std::time::Duration;

use ro_common::{LifecycleState, PipelineId};
use ro_replication::ReplicationRuntime;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

use crate::manager::PipelineManager;

const HELP: &str = "\
commands:
  list                         status of every pipeline
  status <id>                  status of one pipeline
  start <id>                   start (or restart) a pipeline
  stop <id>                    request a graceful stop
  wait <id> <state> [secs]     wait until the pipeline reaches a state (default 60s)
  worker                       worker capacity counters
  shutdown | quit              graceful worker shutdown
  help                         this text";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsoleExit {
    Shutdown,
    InputClosed,
}

fn parse_state(text: &str) -> Option<LifecycleState> {
    Some(match text.to_ascii_lowercase().as_str() {
        "pending" => LifecycleState::Pending,
        "starting" => LifecycleState::Starting,
        "running" => LifecycleState::Running,
        "stopping" => LifecycleState::Stopping,
        "stopped" => LifecycleState::Stopped,
        "failed" => LifecycleState::Failed,
        _ => return None,
    })
}

pub async fn execute<R: ReplicationRuntime>(
    manager: &PipelineManager<R>,
    line: &str,
) -> Option<String> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let id = |index: usize| -> Result<PipelineId, String> {
        let raw = words.get(index).ok_or_else(|| "missing pipeline id".to_owned())?;
        PipelineId::new(*raw).map_err(|e| e.to_string())
    };
    let response = match words.as_slice() {
        [] => String::new(),
        ["help"] => HELP.to_owned(),
        ["shutdown" | "quit" | "exit"] => return None,
        ["list"] => {
            let lines: Vec<String> = manager.list().iter().map(ToString::to_string).collect();
            lines.join("\n")
        }
        ["worker"] => format!("{:?}", manager.worker_status()),
        ["status", _] => match id(1) {
            Ok(id) => match manager.status(&id) {
                Ok(status) => status.to_string(),
                Err(err) => format!("error: {err}"),
            },
            Err(err) => format!("error: {err}"),
        },
        ["start", _] => match id(1) {
            Ok(id) => match manager.start(&id) {
                Ok(accepted) => format!(
                    "ok: start accepted for {id} (run {}, attempt {})",
                    accepted.run_id, accepted.attempt
                ),
                Err(err) => format!("error: {err}"),
            },
            Err(err) => format!("error: {err}"),
        },
        ["stop", _] => match id(1) {
            Ok(id) => match manager.stop(&id) {
                Ok(outcome) => format!("ok: {outcome:?}"),
                Err(err) => format!("error: {err}"),
            },
            Err(err) => format!("error: {err}"),
        },
        ["wait", _, state, rest @ ..] => {
            let secs = rest.first().and_then(|s| s.parse::<u64>().ok()).unwrap_or(60);
            match (id(1), parse_state(state)) {
                (Ok(id), Some(target)) => {
                    match manager
                        .wait_for(&id, Duration::from_secs(secs), |s| s.state == target)
                        .await
                    {
                        Ok(status) => format!("ok: {status}"),
                        Err(err) => format!("error: {err}"),
                    }
                }
                (Err(err), _) => format!("error: {err}"),
                (_, None) => format!("error: unknown state {state:?}"),
            }
        }
        _ => format!("error: unrecognised command {line:?}; try `help`"),
    };
    Some(response)
}

pub async fn run<R, I, O>(manager: PipelineManager<R>, input: I, mut output: O) -> ConsoleExit
where
    R: ReplicationRuntime,
    I: AsyncBufRead + Unpin,
    O: AsyncWrite + Unpin,
{
    let mut lines = input.lines();
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) | Err(_) => return ConsoleExit::InputClosed,
        };
        let Some(response) = execute(&manager, &line).await else {
            return ConsoleExit::Shutdown;
        };
        if !response.is_empty() {
            let _ = output.write_all(format!("{response}\n").as_bytes()).await;
            let _ = output.flush().await;
        }
    }
}
