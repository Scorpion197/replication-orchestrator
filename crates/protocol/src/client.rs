use std::time::Duration;

use tonic::{Code, Request, Status, transport::Channel};

use crate::{
    ApplyResult, CallError, IntentCommand, Inventory, MAX_MESSAGE_BYTES, PROTOCOL_VERSION,
    RetireCommand, RetireResult, WorkerApi, WorkerInfo, convert, pb,
    pb::worker_service_client::WorkerServiceClient,
};

/// gRPC client for one worker endpoint. Every call has a deadline; the
/// channel reconnects on demand, so an unreachable worker never blocks
/// construction.
#[derive(Debug, Clone)]
pub struct GrpcWorker {
    client: WorkerServiceClient<Channel>,
    timeout: Duration,
}

impl GrpcWorker {
    pub fn new(endpoint: &str, timeout: Duration) -> Result<Self, String> {
        let channel = Channel::from_shared(endpoint.to_owned())
            .map_err(|e| format!("invalid worker endpoint {endpoint:?}: {e}"))?
            .connect_timeout(timeout)
            .timeout(timeout)
            .tcp_nodelay(true)
            .connect_lazy();
        let client = WorkerServiceClient::new(channel)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Ok(Self { client, timeout })
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.set_timeout(self.timeout);
        request
    }
}

fn call_error(status: &Status) -> CallError {
    let message = format!("{:?}: {}", status.code(), status.message());
    match status.code() {
        Code::InvalidArgument => CallError::Rejected(message),
        Code::FailedPrecondition => CallError::Incompatible(message),
        Code::ResourceExhausted => CallError::TooLarge(message),
        _ => CallError::Unavailable(message),
    }
}

fn malformed(what: &str, reason: &str) -> CallError {
    CallError::Unavailable(format!("unreadable {what} response: {reason}"))
}

impl WorkerApi for GrpcWorker {
    async fn describe(&self) -> Result<WorkerInfo, CallError> {
        let request =
            self.request(pb::DescribeWorkerRequest { protocol_version: PROTOCOL_VERSION });
        let response =
            self.client.clone().describe_worker(request).await.map_err(|s| call_error(&s))?;
        convert::info_from_pb(response.into_inner()).map_err(|e| malformed("describe", &e))
    }

    async fn inventory(&self) -> Result<Inventory, CallError> {
        let request =
            self.request(pb::ListExecutionsRequest { protocol_version: PROTOCOL_VERSION });
        let response =
            self.client.clone().list_executions(request).await.map_err(|s| call_error(&s))?;
        convert::inventory_from_pb(response.into_inner()).map_err(|e| malformed("inventory", &e))
    }

    async fn apply(&self, command: IntentCommand) -> Result<ApplyResult, CallError> {
        let request = self.request(convert::command_to_pb(&command));
        let response =
            self.client.clone().apply_intent(request).await.map_err(|s| call_error(&s))?;
        convert::result_from_pb(response.into_inner()).map_err(|e| malformed("apply", &e))
    }

    async fn retire(&self, command: RetireCommand) -> Result<RetireResult, CallError> {
        let request = self.request(convert::retire_to_pb(&command));
        let response =
            self.client.clone().retire_assignment(request).await.map_err(|s| call_error(&s))?;
        convert::retire_result_from_pb(response.into_inner()).map_err(|e| malformed("retire", &e))
    }
}
