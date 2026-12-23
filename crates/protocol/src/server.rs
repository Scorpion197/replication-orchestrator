use std::{future::Future, time::Duration};

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};
use tracing::warn;

use crate::{
    CallError, MAX_MESSAGE_BYTES, PROTOCOL_VERSION, WorkerApi, convert, pb,
    pb::worker_service_server::{WorkerService, WorkerServiceServer},
};

/// Adapts a [`WorkerApi`] implementation to the generated gRPC service.
#[derive(Debug, Clone)]
pub struct Service<A> {
    api: A,
}

pub fn service<A: WorkerApi>(api: A) -> WorkerServiceServer<Service<A>> {
    WorkerServiceServer::new(Service { api })
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

/// Serves the protocol until `shutdown` completes.
pub async fn serve<A: WorkerApi>(
    api: A,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), tonic::transport::Error> {
    tonic::transport::Server::builder()
        .concurrency_limit_per_connection(32)
        .timeout(Duration::from_secs(30))
        .add_service(service(api))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}

fn check_version(version: u32) -> Result<(), Status> {
    if version == PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(Status::failed_precondition(format!(
            "unsupported protocol version {version}; this worker speaks {PROTOCOL_VERSION}"
        )))
    }
}

fn status(err: CallError) -> Status {
    match err {
        CallError::Unavailable(m) => Status::unavailable(m),
        CallError::Rejected(m) => Status::invalid_argument(m),
        CallError::Incompatible(m) => Status::failed_precondition(m),
        CallError::TooLarge(m) => Status::resource_exhausted(m),
    }
}

#[tonic::async_trait]
impl<A: WorkerApi> WorkerService for Service<A> {
    async fn describe_worker(
        &self,
        request: Request<pb::DescribeWorkerRequest>,
    ) -> Result<Response<pb::DescribeWorkerResponse>, Status> {
        check_version(request.get_ref().protocol_version)?;
        let info = self.api.describe().await.map_err(status)?;
        Ok(Response::new(convert::info_to_pb(&info)))
    }

    async fn list_executions(
        &self,
        request: Request<pb::ListExecutionsRequest>,
    ) -> Result<Response<pb::ListExecutionsResponse>, Status> {
        check_version(request.get_ref().protocol_version)?;
        let inventory = self.api.inventory().await.map_err(status)?;
        Ok(Response::new(convert::inventory_to_pb(&inventory)))
    }

    async fn apply_intent(
        &self,
        request: Request<pb::ApplyIntentRequest>,
    ) -> Result<Response<pb::ApplyIntentResponse>, Status> {
        let message = request.into_inner();
        check_version(message.protocol_version)?;
        let command = convert::command_from_pb(message).map_err(|reason| {
            warn!(%reason, "malformed ApplyIntent rejected");
            Status::invalid_argument(format!("malformed command: {reason}"))
        })?;
        let result = self.api.apply(command).await.map_err(status)?;
        Ok(Response::new(convert::result_to_pb(&result)))
    }

    async fn retire_assignment(
        &self,
        request: Request<pb::RetireAssignmentRequest>,
    ) -> Result<Response<pb::RetireAssignmentResponse>, Status> {
        let message = request.into_inner();
        check_version(message.protocol_version)?;
        let command = convert::retire_from_pb(message).map_err(|reason| {
            warn!(%reason, "malformed RetireAssignment rejected");
            Status::invalid_argument(format!("malformed retirement: {reason}"))
        })?;
        let result = self.api.retire(command).await.map_err(status)?;
        Ok(Response::new(convert::retire_result_to_pb(&result)))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::SystemTime,
    };

    use ro_common::{EtlPipelineId, PipelineDefinition, PipelineId, RuntimeOptions};

    use super::*;
    use crate::{
        ApplyOutcome, ApplyResult, Intent, IntentCommand, Inventory, WorkerInfo,
        convert::command_to_pb,
    };

    #[derive(Debug, Clone, Default)]
    struct Counting(Arc<AtomicUsize>);

    impl WorkerApi for Counting {
        async fn describe(&self) -> Result<WorkerInfo, CallError> {
            Ok(WorkerInfo {
                worker_id: "w".into(),
                incarnation: "i".into(),
                protocol_version: PROTOCOL_VERSION,
                active_executions: 0,
                max_active_executions: 1,
                unconfirmed_tasks: 0,
                draining: false,
                started_at: SystemTime::now(),
                profiles: Default::default(),
                features: Default::default(),
                max_retired_assignments: 0,
            })
        }
        async fn inventory(&self) -> Result<Inventory, CallError> {
            Err(CallError::TooLarge("too many".into()))
        }
        async fn apply(&self, c: IntentCommand) -> Result<ApplyResult, CallError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ApplyResult {
                outcome: ApplyOutcome::Accepted,
                message: String::new(),
                worker_id: c.worker_id,
                incarnation: c.incarnation,
                command_id: c.command_id,
                execution: None,
            })
        }
        async fn retire(&self, c: crate::RetireCommand) -> Result<crate::RetireResult, CallError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(crate::RetireResult {
                outcome: crate::RetireOutcome::Recognized,
                message: String::new(),
                worker_id: c.worker_id,
                incarnation: c.incarnation,
                retirement: None,
            })
        }
    }

    fn command() -> IntentCommand {
        IntentCommand {
            pipeline_id: PipelineId::new("orders").unwrap(),
            assignment_id: "a".into(),
            worker_id: "w".into(),
            incarnation: "i".into(),
            generation: 2,
            intent: Intent::Running,
            command_id: "a/i/2/running".into(),
            definition: PipelineDefinition {
                id: PipelineId::new("orders").unwrap(),
                etl_pipeline_id: EtlPipelineId::new("ro_orders").unwrap(),
                publication: "orders_pub".into(),
                source_profile: "s".into(),
                source_scope: "h:1".into(),
                state_profile: "t".into(),
                state_scope: "h:2/db".into(),
                destination_profile: "d".into(),
                destination_scope: "http://h:3".into(),
                destination_namespace: "ns".into(),
                options: RuntimeOptions { batch_max_fill_ms: Some(5), ..Default::default() },
            },
            assignment_generation: 1,
        }
    }

    // W02: unsupported versions and malformed commands never reach the worker.
    #[tokio::test]
    async fn rejects_wrong_version_and_malformed_commands_without_side_effects() {
        let api = Counting::default();
        let svc = Service { api: api.clone() };

        let mut wrong = command_to_pb(&command());
        wrong.protocol_version = 99;
        let err = svc.apply_intent(Request::new(wrong)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
        let err = svc
            .describe_worker(Request::new(pb::DescribeWorkerRequest { protocol_version: 2 }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);

        type Mutate = fn(&mut pb::ApplyIntentRequest);
        let cases: [Mutate; 6] = [
            |m| m.pipeline_id = "Bad Id".into(),
            |m| m.generation = 0,
            |m| m.intent = 0,
            |m| m.definition = None,
            |m| m.command_id.clear(),
            |m| m.definition.as_mut().unwrap().options_json = r#"{"surprise":1}"#.into(),
        ];
        for mutate in cases {
            let mut bad = command_to_pb(&command());
            mutate(&mut bad);
            let err = svc.apply_intent(Request::new(bad)).await.unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err:?}");
        }
        assert_eq!(api.0.load(Ordering::SeqCst), 0);

        let ok = svc.apply_intent(Request::new(command_to_pb(&command()))).await.unwrap();
        assert_eq!(ok.get_ref().command_id, "a/i/2/running");
        assert_eq!(api.0.load(Ordering::SeqCst), 1);

        let err = svc
            .list_executions(Request::new(pb::ListExecutionsRequest { protocol_version: 1 }))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    }

    #[test]
    fn command_round_trips() {
        let original = command();
        let decoded = convert::command_from_pb(command_to_pb(&original)).unwrap();
        assert_eq!(decoded, original);
    }
}
