use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use ro_common::{ConfigIssue, PipelineId};
use ro_protocol::WorkerApi;
use ro_store::{Catalog, DesiredState, IdentityConflict, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::{
    handover::{DrainBody, EvidenceBody, HandoverBody},
    profiles::CreatePipeline,
    scheduling::ResourceRequest,
    service::{Controller, RecoverRequest, ServiceError},
};

type Ctl<S, W> = State<Arc<Controller<S, W>>>;

pub fn router<S: Catalog, W: WorkerApi>(controller: Arc<Controller<S, W>>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/readyz", get(readyz::<S, W>))
        .route("/v1/pipelines", get(list::<S, W>).post(create::<S, W>))
        .route("/v1/pipelines/{id}", get(get_one::<S, W>))
        .route("/v1/pipelines/{id}/start", post(start::<S, W>))
        .route("/v1/pipelines/{id}/stop", post(stop::<S, W>))
        .route("/v1/pipelines/{id}/retry", post(retry::<S, W>))
        .route("/v1/pipelines/{id}/assignment", put(assign::<S, W>))
        .route("/v1/pipelines/{id}/resources", put(declare::<S, W>))
        .route("/v1/source-budgets", get(source_budgets::<S, W>))
        .route("/v1/scheduling/queue", get(queue::<S, W>))
        .route("/v1/workers", get(workers::<S, W>))
        .route("/v1/workers/{id}", get(worker::<S, W>))
        .route("/v1/workers/{id}/recover", post(recover::<S, W>))
        .route("/v1/workers/{id}/drain", post(drain::<S, W>))
        .route("/v1/workers/{id}/undrain", post(undrain::<S, W>))
        .route("/v1/pipelines/{id}/handover", post(request_handover::<S, W>))
        .route("/v1/pipelines/{id}/assignments", get(assignment_history::<S, W>))
        .route("/v1/handovers", get(list_handovers::<S, W>))
        .route("/v1/handovers/{id}", get(get_handover::<S, W>))
        .route("/v1/handovers/{id}/cancel", post(cancel_handover::<S, W>))
        .route("/v1/handovers/{id}/recovery-evidence", post(recovery_evidence::<S, W>))
        .fallback(|| async {
            ApiError::new(StatusCode::NOT_FOUND, "route_not_found", "no such route")
        })
        .with_state(controller)
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    issues: Vec<ConfigIssue>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into(), issues: Vec::new() }
    }
}

#[derive(Serialize)]
struct IssueBody<'a> {
    field: &'a str,
    message: &'a str,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let issues: Vec<_> =
            self.issues.iter().map(|i| IssueBody { field: &i.path, message: &i.message }).collect();
        let mut error = json!({ "code": self.code, "message": self.message });
        if !issues.is_empty() {
            error["issues"] = json!(issues);
        }
        (self.status, Json(json!({ "error": error }))).into_response()
    }
}

impl From<ServiceError> for ApiError {
    fn from(err: ServiceError) -> Self {
        use StatusCode as S;
        match err {
            ServiceError::Invalid(issues) => Self {
                status: S::UNPROCESSABLE_ENTITY,
                code: "invalid_definition",
                message: "the pipeline definition is invalid".into(),
                issues,
            },
            ServiceError::InvalidResources(issues) => Self {
                status: S::UNPROCESSABLE_ENTITY,
                code: "invalid_resource_declaration",
                message: "the resource declaration is invalid".into(),
                issues,
            },
            ServiceError::Store(StoreError::ResourcesRejected(reason)) => {
                Self::new(S::CONFLICT, "resources_rejected", reason)
            }
            ServiceError::Incompatible(reason) => {
                Self::new(S::CONFLICT, "incompatible_profiles", reason)
            }
            ServiceError::Store(StoreError::NotFound(id)) => {
                Self::new(S::NOT_FOUND, "pipeline_not_found", format!("pipeline {id} not found"))
            }
            ServiceError::Store(StoreError::Conflict(IdentityConflict::Id)) => Self::new(
                S::CONFLICT,
                "pipeline_exists",
                "a pipeline with this id exists with a different definition; definitions are immutable",
            ),
            ServiceError::Store(StoreError::Conflict(conflict)) => {
                Self::new(S::CONFLICT, "identity_conflict", conflict.to_string())
            }
            ServiceError::Store(StoreError::RetryRejected(reason)) => {
                Self::new(S::CONFLICT, "retry_rejected", reason.to_string())
            }
            ServiceError::RetryPrecondition(reason) => {
                Self::new(S::CONFLICT, "retry_rejected", reason)
            }
            ServiceError::Store(StoreError::Unavailable(_)) => Self::new(
                S::SERVICE_UNAVAILABLE,
                "store_unavailable",
                "orchestration store unavailable; the request was not acknowledged. A write's \
                 outcome may be unknown: read the pipeline before retrying",
            ),
            ServiceError::Store(StoreError::AssignRejected(reason)) => {
                Self::new(S::CONFLICT, "assignment_rejected", reason.to_string())
            }
            ServiceError::Store(StoreError::RecoveryRejected(reason)) => {
                Self::new(S::CONFLICT, "recovery_rejected", reason.to_string())
            }
            ServiceError::RecoveryPrecondition(reason) => {
                Self::new(S::CONFLICT, "recovery_rejected", reason)
            }
            ServiceError::UnknownWorker(id) => Self::new(
                S::NOT_FOUND,
                "worker_not_found",
                format!("worker {id} is not in the roster"),
            ),
            ServiceError::WorkerUnavailable(reason) => {
                Self::new(S::SERVICE_UNAVAILABLE, "worker_unavailable", reason)
            }
            ServiceError::Store(StoreError::HandoverNotFound(id)) => {
                Self::new(S::NOT_FOUND, "handover_not_found", format!("handover {id} not found"))
            }
            ServiceError::Store(StoreError::HandoverRejected(reason)) => {
                Self::new(S::CONFLICT, "handover_rejected", reason.to_string())
            }
            ServiceError::HandoverPrecondition(reason) => {
                Self::new(S::CONFLICT, "handover_rejected", reason)
            }
            ServiceError::InvalidRequest(reason) => {
                Self::new(S::UNPROCESSABLE_ENTITY, "invalid_request", reason)
            }
            ServiceError::ShuttingDown => Self::new(
                S::SERVICE_UNAVAILABLE,
                "shutting_down",
                "the control plane is shutting down",
            ),
            other => {
                error!(error = %other, "internal error while handling a request");
                Self::new(S::INTERNAL_SERVER_ERROR, "internal", "internal error")
            }
        }
    }
}

fn parse_id(raw: &str) -> Result<PipelineId, ApiError> {
    // Ids that cannot exist are reported as unknown rather than echoed back.
    PipelineId::new(raw).map_err(|_| {
        ApiError::new(StatusCode::NOT_FOUND, "pipeline_not_found", "pipeline not found")
    })
}

fn bad_json(rejection: &JsonRejection) -> ApiError {
    ApiError::new(rejection.status(), "invalid_request", strip_quoted(&rejection.body_text()))
}

/// Deserializer messages quote offending values; drop them so a misplaced
/// credential is never echoed back or logged.
fn strip_quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut quoted = false;
    for c in text.chars() {
        if c == '"' {
            if !quoted {
                out.push_str("\"<redacted>\"");
            }
            quoted = !quoted;
        } else if !quoted {
            out.push(c);
        }
    }
    out
}

async fn readyz<S: Catalog, W: WorkerApi>(State(c): Ctl<S, W>) -> Response {
    let (ready, body) = c.ready().await;
    let status = if ready { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(body)).into_response()
}

async fn list<S: Catalog, W: WorkerApi>(State(c): Ctl<S, W>) -> Result<Response, ApiError> {
    let pipelines = c.list().await?;
    Ok(Json(json!({ "pipelines": pipelines })).into_response())
}

async fn get_one<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    Ok(Json(c.get(&id).await?).into_response())
}

async fn create<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    body: Result<Json<CreatePipeline>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let (created, view) = c.create(request).await?;
    let status = if created { StatusCode::CREATED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn intent<S: Catalog, W: WorkerApi>(
    c: &Controller<S, W>,
    id: &str,
    desired: DesiredState,
) -> Result<Response, ApiError> {
    let id = parse_id(id)?;
    let view = c.set_desired(&id, desired).await?;
    let status = if view.changed { StatusCode::ACCEPTED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn start<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Running).await
}

async fn stop<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Stopped).await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryRequest {
    expected_generation: u64,
}

async fn retry<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<RetryRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let view = c.retry(&id, request.expected_generation).await?;
    Ok((StatusCode::ACCEPTED, Json(view)).into_response())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AssignRequest {
    worker_id: String,
}

async fn assign<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<AssignRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let view = c.assign(&id, &request.worker_id).await?;
    Ok(Json(view).into_response())
}

async fn workers<S: Catalog, W: WorkerApi>(State(c): Ctl<S, W>) -> Response {
    Json(json!({ "workers": c.workers().await })).into_response()
}

async fn worker<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    Ok(Json(c.worker(&id).await?).into_response())
}

async fn recover<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<RecoverRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    Ok(Json(c.recover(&id, request).await?).into_response())
}

async fn declare<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<ResourceRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    Ok(Json(c.declare_resources(&id, request).await?).into_response())
}

async fn source_budgets<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
) -> Result<Response, ApiError> {
    Ok(Json(json!({ "source_budgets": c.source_budgets().await? })).into_response())
}

const QUEUE_DEFAULT: usize = 100;
const QUEUE_MAX: usize = 1_000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueQuery {
    limit: Option<usize>,
}

/// Waiting running intents in queue order; at most `limit` (default 100, max 1000).
async fn queue<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    query: Result<Query<QueueQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|r| {
        ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", strip_quoted(&r.body_text()))
    })?;
    let limit = query.limit.unwrap_or(QUEUE_DEFAULT).clamp(1, QUEUE_MAX);
    Ok(Json(c.queue(limit).await?).into_response())
}

async fn request_handover<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<HandoverBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let (created, view) = c.request_handover(&id, request).await?;
    let status = if created { StatusCode::ACCEPTED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn assignment_history<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let current = c.get(&id).await?.assignment;
    let history = c.store.assignment_history(&id).await.map_err(ServiceError::from)?;
    Ok(Json(json!({ "current": current, "history": history })).into_response())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HandoverQuery {
    #[serde(default)]
    active: bool,
    limit: Option<usize>,
}

/// Newest first; `active=true` lists only nonterminal ones.
async fn list_handovers<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    query: Result<Query<HandoverQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|r| {
        ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", strip_quoted(&r.body_text()))
    })?;
    let limit = query.limit.unwrap_or(QUEUE_DEFAULT).clamp(1, QUEUE_MAX);
    Ok(Json(json!({ "handovers": c.list_handovers(query.active, limit).await? })).into_response())
}

async fn get_handover<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    Ok(Json(c.get_handover(&id).await?).into_response())
}

async fn cancel_handover<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    Ok(Json(c.cancel_handover(&id).await?).into_response())
}

async fn recovery_evidence<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Result<Json<EvidenceBody>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    Ok(Json(c.submit_evidence(&id, request).await?).into_response())
}

async fn drain<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    body: Option<Json<DrainBody>>,
) -> Result<Response, ApiError> {
    let request = body.map(|Json(b)| b).unwrap_or_default();
    Ok((StatusCode::ACCEPTED, Json(c.drain(&id, request).await?)).into_response())
}

async fn undrain<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    Ok(Json(c.undrain(&id).await?).into_response())
}
