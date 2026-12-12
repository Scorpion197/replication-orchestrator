use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use ro_common::{ConfigIssue, PipelineId};
use ro_store::{Catalog, DesiredState, IdentityConflict, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::error;

use crate::{
    profiles::CreatePipeline,
    runtime::{Runtime, RuntimeError},
    service::{Controller, ServiceError},
};

type Ctl<S, RT> = State<Arc<Controller<S, RT>>>;

pub fn router<S: Catalog, RT: Runtime>(controller: Arc<Controller<S, RT>>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/readyz", get(readyz::<S, RT>))
        .route("/v1/pipelines", get(list::<S, RT>).post(create::<S, RT>))
        .route("/v1/pipelines/{id}", get(get_one::<S, RT>))
        .route("/v1/pipelines/{id}/start", post(start::<S, RT>))
        .route("/v1/pipelines/{id}/stop", post(stop::<S, RT>))
        .route("/v1/pipelines/{id}/retry", post(retry::<S, RT>))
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
            ServiceError::Runtime(RuntimeError::Unavailable(_)) => Self::new(
                S::SERVICE_UNAVAILABLE,
                "runtime_unavailable",
                "worker runtime observation unavailable",
            ),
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

async fn readyz<S: Catalog, RT: Runtime>(State(c): Ctl<S, RT>) -> Response {
    let (ready, body) = c.ready().await;
    let status = if ready { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (status, Json(body)).into_response()
}

async fn list<S: Catalog, RT: Runtime>(State(c): Ctl<S, RT>) -> Result<Response, ApiError> {
    let pipelines = c.list().await?;
    Ok(Json(json!({ "pipelines": pipelines })).into_response())
}

async fn get_one<S: Catalog, RT: Runtime>(
    State(c): Ctl<S, RT>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    Ok(Json(c.get(&id).await?).into_response())
}

async fn create<S: Catalog, RT: Runtime>(
    State(c): Ctl<S, RT>,
    body: Result<Json<CreatePipeline>, JsonRejection>,
) -> Result<Response, ApiError> {
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let (created, view) = c.create(request).await?;
    let status = if created { StatusCode::CREATED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn intent<S: Catalog, RT: Runtime>(
    c: &Controller<S, RT>,
    id: &str,
    desired: DesiredState,
) -> Result<Response, ApiError> {
    let id = parse_id(id)?;
    let view = c.set_desired(&id, desired).await?;
    let status = if view.changed { StatusCode::ACCEPTED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn start<S: Catalog, RT: Runtime>(
    State(c): Ctl<S, RT>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Running).await
}

async fn stop<S: Catalog, RT: Runtime>(
    State(c): Ctl<S, RT>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Stopped).await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryRequest {
    expected_generation: u64,
}

async fn retry<S: Catalog, RT: Runtime>(
    State(c): Ctl<S, RT>,
    Path(id): Path<String>,
    body: Result<Json<RetryRequest>, JsonRejection>,
) -> Result<Response, ApiError> {
    let id = parse_id(&id)?;
    let Json(request) = body.map_err(|r| bad_json(&r))?;
    let view = c.retry(&id, request.expected_generation).await?;
    Ok((StatusCode::ACCEPTED, Json(view)).into_response())
}
