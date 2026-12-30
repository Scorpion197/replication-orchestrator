use std::sync::Arc;

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{MatchedPath, Path, Query, Request, State, rejection::JsonRejection},
    http::{HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use chrono::{DateTime, Utc};
use ro_common::{ConfigIssue, PipelineId};
use ro_protocol::WorkerApi;
use ro_store::{
    Catalog, CommandRecord, DesiredState, IdentityConflict, RequestKey, StoreError, StoredResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tracing::{Instrument, debug, error};

use crate::{
    handover::{DrainBody, EvidenceBody, HandoverBody},
    profiles::CreatePipeline,
    scheduling::ResourceRequest,
    service::{Controller, REQUEST, RecoverRequest, ServiceError},
};

/// Header that makes a mutation safe to retry, through any replica.
pub const IDEMPOTENCY_KEY: &str = "idempotency-key";
/// Set on a response replayed from an earlier request with the same key.
pub const REPLAYED: &str = "idempotent-replayed";
const MAX_BODY: usize = 1024 * 1024;
/// Correlates one request across logs; generated when the client sends none.
pub const REQUEST_ID: &str = "x-request-id";

type Ctl<S, W> = State<Arc<Controller<S, W>>>;

pub fn router<S: Catalog, W: WorkerApi>(controller: Arc<Controller<S, W>>) -> Router {
    Router::new()
        .route("/healthz", get(|| async { Json(json!({ "status": "ok" })) }))
        .route("/readyz", get(readyz::<S, W>))
        .route("/metrics", get(metrics_text))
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
        .route("/v1/controllers", get(controllers::<S, W>))
        .route("/v1/outbox", get(outbox::<S, W>))
        .route("/v1/outbox/events", get(outbox_events::<S, W>))
        .fallback(|| async {
            ApiError::new(StatusCode::NOT_FOUND, "route_not_found", "no such route")
        })
        // Route layers run after routing, so both see the route template.
        .route_layer(middleware::from_fn_with_state(Arc::clone(&controller), idempotency::<S, W>))
        .route_layer(middleware::from_fn_with_state(Arc::clone(&controller), observe::<S, W>))
        .with_state(controller)
}

/// Prometheus exposition of this process (controller and upstream metrics).
async fn metrics_text() -> Response {
    match ro_telemetry::global() {
        Some(t) => ([("content-type", "text/plain; version=0.0.4")], t.render()).into_response(),
        None => ApiError::new(StatusCode::NOT_FOUND, "metrics_disabled", "RO_METRICS=off")
            .into_response(),
    }
}

/// Counts and times each request by route template, and runs it in a span
/// carrying the request id, which is echoed back.
async fn observe<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    request: Request,
    next: Next,
) -> Response {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let started = std::time::Instant::now();
    let method = ro_telemetry::method_label(request.method().as_str());
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_owned(), |p| p.as_str().to_owned());
    let id = request
        .headers()
        .get(REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .filter(|v| valid_key(v) && v.len() <= 64)
        .map_or_else(
            || {
                format!(
                    "{}-{}",
                    c.incarnation,
                    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                )
            },
            str::to_owned,
        );
    let span = tracing::info_span!("http", request_id = %id, method, route = %route);
    let mut response = next.run(request).instrument(span.clone()).await;
    let status = response.status().as_u16();
    ro_telemetry::http_request(method, &route, status, started.elapsed());
    if method != "GET" {
        span.in_scope(|| {
            tracing::info!(
                status,
                elapsed_ms = started.elapsed().as_millis() as u64,
                replayed = response.headers().contains_key(REPLAYED),
                "management request"
            )
        });
    }
    if let Ok(value) = HeaderValue::from_str(&id) {
        response.headers_mut().insert(REQUEST_ID, value);
    }
    response
}

/// Binds every POST and PUT to its `Idempotency-Key`. A key that already
/// committed answers with the stored response, through any replica; the same
/// key with another body is 409. The mutation and the key commit together.
async fn idempotency<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    request: Request,
    next: Next,
) -> Response {
    if !matches!(*request.method(), Method::POST | Method::PUT) {
        return next.run(request).await;
    }
    let key = match request.headers().get(IDEMPOTENCY_KEY).map(HeaderValue::to_str) {
        None if c.settings.require_idempotency_key => {
            return ApiError::new(
                StatusCode::PRECONDITION_REQUIRED,
                "idempotency_key_required",
                "send an Idempotency-Key header; retry with the same key after an unknown outcome",
            )
            .into_response();
        }
        None => return next.run(request).await,
        Some(Ok(k)) if valid_key(k) => k.to_owned(),
        Some(_) => {
            return ApiError::new(
                StatusCode::BAD_REQUEST,
                "invalid_idempotency_key",
                "the key must be 1-200 printable ASCII characters",
            )
            .into_response();
        }
    };
    let (parts, body) = request.into_parts();
    let Ok(bytes) = to_bytes(body, MAX_BODY).await else {
        return ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "invalid_request", "body too large")
            .into_response();
    };
    let request_key = RequestKey {
        scope: format!("{} {}", parts.method, parts.uri.path()),
        key,
        fingerprint: fingerprint(&bytes),
        controller: c.incarnation.clone(),
    };
    match c.store.stored_response(&request_key).await {
        Ok(Some(stored)) => return replay(stored),
        Ok(None) => {}
        Err(err) => return ApiError::from(ServiceError::Store(err)).into_response(),
    }
    let request = Request::from_parts(parts, Body::from(bytes));
    let response = REQUEST.scope(request_key.clone(), next.run(request)).await;
    if response.headers().contains_key(REPLAYED) || !response.status().is_success() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, usize::MAX).await.unwrap_or_default();
    if let Ok(value) = serde_json::from_slice::<Value>(&bytes)
        && let Err(err) = c.store.record_response(&request_key, parts.status.as_u16(), &value).await
    {
        // The summary stored at commit answers replays instead.
        debug!(error = %err, "full response not recorded for the idempotency key");
    }
    Response::from_parts(parts, Body::from(bytes))
}

fn valid_key(key: &str) -> bool {
    (1..=200).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic())
}

/// SHA-256 of the body as canonical JSON (sorted keys, no whitespace).
fn fingerprint(body: &[u8]) -> String {
    let canonical = match serde_json::from_slice::<Value>(body) {
        Ok(value) => canonical(&value).into_bytes(),
        Err(_) => body.to_vec(),
    };
    Sha256::digest(&canonical).iter().map(|b| format!("{b:02x}")).collect()
}

fn canonical(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let fields: Vec<String> = keys
                .into_iter()
                .map(|k| format!("{}:{}", Value::String(k.clone()), canonical(&map[k])))
                .collect();
            format!("{{{}}}", fields.join(","))
        }
        Value::Array(items) => {
            format!("[{}]", items.iter().map(canonical).collect::<Vec<_>>().join(","))
        }
        other => other.to_string(),
    }
}

fn replay(stored: StoredResponse) -> Response {
    let status = StatusCode::from_u16(stored.status).unwrap_or(StatusCode::OK);
    let mut response = (status, Json(stored.body)).into_response();
    let headers = response.headers_mut();
    headers.insert(REPLAYED, HeaderValue::from_static("true"));
    if let Ok(v) = HeaderValue::from_str(&stored.controller) {
        headers.insert("idempotent-original-controller", v);
    }
    response
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    issues: Vec<ConfigIssue>,
    replay: Option<Box<StoredResponse>>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into(), issues: Vec::new(), replay: None }
    }
}

#[derive(Serialize)]
struct IssueBody<'a> {
    field: &'a str,
    message: &'a str,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if let Some(stored) = self.replay {
            return replay(*stored);
        }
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
                replay: None,
            },
            ServiceError::InvalidResources(issues) => Self {
                status: S::UNPROCESSABLE_ENTITY,
                code: "invalid_resource_declaration",
                message: "the resource declaration is invalid".into(),
                issues,
                replay: None,
            },
            ServiceError::Replayed(stored) => {
                let mut e = Self::new(S::OK, "replayed", "");
                e.replay = Some(Box::new(stored));
                e
            }
            ServiceError::ConfigMismatch(reason) => {
                Self::new(S::SERVICE_UNAVAILABLE, "config_mismatch", reason)
            }
            ServiceError::Store(StoreError::IdempotencyConflict) => Self::new(
                S::CONFLICT,
                "idempotency_key_reused",
                "this Idempotency-Key was used with a different request body",
            ),
            ServiceError::Store(StoreError::StaleIntent { expected, current }) => Self::new(
                S::CONFLICT,
                "stale_intent",
                format!(
                    "expected generation {expected}, but the pipeline is at generation {current}; \
                     read it and decide again"
                ),
            ),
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

/// Optional body of start and stop: commit only at this generation.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentBody {
    expected_generation: Option<u64>,
}

async fn intent<S: Catalog, W: WorkerApi>(
    c: &Controller<S, W>,
    id: &str,
    desired: DesiredState,
    request: Request,
) -> Result<Response, ApiError> {
    let id = parse_id(id)?;
    let bytes = to_bytes(request.into_body(), MAX_BODY).await.map_err(|_| {
        ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "invalid_request", "body too large")
    })?;
    let body: IntentBody = if bytes.iter().all(u8::is_ascii_whitespace) {
        IntentBody::default()
    } else {
        serde_json::from_slice(&bytes).map_err(|e| {
            ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", strip_quoted(&e.to_string()))
        })?
    };
    let view = c.set_desired_expected(&id, desired, body.expected_generation).await?;
    let status = if view.changed { StatusCode::ACCEPTED } else { StatusCode::OK };
    Ok((status, Json(view)).into_response())
}

async fn start<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Running, request).await
}

async fn stop<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    Path(id): Path<String>,
    request: Request,
) -> Result<Response, ApiError> {
    intent(&c, &id, DesiredState::Stopped, request).await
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

async fn controllers<S: Catalog, W: WorkerApi>(State(c): Ctl<S, W>) -> Result<Response, ApiError> {
    let replicas = c.store.controllers(QUEUE_DEFAULT).await.map_err(ServiceError::from)?;
    Ok(Json(json!({
        "this": { "replica_id": c.replica_id, "incarnation": c.incarnation,
                  "config_revision": c.placement.budgets.revision },
        "note": "diagnostics only: a listed replica holds no authority",
        "controllers": replicas,
    }))
    .into_response())
}

#[derive(Debug, Serialize)]
struct CommandView {
    command_id: String,
    kind: &'static str,
    pipeline_id: PipelineId,
    assignment_id: String,
    worker_id: String,
    incarnation: String,
    generation: u64,
    intent: Option<DesiredState>,
    handover_id: Option<String>,
    state: String,
    may_have_escaped: bool,
    attempt: u32,
    claimed_by: Option<String>,
    claim_expires_at: Option<DateTime<Utc>>,
    observed_sequence: u64,
    last_outcome: Option<String>,
    migrated: bool,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<CommandRecord> for CommandView {
    fn from(c: CommandRecord) -> Self {
        Self {
            command_id: c.command_id,
            kind: c.kind.as_str(),
            pipeline_id: c.pipeline_id,
            assignment_id: c.assignment_id,
            worker_id: c.worker_id,
            incarnation: c.incarnation,
            generation: c.generation,
            intent: c.intent,
            handover_id: c.handover_id,
            state: c.state.to_string(),
            may_have_escaped: c.may_have_escaped,
            attempt: c.attempt,
            claimed_by: c.claimed_by,
            claim_expires_at: c.claim_expires_at,
            observed_sequence: c.observed_sequence,
            last_outcome: c.last_outcome,
            migrated: c.migrated,
            created_at: c.created_at,
            updated_at: c.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutboxQuery {
    pipeline_id: Option<String>,
    #[serde(default)]
    all: bool,
    limit: Option<usize>,
}

/// Outbox counters and commands, newest first; pending only unless `all=true`.
async fn outbox<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    query: Result<Query<OutboxQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|r| {
        ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", strip_quoted(&r.body_text()))
    })?;
    let pipeline = query.pipeline_id.as_deref().map(parse_id).transpose()?;
    let limit = query.limit.unwrap_or(QUEUE_DEFAULT).clamp(1, QUEUE_MAX);
    let stats = c.store.outbox_stats().await.map_err(ServiceError::from)?;
    let commands =
        c.store.commands(pipeline.as_ref(), !query.all, limit).await.map_err(ServiceError::from)?;
    let commands: Vec<CommandView> = commands.into_iter().map(Into::into).collect();
    Ok(Json(json!({ "stats": stats, "commands": commands })).into_response())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EventsQuery {
    command_id: String,
}

/// Claims, results and supersession of one command, oldest first.
async fn outbox_events<S: Catalog, W: WorkerApi>(
    State(c): Ctl<S, W>,
    query: Result<Query<EventsQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|r| {
        ApiError::new(StatusCode::BAD_REQUEST, "invalid_request", strip_quoted(&r.body_text()))
    })?;
    let events = c.store.command_events(&query.command_id).await.map_err(ServiceError::from)?;
    Ok(Json(json!({ "command_id": query.command_id, "events": events })).into_response())
}
