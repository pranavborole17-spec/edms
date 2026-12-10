//! The dev API: backend developers push one QP for one endpoint into EDMS
//! instead of using the UI.
//!
//! - `POST /hashedtokens/edms/api/history/`     `ops: "test"`
//! - `POST /hashedtokens/edms/api/collections/` `ops: "test_and_insert" | "insert"`
//!
//! The route is write-only. It checks the body, hands the work to a compute
//! op in `edms-child` and answers `202 {transaction_id}` at once. The final
//! code (see `compute::api_status`, `pkg/status_codes.md`) is delivered over
//! `GET /hashedtokens/edms/api/ws` as a `DevApiResult` event. A compute op
//! can't send UI events, so when one stores something `announce` sends the
//! events the app's own routes send (collection and bookmark updates, a new
//! QP, History, the dashboard), and the open views reload. A call whose child
//! never reports back is closed with `COMPUTE_STALLED`.
//!
//! The compute ops are Hemang's (history) and Manorath's (collections). They
//! receive the task, the validated body and `job_id` (the transaction id)
//! as the payload, and report back to `/internal/callback` with
//! `{job_id, status, ...}` - an `ApiResult` plus the echoed `job_id`.
//!
//! Which params are mandatory is provisional until the Notion schema is
//! confirmed; `validate` is the one place to change.

use axum::{
    body::Bytes,
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use compute::api_status::{ApiResult, ApiStatus};
use serde_json::{json, Map, Value};
use std::time::Duration;
use tokio::sync::broadcast;

use crate::{
    events::ServerEvent,
    handlers::jobs::job_id_of,
    ipc::IpcCallback,
    jobs::{Job, JobStatus, JobTable},
    state::AppState,
};

/// A transaction whose child hasn't reported back after this long is closed
/// with `COMPUTE_STALLED`. Longer than a caller's own wait (about 15 s), so a
/// slow but live op still delivers its result.
pub const STALL_AFTER: Duration = Duration::from_secs(30);

const METHODS: [&str; 7] = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];
const MAX_TIMEOUT_MS: u64 = 120_000;
/// Job ops for this API all start with this, which is how a failed child's
/// callback is told apart from an Import/Export job's.
const OP_PREFIX: &str = "api_";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    History,
    Collections,
}

impl Route {
    fn name(self) -> &'static str {
        match self {
            Route::History => "history",
            Route::Collections => "collections",
        }
    }

    fn ops(self) -> &'static [&'static str] {
        match self {
            Route::History => &["test"],
            Route::Collections => &["test_and_insert", "insert"],
        }
    }
}

/// The compute task for a route and op, e.g. `api_collections_insert`.
pub fn task_name(route: Route, op: &str) -> String {
    format!("{OP_PREFIX}{}_{op}", route.name())
}

#[derive(Debug, PartialEq)]
pub struct ApiError {
    pub status: ApiStatus,
    pub detail: String,
}

fn err(status: ApiStatus, detail: impl Into<String>) -> ApiError {
    ApiError { status, detail: detail.into() }
}

/// A body that passed `validate`: the op and the body to hand to compute,
/// with the method upper-cased and the strings trimmed.
#[derive(Debug)]
pub struct Validated {
    pub op: String,
    pub payload: Map<String, Value>,
}

/// An optional string param: absent is fine, present must be a string.
fn opt_str<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, ApiError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(err(ApiStatus::InvalidParam, format!("'{key}' must be a string"))),
    }
}

fn require_str<'a>(obj: &'a Map<String, Value>, key: &str) -> Result<&'a str, ApiError> {
    match opt_str(obj, key)?.map(str::trim) {
        Some(s) if !s.is_empty() => Ok(s),
        _ => Err(err(ApiStatus::MissingParam, format!("'{key}' is required"))),
    }
}

/// Headers are an object of string values.
fn check_headers(obj: &Map<String, Value>, key: &str) -> Result<(), ApiError> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Object(m)) if m.values().all(Value::is_string) => Ok(()),
        Some(_) => Err(err(ApiStatus::InvalidParam, format!("'{key}' must be an object of strings"))),
    }
}

const MAX_TAGS: usize = 100;
const MAX_TAG_LEN: usize = 100;

/// A list of tags: strings, not too many, not too long. Blank ones are fine
/// (they are left out when stored).
fn check_tags(obj: &Map<String, Value>, key: &str) -> Result<(), ApiError> {
    let bad = |why: String| err(ApiStatus::InvalidParam, format!("'{key}' {why}"));
    match obj.get(key) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(tags)) => {
            if tags.len() > MAX_TAGS {
                return Err(bad(format!("can't have more than {MAX_TAGS} tags")));
            }
            for tag in tags {
                match tag.as_str() {
                    Some(t) if t.trim().chars().count() <= MAX_TAG_LEN => {}
                    Some(_) => return Err(bad(format!("can't have a tag longer than {MAX_TAG_LEN} characters"))),
                    None => return Err(bad("must be a list of strings".to_string())),
                }
            }
            Ok(())
        }
        Some(_) => Err(bad("must be a list of strings".to_string())),
    }
}

pub fn validate(route: Route, raw: &[u8]) -> Result<Validated, ApiError> {
    let body: Value = serde_json::from_slice(raw)
        .map_err(|e| err(ApiStatus::InvalidRequest, format!("the body is not valid JSON: {e}")))?;
    let Value::Object(mut obj) = body else {
        return Err(err(ApiStatus::InvalidRequest, "the body must be a JSON object"));
    };

    let op = require_str(&obj, "ops")?.to_string();
    if !route.ops().contains(&op.as_str()) {
        return Err(err(
            ApiStatus::UnknownOp,
            format!("'{op}' is not an op of /{}/ (use {})", route.name(), route.ops().join(" or ")),
        ));
    }
    let tests = op != "insert";

    let endpoint_str = require_str(&obj, "endpoint_str")?.to_string();
    if tests && !(endpoint_str.starts_with("http://") || endpoint_str.starts_with("https://")) {
        return Err(err(ApiStatus::InvalidParam, "'endpoint_str' must be an http(s) URL to test it"));
    }

    let method = match (opt_str(&obj, "method")?.map(str::trim), tests) {
        (Some(m), _) if !m.is_empty() => Some(m.to_uppercase()),
        (_, true) => return Err(err(ApiStatus::MissingParam, "'method' is required to test an endpoint")),
        _ => None,
    };
    if let Some(m) = &method {
        if !METHODS.contains(&m.as_str()) {
            return Err(err(ApiStatus::InvalidParam, format!("'{m}' is not a method ({})", METHODS.join(", "))));
        }
    }

    let collection = if route == Route::Collections {
        let name = require_str(&obj, "collection")?.to_string();
        crate::handlers::collection_ie::validate_collection_name(&name)
            .map_err(|e| err(ApiStatus::InvalidParam, e))?;
        Some(name)
    } else {
        None
    };

    if !tests {
        for key in ["request_body", "response_body"] {
            if !obj.contains_key(key) {
                return Err(err(ApiStatus::MissingParam, format!("'{key}' is required to insert")));
            }
        }
    }
    for key in ["headers", "request_headers", "response_headers"] {
        check_headers(&obj, key)?;
    }
    if let Some(v) = obj.get("timeout_ms").filter(|v| !v.is_null()) {
        match v.as_u64() {
            Some(ms) if (1..=MAX_TIMEOUT_MS).contains(&ms) => {}
            _ => {
                return Err(err(
                    ApiStatus::InvalidParam,
                    format!("'timeout_ms' must be a whole number from 1 to {MAX_TIMEOUT_MS}"),
                ))
            }
        }
    }
    for key in ["annotation", "collection_annotation", "notes", "endpoint_id"] {
        opt_str(&obj, key)?;
    }
    if route == Route::Collections {
        check_tags(&obj, "tags")?;
        check_tags(&obj, "collection_tags")?;
        if obj.get("return_response").is_some_and(|v| !v.is_null() && !v.is_boolean()) {
            return Err(err(ApiStatus::InvalidParam, "'return_response' must be true or false"));
        }
    }

    obj.insert("ops".into(), json!(op));
    obj.insert("endpoint_str".into(), json!(endpoint_str));
    if let Some(m) = method {
        obj.insert("method".into(), json!(m));
    }
    if let Some(c) = collection {
        obj.insert("collection".into(), json!(c));
    }
    Ok(Validated { op, payload: obj })
}

// ── Routes ───────────────────────────────────────────────────────────────

/// POST /hashedtokens/edms/api/history/
pub async fn api_history(State(state): State<AppState>, body: Bytes) -> (StatusCode, Json<Value>) {
    handle(&state, Route::History, &body)
}

/// POST /hashedtokens/edms/api/collections/
pub async fn api_collections(State(state): State<AppState>, body: Bytes) -> (StatusCode, Json<Value>) {
    handle(&state, Route::Collections, &body)
}

// ── Single EQP retrieval API ─────────────────────────────────────────────

#[derive(Debug)]
pub enum SeqpMode {
    CollectionEndpoint,
    CollectionTag,
    HistoryEndpoint,
}

#[derive(Debug)]
pub struct SeqpValidated {
    pub mode: SeqpMode,
    pub payload: Map<String, Value>,
}

pub fn validate_seqp(raw: &[u8]) -> Result<SeqpValidated, ApiError> {
    let body: Value = serde_json::from_slice(raw)
        .map_err(|e| err(ApiStatus::InvalidRequest, format!("the body is not valid JSON: {e}")))?;
    let Value::Object(mut obj) = body else {
        return Err(err(ApiStatus::InvalidRequest, "the body must be a JSON object"));
    };

    let collection = opt_str(&obj, "collection")?.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    let endpoint = opt_str(&obj, "endpoint")?.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    let tag = opt_str(&obj, "eqp-tag")?.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);
    let history = opt_str(&obj, "history")?.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string);

    if obj.contains_key("collection") && collection.is_none() {
        return Err(err(ApiStatus::MissingParam, "'collection' must not be empty"));
    }
    if obj.contains_key("endpoint") && endpoint.is_none() {
        return Err(err(ApiStatus::MissingParam, "'endpoint' must not be empty"));
    }
    if obj.contains_key("eqp-tag") && tag.is_none() {
        return Err(err(ApiStatus::MissingParam, "'eqp-tag' must not be empty"));
    }
    if obj.contains_key("history") && history.is_none() {
        return Err(err(ApiStatus::MissingParam, "'history' must not be empty"));
    }

    let ce = collection.is_some() && endpoint.is_some();
    let ct = collection.is_some() && tag.is_some();
    let he = history.is_some() && endpoint.is_some();
    let mode_count = ce as u8 + ct as u8 + he as u8;
    if mode_count != 1 {
        if mode_count > 1 {
            return Err(err(ApiStatus::InvalidParam, "only one retrieval mode may be supplied"));
        }
        return Err(err(ApiStatus::MissingParam, "supply collection+endpoint, collection+eqp-tag, or history+endpoint"));
    }

    let mode = if ce {
        obj.insert("collection".into(), json!(collection.as_deref().unwrap_or_default()));
        obj.insert("endpoint".into(), json!(endpoint.as_deref().unwrap_or_default()));
        SeqpMode::CollectionEndpoint
    } else if ct {
        obj.insert("collection".into(), json!(collection.as_deref().unwrap_or_default()));
        obj.insert("eqp-tag".into(), json!(tag.as_deref().unwrap_or_default()));
        SeqpMode::CollectionTag
    } else {
        obj.insert("history".into(), json!(history.as_deref().unwrap_or_default()));
        obj.insert("endpoint".into(), json!(endpoint.as_deref().unwrap_or_default()));
        SeqpMode::HistoryEndpoint
    };
    Ok(SeqpValidated { mode, payload: obj })
}

/// POST /hashedtokens/edms/api/seqp/
pub async fn api_seqp(State(state): State<AppState>, body: Bytes) -> (StatusCode, Json<Value>) {
    let SeqpValidated { mode, mut payload } = match validate_seqp(&body) {
        Ok(v) => v,
        Err(e) => return rejection(e),
    };

    let task = match mode {
        SeqpMode::CollectionTag => "api_seqp_lookup_tag",
        SeqpMode::CollectionEndpoint | SeqpMode::HistoryEndpoint => "api_seqp_retrieve",
    };
    let job_id = state.jobs.create("api_seqp", None, payload.get("collection").or_else(|| payload.get("history")).and_then(Value::as_str));
    payload.insert("job_id".into(), json!(job_id));
    payload.insert("db_path".into(), json!(state.db_path.display().to_string()));
    payload.insert("storage_root".into(), json!(state.storage_root.display().to_string()));

    if !crate::ipc::spawn_child(task, Value::Object(payload), 3000) {
        let _ = state.jobs.fail(&job_id, "couldn't start the compute process".to_string());
        return rejection(err(ApiStatus::ComputeUnavailable, "couldn't start the compute process (is edms-child built?)"));
    }

    let jobs = state.jobs.clone();
    let events = state.events_tx.clone();
    let id = job_id.clone();
    tokio::spawn(async move {
        close_if_stalled(&jobs, &events, &id, STALL_AFTER).await;
    });

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "transaction_id": job_id,
            "result_route": "/jobs/",
            "mode": match mode {
                SeqpMode::CollectionEndpoint => "collection_endpoint",
                SeqpMode::CollectionTag => "collection_tag",
                SeqpMode::HistoryEndpoint => "history_endpoint",
            }
        })),
    )
}

fn seqp_job_id(callback: &IpcCallback) -> Option<String> {
    callback.result.get("job_id").and_then(Value::as_str).map(str::to_string)
}

/// Tag lookup callback: spawn exactly one retrieve process for each returned endpoint.
pub fn seqp_finish_lookup(state: &AppState, callback: &IpcCallback) -> bool {
    let jobs = &state.jobs;
    let events = &state.events_tx;
    let Some(id) = seqp_job_id(callback) else { return false };
    if callback.task != "api_seqp_lookup_tag" { return false };
    let Some(job) = jobs.get(&id) else { return false };
    if job.status != JobStatus::Running { return true };

    if callback.success == false {
        deliver(jobs, events, &id, failure(ApiStatus::InternalError, callback.error.clone().unwrap_or_else(|| "tag lookup failed".into())));
        return true;
    }
    if callback.result.get("ok").and_then(Value::as_bool) == Some(false) {
        let detail = callback.result.get("detail").and_then(Value::as_str).unwrap_or("tag lookup failed").to_string();
        deliver(jobs, events, &id, failure(ApiStatus::InvalidParam, detail));
        return true;
    }

    let endpoints = callback.result.get("endpoints").and_then(Value::as_array).cloned().unwrap_or_default();
    let endpoint_strings: Vec<String> = endpoints.iter().filter_map(Value::as_str).map(str::to_string).collect();
    if endpoint_strings.is_empty() {
        deliver(jobs, events, &id, failure(ApiStatus::InvalidParam, "EQP tag has no matching endpoints"));
        return true;
    }

    let collection = job.name.clone().unwrap_or_default();
    let context = json!({
        "collection": collection,
        "pending": endpoint_strings.len(),
        "retrievals": [],
        "failures": [],
        "db_path": state.db_path.display().to_string(),
        "storage_root": state.storage_root.display().to_string()
    });
    jobs.set_context(&id, context);

    for endpoint in endpoint_strings {
        let payload = json!({
            "job_id": id,
            "collection": collection,
            "endpoint": endpoint,
            "db_path": state.db_path.display().to_string(),
            "storage_root": state.storage_root.display().to_string()
        });
        if !crate::ipc::spawn_child("api_seqp_retrieve", payload, 3000) {
            seqp_record_partial(state, &id, &endpoint, "couldn't start the endpoint compute process");
        }
    }
    true
}

fn seqp_take_context(jobs: &JobTable, id: &str) -> Option<Value> {
    jobs.take_context(id)
}

fn seqp_record_partial(state: &AppState, id: &str, endpoint: &str, detail: &str) {
    let mut context = seqp_take_context(&state.jobs, id).unwrap_or_else(|| json!({"pending":0,"retrievals":[],"failures":[]}));
    let pending = context["pending"].as_u64().unwrap_or(0).saturating_sub(1);
    let failures = context["failures"].as_array().cloned().unwrap_or_default();
    let mut failures = failures;
    failures.push(json!({"endpoint": endpoint, "detail": detail}));
    if let Some(obj) = context.as_object_mut() {
        obj.insert("pending".into(), json!(pending));
        obj.insert("failures".into(), json!(failures));
    }
    seqp_finish_tag_if_done(state, id, context);
}

fn seqp_finish_tag_if_done(state: &AppState, id: &str, context: Value) {
    let pending = context["pending"].as_u64().unwrap_or(0);
    if pending != 0 {
        state.jobs.set_context(id, context);
        return;
    }

    let retrievals = context["retrievals"].as_array().cloned().unwrap_or_default();
    let failures = context["failures"].as_array().cloned().unwrap_or_default();
    let mut combined = Vec::<Value>::new();
    let mut count = 0usize;
    let mut numbered = serde_json::Map::<String, Value>::new();
    for retrieval in retrievals {
        if let Some(qps) = retrieval.get("qps").and_then(Value::as_array) {
            for qp in qps {
                count += 1;
                combined.push(qp.clone());
                numbered.insert(count.to_string(), qp.clone());
            }
        }
    }

    let mut out = json!({
        "ok": failures.is_empty(),
        "count": count,
        "qps": combined
    });
    if let Some(obj) = out.as_object_mut() {
        obj.extend(numbered);
        if !failures.is_empty() {
            obj.insert("status".into(), json!({"code":109,"name":"INTERNAL_ERROR","message":"one or more endpoint retrievals failed"}));
            obj.insert("failures".into(), json!(failures));
        }
    }
    seqp_deliver_raw(state, id, out);
}

fn seqp_deliver_raw(state: &AppState, id: &str, result: Value) {
    if let Some(job) = state.jobs.complete(id, result.clone()) {
        let _ = state.events_tx.send(ServerEvent::DevApiResult {
            transaction_id: job.id,
            op: job.op,
            result,
        });
    }
}

/// Callback from one endpoint retrieval. Direct retrievals complete the job;
/// tag retrievals update and possibly finish the coordinated aggregate.
pub fn seqp_finish_retrieve(state: &AppState, callback: &IpcCallback) -> bool {
    let Some(id) = seqp_job_id(callback) else { return false };
    if callback.task != "api_seqp_retrieve" { return false };

    if let Some(context) = state.jobs.take_context(&id) {
        // Tag coordinator context
        let mut context = context;
        let pending = context["pending"].as_u64().unwrap_or(0).saturating_sub(1);
        if callback.success && callback.result.get("ok").and_then(Value::as_bool) == Some(true) {
            let mut retrievals = context["retrievals"].as_array().cloned().unwrap_or_default();
            retrievals.push(callback.result.clone());
            if let Some(obj) = context.as_object_mut() {
                obj.insert("retrievals".into(), json!(retrievals));
                obj.insert("pending".into(), json!(pending));
            }
        } else {
            let mut failures = context["failures"].as_array().cloned().unwrap_or_default();
            let detail = callback.error.clone()
                .or_else(|| callback.result.get("detail").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| "endpoint retrieval failed".into());
            let endpoint = callback.result.get("endpoint").and_then(Value::as_str).unwrap_or("unknown");
            failures.push(json!({"endpoint": endpoint, "detail": detail}));
            if let Some(obj) = context.as_object_mut() {
                obj.insert("failures".into(), json!(failures));
                obj.insert("pending".into(), json!(pending));
            }
        }
        seqp_finish_tag_if_done(state, &id, context);
        return true;
    }

    if callback.success {
        if callback.result.get("ok").and_then(Value::as_bool) == Some(true) {
            seqp_deliver_raw(state, &id, callback.result.clone());
        } else {
            let detail = callback.result.get("detail").and_then(Value::as_str).unwrap_or("retrieval failed").to_string();
            let status = callback.result.get("status").and_then(|v| v.get("code")).and_then(Value::as_i64).unwrap_or(103);
            let api_status = ApiStatus::from_code(status as i16).unwrap_or(ApiStatus::InvalidParam);
            deliver(&state.jobs, &state.events_tx, &id, failure(api_status, detail));
        }
    } else {
        deliver(&state.jobs, &state.events_tx, &id, failure(ApiStatus::InternalError, callback.error.clone().unwrap_or_else(|| "compute retrieval failed".into())));
    }
    true
}

pub fn seqp_fail_callback(state: &AppState, callback: &IpcCallback) -> bool {
    match callback.task.as_str() {
        "api_seqp_lookup_tag" => {
            let Some(id) = seqp_job_id(callback) else { return false };
            let detail = callback.error.clone().unwrap_or_else(|| "tag lookup compute failed".into());
            deliver(&state.jobs, &state.events_tx, &id, failure(ApiStatus::InternalError, detail));
            true
        }
        "api_seqp_retrieve" => {
            let Some(id) = seqp_job_id(callback) else { return false };
            let detail = callback.error.clone().unwrap_or_else(|| "endpoint compute failed".into());
            if let Some(mut context) = state.jobs.take_context(&id) {
                let pending = context["pending"].as_u64().unwrap_or(0).saturating_sub(1);
                let mut failures = context["failures"].as_array().cloned().unwrap_or_default();
                let endpoint = callback.result.get("endpoint").and_then(Value::as_str).unwrap_or("unknown");
                failures.push(json!({"endpoint": endpoint, "detail": detail}));
                if let Some(obj) = context.as_object_mut() {
                    obj.insert("pending".into(), json!(pending));
                    obj.insert("failures".into(), json!(failures));
                }
                seqp_finish_tag_if_done(state, &id, context);
                true
            } else {
                deliver(&state.jobs, &state.events_tx, &id, failure(ApiStatus::InternalError, detail));
                true
            }
        }
        _ => false,
    }
}

fn rejection(e: ApiError) -> (StatusCode, Json<Value>) {
    let http = e.status.http_status().and_then(|c| StatusCode::from_u16(c).ok());
    (
        http.unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        Json(json!({ "ok": false, "status": e.status, "detail": e.detail })),
    )
}

fn handle(state: &AppState, route: Route, raw: &[u8]) -> (StatusCode, Json<Value>) {
    let Validated { op, mut payload } = match validate(route, raw) {
        Ok(v) => v,
        Err(e) => return rejection(e),
    };

    let task = task_name(route, &op);
    let endpoint_str = payload.get("endpoint_str").and_then(Value::as_str).map(str::to_string);
    let job_id = state.jobs.create(&task, None, endpoint_str.as_deref());
    payload.insert("job_id".into(), json!(job_id));
    // Where the compute op finds the database and the storage folder (the
    // database file doesn't have to sit in the storage root: in Docker it
    // doesn't).
    payload.insert("db_path".into(), json!(state.db_path.display().to_string()));
    payload.insert("storage_root".into(), json!(state.storage_root.display().to_string()));

    if !crate::ipc::spawn_child(&task, Value::Object(payload), 3000) {
        let _ = state.jobs.fail(&job_id, "couldn't start the compute process".to_string());
        return rejection(err(
            ApiStatus::ComputeUnavailable,
            "couldn't start the compute process (is edms-child built?)",
        ));
    }

    let jobs = state.jobs.clone();
    let events = state.events_tx.clone();
    let id = job_id.clone();
    tokio::spawn(async move {
        close_if_stalled(&jobs, &events, &id, STALL_AFTER).await;
    });

    (
        StatusCode::ACCEPTED,
        Json(json!({ "ok": true, "transaction_id": job_id, "ops": op })),
    )
}

// ── Delivering the result ────────────────────────────────────────────────

/// Closes a transaction with its final result and tells the WebSocket. A
/// transaction that already finished is left alone (a late or duplicate
/// callback can't rewrite it) and nothing is sent.
pub fn deliver(jobs: &JobTable, events: &broadcast::Sender<ServerEvent>, job_id: &str, result: ApiResult) {
    let value = serde_json::to_value(&result).unwrap_or(Value::Null);
    if let Some(job) = jobs.complete(job_id, value.clone()) {
        let _ = events.send(ServerEvent::DevApiResult {
            transaction_id: job.id,
            op: job.op,
            result: value,
        });
    }
}

fn failure(status: ApiStatus, detail: impl Into<String>) -> ApiResult {
    let mut r = ApiResult::new(status);
    r.detail = Some(detail.into());
    r
}

/// The compute op finished: its result is an `ApiResult` (plus `job_id`).
pub fn finish_from_callback(jobs: &JobTable, events: &broadcast::Sender<ServerEvent>, callback: &IpcCallback) {
    let Some(id) = job_id_of(callback) else { return };
    let result = serde_json::from_value::<ApiResult>(callback.result.clone())
        .unwrap_or_else(|e| failure(ApiStatus::Unknown, format!("compute returned a result that isn't an ApiResult: {e}")));
    deliver(jobs, events, &id, result);
}

/// The UI events for a finished op: what the app's own routes send when
/// they store the same things (a Run, a Bookmark, an endpoint created), so the
/// open pages reload. Nothing when the call stored nothing.
///
/// `collection_id` is the collection the op put the endpoint in (set by the
/// collections ops). A duplicate QP (104) stores no QP, but the endpoint still
/// joins the collection, so the collection events are sent for it too.
pub fn events_for(task: &str, result: &Value) -> Vec<ServerEvent> {
    let Ok(r) = serde_json::from_value::<ApiResult>(result.clone()) else { return Vec::new() };
    if !matches!(r.status, ApiStatus::Ok | ApiStatus::DuplicateQp) {
        return Vec::new();
    }

    let mut events = Vec::new();
    if let Some(collection) = result.get("collection_id").and_then(Value::as_str) {
        events.push(ServerEvent::CollectionMembershipUpdated { collection: collection.to_string() });
        events.push(ServerEvent::BookmarksUpdated { collection: collection.to_string(), count: 1 });
    }
    if let (Some(endpoint_id), Some(request_number)) = (r.endpoint_id.as_ref(), r.request_number) {
        events.push(ServerEvent::QpCreated {
            endpoint_id: endpoint_id.clone(),
            request_number: request_number as i32,
        });
        // a Run is what puts a row in History; an insert is not a run
        if task != "api_collections_insert" {
            events.push(ServerEvent::HistoryUpdated { count: 1 });
        }
    }
    if r.endpoint_created == Some(true)
        || r.request_number.is_some()
        || r.tags.is_some()
        || r.collection_tags.is_some()
    {
        events.push(ServerEvent::CrudOperationsUpdated { computed_at: chrono::Utc::now().to_rfc3339() });
    }
    events
}

/// Sends `events_for` the finished op, and has the dashboard recount when
/// something new was stored (as creating an endpoint by hand does).
pub fn announce(state: &AppState, callback: &IpcCallback) {
    let events = events_for(&callback.task, &callback.result);
    if events.iter().any(|e| matches!(e, ServerEvent::CrudOperationsUpdated { .. })) {
        state.refresh_dashboard_snapshot();
    }
    for event in events {
        let _ = state.events_tx.send(event);
    }
}

/// The child reported a failure. Returns whether it belonged to a dev API
/// transaction (and was closed with `INTERNAL_ERROR`), so the caller can skip
/// the Import/Export job handling.
pub fn fail_from_callback(jobs: &JobTable, events: &broadcast::Sender<ServerEvent>, callback: &IpcCallback) -> bool {
    let Some(id) = job_id_of(callback) else { return false };
    match jobs.get(&id) {
        Some(job) if job.op.starts_with(OP_PREFIX) => {
            let detail = callback.error.clone().unwrap_or_else(|| "unknown error".to_string());
            deliver(jobs, events, &id, failure(ApiStatus::InternalError, detail));
            true
        }
        _ => false,
    }
}

/// Waits, then closes the transaction with `COMPUTE_STALLED` if its child
/// still hasn't reported back.
pub async fn close_if_stalled(
    jobs: &JobTable,
    events: &broadcast::Sender<ServerEvent>,
    job_id: &str,
    after: Duration,
) {
    tokio::time::sleep(after).await;
    deliver(
        jobs,
        events,
        job_id,
        failure(ApiStatus::ComputeStalled, "the compute process never reported back"),
    );
}

// ── WebSocket ────────────────────────────────────────────────────────────

/// GET /hashedtokens/edms/api/ws - the caller keeps this open to receive the
/// final code. On connect, a `{"type":"transactions","transactions":[...]}`
/// snapshot of the dev API transactions still running, then only the
/// `DevApiResult` events as `{"type":"event","event":...}`. A transaction
/// that finished before the caller connected is read with `GET /jobs/:id`.
pub async fn ws_api(ws: WebSocketUpgrade, State(state): State<AppState>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_api(socket, state))
}

async fn handle_ws_api(mut socket: WebSocket, state: AppState) {
    // Subscribe before taking the snapshot, so an event between the two
    // isn't lost.
    let mut rx = state.events_tx.subscribe();

    let running: Vec<Value> = state
        .jobs
        .list()
        .iter()
        .filter(|j| j.status == JobStatus::Running && j.op.starts_with(OP_PREFIX))
        .map(Job::to_json)
        .collect();
    let snapshot = json!({ "type": "transactions", "transactions": running });
    if socket.send(Message::Text(snapshot.to_string())).await.is_err() {
        return;
    }

    loop {
        match rx.recv().await {
            Ok(evt @ ServerEvent::DevApiResult { .. }) => {
                let msg = json!({ "type": "event", "event": evt });
                if socket.send(Message::Text(msg.to_string())).await.is_err() {
                    break;
                }
            }
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn code(r: Result<Validated, ApiError>) -> i16 {
        r.err().expect("expected a rejection").status.code()
    }

    fn history(body: Value) -> Result<Validated, ApiError> {
        validate(Route::History, body.to_string().as_bytes())
    }

    fn collections(body: Value) -> Result<Validated, ApiError> {
        validate(Route::Collections, body.to_string().as_bytes())
    }

    fn seqp_code(r: Result<SeqpValidated, ApiError>) -> i16 {
        r.err().expect("expected a rejection").status.code()
    }

    #[test]
    fn seqp_accepts_the_three_supported_modes() {
        let ce = validate_seqp(br#"{"collection":"Weather APIs","endpoint":"/air-quality"}"#).unwrap();
        assert!(matches!(ce.mode, SeqpMode::CollectionEndpoint));

        let ct = validate_seqp(br#"{"collection":"Weather APIs","eqp-tag":"weather"}"#).unwrap();
        assert!(matches!(ct.mode, SeqpMode::CollectionTag));

        let he = validate_seqp(br#"{"history":"1","endpoint":"/air-quality"}"#).unwrap();
        assert!(matches!(he.mode, SeqpMode::HistoryEndpoint));
    }

    #[test]
    fn seqp_rejects_invalid_incomplete_and_mixed_modes() {
        assert_eq!(seqp_code(validate_seqp(b"not json")), 100);
        assert_eq!(seqp_code(validate_seqp(b"{}")), 101);
        assert_eq!(seqp_code(validate_seqp(br#"{"collection":"" ,"endpoint":"/x"}"#)), 101);
        assert_eq!(seqp_code(validate_seqp(br#"{"collection":"c","eqp-tag":""}"#)), 101);
        assert_eq!(seqp_code(validate_seqp(br#"{"collection":"c","endpoint":"/x","eqp-tag":"tag"}"#)), 103);
        assert_eq!(seqp_code(validate_seqp(br#"{"collection":"c","history":"1","endpoint":"/x"}"#)), 103);
    }

    #[test]
    fn a_history_test_needs_ops_url_and_method() {
        let ok = history(json!({"ops": "test", "endpoint_str": " https://a.io/x ", "method": "get"})).unwrap();
        assert_eq!(ok.op, "test");
        assert_eq!(ok.payload["method"], "GET");
        assert_eq!(ok.payload["endpoint_str"], "https://a.io/x");

        assert_eq!(code(history(json!({"endpoint_str": "https://a.io", "method": "GET"}))), 101);
        assert_eq!(code(history(json!({"ops": "test", "method": "GET"}))), 101);
        assert_eq!(code(history(json!({"ops": "test", "endpoint_str": "https://a.io"}))), 101);
    }

    #[test]
    fn tags_and_return_response_are_checked_for_the_collections_route() {
        let base = |extra: Value| {
            let mut b = json!({"ops": "test_and_insert", "endpoint_str": "https://a.io", "method": "GET", "collection": "c"});
            b.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            collections(b)
        };
        let ok = base(json!({"tags": ["a", " b ", ""], "collection_tags": ["v1"], "return_response": true})).unwrap();
        assert_eq!(ok.payload["tags"], json!(["a", " b ", ""]));
        assert!(base(json!({"tags": null, "collection_tags": [], "return_response": null})).is_ok());

        assert_eq!(code(base(json!({"tags": "auth"}))), 103);
        assert_eq!(code(base(json!({"tags": ["a", 1]}))), 103);
        assert_eq!(code(base(json!({"collection_tags": {"a": 1}}))), 103);
        assert_eq!(code(base(json!({"collection_tags": [["x"]]}))), 103);
        assert_eq!(code(base(json!({"tags": ["x".repeat(101)]}))), 103);
        assert_eq!(code(base(json!({"tags": vec!["t"; 101]}))), 103);
        assert!(base(json!({"tags": vec!["t"; 100]})).is_ok());
        assert_eq!(code(base(json!({"return_response": "yes"}))), 103);
        assert_eq!(code(base(json!({"return_response": 1}))), 103);
    }

    #[test]
    fn a_route_only_takes_its_own_ops() {
        assert_eq!(code(history(json!({"ops": "insert", "endpoint_str": "https://a.io", "method": "GET"}))), 102);
        assert_eq!(code(history(json!({"ops": "nope", "endpoint_str": "https://a.io", "method": "GET"}))), 102);
        let body = json!({"ops": "test", "endpoint_str": "https://a.io", "method": "GET", "collection": "c"});
        assert_eq!(code(collections(body)), 102);
    }

    #[test]
    fn a_bad_body_is_an_invalid_request() {
        assert_eq!(code(validate(Route::History, b"not json")), 100);
        assert_eq!(code(validate(Route::History, b"[1,2]")), 100);
        assert_eq!(code(validate(Route::History, b"")), 100);
    }

    #[test]
    fn values_that_are_not_allowed_are_invalid_params() {
        let base = |extra: Value| {
            let mut b = json!({"ops": "test", "endpoint_str": "https://a.io", "method": "GET"});
            b.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            history(b)
        };
        assert_eq!(code(history(json!({"ops": "test", "endpoint_str": "ftp://a.io", "method": "GET"}))), 103);
        assert_eq!(code(history(json!({"ops": "test", "endpoint_str": "https://a.io", "method": "FETCH"}))), 103);
        assert_eq!(code(history(json!({"ops": "test", "endpoint_str": 5, "method": "GET"}))), 103);
        assert_eq!(code(base(json!({"headers": {"a": 1}}))), 103);
        assert_eq!(code(base(json!({"headers": "x"}))), 103);
        assert_eq!(code(base(json!({"timeout_ms": 0}))), 103);
        assert_eq!(code(base(json!({"timeout_ms": 999_999}))), 103);
        assert_eq!(code(base(json!({"timeout_ms": "5"}))), 103);
        assert!(base(json!({"timeout_ms": 5000, "headers": {"a": "b"}, "annotation": "hi"})).is_ok());
    }

    #[test]
    fn collections_need_a_valid_collection_name() {
        let test_and_insert = |c: Value| {
            collections(json!({"ops": "test_and_insert", "endpoint_str": "https://a.io", "method": "GET", "collection": c}))
        };
        assert!(test_and_insert(json!("my-api")).is_ok());
        assert_eq!(code(collections(json!({"ops": "test_and_insert", "endpoint_str": "https://a.io", "method": "GET"}))), 101);
        assert_eq!(code(test_and_insert(json!(""))), 101);
        assert_eq!(code(test_and_insert(json!("list"))), 103);
        assert_eq!(code(test_and_insert(json!("a/b"))), 103);
    }

    #[test]
    fn an_insert_carries_the_data_and_needs_no_method() {
        let ok = collections(json!({
            "ops": "insert", "endpoint_str": "/v1/users", "collection": "c",
            "request_body": {"id": 1}, "response_body": {"ok": true},
            "request_headers": {"a": "b"}, "response_headers": {"c": "d"}
        }))
        .unwrap();
        assert_eq!(ok.op, "insert");
        assert!(ok.payload.get("method").is_none());

        let no_response = json!({"ops": "insert", "endpoint_str": "/v1/users", "collection": "c", "request_body": {}});
        assert_eq!(code(collections(no_response)), 101);
        let bad_headers = json!({
            "ops": "insert", "endpoint_str": "/v1/users", "collection": "c",
            "request_body": {}, "response_body": {}, "response_headers": [1]
        });
        assert_eq!(code(collections(bad_headers)), 103);
    }

    #[test]
    fn task_names_follow_the_route_and_op() {
        assert_eq!(task_name(Route::History, "test"), "api_history_test");
        assert_eq!(task_name(Route::Collections, "insert"), "api_collections_insert");
    }

    #[test]
    fn a_rejection_uses_the_http_status_of_its_code() {
        let (status, Json(body)) = rejection(err(ApiStatus::MissingParam, "x"));
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["status"]["code"], 101);
        assert_eq!(body["ok"], false);
        let (status, _) = rejection(err(ApiStatus::ComputeUnavailable, "x"));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    fn setup() -> (JobTable, broadcast::Sender<ServerEvent>, broadcast::Receiver<ServerEvent>, String) {
        let jobs = JobTable::new();
        let (tx, rx) = broadcast::channel(16);
        let id = jobs.create("api_history_test", None, Some("https://a.io"));
        (jobs, tx, rx, id)
    }

    fn callback(result: Value, success: bool, error: Option<&str>) -> IpcCallback {
        IpcCallback {
            task: "api_history_test".into(),
            result,
            elapsed_ms: 1,
            success,
            error: error.map(str::to_string),
        }
    }

    fn event_result(rx: &mut broadcast::Receiver<ServerEvent>) -> Option<(String, Value)> {
        match rx.try_recv() {
            Ok(ServerEvent::DevApiResult { transaction_id, result, .. }) => Some((transaction_id, result)),
            _ => None,
        }
    }

    #[test]
    fn a_compute_result_closes_the_transaction_and_is_sent_once() {
        let (jobs, tx, mut rx, id) = setup();
        let cb = callback(json!({"job_id": id, "status": 0, "endpoint_id": "EID-1", "request_number": 2}), true, None);
        finish_from_callback(&jobs, &tx, &cb);

        let (txn, result) = event_result(&mut rx).expect("an event");
        assert_eq!(txn, id);
        assert_eq!(result["status"]["code"], 0);
        assert_eq!(result["request_number"], 2);
        assert_eq!(jobs.get(&id).unwrap().status, JobStatus::Done);

        // a duplicate callback changes nothing and sends nothing
        let again = callback(json!({"job_id": id, "status": 105}), true, None);
        finish_from_callback(&jobs, &tx, &again);
        assert!(event_result(&mut rx).is_none());
        assert_eq!(jobs.get(&id).unwrap().result.unwrap()["status"]["code"], 0);
    }

    fn kinds(events: &[ServerEvent]) -> Vec<&'static str> {
        events
            .iter()
            .map(|e| match e {
                ServerEvent::CollectionMembershipUpdated { .. } => "membership",
                ServerEvent::BookmarksUpdated { .. } => "bookmarks",
                ServerEvent::QpCreated { .. } => "qp",
                ServerEvent::HistoryUpdated { .. } => "history",
                ServerEvent::CrudOperationsUpdated { .. } => "dashboard",
                _ => "other",
            })
            .collect()
    }

    #[test]
    fn a_stored_test_and_insert_updates_every_open_page() {
        let r = json!({"status": {"code": 0, "name": "OK", "message": "All good"}, "endpoint_id": "E0001-AAA",
                       "request_number": 1, "endpoint_created": true, "collection_created": true, "collection_id": "c1"});
        let events = events_for("api_collections_test_and_insert", &r);
        assert_eq!(kinds(&events), ["membership", "bookmarks", "qp", "history", "dashboard"]);
        match &events[0] {
            ServerEvent::CollectionMembershipUpdated { collection } => assert_eq!(collection, "c1"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_insert_is_not_a_run_so_history_is_left_alone() {
        let r = json!({"status": {"code": 0}, "endpoint_id": "E0001-AAA", "request_number": 2, "endpoint_created": false, "collection_id": "c1"});
        assert_eq!(kinds(&events_for("api_collections_insert", &r)), ["membership", "bookmarks", "qp", "dashboard"]);
    }

    #[test]
    fn a_duplicate_only_changes_the_collection() {
        let r = json!({"status": {"code": 104}, "endpoint_id": "E0001-AAA", "duplicate_of": 1, "endpoint_created": false, "collection_id": "c2"});
        assert_eq!(kinds(&events_for("api_collections_insert", &r)), ["membership", "bookmarks"]);
        // a new endpoint changes the dashboard even with no new QP
        let r = json!({"status": {"code": 104}, "endpoint_id": "E0002-AAA", "endpoint_created": true, "collection_id": "c2"});
        assert_eq!(kinds(&events_for("api_collections_insert", &r)), ["membership", "bookmarks", "dashboard"]);
    }

    #[test]
    fn a_history_test_has_no_collection_to_update() {
        let r = json!({"status": {"code": 0}, "endpoint_id": "E0003-AAA", "request_number": 1, "endpoint_created": true, "target_status": 404});
        assert_eq!(kinds(&events_for("api_history_test", &r)), ["qp", "history", "dashboard"]);
    }

    #[test]
    fn tags_added_to_an_existing_endpoint_still_refresh_the_dashboard() {
        let r = json!({"status": {"code": 104}, "endpoint_id": "E0001-AAA", "duplicate_of": 1, "endpoint_created": false,
                       "collection_id": "c2", "tags": ["auth"]});
        assert_eq!(kinds(&events_for("api_collections_insert", &r)), ["membership", "bookmarks", "dashboard"]);
        let r = json!({"status": {"code": 104}, "endpoint_id": "E0001-AAA", "duplicate_of": 1, "endpoint_created": false,
                       "collection_id": "c2", "collection_tags": ["v1"]});
        assert_eq!(kinds(&events_for("api_collections_insert", &r)), ["membership", "bookmarks", "dashboard"]);
    }

    #[test]
    fn a_call_that_stored_nothing_sends_no_events() {
        for code in [100, 101, 103, 105, 106, 108, 109, -1] {
            let r = json!({"status": {"code": code}, "collection_id": "c1", "endpoint_id": "E0001-AAA", "request_number": 1});
            assert!(events_for("api_collections_insert", &r).is_empty(), "code {code}");
        }
        assert!(events_for("api_history_test", &json!("not a result")).is_empty());
    }

    #[test]
    fn a_result_that_is_not_an_api_result_is_unknown() {
        let (jobs, tx, mut rx, id) = setup();
        finish_from_callback(&jobs, &tx, &callback(json!({"job_id": id, "hello": 1}), true, None));
        let (_, result) = event_result(&mut rx).unwrap();
        assert_eq!(result["status"]["code"], -1);
    }

    #[test]
    fn a_failed_child_closes_an_api_transaction_with_internal_error() {
        let (jobs, tx, mut rx, id) = setup();
        let cb = callback(json!({"job_id": id}), false, Some("disk full"));
        assert!(fail_from_callback(&jobs, &tx, &cb));
        let (_, result) = event_result(&mut rx).unwrap();
        assert_eq!(result["status"]["code"], 109);
        assert_eq!(result["detail"], "disk full");
    }

    #[test]
    fn a_failed_import_export_job_is_left_to_its_own_handler() {
        let jobs = JobTable::new();
        let (tx, mut rx) = broadcast::channel(16);
        let id = jobs.create("takeout", Some("repoview"), Some("rv"));
        let cb = callback(json!({"job_id": id}), false, Some("boom"));
        assert!(!fail_from_callback(&jobs, &tx, &cb));
        assert!(event_result(&mut rx).is_none());
        assert_eq!(jobs.get(&id).unwrap().status, JobStatus::Running);
        // no job id at all
        assert!(!fail_from_callback(&jobs, &tx, &callback(Value::Null, false, Some("x"))));
    }

    #[tokio::test]
    async fn a_silent_child_is_closed_as_stalled() {
        let (jobs, tx, mut rx, id) = setup();
        close_if_stalled(&jobs, &tx, &id, Duration::from_millis(20)).await;
        let (_, result) = event_result(&mut rx).unwrap();
        assert_eq!(result["status"]["code"], 108);
    }

    #[tokio::test]
    async fn the_stall_timer_does_not_overwrite_a_finished_transaction() {
        let (jobs, tx, mut rx, id) = setup();
        deliver(&jobs, &tx, &id, ApiResult::new(ApiStatus::Ok));
        let _ = event_result(&mut rx);
        close_if_stalled(&jobs, &tx, &id, Duration::from_millis(10)).await;
        assert!(event_result(&mut rx).is_none());
        assert_eq!(jobs.get(&id).unwrap().result.unwrap()["status"]["code"], 0);
    }
}
