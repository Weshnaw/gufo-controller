//! Request routing and proxying for the unified OpenAI endpoint.

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use kube::{Api, ResourceExt};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::gateway::wake;
use crate::gateway::{AppState, READINESS_POLL};
use crate::kubernetes::crd::{GufoFleet, GufoModel, Modality};

/// Fleet API handle within the configured namespace.
pub fn fleets(state: &AppState) -> Api<GufoFleet> {
    Api::namespaced(state.client.clone(), &state.namespace)
}

/// Map a request path to the modality its backend must serve.
fn modality_for_path(path: &str) -> Option<Modality> {
    match path {
        "/v1/chat/completions" | "/v1/completions" => Some(Modality::Llm),
        "/v1/embeddings" => Some(Modality::Embedding),
        "/v1/rerank" | "/rerank" => Some(Modality::Rerank),
        "/v1/audio/speech" => Some(Modality::Tts),
        "/v1/images/generations" => Some(Modality::Image),
        "/v1/videos" => Some(Modality::Video),
        _ => None,
    }
}

/// Handle any gateway path: serve the catalog, or route by model.
pub async fn route(state: State<AppState>, request: Request) -> Response {
    let path = request.uri().path().to_string();
    debug!(path = %path, "gateway request");

    if path == "/v1/models" || path == "/models" {
        return list_models(&state).await;
    }
    if path == "/info/models" {
        return info_models(&state).await;
    }
    let Some(required_modality) = modality_for_path(&path) else {
        return openai_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            &format!("no gateway route for {path}"),
        );
    };

    let body = match axum::body::to_bytes(request.into_body(), 32 * 1024 * 1024).await {
        Ok(body) => body,
        Err(error) => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                &format!("failed to read request body: {error}"),
            );
        }
    };
    let Ok(json_body) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request body is not valid JSON",
        );
    };
    let Some(model_name) = json_body.get("model").and_then(|model| model.as_str()) else {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request body must include a 'model' field",
        );
    };

    dispatch(&state, model_name, required_modality, &path, body).await
}

/// Route one model request: resolve, wake if cold, proxy.
async fn dispatch(
    state: &AppState,
    model_name: &str,
    required_modality: Modality,
    path: &str,
    body: bytes::Bytes,
) -> Response {
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    let model = match models_api.get(model_name).await {
        Ok(model) => model,
        Err(kube::Error::Api(_)) => {
            return openai_error(
                StatusCode::NOT_FOUND,
                "model_not_found",
                &format!("The model `{model_name}` does not appear to exist"),
            );
        }
        Err(error) => {
            warn!(error = %error, "failed to look up model");
            return openai_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "model lookup failed",
            );
        }
    };

    if model.spec.modality != required_modality {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!(
                "model `{model_name}` serves {:?}, not {:?}",
                model.spec.modality, required_modality
            ),
        );
    }

    match ensure_hot(state, &models_api, &model).await {
        Ok(()) => {}
        Err(response) => return response,
    }

    wake::touch(state, model_name).await;
    // First hot request for a model without captured metadata: fetch the
    // backend's own /v1/models entry in the background.
    if model
        .status
        .as_ref()
        .and_then(|status| status.served_metadata.as_ref())
        .is_none()
    {
        schedule_metadata_capture(state, model_name, &model.spec.served_model_name);
    }
    forward(state, model_name, path, body).await
}

/// Spawn a background task that waits for the model to be ready and then
/// stores the backend's self-reported `/v1/models` entry on the CR status.
pub fn schedule_metadata_capture(state: &AppState, model_name: &str, served_id: &str) {
    let capture_state = state.clone();
    let name = model_name.to_string();
    let served = served_id.to_string();
    tokio::spawn(async move {
        let ready =
            wait_until_ready(&capture_state, &name, std::time::Duration::from_secs(600)).await;
        if ready {
            capture_served_metadata(&capture_state, &name, &served).await;
        }
    });
}

/// Fetch the backend's `/v1/models` and persist the matching entry as
/// `status.servedMetadata`. Failure is logged only: placeholders remain.
async fn capture_served_metadata(state: &AppState, model_name: &str, served_id: &str) {
    let url = format!("http://{}.{}/v1/models", model_name, state.namespace);
    let response = match state.http.get(&url).send().await {
        Ok(response) => response,
        Err(error) => {
            warn!(model = %model_name, error = %error, "backend model listing unreachable");
            return;
        }
    };
    let body = match response.json::<serde_json::Value>().await {
        Ok(body) => body,
        Err(error) => {
            warn!(model = %model_name, error = %error, "backend model listing unreadable");
            return;
        }
    };
    let Some(entry) = body
        .get("data")
        .and_then(|data| data.as_array())
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.get("id").and_then(|id| id.as_str()) == Some(served_id))
                .or_else(|| items.first())
        })
        .cloned()
    else {
        warn!(model = %model_name, "backend model listing had no entries");
        return;
    };
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    let patch = json!({ "status": { "servedMetadata": entry } });
    match models_api
        .patch_status(
            model_name,
            &kube::api::PatchParams::default(),
            &kube::api::Patch::Merge(&patch),
        )
        .await
    {
        Ok(_) => info!(model = %model_name, "captured backend served metadata"),
        Err(error) => warn!(model = %model_name, error = %error, "storing served metadata failed"),
    }
}

/// Outcome of bringing a model to Hot for this request.
async fn ensure_hot(
    state: &AppState,
    models_api: &Api<GufoModel>,
    model: &GufoModel,
) -> Result<(), Response> {
    let name = model.name_any();
    if deployment_ready(state, &name).await {
        return Ok(());
    }

    let fleet = fleets(state)
        .get(&model.spec.fleet)
        .await
        .map_err(|error| {
            warn!(model = %name, error = %error, "fleet lookup failed for cold model");
            openai_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "model_unavailable",
                &format!("model `{name}` has no resolvable fleet"),
            )
        })?;

    // Capacity gate: a known-short headroom fails fast; unknown telemetry
    // fails open. Optional waitForRoomSeconds polls before giving up.
    let wake_policy = fleet.spec.wake.clone();
    let deadline = std::time::Instant::now()
        + std::time::Duration::from_secs(wake_policy.wait_for_room_seconds as u64);
    loop {
        match capacity_check(state, &fleet, model).await {
            Capacity::Allowed => break,
            Capacity::Unknown => break,
            Capacity::Blocked { headroom, required } => {
                if std::time::Instant::now() >= deadline {
                    info!(model = %name, headroom, required,
                          "wake refused: insufficient headroom");
                    return Err(openai_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "insufficient_capacity_error",
                        &format!(
                            "model `{name}` is cold and the GPU node lacks headroom \
                             ({} bytes free, {} required including reserve)",
                            headroom, required
                        ),
                    )
                    .with_header("retry-after", "30"));
                }
                debug!(model = %name, "waiting for headroom before wake");
                tokio::time::sleep(READINESS_POLL).await;
            }
        }
    }

    if !model.spec.enabled && !model.spec.auto_warm {
        info!(model = %name, wake_timeout_seconds = wake_policy.wake_timeout_seconds,
              "cold model requested; waking");
        let patch = json!({ "spec": { "autoWarm": true } });
        models_api
            .patch(
                &name,
                &kube::api::PatchParams::default(),
                &kube::api::Patch::Merge(&patch),
            )
            .await
            .map_err(|error| {
                warn!(model = %name, error = %error, "wake patch failed");
                openai_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "api_error",
                    "failed to wake model",
                )
            })?;
    }

    let timeout = std::time::Duration::from_secs(wake_policy.wake_timeout_seconds as u64);
    let woke = wait_until_ready(state, &name, timeout).await;
    if woke {
        info!(model = %name, "model reached Hot");
        Ok(())
    } else {
        warn!(model = %name, timeout_seconds = wake_policy.wake_timeout_seconds,
              "model did not become ready in time; reverting wake");
        if !model.spec.enabled {
            let revert = json!({ "spec": { "autoWarm": false } });
            if let Err(error) = models_api
                .patch(
                    &name,
                    &kube::api::PatchParams::default(),
                    &kube::api::Patch::Merge(&revert),
                )
                .await
            {
                warn!(model = %name, error = %error, "reverting autoWarm failed");
            }
        }
        Err(openai_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "model_unavailable",
            &format!(
                "model `{name}` did not become ready within {} seconds",
                wake_policy.wake_timeout_seconds
            ),
        ))
    }
}

/// Capacity evaluation result for a pending wake.
enum Capacity {
    /// The wake fits in current headroom.
    Allowed,
    /// Headroom unknown (telemetry off or unreachable): fail open.
    Unknown,
    /// Headroom known and insufficient.
    Blocked { headroom: i64, required: i64 },
}

/// Evaluate headroom against the model's measured cost plus fleet reserve.
async fn capacity_check(state: &AppState, fleet: &GufoFleet, model: &GufoModel) -> Capacity {
    let reserve = crate::shared::fleet_reserve_bytes(fleet);
    let required = model
        .status
        .as_ref()
        .and_then(|status| status.measured_headroom_bytes)
        .unwrap_or(0)
        + reserve;
    let Some(telemetry_spec) = &fleet.spec.telemetry else {
        return Capacity::Unknown;
    };
    match state.telemetry.headroom_bytes(telemetry_spec).await {
        Some(headroom) if headroom < required => Capacity::Blocked { headroom, required },
        Some(_) => Capacity::Allowed,
        None => Capacity::Unknown,
    }
}

/// Check whether a model's deployment currently has a ready replica.
async fn deployment_ready(state: &AppState, name: &str) -> bool {
    let deployments: Api<k8s_openapi::api::apps::v1::Deployment> =
        Api::namespaced(state.client.clone(), &state.namespace);
    match deployments.get(name).await {
        Ok(deployment) => {
            deployment
                .status
                .and_then(|status| status.ready_replicas)
                .unwrap_or(0)
                >= 1
        }
        Err(_) => false,
    }
}

/// Poll until the deployment reports a ready replica or the timeout passes.
async fn wait_until_ready(state: &AppState, name: &str, timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if deployment_ready(state, name).await {
            return true;
        }
        tokio::time::sleep(READINESS_POLL).await;
    }
    deployment_ready(state, name).await
}

/// Proxy the (possibly large, possibly streaming) request to the model svc.
async fn forward(state: &AppState, model_name: &str, path: &str, body: bytes::Bytes) -> Response {
    let url = format!(
        "http://{}.{}/{}",
        model_name,
        state.namespace,
        path.trim_start_matches('/')
    );
    debug!(model = %model_name, url = %url, "forwarding to backend");

    let backend = match state
        .client_http()
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
    {
        Ok(response) => response,
        Err(error) => {
            warn!(model = %model_name, error = %error, "backend request failed");
            return openai_error(
                StatusCode::BAD_GATEWAY,
                "api_error",
                &format!("backend `{model_name}` request failed: {error}"),
            );
        }
    };

    let status = StatusCode::from_u16(backend.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response_headers = HeaderMap::new();
    if let Some(content_type) = backend
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| HeaderValue::from_str(value.to_str().unwrap_or("application/json")).ok())
    {
        response_headers.insert(axum::http::header::CONTENT_TYPE, content_type);
    }

    let stream = backend.bytes_stream();
    (status, response_headers, Body::from_stream(stream)).into_response()
}

/// List models in strict OpenAI `models.list` shape. gufo-specific data
/// lives under `/info/models` so this stays client-compatible.
async fn list_models(state: &AppState) -> Response {
    match list_catalog(state).await {
        Ok(models) => {
            let data: Vec<serde_json::Value> = models
                .iter()
                .map(|model| {
                    // Placeholders for a never-run model; overlaid with
                    // what the gufo backend reported after its first run.
                    let mut entry = json!({
                        "id": model.spec.served_model_name,
                        "object": "model",
                        "created": model
                            .metadata
                            .creation_timestamp
                            .as_ref()
                            .map(|time| time.0.as_second())
                            .unwrap_or(0),
                        "owned_by": "gufo",
                    });
                    if let (Some(metadata), Some(target)) = (
                        model
                            .status
                            .as_ref()
                            .and_then(|status| status.served_metadata.as_ref()),
                        entry.as_object_mut(),
                    ) {
                        for (key, value) in metadata {
                            if key != "id" && key != "object" {
                                target.insert(key.clone(), value.clone());
                            }
                        }
                    }
                    entry
                })
                .collect();
            axum::Json(json!({ "object": "list", "data": data })).into_response()
        }
        Err(response) => response,
    }
}

/// gufo catalog: every model with its fleet-side state (phase, enabled,
/// measured headroom cost). Deliberately outside the `/v1` namespace.
async fn info_models(state: &AppState) -> Response {
    match list_catalog(state).await {
        Ok(models) => {
            let data: Vec<serde_json::Value> = models
                .iter()
                .map(|model| {
                    json!({
                        "id": model.spec.served_model_name,
                        "object": "gufo.model",
                        "name": model.name_any(),
                        "fleet": model.spec.fleet,
                        "modality": model.spec.modality.to_string(),
                        "phase": model
                            .status
                            .as_ref()
                            .and_then(|status| status.phase)
                            .map(|phase| phase.to_string()),
                        "enabled": model.spec.enabled,
                        "autoWarm": model.spec.auto_warm,
                        "measuredHeadroomBytes": model
                            .status
                            .as_ref()
                            .and_then(|status| status.measured_headroom_bytes),
                        "servedMetadata": model
                            .status
                            .as_ref()
                            .and_then(|status| status.served_metadata.as_ref()),
                    })
                })
                .collect();
            axum::Json(json!({ "object": "list", "data": data })).into_response()
        }
        Err(response) => response,
    }
}

/// Fetch all GufoModels, producing an OpenAI-shaped error response on
/// failure so both catalog endpoints share the failure path.
async fn list_catalog(state: &AppState) -> Result<Vec<GufoModel>, Response> {
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    models_api
        .list(&Default::default())
        .await
        .map(|list| list.items)
        .map_err(|error| {
            warn!(error = %error, "model catalog listing failed");
            openai_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "api_error",
                "model catalog unavailable",
            )
        })
}

/// Build an OpenAI-shaped JSON error response.
pub fn openai_error(status: StatusCode, error_type: &str, message: &str) -> Response {
    let body = json!({
        "error": {
            "message": message,
            "type": error_type,
            "param": null,
            "code": error_type,
        }
    });
    let mut response = axum::Json(body).into_response();
    *response.status_mut() = status;
    response
}

/// Attach a header to a response builder result.
trait WithHeader {
    fn with_header(self, name: &str, value: &str) -> Response;
}

impl WithHeader for Response {
    fn with_header(self, name: &str, value: &str) -> Response {
        let mut response = self;
        if let (Ok(header_name), Ok(header_value)) = (
            axum::http::HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            response.headers_mut().insert(header_name, header_value);
        }
        response
    }
}
