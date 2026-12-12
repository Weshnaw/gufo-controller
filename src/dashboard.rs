//! Human dashboard: model list with enable/disable toggles, headroom
//! readout, and consolidated live logs.

pub mod logs;

use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use kube::{Api, ResourceExt};
use serde::Deserialize;
use serde_json::json;
use tracing::{info, warn};

use crate::gateway::AppState;
use crate::kubernetes::controller::SETTLE_AFTER_READY_SECONDS;
use crate::kubernetes::crd::{GufoFleet, GufoModel, WakeMeasurement};

/// One row of the models table.
#[derive(Template)]
#[template(path = "index.html")]
pub struct IndexPage {
    /// Rendered rows, pre-formatted strings.
    pub rows: Vec<ModelRow>,
    /// Human-readable current headroom, or "unknown".
    pub headroom: String,
    /// Error message banner, if any action failed.
    pub notice: Option<String>,
}

/// Presentation data for a single model.
pub struct ModelRow {
    /// CR name.
    pub name: String,
    /// Served model id.
    pub served: String,
    /// Modality label.
    pub modality: String,
    /// Phase label.
    pub phase: String,
    /// Whether the user has enabled it.
    pub enabled: bool,
    /// Measured headroom cost, human-readable.
    pub cost: String,
    /// Measurement-window hint under the cost: set while this model's
    /// headroom-cost window is open (loading, or settling before the
    /// SerializedDelta window closes).
    pub status_note: Option<String>,
    /// Why enabling is (or was) refused for lack of headroom; disables the
    /// go-hot button and is shown on the row.
    pub block_reason: Option<String>,
}

/// Render the dashboard index.
pub async fn index(State(state): State<AppState>, Query(params): Query<NoticeParams>) -> Response {
    match build_index(&state).await {
        Ok(mut page) => {
            page.notice = params.notice;
            Html(page.render().unwrap_or_else(|error| {
                warn!(error = %error, "template render failed");
                "<h1>dashboard template error</h1>".to_string()
            }))
            .into_response()
        }
        Err(error) => {
            warn!(error = %error, "dashboard index failed");
            Html("<h1>dashboard unavailable</h1>").into_response()
        }
    }
}

/// Query parameters carrying an action notice after redirect.
#[derive(Deserialize, Default)]
pub struct NoticeParams {
    /// Optional notice text.
    pub notice: Option<String>,
}

/// The status fragment re-fetched by the dashboard's poll loop, so
/// headroom, phases, and measured costs update without a page reload.
#[derive(Template)]
#[template(path = "status.html")]
pub struct StatusPage {
    /// Rendered rows, pre-formatted strings.
    pub rows: Vec<ModelRow>,
    /// Human-readable current headroom, or "unknown".
    pub headroom: String,
    /// Error message banner, if any action failed.
    pub notice: Option<String>,
}

/// Render only the status fragment (polling endpoint).
pub async fn status(State(state): State<AppState>) -> Response {
    match build_index(&state).await {
        Ok(page) => Html(
            StatusPage {
                rows: page.rows,
                headroom: page.headroom,
                notice: None,
            }
            .render()
            .unwrap_or_else(|error| {
                warn!(error = %error, "status fragment render failed");
                String::new()
            }),
        )
        .into_response(),
        Err(error) => {
            warn!(error = %error, "status fragment failed");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// Gather model and headroom data for the index page.
async fn build_index(state: &AppState) -> crate::error::GufoResult<IndexPage> {
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    let models = models_api.list(&Default::default()).await?;
    let fleets_api: Api<GufoFleet> = Api::namespaced(state.client.clone(), &state.namespace);
    let fleets = fleets_api
        .list(&Default::default())
        .await
        .unwrap_or(kube::core::ObjectList {
            types: Default::default(),
            items: Vec::new(),
            metadata: Default::default(),
        });

    // Live headroom per telemetry-bearing fleet, queried once per build so
    // the header and the per-row gating agree.
    let mut headrooms = std::collections::HashMap::new();
    for fleet in &fleets.items {
        if let Some(telemetry) = &fleet.spec.telemetry {
            headrooms.insert(
                fleet.name_any(),
                state.telemetry.headroom_bytes(telemetry).await,
            );
        }
    }

    let mut rows = Vec::new();
    for model in &models.items {
        let fleet = fleets
            .items
            .iter()
            .find(|candidate| candidate.name_any() == model.spec.fleet);
        let headroom = fleet
            .and_then(|candidate| headrooms.get(&candidate.name_any()))
            .copied()
            .flatten();
        let cost = model
            .status
            .as_ref()
            .and_then(|status| status.measured_headroom_bytes);
        let block_reason = blocked_message(model).or_else(|| {
            // Pre-empt a refused wake: explain a disabled button before the
            // user ever attempts the toggle.
            let required =
                cost.unwrap_or(0) + fleet.map(crate::shared::fleet_reserve_bytes).unwrap_or(0);
            match (headroom, cost) {
                (Some(headroom), Some(_)) if headroom < required => Some(format!(
                    "wake would be refused: {} headroom available, {} required",
                    human_bytes(headroom),
                    human_bytes(required)
                )),
                _ => None,
            }
        });
        rows.push(ModelRow {
            name: model.name_any(),
            served: model.spec.served_model_name.clone(),
            modality: model.spec.modality.to_string(),
            phase: model
                .status
                .as_ref()
                .and_then(|status| status.phase)
                .map(|phase| phase.to_string())
                .unwrap_or_else(|| "Unknown".to_string()),
            enabled: model.spec.enabled,
            cost: cost
                .map(human_bytes)
                .unwrap_or_else(|| "not yet measured".to_string()),
            status_note: measurement_note(model, fleet),
            block_reason,
        });
    }

    let headroom = headrooms
        .values()
        .find_map(|value| *value)
        .map(human_bytes)
        .unwrap_or_else(|| "unknown".to_string());
    Ok(IndexPage {
        rows,
        headroom,
        notice: None,
    })
}

/// Measurement-window hint for the cost cell: shown while the model's
/// headroom-cost window is open. `wake_start` set means the window exists;
/// `wake_ready_at` set means the pod turned ready and (under
/// `SerializedDelta`) the settle countdown is running.
fn measurement_note(model: &GufoModel, fleet: Option<&GufoFleet>) -> Option<String> {
    let status = model.status.as_ref()?;
    status.wake_start_headroom_bytes?;
    let one_shot =
        fleet.is_some_and(|fleet| matches!(fleet.spec.wake_measurement, WakeMeasurement::OneShot));
    let ready_at = status
        .wake_ready_at
        .as_deref()
        .and_then(|stored| stored.parse::<k8s_openapi::jiff::Timestamp>().ok());
    let Some(ready_at) = ready_at else {
        // Window open, pod not observed ready yet (or OneShot mid-flight).
        return Some(if one_shot {
            "measuring cost".to_string()
        } else {
            "measuring cost (loading)".to_string()
        });
    };
    if one_shot {
        return Some("measuring cost".to_string());
    }
    let remaining = SETTLE_AFTER_READY_SECONDS
        - (k8s_openapi::jiff::Timestamp::now().as_second() - ready_at.as_second());
    if remaining > 0 {
        Some(format!(
            "settling · {:0}:{:02} left",
            remaining / 60,
            remaining % 60
        ))
    } else {
        Some("finalizing measurement".to_string())
    }
}

/// Message from a currently-active BudgetBlocked condition, if any.
fn blocked_message(model: &GufoModel) -> Option<String> {
    model
        .status
        .as_ref()?
        .conditions
        .iter()
        .find(|condition| {
            condition.type_ == crate::kubernetes::controller::BUDGET_BLOCKED_CONDITION
                && condition.status == "True"
        })
        .map(|condition| condition.message.clone())
}

/// Query parameters for toggles.
#[derive(Deserialize, Default)]
pub struct EnabledForm {
    /// Desired enabled value as "on"/"off".
    pub enabled: Option<String>,
}

/// Toggle a model's enabled flag (the dashboard's Hot/Clock switch).
pub async fn set_enabled(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(form): Query<EnabledForm>,
) -> Response {
    let enable = matches!(form.enabled.as_deref(), Some("on") | Some("true"));
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    let patch = json!({ "spec": { "enabled": enable } });
    match models_api
        .patch(
            &name,
            &kube::api::PatchParams::default(),
            &kube::api::Patch::Merge(&patch),
        )
        .await
    {
        Ok(_model) => {
            info!(model = %name, enable, "dashboard toggled model");
            axum::response::Redirect::to(&format!(
                "/?notice={name}+set+{}",
                if enable { "hot" } else { "cold" }
            ))
            .into_response()
        }
        Err(error) => {
            warn!(model = %name, error = %error, "dashboard toggle failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to update {name}"),
            )
                .into_response()
        }
    }
}

/// Format a byte count with binary units.
pub fn human_bytes(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value.abs() >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}
