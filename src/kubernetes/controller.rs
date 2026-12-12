//! The reconcile loop: watches `GufoModel` resources and converges owned
//! Deployments and Services, with reality-driven headroom admission and
//! measured per-model cost recording.

use std::time::Duration;

use futures::StreamExt;
use k8s_openapi::api::apps::v1::Deployment;
use kube::api::{Api, Patch, PatchParams};
use kube::runtime::watcher::{Config, Event, watcher};
use kube::{Client, ResourceExt};
use serde_json::json;
use tracing::{debug, error, info, warn};

use crate::error::GufoResult;
use crate::kubernetes::crd::{GufoFleet, GufoModel, GufoModelStatus, ModelPhase, WakeMeasurement};
use crate::kubernetes::deploy::{desired_deployment, desired_replicas};
use crate::kubernetes::service::desired_service;
use crate::kubernetes::telemetry::Telemetry;
use crate::shared::{DESIRED_HASH_ANNOTATION, make_condition};

/// Condition type set when a wake is refused for lack of headroom.
pub const BUDGET_BLOCKED_CONDITION: &str = "BudgetBlocked";

/// Field manager identifying this controller in server-side apply.
const FIELD_MANAGER: &str = "gufo-controller";

/// How long a woken model keeps folding its headroom delta after the pod
/// turns ready under `SerializedDelta`. Long enough to capture KV-cache
/// growth from the traffic that triggered the wake, short enough that a
/// neighboring model's activity cannot leak into the measurement.
pub(crate) const SETTLE_AFTER_READY_SECONDS: i64 = 300;

/// Run the model reconcile loop until the process ends.
pub async fn run(client: Client, namespace: String) -> GufoResult<()> {
    let models: Api<GufoModel> = Api::namespaced(client.clone(), &namespace);
    let telemetry = Telemetry::new();
    // Short-lived backend fetches for served-metadata capture.
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default();

    info!(namespace = %namespace, "model controller starting");
    let mut stream = Box::pin(watcher(models.clone(), Config::default().any_semantic()));
    let mut resync = tokio::time::interval(Duration::from_secs(15));
    loop {
        let event = tokio::select! {
            maybe_event = stream.next() => {
                match maybe_event {
                    Some(event) => event,
                    None => break,
                }
            }
            _ = resync.tick() => {
                let list = models.list(&Default::default()).await;
                match list {
                    Ok(list) => {
                        for model in list.items {
                            let name = model.name_any();
                            if let Err(error) = reconcile(
                                &client,
                                &namespace,
                                &telemetry,
                                &http,
                                &models,
                                &name,
                                false,
                            )
                            .await
                            {
                                error!(model = %name, error = %error, "resync reconcile failed");
                            }
                        }
                    }
                    Err(error) => warn!(error = %error, "resync listing failed"),
                }
                continue;
            }
        };
        match event {
            Ok(Event::Apply(model)) => {
                let name = model.name_any();
                if let Err(error) = reconcile(
                    &client, &namespace, &telemetry, &http, &models, &name, false,
                )
                .await
                {
                    error!(model = %name, error = %error, "reconcile failed");
                }
            }
            Ok(Event::InitApply(model)) => {
                let name = model.name_any();
                if let Err(error) =
                    reconcile(&client, &namespace, &telemetry, &http, &models, &name, true).await
                {
                    error!(model = %name, error = %error, "reconcile failed");
                }
            }
            Ok(Event::Delete(model)) => {
                info!(model = %model.name_any(), "model deleted; dependents garbage-collected");
            }
            Ok(Event::Init) => debug!("watch stream reinitializing"),
            Ok(Event::InitDone) => debug!("watch stream initialized"),
            Err(error) => warn!(error = %error, "watch stream error"),
        }
    }
    Ok(())
}

/// Reconcile one model by name. `initial` marks a startup replay event
/// (watcher `InitApply`), used to close measurement windows inherited
/// from a previous controller session.
pub async fn reconcile(
    client: &Client,
    namespace: &str,
    telemetry: &Telemetry,
    http: &reqwest::Client,
    models: &Api<GufoModel>,
    name: &str,
    initial: bool,
) -> GufoResult<()> {
    let model = match models.get(name).await {
        Ok(model) => model,
        Err(kube::Error::Api(_)) => return Ok(()),
        Err(error) => return Err(error.into()),
    };

    let fleet_api: Api<GufoFleet> = Api::namespaced(client.clone(), namespace);
    let fleet = match fleet_api.get(&model.spec.fleet).await {
        Ok(fleet) => fleet,
        Err(error) => {
            warn!(model = %name, fleet = %model.spec.fleet, error = %error,
                  "fleet not found; model degraded");
            set_status(
                models,
                &model,
                GufoModelStatus {
                    phase: Some(ModelPhase::Degraded),
                    replicas: None,
                    measured_headroom_bytes: model
                        .status
                        .as_ref()
                        .and_then(|status| status.measured_headroom_bytes),
                    served_metadata: model
                        .status
                        .as_ref()
                        .and_then(|status| status.served_metadata.clone()),
                    wake_start_headroom_bytes: model
                        .status
                        .as_ref()
                        .and_then(|status| status.wake_start_headroom_bytes),
                    wake_ready_at: model
                        .status
                        .as_ref()
                        .and_then(|status| status.wake_ready_at.clone()),
                    conditions: vec![make_condition(
                        "Ready",
                        "False",
                        "FleetNotFound",
                        &format!("GufoFleet '{}' not found", model.spec.fleet),
                    )],
                    observed_generation: model.metadata.generation,
                },
            )
            .await?;
            return Ok(());
        }
    };

    let services: Api<k8s_openapi::api::core::v1::Service> =
        Api::namespaced(client.clone(), namespace);
    let service = desired_service(&model);
    services
        .patch(
            name,
            &PatchParams::apply(FIELD_MANAGER),
            &Patch::Apply(&service),
        )
        .await?;

    let deployments: Api<Deployment> = Api::namespaced(client.clone(), namespace);
    let current = deployments.get(name).await.ok();
    let current_replicas = current
        .as_ref()
        .map(|deployment| deployment.spec.replicas.unwrap_or(0))
        .unwrap_or(0);

    let mut status = GufoModelStatus {
        phase: None,
        replicas: None,
        measured_headroom_bytes: model
            .status
            .as_ref()
            .and_then(|status| status.measured_headroom_bytes),
        served_metadata: model
            .status
            .as_ref()
            .and_then(|status| status.served_metadata.clone()),
        // Carried forward; the measurement-window logic below rewrites
        // these every pass (they no longer survive via merge-patch).
        wake_start_headroom_bytes: model
            .status
            .as_ref()
            .and_then(|status| status.wake_start_headroom_bytes),
        wake_ready_at: model
            .status
            .as_ref()
            .and_then(|status| status.wake_ready_at.clone()),
        conditions: Vec::new(),
        observed_generation: model.metadata.generation,
    };

    let hot = model.spec.enabled || model.spec.auto_warm;
    let mut blocked_reason: Option<String> = None;

    // A spun-down model has no open measurement window; drop any stale
    // baseline so it can never be folded against unrelated node activity.
    if !hot && current_replicas == 0 {
        status.wake_start_headroom_bytes = None;
        status.wake_ready_at = None;
    }

    if hot && current_replicas == 0 {
        // Wakes are serialized: only one model may be warming or settling
        // its measurement window at a time, so each model's recorded
        // headroom delta is its own consumption, not a concurrent wake's.
        if let Some(peer) = pending_wake(models, &deployments, name).await? {
            blocked_reason = Some(format!(
                "wake deferred: `{peer}` is currently warming or settling (wakes run one at a time so measured cost stays attributable)"
            ));
            info!(model = %name, blocked_by = %peer,
                  "wake deferred: another model is warming or settling");
        } else {
            match admission(&model, &fleet, telemetry).await {
                Admission::Allowed {
                    headroom_bytes,
                    required_bytes,
                } => {
                    status.wake_start_headroom_bytes = headroom_bytes;
                    status.wake_ready_at = None;
                    info!(model = %name, required_bytes, headroom_bytes,
                          headroom_known = headroom_bytes.is_some(),
                          "waking model");
                }
                Admission::Blocked {
                    headroom_bytes,
                    required_bytes,
                } => {
                    blocked_reason = Some(format!(
                        "wake refused: {} headroom available, {} required",
                        crate::dashboard::human_bytes(headroom_bytes.unwrap_or(-1)),
                        crate::dashboard::human_bytes(required_bytes)
                    ));
                    warn!(model = %name, required_bytes, headroom_bytes,
                          "model wake refused: insufficient headroom");
                }
            }
        }
    }

    // A refused wake must not start the Deployment: the model stays cold
    // with a BudgetBlocked condition until headroom frees up.
    let launch = hot && blocked_reason.is_none();
    let deployment = desired_deployment(&model, &fleet, launch);
    let desired_hash = deployment
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(DESIRED_HASH_ANNOTATION))
        .cloned();
    let already_applied = current
        .as_ref()
        .and_then(|existing| existing.metadata.annotations.as_ref())
        .and_then(|annotations| annotations.get(DESIRED_HASH_ANNOTATION))
        .map(String::as_str)
        == desired_hash.as_deref();

    if already_applied && !launch {
        debug!(model = %name, "desired state already applied");
    } else {
        deployments
            .patch(
                name,
                &PatchParams::apply(FIELD_MANAGER),
                &Patch::Apply(&deployment),
            )
            .await?;
        info!(model = %name, replicas = desired_replicas(launch), "applied deployment");
    }

    let observed = deployments.get(name).await.ok();
    let ready_replicas = observed
        .as_ref()
        .and_then(|deployment| deployment.status.as_ref())
        .and_then(|status| status.ready_replicas)
        .unwrap_or(0);
    let spec_replicas = desired_replicas(launch);
    let ready = ready_replicas >= 1 && spec_replicas >= 1;

    status.replicas = Some(spec_replicas);
    status.phase = Some(if blocked_reason.is_some() {
        ModelPhase::Cold
    } else if ready {
        ModelPhase::Hot
    } else if hot {
        ModelPhase::Warming
    } else {
        ModelPhase::Cold
    });

    // A Hot serve with no captured metadata (e.g. a Deployment that
    // survived a controller restart) is answered from the backend itself:
    // fetch its /v1/models entry so the gateway can overlay capabilities,
    // created timestamps, and owned_by. Failure leaves the placeholder in
    // place; the 15s resync retries until captured.
    if ready && status.served_metadata.is_none() {
        status.served_metadata =
            capture_served_metadata(http, namespace, name, &model.spec.served_model_name).await;
    }

    if ready {
        // A window carried over a controller restart measured against a
        // baseline that predates unrelated node activity; close it
        // without attributing anything. The high-water from its real wake
        // (recorded by the previous session) remains the cost estimate.
        if initial && status.wake_start_headroom_bytes.is_some() {
            debug!(model = %name, "closing wake measurement window inherited from a previous session");
            status.wake_start_headroom_bytes = None;
            status.wake_ready_at = None;
        } else if let Some(start) = status.wake_start_headroom_bytes {
            let now_headroom = match &fleet.spec.telemetry {
                Some(telemetry_spec) => telemetry.headroom_bytes(telemetry_spec).await,
                None => None,
            };
            if let Some(now_headroom) = now_headroom
                && now_headroom < start
            {
                let measured = start - now_headroom;
                // Keep the high-water mark across wakes: admission and the
                // dashboard always plan against the worst run seen.
                let high_water = status.measured_headroom_bytes.unwrap_or(0).max(measured);
                info!(model = %name, measured_headroom_bytes = measured,
                      high_water_bytes = high_water, "measured model headroom cost");
                status.measured_headroom_bytes = Some(high_water);
            }
            // Close the window per fleet policy: OneShot freezes at the
            // first ready sample; SerializedDelta keeps folding until the
            // settle window after ready has elapsed.
            match fleet.spec.wake_measurement {
                WakeMeasurement::OneShot => {
                    status.wake_start_headroom_bytes = None;
                    status.wake_ready_at = None;
                }
                WakeMeasurement::SerializedDelta => {
                    let now = k8s_openapi::jiff::Timestamp::now();
                    let settled = status
                        .wake_ready_at
                        .as_deref()
                        .and_then(|stored| stored.parse::<k8s_openapi::jiff::Timestamp>().ok())
                        .is_some_and(|ready_at| {
                            now.as_second() - ready_at.as_second() >= SETTLE_AFTER_READY_SECONDS
                        });
                    if settled {
                        debug!(model = %name, "wake measurement window settled");
                        status.wake_start_headroom_bytes = None;
                        status.wake_ready_at = None;
                    } else if status.wake_ready_at.is_none() {
                        status.wake_ready_at = Some(now.to_string());
                    }
                }
            }
        }
    }

    if let Some(reason) = blocked_reason {
        status.conditions.push(make_condition(
            BUDGET_BLOCKED_CONDITION,
            "True",
            "InsufficientHeadroom",
            &reason,
        ));
    } else {
        status.conditions.push(make_condition(
            BUDGET_BLOCKED_CONDITION,
            "False",
            "Admitted",
            "no capacity block currently recorded",
        ));
    }

    set_status(models, &model, status).await?;
    Ok(())
}

/// Name of another hot model whose wake is still in flight — launched but
/// not ready, or ready with its measurement window still open — so wakes
/// can be serialized for attributable cost. A peer whose rollout has hit
/// its progress deadline (`Progressing=False`) no longer blocks anyone.
async fn pending_wake(
    models: &Api<GufoModel>,
    deployments: &Api<Deployment>,
    name: &str,
) -> GufoResult<Option<String>> {
    let peers = models.list(&Default::default()).await?;
    for peer in peers.items {
        let peer_name = peer.name_any();
        if peer_name == name || !(peer.spec.enabled || peer.spec.auto_warm) {
            continue;
        }
        let Ok(deployment) = deployments.get(&peer_name).await else {
            continue;
        };
        let launched = deployment.spec.replicas.unwrap_or(0) >= 1;
        if !launched {
            continue;
        }
        let status = deployment.status.as_ref();
        let ready = status.and_then(|status| status.ready_replicas).unwrap_or(0) >= 1;
        let window_open = peer
            .status
            .as_ref()
            .and_then(|status| status.wake_start_headroom_bytes)
            .is_some();
        let rollout_failed = status
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition.type_.as_deref() == Some("Progressing")
                        && condition.status.as_deref() == Some("False")
                })
            });
        if !rollout_failed && (!ready || window_open) {
            return Ok(Some(peer_name));
        }
    }
    Ok(None)
}

/// Result of the pre-wake headroom evaluation.
enum Admission {
    /// Wake may proceed; headroom bytes observed (when known) and the
    /// required floor considered.
    Allowed {
        headroom_bytes: Option<i64>,
        required_bytes: i64,
    },
    /// Wake refused for lack of headroom.
    Blocked {
        headroom_bytes: Option<i64>,
        required_bytes: i64,
    },
}

/// Decide whether a wake fits in the node's real headroom.
///
/// Unknown headroom (no telemetry or Prometheus outage) fails open; a known
/// headroom must cover the model's measured cost plus the fleet reserve.
async fn admission(model: &GufoModel, fleet: &GufoFleet, telemetry: &Telemetry) -> Admission {
    let reserve = crate::shared::fleet_reserve_bytes(fleet);
    let required = model
        .status
        .as_ref()
        .and_then(|status| status.measured_headroom_bytes)
        .unwrap_or(0)
        + reserve;

    let headroom_bytes = match &fleet.spec.telemetry {
        Some(telemetry_spec) => telemetry.headroom_bytes(telemetry_spec).await,
        None => None,
    };

    match headroom_bytes {
        Some(headroom) if headroom < required => Admission::Blocked {
            headroom_bytes: Some(headroom),
            required_bytes: required,
        },
        other => Admission::Allowed {
            headroom_bytes: other,
            required_bytes: required,
        },
    }
}

/// Fetch the backend's `/v1/models` and return the entry it self-reports
/// (matching `served_id`, else the first entry), stored verbatim as
/// `status.servedMetadata`. Any failure returns `None`; reconcile retries.
async fn capture_served_metadata(
    http: &reqwest::Client,
    namespace: &str,
    name: &str,
    served_id: &str,
) -> Option<std::collections::BTreeMap<String, serde_json::Value>> {
    let url = format!("http://{name}.{namespace}/v1/models");
    let body = match http.get(&url).send().await {
        Ok(response) => match response.json::<serde_json::Value>().await {
            Ok(body) => body,
            Err(error) => {
                warn!(model = %name, error = %error, "backend model listing unreadable");
                return None;
            }
        },
        Err(error) => {
            warn!(model = %name, error = %error, "backend model listing unreachable");
            return None;
        }
    };
    let entry = body
        .get("data")
        .and_then(|data| data.as_array())
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.get("id").and_then(|id| id.as_str()) == Some(served_id))
                .or_else(|| items.first())
        })
        .cloned();
    match entry {
        Some(entry) => match serde_json::from_value(entry) {
            Ok(parsed) => Some(parsed),
            Err(error) => {
                warn!(model = %name, error = %error, "backend model entry malformed");
                None
            }
        },
        None => {
            warn!(model = %name, "backend model listing had no entries");
            None
        }
    }
}

/// Merge-patch the model status subresource.
async fn set_status(
    models: &Api<GufoModel>,
    model: &GufoModel,
    status: GufoModelStatus,
) -> GufoResult<()> {
    let name = model.name_any();
    let payload = json!({ "status": serde_json::to_value(&status)? });
    models
        .patch_status(&name, &PatchParams::default(), &Patch::Merge(&payload))
        .await?;
    Ok(())
}
