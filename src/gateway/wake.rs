//! Wake registry and idle spin-down: tracks which cold models the gateway
//! warmed on request and parks them again once idle.

use std::time::Duration;

use kube::Api;
use serde_json::json;
use tracing::{debug, info, warn};

use crate::gateway::AppState;
use crate::gateway::proxy::fleets;
use crate::kubernetes::crd::GufoModel;

/// Interval between idle sweeps.
const SWEEP_INTERVAL: Duration = Duration::from_secs(15);

/// Record gateway activity for a model so idle spin-down restarts the clock.
pub async fn touch(state: &AppState, model_name: &str) {
    let mut activity = state.wake_activity.lock().await;
    activity.insert(model_name.to_string(), std::time::Instant::now());
    debug!(model = %model_name, "wake activity refreshed");
}

/// Background loop parking auto-warmed models once they exceed the fleet's
/// idle timeout without gateway traffic.
pub async fn idle_spin_down(state: AppState) {
    let mut ticker = tokio::time::interval(SWEEP_INTERVAL);
    loop {
        ticker.tick().await;
        if let Err(error) = sweep(&state).await {
            warn!(error = %error, "idle spin-down sweep failed");
        }
    }
}

/// One idle sweep pass over the wake registry.
async fn sweep(state: &AppState) -> crate::error::GufoResult<()> {
    let models_api: Api<GufoModel> = Api::namespaced(state.client.clone(), &state.namespace);
    let now = std::time::Instant::now();

    let expired: Vec<String> = {
        let activity = state.wake_activity.lock().await;
        let mut expired = Vec::new();
        for (name, last) in activity.iter() {
            let Some(model) = models_api.get(name).await.ok() else {
                continue;
            };
            let Ok(fleet) = fleets(state).get(&model.spec.fleet).await else {
                continue;
            };
            if now.duration_since(*last)
                > Duration::from_secs(fleet.spec.wake.idle_timeout_seconds as u64)
            {
                expired.push(name.clone());
            }
        }
        expired
    };

    for name in expired {
        let model = match models_api.get(&name).await {
            Ok(model) => model,
            Err(error) => {
                warn!(model = %name, error = %error, "idle model vanished before sleep");
                state.wake_activity.lock().await.remove(&name);
                continue;
            }
        };
        if model.spec.enabled {
            continue;
        }
        let patch = json!({ "spec": { "autoWarm": false } });
        match models_api
            .patch(
                &name,
                &kube::api::PatchParams::default(),
                &kube::api::Patch::Merge(&patch),
            )
            .await
        {
            Ok(_) => {
                info!(model = %name, "auto-warmed model idled to cold");
                state.wake_activity.lock().await.remove(&name);
            }
            Err(error) => {
                warn!(model = %name, error = %error, "failed to idle auto-warmed model");
            }
        }
    }
    Ok(())
}
