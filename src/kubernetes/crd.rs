// Custom resources for the `bfall.me` API group.
//
// `GufoFleet` carries the shared serving configuration (image, node
// placement, externally-managed PVC and Secret references, telemetry and
// wake policy) for a group of models. `GufoModel` describes one model: how
// to install it, how to serve it, and whether it should be hot.
//
// This module is `include!`d by both the crate root and `build.rs`, so it
// may only reference crates declared in both `[dependencies]` and
// `[build-dependencies]`, and must not contain `crate::` paths.

use std::collections::BTreeMap;

use k8s_openapi::{
    api::core::v1::SecretKeySelector,
    apimachinery::pkg::{api::resource::Quantity, apis::meta::v1::Condition},
};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// API group of the gufo controller resources.
pub const GROUP: &str = "bfall.me";
/// API version of the gufo controller resources.
pub const VERSION: &str = "v1alpha1";

/// Modality of inference a single gufo process serves.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Modality {
    /// Chat completions via `gufo serve llm`.
    Llm,
    /// Embeddings via `gufo serve embedding`.
    Embedding,
    /// Reranking via `gufo serve rerank`.
    Rerank,
    /// Text-to-speech via `gufo serve tts`.
    Tts,
    /// Image generation via `gufo serve image`.
    Image,
    /// Video generation via `gufo serve video`.
    Video,
}

/// How a model's weights are provisioned into the models PVC before serving.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum InstallMethod {
    /// `gufo model install <name>` into the gufo content-addressed store.
    #[default]
    Store,
    /// `hf download <repo>` of selected files into a directory.
    Hf,
}

/// Specification of the init container that provisions model weights.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InstallSpec {
    /// Provisioning method; defaults to `store`.
    #[serde(default)]
    pub method: InstallMethod,
    /// Store model name (method `store`) or Hugging Face repo id (method `hf`).
    pub name: String,
    /// Revision/commit pin; only used by method `hf`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    /// Explicit file list to download; only used by method `hf`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
    /// Directory name under the models mount to download into; only used by
    /// method `hf`. Defaults to the last path segment of the repo id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_dir: Option<String>,
}

/// A scratch `emptyDir` volume mounted into the serve container.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EmptyDirVolume {
    /// Volume name.
    pub name: String,
    /// Mount path inside the serve container.
    pub mount_path: String,
}

/// A host device path mounted into the serve container (GPU devices).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HostPathVolume {
    /// Volume name.
    pub name: String,
    /// Path on the host node.
    pub host_path: String,
    /// Mount path inside the serve container.
    pub mount_path: String,
}

/// The serve command and pod-level extras for one model.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServeSpec {
    /// Arguments appended to `gufo serve --host 0.0.0.0 --port 8080`,
    /// starting with the modality word (for example
    /// `["llm", "--model", "flash-next-q4"]`).
    pub args: Vec<String>,
    /// Mount the fleet's extensions PVC at the fleet extensions path.
    #[serde(default)]
    pub use_extensions_volume: bool,
    /// Additional `emptyDir` volumes for job scratch space.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub empty_dir_volumes: Vec<EmptyDirVolume>,
    /// Additional host device paths beyond the standard `/dev/kfd` and
    /// `/dev/dri` (for example `/dev/accel/accel0`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub host_path_volumes: Vec<HostPathVolume>,
}

/// Where the controller asks for the node's real free-memory headroom.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySpec {
    /// Base URL of the Prometheus query API.
    pub prometheus_url: String,
    /// PromQL returning a single instant vector with headroom in bytes
    /// (for example `node_memory_MemAvailable_bytes{instance="..."}`).
    pub headroom_query: String,
}

/// Optional cap on how much headroom the fleet may commit to hot models.
/// A cap never grants more than reality: live headroom always wins when it
/// is smaller than the cap.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GpuBudget {
    /// Maximum headroom that may be occupied by fleet models at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_hot_headroom: Option<Quantity>,
    /// Headroom that must remain free after all fleet models are hot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve: Option<Quantity>,
}

/// Gateway wake policy for cold models reached through the OpenAI gateway.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct WakeSpec {
    /// How long a triggering request waits for the model to become ready.
    #[serde(default = "default_wake_timeout_seconds")]
    pub wake_timeout_seconds: i64,
    /// How long an auto-warmed (not user-enabled) model stays hot with no
    /// proxied traffic before spinning back down.
    #[serde(default = "default_idle_timeout_seconds")]
    pub idle_timeout_seconds: i64,
    /// Grace window during which a request for a capacity-blocked model
    /// polls for room before failing; `0` fails immediately.
    #[serde(default)]
    pub wait_for_room_seconds: i64,
}

impl Default for WakeSpec {
    fn default() -> Self {
        Self {
            wake_timeout_seconds: default_wake_timeout_seconds(),
            idle_timeout_seconds: default_idle_timeout_seconds(),
            wait_for_room_seconds: 0,
        }
    }
}

/// Default wake readiness timeout of ten minutes: large models on slow
/// storage legitimately take minutes to load.
fn default_wake_timeout_seconds() -> i64 {
    600
}

/// Default auto-warm idle timeout of five minutes.
fn default_idle_timeout_seconds() -> i64 {
    300
}

impl std::fmt::Display for Modality {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Modality::Llm => "llm",
            Modality::Embedding => "embedding",
            Modality::Rerank => "rerank",
            Modality::Tts => "tts",
            Modality::Image => "image",
            Modality::Video => "video",
        };
        f.write_str(name)
    }
}

impl std::fmt::Display for ModelPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            ModelPhase::Cold => "Cold",
            ModelPhase::Warming => "Warming",
            ModelPhase::Hot => "Hot",
            ModelPhase::Degraded => "Degraded",
        };
        f.write_str(name)
    }
}

/// Shared configuration for every model managed by a fleet.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "bfall.me",
    version = "v1alpha1",
    kind = "GufoFleet",
    plural = "gufofleets",
    singular = "gufofleet",
    shortname = "fleet",
    namespaced,
    category = "gufo",
    status = "GufoFleetStatus",
    printcolumn = r#"{"name":"Telemetry","type":"string","jsonPath":".spec.telemetry.prometheusUrl"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct GufoFleetSpec {
    /// gufo runtime image for init and serve containers.
    pub image: String,
    /// Image pull policy; the gufo convention is `Always`.
    #[serde(default = "default_image_pull_policy")]
    pub image_pull_policy: String,
    /// Node placement, typically the NFD label
    /// `feature.node.kubernetes.io/amd-gpu: "true"`.
    pub node_selector: BTreeMap<String, String>,
    /// Name of the externally-managed models PVC, mounted read-only into
    /// serve containers.
    pub models_pvc: String,
    /// Mount path of the models PVC.
    #[serde(default = "default_models_mount_path")]
    pub models_mount_path: String,
    /// Name of the externally-managed extensions PVC, when any model uses it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions_pvc: Option<String>,
    /// Mount path of the extensions PVC.
    #[serde(default = "default_extensions_mount_path")]
    pub extensions_mount_path: String,
    /// Secret carrying the Hugging Face token injected into install
    /// containers.
    pub hf_token_secret: SecretKeySelector,
    /// Telemetry source for reality-driven admission; absent disables
    /// headroom checks entirely.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<TelemetrySpec>,
    /// Optional headroom caps; absent means pure reality-driven admission.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu_budget: Option<GpuBudget>,
    /// Gateway wake policy.
    #[serde(default)]
    pub wake: WakeSpec,
    /// Pod termination grace period in seconds.
    #[serde(default = "default_termination_grace_seconds")]
    pub termination_grace_seconds: i64,
}

/// Default image pull policy matching the gufo runtime convention.
fn default_image_pull_policy() -> String {
    "Always".to_string()
}

/// Default models mount path.
fn default_models_mount_path() -> String {
    "/models".to_string()
}

/// Default extensions mount path used by the gufo runtime.
fn default_extensions_mount_path() -> String {
    "/home/gufo/.local/share/gufo/extensions".to_string()
}

/// Default termination grace period.
fn default_termination_grace_seconds() -> i64 {
    60
}

/// Observed state of a fleet.
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GufoFleetStatus {
    /// Latest observed headroom in bytes, when telemetry is configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headroom_bytes: Option<i64>,
    /// RFC 3339 timestamp of the last headroom observation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headroom_observed_at: Option<String>,
}

/// Desired and observed state of one gufo-served model.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "bfall.me",
    version = "v1alpha1",
    kind = "GufoModel",
    plural = "gufomodels",
    singular = "gufomodel",
    shortname = "gm",
    namespaced,
    category = "gufo",
    status = "GufoModelStatus",
    printcolumn = r#"{"name":"Served","type":"string","jsonPath":".spec.servedModelName"}"#,
    printcolumn = r#"{"name":"Modality","type":"string","jsonPath":".spec.modality"}"#,
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Enabled","type":"boolean","jsonPath":".spec.enabled"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct GufoModelSpec {
    /// Name of the `GufoFleet` this model belongs to.
    pub fleet: String,
    /// Model name advertised through `/v1/models` and matched on requests.
    pub served_model_name: String,
    /// Inference modality this model serves.
    pub modality: Modality,
    /// User-controlled desire to keep the model hot (dashboard toggle).
    #[serde(default)]
    pub enabled: bool,
    /// Gateway-controlled temporary desire to keep the model hot until it
    /// goes idle; independent of and invisible to the user toggle.
    #[serde(default)]
    pub auto_warm: bool,
    /// Weight provisioning sources, each run as its own sequential init
    /// container; empty means the weights are already present on the models
    /// PVC. A model spanning several repos (e.g. main weights plus a draft)
    /// lists one entry per repo.
    #[serde(default)]
    pub install: Vec<InstallSpec>,
    /// Serve command and pod extras.
    pub serve: ServeSpec,
}

/// Lifecycle phase of a model serve.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "PascalCase")]
pub enum ModelPhase {
    /// No pod running.
    Cold,
    /// Pod desired but not ready yet.
    Warming,
    /// Pod running and ready.
    Hot,
    /// Reconciliation cannot proceed (missing fleet, PVC, secret, ...).
    Degraded,
}

/// Observed state of a model serve.
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct GufoModelStatus {
    /// Current lifecycle phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<ModelPhase>,
    /// Replicas of the owned Deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<i32>,
    /// Headroom bytes this model was measured to occupy, across its most
    /// recent clean wake; absent until first measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_headroom_bytes: Option<i64>,
    /// Headroom bytes observed immediately before the in-progress wake,
    /// used to compute the measured cost once the pod is ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_start_headroom_bytes: Option<i64>,
    /// Standard conditions; `BudgetBlocked` explains refused wakes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
    /// Generation this status reflects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}
