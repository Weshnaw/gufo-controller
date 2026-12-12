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

impl Modality {
    /// The `gufo serve` subcommand word for this modality.
    pub fn subcommand(self) -> &'static str {
        match self {
            Modality::Llm => "llm",
            Modality::Embedding => "embedding",
            Modality::Rerank => "rerank",
            Modality::Tts => "tts",
            Modality::Image => "image",
            Modality::Video => "video",
        }
    }
}

/// How a model's weights are provisioned into the models PVC before serving.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum InstallMethod {
    /// `gufo model install <name>` into the gufo content-addressed store.
    #[default]
    Store,
    /// Download files matching the listed patterns from a Hugging Face
    /// repository via its HTTP API (curl + jq, present in the fleet image).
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

/// Speculative decoding backend mode (`--speculative`).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SpeculativeMode {
    /// DeepSeek V4.1 Flash DSpark drafter.
    Dspark,
    /// DFlash2 drafter.
    Dflash2,
    /// MTP draft weights (embedded or standalone GGUF).
    Mtp,
}

/// A speculative decoding drafter: mode plus the drafter model path.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SpeculativeSpec {
    /// Draft backend mode.
    pub mode: SpeculativeMode,
    /// Path to the drafter model (GGUF; for embedded MTP weights, the same
    /// GGUF as the main model).
    pub model: String,
}

impl SpeculativeMode {
    /// Value for `--speculative`.
    pub fn flag_value(self) -> &'static str {
        match self {
            SpeculativeMode::Dspark => "dspark",
            SpeculativeMode::Dflash2 => "dflash2",
            SpeculativeMode::Mtp => "mtp",
        }
    }

    /// Per-mode drafter path flag.
    pub fn model_flag(self) -> &'static str {
        match self {
            SpeculativeMode::Dspark => "--dspark-model",
            SpeculativeMode::Dflash2 => "--dflash-model",
            SpeculativeMode::Mtp => "--mtp-model",
        }
    }
}

/// Persistent video job storage for `gufo serve video`.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct VideoJobsSpec {
    /// Storage root for persistent video jobs (`--root`).
    pub root: String,
    /// Completed-artifact TTL in seconds (`--ttl`); server default 3600.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<i64>,
}

/// A named TTS voice registered with `--voice` (Qwen3-TTS Base).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct VoiceSpec {
    /// Voice name selected by requests.
    pub name: String,
    /// Reference WAV path (`--voice name=PATH`).
    pub reference: String,
    /// Language spoken when a request omits it (`--voice-lang`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    /// Reference transcript inline or as a file path (`--voice-text`);
    /// defaults to a `.txt` sidecar beside the WAV.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transcript: Option<String>,
}

/// A LoRA adapter registered with `--lora` (Qwen-Image).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoraSpec {
    /// Adapter name selected by requests.
    pub name: String,
    /// Adapter file path (`--lora name=PATH`).
    pub path: String,
    /// When set, also passed as `--lora-default name:SCALE` so requests
    /// that omit `loras` apply the adapter at this strength.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_scale: Option<f64>,
}

/// The serve command and pod-level extras for one model. The controller
/// renders `gufo serve --host 0.0.0.0 --port <port> <modality> -m <model>
/// --served-model-name <servedModelName>` plus the optional fields below;
/// free-form flags go in `extraArgs`.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServeSpec {
    /// Model directory or GGUF path for `-m` (store name or absolute
    /// path under the models mount).
    pub model: String,
    /// Vision sidecar for LLM models (`--mmproj`); auto-discovered when
    /// omitted and the model ships one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mmproj: Option<String>,
    /// Speculative decoding drafter for LLM models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speculative: Option<SpeculativeSpec>,
    /// Named voices for TTS models (`--voice` and friends).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub voices: Vec<VoiceSpec>,
    /// LoRA adapters for image models (`--lora` and `--lora-default`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub loras: Vec<LoraSpec>,
    /// Synthesize on the XDNA NPU instead of the GPU (`--npu`, TTS only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub npu: Option<bool>,
    /// Preallocated GPU request sessions (`--sessions`; LLM and video).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sessions: Option<i64>,
    /// Context tokens per session (`--context`; LLM and TTS).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<i64>,
    /// Persistent video job storage (`--root`/`--ttl`, video only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs: Option<VideoJobsSpec>,
    /// Free-form escape-hatch flags appended verbatim after the structured
    /// ones (for example `["--context", "262144", "--enable-yarn"]`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_args: Vec<String>,
    /// Additional `emptyDir` volumes for job scratch space.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub empty_dir_volumes: Vec<EmptyDirVolume>,
    /// Additional host device paths beyond the standard `/dev/kfd`,
    /// `/dev/dri` and `/dev/accel/accel0`.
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

/// How the controller attributes measured per-model headroom cost after a
/// wake. Both strategies serialize wakes and only fold while the woken
/// model's own window is open; they differ in when the window closes.
#[derive(Serialize, Deserialize, Clone, Debug, Default, JsonSchema)]
pub enum WakeMeasurement {
    /// Keep folding the delta from wake until a settle window after the
    /// pod turns ready, capturing KV-cache growth from the first served
    /// traffic.
    #[default]
    SerializedDelta,
    /// Fold exactly one delta at the first ready observation and freeze
    /// the cost for this wake; later drift (KV growth) is not recorded.
    OneShot,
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
    /// How the measured per-model headroom cost is attributed after a
    /// wake. Wakes are always serialized (one model warming or settling at
    /// a time) so each model's cost is its own node-headroom delta; this
    /// flag chooses when that model's measurement window closes.
    #[serde(default)]
    pub wake_measurement: WakeMeasurement,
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
    /// gufo extensions this model needs, each a `gufo extension install`
    /// source (registry `name[@version]`, local directory, or
    /// `<git-url>@<revision>`). Each is built by an init container if not
    /// already present, and listing any extension mounts the fleet's
    /// extensions PVC into the serve container.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<String>,
    /// Refresh installed extensions on every pod start with
    /// `gufo extension update <name>`, tracking registry releases instead
    /// of pinning the first build. Applies to every entry in
    /// `extensions`; update failures warn and never block a wake.
    #[serde(default)]
    pub extension_auto_update: bool,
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
    /// Headroom bytes this model was measured to occupy: the high-water
    /// mark across all clean wakes, used for admission and display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measured_headroom_bytes: Option<i64>,
    /// The entry the gufo backend itself reported from `/v1/models` after
    /// a successful wake (its id, created timestamp, capabilities, etc).
    /// Keys are stored verbatim; absent until the first run, after which
    /// the gateway overlays them onto its OpenAI-spec listing.
    #[schemars(schema_with = "preserved_json_object")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_metadata: Option<std::collections::BTreeMap<String, serde_json::Value>>,
    /// Headroom bytes observed immediately before the in-progress wake,
    /// used to compute the measured cost while the model's measurement
    /// window is open. Cleared when the window closes (settled after
    /// ready, frozen at the one-shot sample, spin-down, or inherited
    /// stale across a controller restart). Always serialized — no
    /// `skip_serializing_if` — so the status merge-patch can clear it;
    /// without that the baseline would be immortal and every later node
    /// change would be attributed to this model.
    #[serde(default)]
    pub wake_start_headroom_bytes: Option<i64>,
    /// RFC 3339 timestamp when the pod first turned ready for the
    /// in-progress wake; marks the start of the settle window under
    /// `SerializedDelta`. Like `wakeStartHeadroomBytes`, always serialized
    /// so a merge-patch can clear it.
    #[serde(default)]
    pub wake_ready_at: Option<String>,
    /// Standard conditions; `BudgetBlocked` explains refused wakes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
    /// Generation this status reflects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
}

/// Schema for free-form backend JSON that must survive API-server
/// pruning. The schemars default for untyped maps (`additionalProperties:
/// true`) is non-structural: the server keeps the top-level keys but
/// prunes undeclared nested content, e.g. `architecture.input_modalities`
/// arrives back as `architecture: {}`. Preserving unknown fields keeps the
/// stored `/v1/models` entry verbatim.
fn preserved_json_object(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "type": "object",
        "x-kubernetes-preserve-unknown-fields": true
    })
}
