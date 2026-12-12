# RESEARCH — quick reference

## Where deployment truth lives (important!)
- `C:\Users\bfall\Code\homelab\clusters\talos` — FLUX repo: all signed-off,
  committed deployments (apps/, metrics/, config/, tools/). The full cluster
  picture lives here. gufo-controller may read it.
- `C:\Users\bfall\talos` — WIP repo: deployments actively being worked, not
  yet signed off for flux. Current gufo manifests: `ai/gufo*.yaml` (7 files).
- Do NOT conclude a cluster component is absent from the WIP repo alone.

## Observability stack (from flux repo)
- kube-prometheus-stack, HelmRelease name `kube-prometheus-stack`
  (flux-system, target ns `monitoring`).
- Prometheus query API (VERIFIED live 2026-12-11):
  `http://monitoring-kube-prometheus-prometheus.monitoring.svc:9090`.
  GPU-node node-exporter instance label: `10.0.0.20:9100`.
- Loki: `http://monitoring-loki.monitoring.svc.cluster.local:3100`.
- Grafana: https://grafana.bfall.me/ (OIDC via pocketid p.bfall.me).
- node-exporter from the chart. User-validated shared-VRAM pressure signals
  (AMD Strix APU): recording rules like `instance:node_memory_utilisation:ratio`,
  raw `node_memory_MemAvailable_bytes`.
- ROCm gpu-operator (rocm chart `gpu-operator-charts` 1.5.0, ns `amd`),
  driver disabled (Talos manages amdgpu), metricsExporter enabled via
  ConfigMap `amd/gpu-metrics-config`.
  **VERIFIED live 2026-12-11: all `gpu_*_vram`/`gpu_*_gtt` metrics are
  literal 0.00 on this Strix APU — exporter is dead weight for memory;
  never use. Kernel truth: `/sys/class/drm/card0/device/mem_info_gtt_used`
  (readable from any privileged pod; `vram_*` sysfs fields only cover the
  2 GiB APU carve-out). Per-process `/sys/class/kfd/kfd/proc/<hostpid>/vram_*`
  exists but undercounts GTT-heavy processes.**
  Scraped by ServiceMonitor `monitoring/amd-gpu-metrics`
  (selector `app.kubernetes.io/service: default-metrics-exporter`, ns amd,
  port `exporter-port`, 30s interval, `cluster_name=homelab` relabel).
- Alloy instances exist on NAS and VPS only (WIP repo `alloy/`), not the GPU node.

## gufo serve template (WIP repo ai/gufo*.yaml)
- image `ghcr.io/gufo-org/toolboxes/gufo-runtime:latest`, Always pull
- Recreate; grace 60; pod runAsUser/Group 0; container privileged
- nodeSelector `feature.node.kubernetes.io/amd-gpu: "true"` (NFD label)
- hostPath `/dev/kfd`, `/dev/dri` (+ `/dev/accel/accel0` chat only)
- init `install-model`: `gufo model install <store>` with HF_TOKEN from secret
  `gufo-huggingface` (key HF_TOKEN), GUFO_MODELS_DIR=/models
- serve: `sh -ec 'ulimit -l unlimited; exec gufo serve --host 0.0.0.0 --port 8080 <modality> ...'`
- PVC `ai/gufo-models` -> /models (ro in serve); PVC `ai/gufo-extensions` ->
  /home/gufo/.local/share/gufo/extensions (chat only)
- Service ClusterIP 80 -> targetPort `http` (8080), appProtocol http; stays up at 0 replicas
- Modalities seen: llm x2, embedding, rerank, tts (hf download init w/ revision),
  image, video (extra emptyDir /jobs, --root /jobs --ttl 3600)

## Build-time CRD generation pattern (user's established convention)
- build.rs `include!("src/kubernetes/crd.rs")`; writes combined
  `CustomResourceExt::crd()` docs to `$OUT_DIR/crds.yaml` via
  `yaml_serde::to_string` joined with `---`; `built::write_built_file()`
  for build metadata.
- Consequence of `include!`: crd.rs must compile standalone in build-script
  context — mirror everything it imports into `[build-dependencies]`
  (kube/kube-derive, schemars, serde, serde_json, yaml_serde). Keep crd.rs
  free of runtime-only imports (no `crate::` paths).
- Binary `include_str!(concat!(env!("OUT_DIR"), "/crds.yaml"))`;
  `gufo-controller manifest` prints the full install bundle; root
  `install.yaml` = regenerate-and-check-in, CI fails on drift.

## kube 5.3.0 / k8s-openapi 0.29 API facts (verified against vendored sources)
- `watcher::Event<K>` = `Apply(K) | Delete(K) | Init | InitApply(K) | InitDone`
  (single-field variants); `watcher::Config` has NO `resync` — periodic
  full-list ticker must be driven manually.
- `Api::log_stream` returns `impl AsyncBufRead` (no `LogStream` type); read
  with `futures::io::AsyncBufReadExt::read_line` in a `stream::unfold`;
  Box::pin streams for `Unpin` (watcher streams are !Unpin too).
- `LogParams` lives at `kube::core::LogParams` (re-exported via `kube::api`).
- k8s-openapi 0.29 uses **jiff**: `Time(jiff::Timestamp::now())`;
  `Condition.message`/`reason` are plain `String`, `observed_generation`
  stays `Option<i64>`; `PodSpec.security_context` is `PodSecurityContext`,
  `Service.spec` is `Option<ServiceSpec>`.
- derive_more 2 `Error` derive treats single-field variants as source unless
  the field is marked `#[error(ignore)]`; `not(source)` is v1 syntax.
- clap `env` attribute needs the crate feature `"env"`; k8s-openapi needs
  the `schemars` feature in BOTH `[dependencies]` and
  `[build-dependencies]` for `Quantity`/`SecretKeySelector` JsonSchema.

## k8s env notes (from agent memory)
- PVC gufo-models is local-path RWO -> pins pods to the AI node.
- NAS NFS squashes root (relevant if any PVC-init flow is added — don't).
- Secret values must never be read by the agent; structure only.
