# DISCLAIMER
This is purely vibe codedwith a local model I don't plan to really support this outside of my own use case, 

# Gufo Controller
A kubernetes controller/gateway/dashboard for multiple gufo deployments running in a kubernetes cluster;
bring your own pvc, and hf secret
```yaml
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: gufo-models
  namespace: ai
  labels:
    app.kubernetes.io/name: gufo
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: local-path
  resources:
    requests:
      storage: 200Gi
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: gufo-extensions
  namespace: ai
  labels:
    app.kubernetes.io/name: gufo
spec:
  accessModes:
    - ReadWriteOnce
  resources:
    requests:
      storage: 5Gi
---
apiVersion: v1
kind: Secret
metadata:
  name: gufo-huggingface
  namespace: ai
type: Opaque
stringData:
  HF_TOKEN: "xxx"
```

Applying the `install.yaml` should apply all needed RBACs, CRDs, and the controller deployment.

You also need telemetry of the node; right now the only method available is prometheus, and then a query that can gather the available vram, the example bellow is what worked for me.

# CRDs

Two resources: one `GufoFleet` per gufo runtime group (image, storage,
admission policy), and one `GufoModel` per model to serve. The controller
creates a Deployment + Service per model; the gateway wakes Cold models on
request and the dashboard toggles them manually.

## GufoFleet

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoFleet
metadata:
  name: gufo
  namespace: ai
spec:
  # Image for init (install/extension) and serve containers.
  image: ghcr.io/gufo-org/toolboxes/gufo-runtime:latest
  imagePullPolicy: Always            # gufo convention; "Always" if omitted
  nodeSelector:
    feature.node.kubernetes.io/amd-gpu: "true"   # NFD label pinning the GPU node
  # Models PVC is externally managed; mounted read-only into serve
  # containers and writable in install init containers (GUFO_MODELS_DIR).
  modelsPvc: gufo-models
  modelsMountPath: /models           # default: /models
  # Extensions PVC is only mounted for models that declare spec.extensions.
  extensionsPvc: gufo-extensions
  extensionsMountPath: /home/gufo/.local/share/gufo/extensions  # passed as GUFO_EXTENSIONS_DIR
  # Injected into install containers as HF_TOKEN (gated repos, downloads).
  hfTokenSecret:
    name: gufo-huggingface
    key: HF_TOKEN
  # Telemetry drives admission with measured reality. Omit telemetry to
  # disable headroom checks entirely (fail-open).
  telemetry:
    prometheusUrl: http://monitoring-kube-prometheus-prometheus.monitoring.svc:9090
    headroomQuery: node_memory_MemAvailable_bytes{instance="10.0.0.20:9100"}
  # Optional budget caps; a cap never grants more than reality, live
  # headroom always wins when smaller.
  gpuBudget:
    maxHotHeadroom: 100Gi            # max headroom all hot models may occupy at once
    reserve: 4Gi                     # headroom that must remain free after wakes
  wake:
    wakeTimeoutSeconds: 600          # readiness budget for a wake (default: 600)
    idleTimeoutSeconds: 300          # gateway auto-warm: spin down after idle (default: 300)
    waitForRoomSeconds: 0            # wait for headroom to free before replying 429; 0 = fail fast
  # Cost measurement: wakes are always serialized (one model warming or
  # settling at a time; others briefly queue with a BudgetBlocked reason)
  # so each measured cost is the model's own node-headroom delta.
  # SerializedDelta keeps folding until 5 min after ready (captures KV
  # growth from the first traffic); OneShot freezes at the first ready
  # sample. High-water across wakes.
  wakeMeasurement: SerializedDelta   # or OneShot (default: SerializedDelta)
  terminationGraceSeconds: 60        # default: 60
```

## GufoModel

Shared shape; `serve` renders
`gufo serve --host 0.0.0.0 --port 8080 <modality> -m <model> --served-model-name <servedModelName> …`:

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-example
  namespace: ai
spec:
  fleet: gufo                        # GufoFleet this model belongs to
  servedModelName: some-model        # id advertised on /v1/models, matched on requests
  modality: llm                      # llm | embedding | rerank | tts | image | video
  enabled: false                     # user intent (dashboard toggle)
  autoWarm: false                    # gateway intent: keep Hot until idleTimeout; managed, not set by hand
  # gufo extensions needed by this model; each source is
  # `gufo extension install <source>` (registry name[@version],
  # <git-url>@<revision>, local dir). Presence mounts the fleet's
  # extensions PVC; each is built by an init container if absent.
  extensions: []
  # true: refresh installed extensions with `gufo extension update` on
  # every pod start (track registry releases); false (default): the first
  # build stays pinned until manually updated.
  extensionAutoUpdate: false
  # Weight provisioning, one sequential init container per entry.
  install: []
  serve:
    model: ...                       # required: -m path or store id
```

`install` entries:

| Field | Meaning |
| --- | --- |
| `method` | `store` (default): `gufo model install <name>` into the gufo content-addressed store; `hf`: download from a Hugging Face repo via the HTTP API |
| `name` | Store model name or `OWNER/repo` |
| `revision` | HF commit pin (`hf` only) |
| `files` | Exact file names or glob patterns (`hf` only, e.g. `["LICENSE", "FL2VA/**"]`); omit for the whole repo |
| `localDir` | Directory under the models mount to download into (`hf` only; default: repo name) |

`serve` fields (flag → where supported): `model` (-m, all), `mmproj`
(llm), `speculative {mode: dspark|dflash2|mtp, model}` (llm), `sessions`
(llm, video), `context` (llm, tts), `voices[]` (tts), `loras[]` (image),
`npu` (tts), `jobs {root, ttlSeconds}` (video), `extraArgs` (escape
hatch, appended verbatim), `emptyDirVolumes[] {name, mountPath}`,
`hostPathVolumes[] {name, hostPath, mountPath}`. `/dev/kfd`, `/dev/dri`
and `/dev/accel/accel0` (Strix NPU) are always mounted.

### Modality: llm

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-chat
  namespace: ai
spec:
  fleet: gufo
  servedModelName: flash-next-q4
  modality: llm
  enabled: true
  install:
    - method: store
      name: flash-next-q4
  serve:
    model: flash-next-q4
    mmproj: /models/flash-next-q4/mmproj-BF16.gguf
    speculative:
      mode: dflash2
      model: /models/flash-next-q4/Qwen3.8-Flash-Next-DFlash2-Q4_K_M.gguf
    sessions: 2
    context: 32768
    extraArgs:            # escape hatch for anything not structured
      - --log-progress
```

### Modality: embedding

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-embed
  namespace: ai
spec:
  fleet: gufo
  servedModelName: embeddinggemma-2
  modality: embedding
  enabled: true
  install:
    - method: store
      name: embeddinggemma-2
  serve:
    model: /models/embeddinggemma-2
```

### Modality: rerank

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-rerank
  namespace: ai
spec:
  fleet: gufo
  servedModelName: qwen3-reranker-0.6b
  modality: rerank
  enabled: true
  install:
    - method: store
      name: qwen3-reranker-0.6b
  serve:
    model: /models/qwen3-reranker-0.6b
```

### Modality: tts

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-tts
  namespace: ai
spec:
  fleet: gufo
  servedModelName: qwen3-tts
  modality: tts
  enabled: false
  install:
    - method: hf
      name: Qwen/Qwen3-TTS-12Hz-1.7B-VoiceDesign
      revision: 5ecdb67327fd37bb2e042aab12ff7391903235d3
      localDir: qwen3-tts
  serve:
    model: /models/qwen3-tts
    npu: true                       # synthesize on the XDNA NPU (Strix)
    # Custom reference voices; transcript defaults to a .txt beside the WAV.
    hostPathVolumes:
      - name: voices
        hostPath: /srv/voices
        mountPath: /voices
    voices:
      - name: narrator
        reference: /voices/narrator.wav
        language: en
        transcript: /voices/narrator.txt
```

### Modality: image

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-image
  namespace: ai
spec:
  fleet: gufo
  servedModelName: qwen-image-2.1
  modality: image
  enabled: false
  install:
    - method: store
      name: qwen-image-2.1
  serve:
    model: qwen-image-2.1
    # --lora name=PATH; defaultScale adds --lora-default name:SCALE so
    # requests without `loras` apply the adapter at that strength.
    loras:
      - name: voxel
        path: /models/loras/Qwen-Image-2.1-Voxel-Style-3000.safetensors
        defaultScale: 0.8
```

### Modality: video

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-minimax-h3
  namespace: ai
spec:
  fleet: gufo
  servedModelName: minimax-h3
  modality: video
  enabled: false
  # Gufo never downloads H3 weights: accept the MiniMax H3 Community
  # License on the Hugging Face account behind the fleet's HF_TOKEN, and
  # the pinned FL2VA files are fetched by the init container. Gufo
  # re-verifies every file against its manifest at load time.
  install:
    - method: hf
      name: MiniMaxAI/MiniMax-H3
      revision: 42ed227ee7df40d41602854ae760620d6eb651fe
      files:
        - LICENSE
        - README.md
        - model_index.json
        - FL2VA/**
      localDir: MiniMax-H3
  serve:
    model: /models/MiniMax-H3
    sessions: 1
    # Persistent job storage; completed videos are deleted after the TTL.
    jobs:
      root: /jobs
      ttlSeconds: 3600
    emptyDirVolumes:
      - name: jobs
        mountPath: /jobs
```

### Extensions (gemma4 + llm)

Extensions are built into the fleet's extensions PVC and reused by every
later pod; declaring one is also what mounts that PVC into the serve
container. A build is pinned by default; `extensionAutoUpdate: true`
refreshes it via `gufo extension update` on every pod start instead.
Sources are registry names (`name[@version]`), `<git-url>@<revision>`,
or a local directory:

```yaml
apiVersion: bfall.me/v1alpha1
kind: GufoModel
metadata:
  name: gufo-gemma
  namespace: ai
spec:
  fleet: gufo
  servedModelName: gemma-4-31b
  modality: llm
  enabled: false
  extensions:
    - gemma4
  # Track registry releases instead of pinning the first build; the init
  # container then runs `gufo extension update gemma4` on every pod start
  # (warn-only, a failed update never blocks the wake).
  extensionAutoUpdate: true
  install:
    - method: hf
      name: unsloth/gemma-4-31B-it-GGUF
      files:
        - gemma-4-31B-it-UD-Q4_K_XL.gguf
      localDir: gemma-4-31b
  serve:
    model: /models/gemma-4-31b/gemma-4-31B-it-UD-Q4_K_XL.gguf
```
