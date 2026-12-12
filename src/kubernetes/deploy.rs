//! Builds the desired `Deployment` for a `GufoModel`, reproducing the gufo
//! pod template: privileged serve container on the GPU node, optional model
//! install init container, hostPath GPU devices, and the externally-managed
//! model/extension PVCs.

use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};

use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec, DeploymentStrategy};
use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, EnvVarSource, HTTPGetAction, HostPathVolumeSource,
    PersistentVolumeClaimVolumeSource, PodSecurityContext, PodSpec, PodTemplateSpec, Probe,
    SecretKeySelector, SecurityContext, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use tracing::trace;

use crate::kubernetes::crd::{GufoFleet, GufoModel, InstallMethod};
use crate::shared::{
    DESIRED_HASH_ANNOTATION, generated_labels, model_owner_reference, selector_labels,
};

/// Port the gufo serve container listens on.
pub const SERVE_PORT: i32 = 8080;
/// Name of the serve container's HTTP port.
pub const SERVE_PORT_NAME: &str = "http";

/// Compute the desired Deployment for a model within its resolved fleet.
///
/// `launch` is false when the user wants the model cold or admission
/// refused the wake; the Deployment is then scaled to zero.
pub fn desired_deployment(model: &GufoModel, fleet: &GufoFleet, launch: bool) -> Deployment {
    let model_name = model
        .metadata
        .name
        .clone()
        .unwrap_or_else(|| "gufo-model".to_string());
    let fleet_spec = &fleet.spec;
    let model_spec = &model.spec;

    let labels = generated_labels(&model_name);
    let serve_container = build_serve_container(model, fleet);
    let mut init_containers: Vec<Container> = model_spec
        .install
        .iter()
        .enumerate()
        .map(|(index, install)| build_install_container(&model_name, index, fleet_spec, install))
        .collect();
    init_containers.extend(
        model_spec
            .extensions
            .iter()
            .enumerate()
            .map(|(index, source)| {
                build_extension_container(
                    &model_name,
                    index,
                    fleet_spec,
                    source,
                    model_spec.extension_auto_update,
                )
            }),
    );
    let volumes = build_volumes(
        fleet_spec,
        &model_spec.serve,
        !model_spec.extensions.is_empty(),
    );

    let pod_spec = PodSpec {
        node_selector: Some(fleet_spec.node_selector.clone()),
        termination_grace_period_seconds: Some(fleet_spec.termination_grace_seconds),
        security_context: Some(PodSecurityContext {
            run_as_user: Some(0),
            run_as_group: Some(0),
            ..Default::default()
        }),
        init_containers: if init_containers.is_empty() {
            None
        } else {
            Some(init_containers)
        },
        containers: vec![serve_container],
        volumes: Some(volumes),
        ..Default::default()
    };

    let mut deployment = Deployment {
        metadata: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
            name: Some(model_name.clone()),
            namespace: model.metadata.namespace.clone(),
            labels: Some(labels.clone()),
            owner_references: Some(vec![model_owner_reference(model)]),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas: Some(desired_replicas(launch)),
            strategy: Some(DeploymentStrategy {
                type_: Some("Recreate".to_string()),
                ..Default::default()
            }),
            selector: LabelSelector {
                match_labels: Some(selector_labels(&model_name)),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(pod_spec),
            },
            progress_deadline_seconds: Some(7200),
            ..Default::default()
        },
        ..Default::default()
    };

    let hash = desired_object_hash(&deployment);
    deployment
        .metadata
        .annotations
        .get_or_insert_with(BTreeMap::default)
        .insert(DESIRED_HASH_ANNOTATION.to_string(), hash);

    trace!(model = %model_name, "built desired deployment");
    deployment
}

/// Replicas desired right now for a model whose admission outcome is
/// captured by `launch` (hot intent that passed headroom admission).
pub fn desired_replicas(launch: bool) -> i32 {
    if launch { 1 } else { 0 }
}

/// Build the privileged serve container running `gufo serve`.
fn build_serve_container(model: &GufoModel, fleet: &GufoFleet) -> Container {
    let model_name = model
        .metadata
        .name
        .clone()
        .unwrap_or_else(|| "gufo-model".to_string());
    let serve = &model.spec.serve;
    let models_mount = &fleet.spec.models_mount_path;

    let mut command: Vec<String> = vec![
        "gufo".to_string(),
        "serve".to_string(),
        "--host".to_string(),
        "0.0.0.0".to_string(),
        "--port".to_string(),
        SERVE_PORT.to_string(),
        model.spec.modality.subcommand().to_string(),
        "-m".to_string(),
        serve.model.clone(),
        "--served-model-name".to_string(),
        model.spec.served_model_name.clone(),
    ];
    if let Some(mmproj) = &serve.mmproj {
        command.extend(["--mmproj".to_string(), mmproj.clone()]);
    }
    if let Some(speculative) = &serve.speculative {
        command.extend([
            "--speculative".to_string(),
            speculative.mode.flag_value().to_string(),
            speculative.mode.model_flag().to_string(),
            speculative.model.clone(),
        ]);
    }
    for voice in &serve.voices {
        command.extend([
            "--voice".to_string(),
            format!("{}={}", voice.name, voice.reference),
        ]);
        if let Some(language) = &voice.language {
            command.extend([
                "--voice-lang".to_string(),
                format!("{}={}", voice.name, language),
            ]);
        }
        if let Some(transcript) = &voice.transcript {
            command.extend([
                "--voice-text".to_string(),
                format!("{}={}", voice.name, transcript),
            ]);
        }
    }
    for lora in &serve.loras {
        command.extend(["--lora".to_string(), format!("{}={}", lora.name, lora.path)]);
        if let Some(scale) = lora.default_scale {
            command.extend([
                "--lora-default".to_string(),
                format!("{}:{}", lora.name, scale),
            ]);
        }
    }
    if let Some(npu) = serve.npu {
        command.push(format!("--npu={npu}"));
    }
    if let Some(sessions) = serve.sessions {
        command.extend(["--sessions".to_string(), sessions.to_string()]);
    }
    if let Some(context) = serve.context {
        command.extend(["--context".to_string(), context.to_string()]);
    }
    if let Some(jobs) = &serve.jobs {
        command.extend(["--root".to_string(), jobs.root.clone()]);
        if let Some(ttl) = jobs.ttl_seconds {
            command.extend(["--ttl".to_string(), ttl.to_string()]);
        }
    }
    command.extend(serve.extra_args.iter().cloned());

    let script = format!(
        "ulimit -l unlimited\nexec {}",
        command
            .iter()
            .map(|argument| format!("'{}'", argument.replace('\'', r"'\''")))
            .collect::<Vec<_>>()
            .join(" ")
    );

    let mut volume_mounts = vec![
        VolumeMount {
            name: "models".to_string(),
            mount_path: models_mount.clone(),
            read_only: Some(true),
            ..Default::default()
        },
        VolumeMount {
            name: "dev-kfd".to_string(),
            mount_path: "/dev/kfd".to_string(),
            ..Default::default()
        },
        VolumeMount {
            name: "dev-dri".to_string(),
            mount_path: "/dev/dri".to_string(),
            ..Default::default()
        },
        VolumeMount {
            name: "dev-accel".to_string(),
            mount_path: "/dev/accel/accel0".to_string(),
            ..Default::default()
        },
    ];
    if !model.spec.extensions.is_empty() {
        volume_mounts.push(VolumeMount {
            name: "extensions".to_string(),
            mount_path: fleet.spec.extensions_mount_path.clone(),
            ..Default::default()
        });
    }
    for empty_dir in &serve.empty_dir_volumes {
        volume_mounts.push(VolumeMount {
            name: empty_dir.name.clone(),
            mount_path: empty_dir.mount_path.clone(),
            ..Default::default()
        });
    }
    for host_path in &serve.host_path_volumes {
        volume_mounts.push(VolumeMount {
            name: host_path.name.clone(),
            mount_path: host_path.mount_path.clone(),
            ..Default::default()
        });
    }

    Container {
        name: model_name,
        image: Some(fleet.spec.image.clone()),
        image_pull_policy: Some(fleet.spec.image_pull_policy.clone()),
        command: Some(vec!["/bin/sh".to_string(), "-ec".to_string()]),
        args: Some(vec![script]),
        env: Some(vec![EnvVar {
            name: "GUFO_MODELS_DIR".to_string(),
            value: Some(models_mount.clone()),
            value_from: None,
        }]),
        ports: Some(vec![k8s_openapi::api::core::v1::ContainerPort {
            name: Some(SERVE_PORT_NAME.to_string()),
            container_port: SERVE_PORT,
            protocol: Some("TCP".to_string()),
            ..Default::default()
        }]),
        readiness_probe: Some(Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/health".to_string()),
                port: IntOrString::String(SERVE_PORT_NAME.to_string()),
                ..Default::default()
            }),
            initial_delay_seconds: Some(5),
            period_seconds: Some(5),
            failure_threshold: Some(60),
            ..Default::default()
        }),
        security_context: Some(SecurityContext {
            privileged: Some(true),
            ..Default::default()
        }),
        volume_mounts: Some(volume_mounts),
        ..Default::default()
    }
}

/// Build the model-provisioning init container for the configured install
/// method.
fn build_install_container(
    model_name: &str,
    index: usize,
    fleet_spec: &crate::kubernetes::crd::GufoFleetSpec,
    install: &crate::kubernetes::crd::InstallSpec,
) -> Container {
    let models_mount = &fleet_spec.models_mount_path;
    let env = Some(vec![
        EnvVar {
            name: "HF_TOKEN".to_string(),
            value: None,
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: fleet_spec.hf_token_secret.name.clone(),
                    key: fleet_spec.hf_token_secret.key.clone(),
                    optional: fleet_spec.hf_token_secret.optional,
                }),
                ..Default::default()
            }),
        },
        EnvVar {
            name: "GUFO_MODELS_DIR".to_string(),
            value: Some(models_mount.clone()),
            value_from: None,
        },
    ]);

    let (command, args) = match install.method {
        InstallMethod::Store => (
            Some(vec![
                "gufo".to_string(),
                "model".to_string(),
                "install".to_string(),
                install.name.clone(),
            ]),
            None,
        ),
        InstallMethod::Hf => {
            let local_dir = install.local_dir.clone().unwrap_or_else(|| {
                install
                    .name
                    .rsplit('/')
                    .next()
                    .unwrap_or(&install.name)
                    .to_string()
            });
            // The fleet image ships curl and jq but no Python, so files are
            // fetched from the Hugging Face HTTP API instead of `hf download`:
            // list the pinned revision's tree (paginated), case-match each
            // requested file or pattern, then download with resume/skip.
            let revision = install.revision.as_deref().unwrap_or("main");
            let patterns = match &install.files {
                Some(files) => files
                    .iter()
                    .map(|file| {
                        if file.contains(['*', '?', '[']) {
                            file.clone()
                        } else {
                            format!("'{file}'")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("|"),
                None => "*".to_string(),
            };
            let script = format!(
                r#"set -eu
repo='{repo}'
rev='{revision}'
dir='{models_mount}/{local_dir}'
base=https://huggingface.co
mkdir -p "$dir"
url="$base/api/models/$repo/tree/$rev?recursive=true&limit=1000"
while [ -n "$url" ]; do
  headers=$(mktemp)
  body=$(curl -sfL -H "Authorization: Bearer $HF_TOKEN" -D "$headers" "$url")
  url=$(tr -d '\r' < "$headers" | sed -n 's/.*<\([^>]*\)>; *rel="next".*/\1/p' | head -n1)
  printf '%s\n' "$body" | jq -r '.[] | select(.type=="file") | .path' | while IFS= read -r path; do
    case "$path" in {patterns}) ;; *) continue ;; esac
    [ -s "$dir/$path" ] && continue
    mkdir -p "$dir/$(dirname "$path")"
    curl -fL --retry 3 -C - -H "Authorization: Bearer $HF_TOKEN" -o "$dir/$path" "$base/$repo/resolve/$rev/$path"
  done
done
"#,
                repo = install.name,
            );
            (
                Some(vec!["/bin/sh".to_string(), "-ec".to_string()]),
                Some(vec![script]),
            )
        }
    };

    Container {
        name: format!("{model_name}-install-{index}"),
        image: Some(fleet_spec.image.clone()),
        image_pull_policy: Some(fleet_spec.image_pull_policy.clone()),
        command,
        args,
        env,
        volume_mounts: Some(vec![VolumeMount {
            name: "models".to_string(),
            mount_path: models_mount.clone(),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// Build the init container that builds and installs one gufo extension
/// into the fleet's extensions PVC. Absent entries are installed; when
/// the model sets `extensionAutoUpdate`, an existing entry is additionally
/// refreshed via `gufo extension update` (warn-only, so a registry outage
/// never blocks a wake).
fn build_extension_container(
    model_name: &str,
    index: usize,
    fleet_spec: &crate::kubernetes::crd::GufoFleetSpec,
    source: &str,
    auto_update: bool,
) -> Container {
    let extensions_mount = &fleet_spec.extensions_mount_path;
    // Registry sources are `name[@version]`; the local directory check
    // uses the bare name as marker.
    let marker = source.split('@').next().unwrap_or(source);
    let refresh = if auto_update {
        format!(
            "else\n  gufo extension update '{marker}' --yes \\\n    || echo \"warn: extension update failed; keeping installed build\"\n"
        )
    } else {
        String::new()
    };
    let script = format!(
        r#"set -eu
mkdir -p "$GUFO_EXTENSIONS_DIR"
if ! find "$GUFO_EXTENSIONS_DIR" -maxdepth 1 -name '*{marker}*' | grep -q .; then
  gufo extension install '{source}' --yes
{refresh}fi
"#,
    );
    Container {
        name: format!("{model_name}-extension-{index}"),
        image: Some(fleet_spec.image.clone()),
        image_pull_policy: Some(fleet_spec.image_pull_policy.clone()),
        command: Some(vec!["/bin/sh".to_string(), "-ec".to_string()]),
        args: Some(vec![script]),
        env: Some(vec![EnvVar {
            name: "GUFO_EXTENSIONS_DIR".to_string(),
            value: Some(extensions_mount.clone()),
            value_from: None,
        }]),
        volume_mounts: Some(vec![VolumeMount {
            name: "extensions".to_string(),
            mount_path: extensions_mount.clone(),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// Assemble pod volumes: models PVC, the extensions PVC when any model
/// extension is declared, the standard GPU device hostPaths, and any
/// model-specific extras.
fn build_volumes(
    fleet_spec: &crate::kubernetes::crd::GufoFleetSpec,
    serve: &crate::kubernetes::crd::ServeSpec,
    use_extensions: bool,
) -> Vec<Volume> {
    let mut volumes = vec![Volume {
        name: "models".to_string(),
        persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
            claim_name: fleet_spec.models_pvc.clone(),
            read_only: Some(false),
        }),
        ..Default::default()
    }];

    if use_extensions && let Some(extensions_pvc) = &fleet_spec.extensions_pvc {
        volumes.push(Volume {
            name: "extensions".to_string(),
            persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                claim_name: extensions_pvc.clone(),
                read_only: Some(false),
            }),
            ..Default::default()
        });
    }

    volumes.push(Volume {
        name: "dev-kfd".to_string(),
        host_path: Some(HostPathVolumeSource {
            path: "/dev/kfd".to_string(),
            type_: None,
        }),
        ..Default::default()
    });
    volumes.push(Volume {
        name: "dev-dri".to_string(),
        host_path: Some(HostPathVolumeSource {
            path: "/dev/dri".to_string(),
            type_: None,
        }),
        ..Default::default()
    });
    volumes.push(Volume {
        name: "dev-accel".to_string(),
        host_path: Some(HostPathVolumeSource {
            path: "/dev/accel/accel0".to_string(),
            type_: None,
        }),
        ..Default::default()
    });

    for empty_dir in &serve.empty_dir_volumes {
        volumes.push(Volume {
            name: empty_dir.name.clone(),
            empty_dir: Some(EmptyDirVolumeSource {
                ..Default::default()
            }),
            ..Default::default()
        });
    }
    for host_path in &serve.host_path_volumes {
        volumes.push(Volume {
            name: host_path.name.clone(),
            host_path: Some(HostPathVolumeSource {
                path: host_path.host_path.clone(),
                type_: None,
            }),
            ..Default::default()
        });
    }

    volumes
}

/// Hash the desired spec so unchanged reconciles can skip the apply call.
pub fn desired_object_hash(deployment: &Deployment) -> String {
    let serialized =
        serde_json::to_vec(&deployment.spec).unwrap_or_else(|_| b"gufo-unserializable".to_vec());
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    serialized.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}
