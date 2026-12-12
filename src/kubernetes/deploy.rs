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
pub fn desired_deployment(model: &GufoModel, fleet: &GufoFleet) -> Deployment {
    let model_name = model
        .metadata
        .name
        .clone()
        .unwrap_or_else(|| "gufo-model".to_string());
    let fleet_spec = &fleet.spec;
    let model_spec = &model.spec;

    let labels = generated_labels(&model_name);
    let serve_container = build_serve_container(model, fleet);
    let init_containers: Vec<Container> = model_spec
        .install
        .iter()
        .enumerate()
        .map(|(index, install)| build_install_container(&model_name, index, fleet_spec, install))
        .collect();
    let volumes = build_volumes(model_name.as_str(), fleet_spec, &model_spec.serve);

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
            replicas: Some(desired_replicas(model)),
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

/// Replicas desired right now: hot when the user enabled the model or the
/// gateway is holding it warm.
pub fn desired_replicas(model: &GufoModel) -> i32 {
    if model.spec.enabled || model.spec.auto_warm {
        1
    } else {
        0
    }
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

    let script = format!(
        "ulimit -l unlimited\nexec gufo serve --host 0.0.0.0 --port {SERVE_PORT} {}",
        serve.args.join(" ")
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
    ];
    if serve.use_extensions_volume {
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
            let mut script = String::from(
                "python -c 'import huggingface_hub' 2>/dev/null || python -m pip install \
                 --no-cache-dir 'huggingface_hub[cli]'\nhf download",
            );
            script.push_str(&format!(" {}", install.name));
            if let Some(revision) = &install.revision {
                script.push_str(&format!(" --revision {revision}"));
            }
            script.push_str(&format!(" --local-dir {models_mount}/{local_dir}"));
            if let Some(files) = &install.files {
                for file in files {
                    script.push_str(&format!(" \\\n  {file}"));
                }
            }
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

/// Assemble pod volumes: models PVC, optional extensions PVC, the standard
/// GPU device hostPaths, and any model-specific extras.
fn build_volumes(
    _model_name: &str,
    fleet_spec: &crate::kubernetes::crd::GufoFleetSpec,
    serve: &crate::kubernetes::crd::ServeSpec,
) -> Vec<Volume> {
    let mut volumes = vec![Volume {
        name: "models".to_string(),
        persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
            claim_name: fleet_spec.models_pvc.clone(),
            read_only: Some(false),
        }),
        ..Default::default()
    }];

    if serve.use_extensions_volume
        && let Some(extensions_pvc) = &fleet_spec.extensions_pvc
    {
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
