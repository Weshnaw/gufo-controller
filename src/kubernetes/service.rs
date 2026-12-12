//! Builds the desired `Service` for a `GufoModel`. Services exist even when
//! the deployment is parked: cluster-local endpoints are near-free and keep
//! consumer URLs stable.

use k8s_openapi::api::core::v1::{Service, ServicePort, ServiceSpec};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use tracing::trace;

use crate::kubernetes::crd::GufoModel;
use crate::shared::{generated_labels, model_owner_reference, selector_labels};

/// Build the ClusterIP service fronting a model's serve port.
pub fn desired_service(model: &GufoModel) -> Service {
    let model_name = model
        .metadata
        .name
        .clone()
        .unwrap_or_else(|| "gufo-model".to_string());

    trace!(model = %model_name, "built desired service");
    Service {
        metadata: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
            name: Some(model_name.clone()),
            namespace: model.metadata.namespace.clone(),
            labels: Some(generated_labels(&model_name)),
            owner_references: Some(vec![model_owner_reference(model)]),
            ..Default::default()
        },
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            selector: Some(selector_labels(&model_name)),
            ports: Some(vec![ServicePort {
                name: Some(crate::kubernetes::deploy::SERVE_PORT_NAME.to_string()),
                app_protocol: Some("http".to_string()),
                port: 80,
                target_port: Some(IntOrString::String(
                    crate::kubernetes::deploy::SERVE_PORT_NAME.to_string(),
                )),
                protocol: Some("TCP".to_string()),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}
