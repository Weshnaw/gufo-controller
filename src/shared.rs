//! Shared helpers: label conventions and naming used by every subsystem.

use std::collections::BTreeMap;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, OwnerReference};

use crate::kubernetes::crd::{GROUP, GufoFleet, GufoModel, VERSION};

/// Name of the annotation holding the hash of the last applied desired
/// object, used to skip no-op server-side applies.
pub const DESIRED_HASH_ANNOTATION: &str = "bfall.me/desired-hash";

/// Label value marking everything managed by this controller.
pub const MANAGED_BY: &str = "gufo-controller";

/// Labels attached to every resource generated for a model.
pub fn generated_labels(model_name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("app.kubernetes.io/name".to_string(), model_name.to_string()),
        ("app.kubernetes.io/part-of".to_string(), "gufo".to_string()),
        (
            "app.kubernetes.io/managed-by".to_string(),
            MANAGED_BY.to_string(),
        ),
    ])
}

/// Selector labels for a model's pods; deliberately minimal so existing
/// conventions (`app.kubernetes.io/name`) keep matching.
pub fn selector_labels(model_name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("app.kubernetes.io/name".to_string(), model_name.to_string())])
}

/// Owner reference pointing at the managing `GufoModel`.
pub fn model_owner_reference(model: &GufoModel) -> OwnerReference {
    let metadata = &model.metadata;
    OwnerReference {
        api_version: format!("{GROUP}/{VERSION}"),
        kind: "GufoModel".to_string(),
        name: metadata.name.clone().unwrap_or_default(),
        uid: metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

/// Build a standard condition with the current timestamp.
pub fn make_condition(
    condition_type: &str,
    status: &str,
    reason: &str,
    message: &str,
) -> Condition {
    Condition {
        last_transition_time: k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(
            k8s_openapi::jiff::Timestamp::now(),
        ),
        message: message.to_string(),
        observed_generation: None,
        reason: reason.to_string(),
        status: status.to_string(),
        type_: condition_type.to_string(),
    }
}

/// Fleet headroom reserve in bytes; the amount that must stay free even
/// with all fleet models hot. Zero when the fleet sets no budget.
///
/// Shared by controller admission, gateway capacity checks, and the
/// dashboard's button gating so all three agree on the same floor.
pub fn fleet_reserve_bytes(fleet: &GufoFleet) -> i64 {
    fleet
        .spec
        .gpu_budget
        .as_ref()
        .and_then(|budget| budget.reserve.as_ref())
        .and_then(|quantity| quantity.0.parse::<f64>().ok())
        .map(|value| value as i64)
        .unwrap_or(0)
}
