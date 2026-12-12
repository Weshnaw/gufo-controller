//! Build script: emits the `CustomResourceDefinition` YAML for the bfall.me
//! API types into `OUT_DIR/crds.yaml` and writes build-time metadata that the
//! binary includes for version reporting.

use std::{env, fs, path::Path};

use kube::CustomResourceExt;

include!("src/kubernetes/crd.rs");

fn main() {
    let out_dir = env::var("OUT_DIR").expect("Failed to obtain 'OUT_DIR'");
    let dest_path = Path::new(&out_dir).join("crds.yaml");

    fs::write(
        &dest_path,
        combine_yamls(&[GufoFleet::crd(), GufoModel::crd()]),
    )
    .expect("Failed to write CRD YAML");

    built::write_built_file().expect("Failed to write build metadata");
}

/// Serialize each document as YAML and join them with document separators.
fn combine_yamls<T: serde::Serialize>(docs: &[T]) -> String {
    docs.iter()
        .map(|doc| yaml_serde::to_string(doc).expect("Failed to serialize CRD to YAML"))
        .collect::<Vec<_>>()
        .join("---\n")
}
