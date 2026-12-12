//! Kubernetes subsystem: custom resource types, resource builders, the
//! reconcile loop, and headroom telemetry.

pub mod controller;
pub mod crd;
pub mod deploy;
pub mod service;
pub mod telemetry;
