//! Unified OpenAI gateway: one endpoint fronting every `GufoModel`, with
//! wake-on-request, capacity admission, and OpenAI-shaped errors.

pub mod proxy;
pub mod wake;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kube::Client;
use tokio::sync::Mutex;

use crate::kubernetes::telemetry::Telemetry;

/// Shared state for gateway and dashboard handlers.
#[derive(Clone)]
pub struct AppState {
    /// Kubernetes client used for CR reads and wake/sleep patches.
    pub client: Client,
    /// Namespace containing the GufoFleet/GufoModel resources.
    pub namespace: String,
    /// Headroom telemetry client.
    pub telemetry: Arc<Telemetry>,
    /// Last gateway activity per auto-warmed model, for idle spin-down.
    pub wake_activity: Arc<Mutex<HashMap<String, Instant>>>,
    /// Shared HTTP client for proxying backend requests.
    pub http: Arc<reqwest::Client>,
}

impl AppState {
    /// Construct shared application state.
    pub fn new(client: Client, namespace: String) -> Self {
        Self {
            client,
            namespace,
            telemetry: Arc::new(Telemetry::new()),
            wake_activity: Arc::new(Mutex::new(HashMap::new())),
            http: Arc::new(reqwest::Client::builder().build().unwrap_or_default()),
        }
    }

    /// HTTP client for streaming backend proxies (no overall timeout).
    pub fn client_http(&self) -> reqwest::Client {
        self.http.as_ref().clone()
    }
}

/// Poll interval used while awaiting a model becoming ready.
pub const READINESS_POLL: Duration = Duration::from_secs(2);
