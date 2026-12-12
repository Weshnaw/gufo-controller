//! Headroom telemetry: instant Prometheus queries that report the real free
//! memory on the GPU node.
//!
//! On AMD Strix APUs the ROCm exporter's VRAM fields report nothing useful;
//! the configured query (normally node-exporter `MemAvailable`) is the
//! single source of truth for admission. Every failure here is fail-open by
//! design: a metrics outage must never block model startup, only warn.

use serde::Deserialize;
use tracing::{debug, trace, warn};

use crate::kubernetes::crd::TelemetrySpec;

/// Reusable HTTP client for Prometheus instant queries.
pub struct Telemetry {
    http: reqwest::Client,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl Telemetry {
    /// Create a telemetry client with sane timeouts.
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
        }
    }

    /// Query current headroom in bytes. `None` means unknown: the caller
    /// decides the fail-open/fail-closed policy.
    pub async fn headroom_bytes(&self, telemetry: &TelemetrySpec) -> Option<i64> {
        let base_url = format!(
            "{}/api/v1/query",
            telemetry.prometheus_url.trim_end_matches('/')
        );
        let url = match reqwest::Url::parse_with_params(
            &base_url,
            [("query", telemetry.headroom_query.as_str())],
        ) {
            Ok(url) => url,
            Err(error) => {
                warn!(error = %error, "headroom query URL is malformed");
                return None;
            }
        };
        trace!(url = %url, query = %telemetry.headroom_query, "querying headroom");
        let response = match self.http.get(url).send().await {
            Ok(response) => response,
            Err(error) => {
                warn!(error = %error, "headroom query unreachable; failing open");
                return None;
            }
        };
        let status = response.status();
        let payload: QueryResponse = match response.json().await {
            Ok(payload) => payload,
            Err(error) => {
                warn!(error = %error, %status, "headroom query returned unreadable body");
                return None;
            }
        };
        match payload.into_single_value() {
            Some(bytes) => {
                debug!(headroom_bytes = bytes, "observed headroom");
                Some(bytes)
            }
            None => {
                warn!(query = %telemetry.headroom_query, "headroom query returned no vector value");
                None
            }
        }
    }
}

/// Shape of a Prometheus `/api/v1/query` instant response, tolerant of the
/// array-or-tuple encoding both variants used in the wild.
#[derive(Deserialize)]
struct QueryResponse {
    data: Option<QueryData>,
}

#[derive(Deserialize)]
struct QueryData {
    #[serde(rename = "resultType")]
    result_type: Option<String>,
    result: Option<Vec<serde_json::Value>>,
}

impl QueryResponse {
    /// Extract the first sample's value as bytes.
    fn into_single_value(self) -> Option<i64> {
        let data = self.data?;
        let first = data.result?.into_iter().next()?;
        let raw_value = match data.result_type.as_deref() {
            Some("scalar") => first.get(1)?.as_str()?.to_string(),
            _ => {
                let pair = first.get("value")?.as_array()?;
                pair.get(1)?.as_str()?.to_string()
            }
        };
        raw_value.parse::<f64>().ok().map(|value| value as i64)
    }
}
