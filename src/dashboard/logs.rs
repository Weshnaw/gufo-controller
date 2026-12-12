//! Consolidated log tailing across model pods, streamed to the dashboard
//! over server-sent events.

use askama::Template;
use axum::extract::{Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse};
use futures::StreamExt;
use futures::io::AsyncBufReadExt;
use k8s_openapi::api::core::v1::Pod;
use kube::Api;
use kube::api::ListParams;
use serde::Deserialize;
use tracing::{debug, warn};

use crate::gateway::AppState;

/// Log viewer page listing selectable models.
#[derive(Template)]
#[template(path = "logs.html")]
pub struct LogsPage {
    /// Model names available for tailing.
    pub models: Vec<String>,
}

/// Render the log viewer shell.
pub async fn page(State(state): State<AppState>) -> axum::response::Response {
    let models_api: Api<crate::kubernetes::crd::GufoModel> =
        Api::namespaced(state.client.clone(), &state.namespace);
    let models = match models_api.list(&Default::default()).await {
        Ok(list) => list
            .items
            .iter()
            .map(|model| model.metadata.name.clone().unwrap_or_default())
            .collect(),
        Err(error) => {
            warn!(error = %error, "log page model listing failed");
            Vec::new()
        }
    };
    Html(LogsPage { models }.render().unwrap_or_else(|error| {
        warn!(error = %error, "logs template render failed");
        "<h1>logs template error</h1>".to_string()
    }))
    .into_response()
}

/// Query parameters selecting which model's logs to tail.
#[derive(Deserialize)]
pub struct LogQuery {
    /// Model (deployment) name to tail.
    pub model: String,
}

/// SSE stream of log lines for the selected model's running pods.
pub async fn stream(
    State(state): State<AppState>,
    Query(query): Query<LogQuery>,
) -> Sse<impl futures::Stream<Item = Result<Event, std::convert::Infallible>> + Send + 'static> {
    let pods_api: Api<Pod> = Api::namespaced(state.client.clone(), &state.namespace);
    let selector = format!("app.kubernetes.io/name={}", query.model);
    let list = pods_api
        .list(&ListParams::default().labels(&selector))
        .await;

    let pod_names: Vec<String> = list
        .map(|list| {
            list.items
                .iter()
                .filter(|pod| {
                    pod.status
                        .as_ref()
                        .and_then(|status| status.phase.as_deref())
                        == Some("Running")
                })
                .filter_map(|pod| pod.metadata.name.clone())
                .collect()
        })
        .unwrap_or_default();

    debug!(model = %query.model, pods = ?pod_names, "opening log streams");

    let params = kube::api::LogParams {
        follow: true,
        tail_lines: Some(200),
        timestamps: false,
        ..Default::default()
    };
    let readers: Vec<_> = futures::future::join_all(pod_names.iter().map(|name| {
        let pods_api = pods_api.clone();
        let open_name = name.clone();
        let log_name = name.clone();
        let params = params.clone();
        async move {
            pods_api
                .log_stream(&open_name, &params)
                .await
                .map(|stream| (log_name, stream))
                .map_err(|error| {
                    warn!(pod = %open_name, error = %error, "failed to open log stream");
                })
        }
    }))
    .await
    .into_iter()
    .flatten()
    .collect();

    let boxed: Vec<futures::stream::BoxStream<'static, Result<Event, std::convert::Infallible>>> =
        readers
            .into_iter()
            .map(
                |(pod_name, reader)| -> futures::stream::BoxStream<
                    'static,
                    Result<Event, std::convert::Infallible>,
                > {
                    Box::pin(futures::stream::unfold(
                        (pod_name, reader, String::new()),
                        |(pod_name, mut reader, mut line)| async move {
                            match reader.read_line(&mut line).await {
                                Ok(0) => None,
                                Ok(_) => {
                                    let text = line.trim_end().to_string();
                                    line.clear();
                                    let event = Ok(Event::default()
                                        .event("log")
                                        .data(format!("[{pod_name}] {text}")));
                                    Some((event, (pod_name, reader, line)))
                                }
                                Err(error) => {
                                    let event = Ok(Event::default()
                                        .event("log")
                                        .data(format!("[{pod_name}] log stream error: {error}")));
                                    Some((event, (pod_name, reader, line)))
                                }
                            }
                        },
                    ))
                },
            )
            .collect();
    let streams = futures::stream::select_all(boxed);

    let model_label = query.model.clone();
    let header = futures::stream::once(async move {
        Ok(Event::default()
            .event("log")
            .data(format!("--- tailing {model_label} ---")))
    });
    let combined = header.chain(streams);
    Sse::new(combined).keep_alive(KeepAlive::default())
}
