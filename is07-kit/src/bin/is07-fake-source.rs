//! An NMOS node with boolean IS-07 sources whose state is set over REST.
//!
//! ```text
//! is07-fake-source [--port 7105] [--host IPV4] [--label "IS-07 fake source"] [NAME ...]
//! ```
//!
//! Every NAME (default: `Program Preview`) becomes a boolean IS-04 Source, Flow
//! and WebSocket Sender labelled NAME, with the IS-07 Events API and WebSocket
//! (`/x-nmos/events/…`) and IS-05 (`/x-nmos/connection/v1.2/single/senders/{id}/active`
//! carries `connection_uri`, `connection_authorization`, `ext_is_07_source_id`,
//! `ext_is_07_rest_api_url`). One JSON line per source with its ids goes to stdout.
//!
//! - `PUT /fake/sources/{NAME}` `{"value": true}` sets a value (pushed to subscribers).
//! - `GET /fake/sources` lists the sources with ids and values.
//!
//! `NMOS_REGISTRY_ADDRESS`/`NMOS_REGISTRY_PORT` (and the other `NMOS_*` variables
//! of mxl-nmos) register the node with a registry. `RUST_LOG=nmos_events=debug`
//! logs subscriptions.

use std::net::Ipv4Addr;
use std::process::ExitCode;
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Json, Router};
use mxl_nmos::{Device, EventSource, Node, NodeImplementation, ResourceType, Settings};
use serde_json::{json, Value};

const USAGE: &str =
    "usage: is07-fake-source [--port PORT] [--host IPV4] [--label LABEL] [NAME ...]";

struct Args {
    port: u16,
    host: Option<Ipv4Addr>,
    label: String,
    names: Vec<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        port: 7105,
        host: None,
        label: "IS-07 fake source".to_string(),
        names: Vec::new(),
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
        match arg.as_str() {
            "--port" => {
                args.port = value("--port")?
                    .parse()
                    .map_err(|e| format!("--port: {e}"))?
            }
            "--host" => {
                args.host = Some(
                    value("--host")?
                        .parse()
                        .map_err(|e| format!("--host: {e}"))?,
                )
            }
            "--label" => args.label = value("--label")?,
            "-h" | "--help" => return Err(USAGE.to_string()),
            name if name.starts_with("--") => {
                return Err(format!("unknown option {name}\n{USAGE}"))
            }
            name => args.names.push(name.to_string()),
        }
    }
    if args.names.is_empty() {
        args.names = vec!["Program".to_string(), "Preview".to_string()];
    }
    Ok(args)
}

/// The key of a source: its name, as given.
fn describe(node: &Node, name: &str) -> Value {
    let id = |t| node.resource_id(t, name).to_string();
    json!({
        "name": name,
        "source_id": id(ResourceType::Source),
        "flow_id": id(ResourceType::Flow),
        "sender_id": id(ResourceType::Sender),
        "connection_uri": node.events_connection_uri(),
        "value": node.event_value(name),
    })
}

async fn list(State((node, names)): State<(Node, Vec<String>)>) -> Json<Value> {
    Json(Value::Array(
        names.iter().map(|n| describe(&node, n)).collect(),
    ))
}

async fn set(
    State((node, _)): State<(Node, Vec<String>)>,
    Path(name): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let Some(value) = body.get("value").and_then(Value::as_bool) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "body must be {\"value\": true|false}"})),
        )
            .into_response();
    };
    match node.set_event(&name, value) {
        Ok(changed) => {
            eprintln!(
                "{name} = {value}{}",
                if changed { "" } else { " (unchanged)" }
            );
            Json(json!({"name": name, "value": value, "changed": changed})).into_response()
        }
        Err(err) => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": err.to_string()})),
        )
            .into_response(),
    }
}

/// SIGINT, or SIGTERM on Unix (`docker stop`).
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,nmos_events=debug".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let args = match parse_args() {
        Ok(args) => args,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(64);
        }
    };
    let mut settings = Settings::new(args.label.clone(), args.port);
    if let Err(err) = settings.apply_env() {
        eprintln!("{err}");
        return ExitCode::from(78);
    }
    settings.port = args.port;
    settings.host = args.host.or(settings.host);
    let implementation = NodeImplementation::new(|_| Box::pin(async { Ok(()) }));
    let node = match Node::new(settings, implementation) {
        Ok(node) => node,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::from(78);
        }
    };
    node.insert_device(Device::new("fake", "IS-07 fake source"))
        .expect("device");
    for name in &args.names {
        node.insert_event_source(EventSource::boolean(name, "fake").label(name))
            .expect("event source");
        println!("{}", describe(&node, name));
    }
    let app = Router::new()
        .route("/fake/sources", get(list))
        .route("/fake/sources/{name}", put(set))
        .with_state((node.clone(), args.names.clone()))
        .merge(node.router());
    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", args.port)).await {
        Ok(l) => l,
        Err(err) => {
            eprintln!("cannot bind port {}: {err}", args.port);
            return ExitCode::from(75);
        }
    };
    node.start_registration();
    eprintln!("is07-fake-source on port {}", args.port);
    let stopping = node.clone();
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            stop_signal().await;
            stopping.shutdown(Duration::from_secs(3)).await;
        })
        .await;
    match served {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
