//! Connect and disconnect IS-07 event receivers over IS-05, and watch sources.
//!
//! ```text
//! is07-probe connect    <receiver-url> <sender-url>
//! is07-probe disconnect <receiver-url>
//! is07-probe watch      <connection_uri> <source_id> [--expect true|false|lost|none] [--timeout SECONDS]
//! ```
//!
//! `<receiver-url>` and `<sender-url>` are IS-05 single resources, e.g.
//! `http://10.0.0.7:3312/x-nmos/connection/v1.2/single/receivers/<id>`.
//!
//! - `connect` reads the sender's `active`, keeps the transport parameters the
//!   receiver's `constraints` list, and PATCHes the receiver's `staged` with
//!   `sender_id`, `master_enable: true` and `activate_immediate` (what the stack's
//!   orchestrator does). Exit 0 when the receiver answers 200.
//! - `disconnect` PATCHes `sender_id: null`, `master_enable: false`, `activate_immediate`.
//! - `watch` subscribes to one source and prints a JSON line per change of value
//!   or link. With `--expect`, it exits 0 once that is seen and 1 at the timeout
//!   (default 15 s).

use std::process::ExitCode;
use std::time::Duration;

use nmos_events::{EventsClient, Link};
use serde_json::json;
use uuid::Uuid;

const USAGE: &str = "usage:
  is07-probe connect    <receiver-url> <sender-url>
  is07-probe disconnect <receiver-url>
  is07-probe watch      <connection_uri> <source_id> [--expect true|false|lost|none] [--timeout SECONDS]";

async fn watch(args: &[String]) -> Result<(), String> {
    let [uri, source, rest @ ..] = args else {
        return Err(USAGE.to_string());
    };
    let source = Uuid::parse_str(source).map_err(|_| format!("{source} is not a UUID"))?;
    let mut expect = None;
    let mut timeout = Duration::from_secs(15);
    let mut it = rest.iter();
    while let Some(arg) = it.next() {
        match (arg.as_str(), it.next()) {
            ("--expect", Some(v)) if ["true", "false", "lost", "none"].contains(&v.as_str()) => {
                expect = Some(v.clone())
            }
            ("--timeout", Some(v)) => {
                timeout = Duration::from_secs_f64(v.parse().map_err(|e| format!("--timeout: {e}"))?)
            }
            _ => return Err(USAGE.to_string()),
        }
    }
    let client = EventsClient::new();
    let mut rx = client.watch("probe");
    client.subscribe("probe", uri.as_str(), source);
    let seen = |s: &nmos_events::SubscriptionState, e: &str| match e {
        "true" => s.value == Some(true),
        "false" => s.value == Some(false),
        "lost" => s.link == Link::Lost,
        _ => s.link == Link::None,
    };
    let run = async {
        loop {
            let state = rx.borrow_and_update().clone();
            println!(
                "{}",
                json!({
                    "value": state.value,
                    "link": state.link.as_str(),
                    "origin_timestamp": state.origin_timestamp.map(|t| t.to_string()),
                    "creation_timestamp": state.creation_timestamp.map(|t| t.to_string()),
                    "latency_ms": state.latency().map(|d| d.as_secs_f64() * 1000.0),
                })
            );
            if expect.as_deref().is_some_and(|e| seen(&state, e)) {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    };
    match expect {
        Some(ref e) => tokio::time::timeout(timeout, run)
            .await
            .map_err(|_| format!("'{e}' not seen within {timeout:?}")),
        None => {
            run.await;
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("connect") if args.len() == 3 => is07_kit::connect(&args[1], &args[2]).await,
        Some("disconnect") if args.len() == 2 => is07_kit::disconnect(&args[1]).await,
        Some("watch") => watch(&args[1..]).await,
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(64);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}
