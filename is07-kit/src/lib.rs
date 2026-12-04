//! The IS-07 conformance kit: `is07-fake-source` and `is07-probe` (see the
//! README). The library holds the probe's IS-05 calls.

use serde_json::{json, Map, Value};
use uuid::Uuid;

fn base(url: &str) -> String {
    url.trim_end_matches('/').to_string()
}

fn last_segment(url: &str) -> Result<Uuid, String> {
    let id = base(url).rsplit('/').next().unwrap_or_default().to_string();
    Uuid::parse_str(&id).map_err(|_| format!("{url} does not end in a sender or receiver id"))
}

async fn get_json(http: &reqwest::Client, url: &str) -> Result<Value, String> {
    let resp = http
        .get(url)
        .send()
        .await
        .map_err(|e| format!("GET {url}: {e}"))?;
    let status = resp.status();
    let body: Value = resp.json().await.map_err(|e| format!("GET {url}: {e}"))?;
    if !status.is_success() {
        return Err(format!("GET {url}: {status} {body}"));
    }
    Ok(body)
}

async fn patch_staged(http: &reqwest::Client, receiver: &str, body: Value) -> Result<(), String> {
    let url = format!("{}/staged", base(receiver));
    eprintln!("PATCH {url} {body}");
    let resp = http
        .patch(&url)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("PATCH {url}: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    println!("{text}");
    if status.as_u16() != 200 {
        return Err(format!("PATCH {url}: {status}"));
    }
    Ok(())
}

/// Connect an IS-07 receiver to a sender over IS-05, as the stack's
/// orchestrator does: the sender's `active` parameters filtered by the
/// receiver's `constraints`, `sender_id`, `master_enable: true`,
/// `activate_immediate`. Both URLs are IS-05 single resources
/// (`…/single/receivers/<id>`, `…/single/senders/<id>`).
pub async fn connect(receiver: &str, sender: &str) -> Result<(), String> {
    let http = reqwest::Client::new();
    let sender_id = last_segment(sender)?;
    last_segment(receiver)?;
    let active = get_json(&http, &format!("{}/active", base(sender))).await?;
    let constraints = get_json(&http, &format!("{}/constraints", base(receiver))).await?;
    let wanted = constraints
        .get(0)
        .and_then(Value::as_object)
        .ok_or("the receiver's constraints have no leg")?;
    let offered = active["transport_params"]
        .get(0)
        .and_then(Value::as_object)
        .ok_or("the sender's active has no transport_params")?;
    let params: Map<String, Value> = offered
        .iter()
        .filter(|(k, _)| wanted.contains_key(*k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    patch_staged(
        &http,
        receiver,
        json!({
            "sender_id": sender_id.to_string(),
            "master_enable": true,
            "activation": {"mode": "activate_immediate"},
            "transport_params": [params],
        }),
    )
    .await
}

/// Disconnect an IS-07 receiver: `sender_id: null`, `master_enable: false`,
/// `activate_immediate`.
pub async fn disconnect(receiver: &str) -> Result<(), String> {
    last_segment(receiver)?;
    patch_staged(
        &reqwest::Client::new(),
        receiver,
        json!({"sender_id": null, "master_enable": false, "activation": {"mode": "activate_immediate"}}),
    )
    .await
}
