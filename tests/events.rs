//! The `events` feature: IS-07 event sources and receivers as node resources,
//! with the tally wire contract (lm-mxl-stack docs/tally-is07.md §4.2.1).

#![cfg(feature = "events")]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::call;
use mxl_nmos::nmos_events::{EventsClient, Link, SubscriptionState, Timestamp};
use mxl_nmos::{
    Activation, Device, EventActivation, EventReceiver, EventSource, Node, NodeImplementation,
    Rejected, ResourceType, Role, Settings,
};
use serde_json::{json, Value};
use tokio::sync::watch;
use uuid::Uuid;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn settings(port: u16) -> Settings {
    let mut settings = Settings::new("Tally", port);
    settings.seed = Some(format!("events-{port}"));
    settings.host = Some("127.0.0.1".parse().unwrap());
    settings.registration = false;
    settings
}

fn mxl_handler(
    activation: Activation,
) -> futures::future::BoxFuture<'static, Result<(), Rejected>> {
    Box::pin(async move { panic!("the MXL handler got an IS-07 activation: {activation:?}") })
}

/// A node with one boolean event source, served on a real port.
async fn source_node() -> (Node, u16) {
    let port = free_port();
    let node = Node::new(settings(port), NodeImplementation::new(mxl_handler)).unwrap();
    node.insert_device(Device::new("tally", "Tally")).unwrap();
    node.insert_event_source(EventSource::boolean("cam1-pgm", "tally").label("Cam 1 Program"))
        .unwrap();
    node.insert_event_source(EventSource::boolean("cam2-pgm", "tally").label("Cam 2 Program"))
        .unwrap();
    let server = node.bind(([127, 0, 0, 1], port).into()).await.unwrap();
    tokio::spawn(server.run());
    (node, port)
}

async fn wait_for(
    rx: &mut watch::Receiver<SubscriptionState>,
    what: &str,
    pred: impl FnMut(&SubscriptionState) -> bool,
) -> SubscriptionState {
    let found = match tokio::time::timeout(Duration::from_secs(10), rx.wait_for(pred)).await {
        Ok(Ok(state)) => Some(state.clone()),
        _ => None,
    };
    found.unwrap_or_else(|| panic!("timed out waiting for {what}; state {:?}", rx.borrow()))
}

/// What the orchestrator does: the sender's `active`, filtered by the
/// receiver's constraints, staged with `activate_immediate`.
async fn connect_body(
    source: &Node,
    sender_key: &str,
    receiver: &Node,
    receiver_id: Uuid,
) -> Value {
    let sender_id = source.resource_id(ResourceType::Sender, sender_key);
    let (_, _, active) = call(
        &source.router(),
        "GET",
        &format!("/x-nmos/connection/v1.2/single/senders/{sender_id}/active"),
        None,
    )
    .await;
    let (_, _, constraints) = call(
        &receiver.router(),
        "GET",
        &format!("/x-nmos/connection/v1.2/single/receivers/{receiver_id}/constraints"),
        None,
    )
    .await;
    let mut params = serde_json::Map::new();
    for (k, v) in active["transport_params"][0].as_object().unwrap() {
        if constraints[0].get(k).is_some() {
            params.insert(k.clone(), v.clone());
        }
    }
    json!({"sender_id": sender_id.to_string(), "master_enable": true,
           "activation": {"mode": "activate_immediate"}, "transport_params": [params]})
}

#[tokio::test]
async fn sender_resources_follow_the_wire_contract() {
    let (node, port) = source_node().await;
    let r = node.router();
    let source_id = node.resource_id(ResourceType::Source, "cam1-pgm");
    let flow_id = node.resource_id(ResourceType::Flow, "cam1-pgm");
    let sender_id = node.resource_id(ResourceType::Sender, "cam1-pgm");
    let get = |uri: String| {
        let r = r.clone();
        async move {
            let (status, _, body) = call(&r, "GET", &uri, None).await;
            assert_eq!(status, 200, "{uri}: {body}");
            body
        }
    };
    let active = get(format!(
        "/x-nmos/connection/v1.2/single/senders/{sender_id}/active"
    ))
    .await;
    assert_eq!(
        active,
        json!({
            "receiver_id": null, "master_enable": true,
            "activation": {"mode": null, "requested_time": null, "activation_time": null},
            "transport_params": [{
                "connection_uri": format!("ws://127.0.0.1:{port}/x-nmos/events/ws"),
                "connection_authorization": false,
                "ext_is_07_source_id": source_id.to_string(),
                "ext_is_07_rest_api_url": format!("http://127.0.0.1:{port}/x-nmos/events/v1.0/sources/{source_id}/")
            }]
        })
    );
    assert_eq!(
        get(format!(
            "/x-nmos/connection/v1.2/single/senders/{sender_id}/constraints"
        ))
        .await,
        json!([{"connection_uri": {}, "connection_authorization": {}, "ext_is_07_source_id": {}, "ext_is_07_rest_api_url": {}}])
    );
    let source = get(format!("/x-nmos/node/v1.3/sources/{source_id}")).await;
    assert_eq!(source["format"], "urn:x-nmos:format:data");
    assert_eq!(source["event_type"], "boolean");
    assert_eq!(source["label"], "Cam 1 Program");
    let flow = get(format!("/x-nmos/node/v1.3/flows/{flow_id}")).await;
    assert_eq!(flow["media_type"], "application/json");
    assert_eq!(flow["event_type"], "boolean");
    let sender = get(format!("/x-nmos/node/v1.3/senders/{sender_id}")).await;
    assert_eq!(sender["transport"], "urn:x-nmos:transport:websocket");
    assert_eq!(sender["flow_id"], flow_id.to_string());
    let device = &get("/x-nmos/node/v1.3/devices".into()).await[0];
    assert!(device["controls"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c["type"] == "urn:x-nmos:control:events/v1.0"
            && c["href"] == format!("http://127.0.0.1:{port}/x-nmos/events/v1.0/")));
    assert_eq!(
        get("/x-nmos/".into()).await,
        json!(["node/", "connection/", "events/"])
    );
    assert_eq!(
        get("/x-nmos/events/v1.0/sources/".into())
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // The REST URL of the contract answers.
    node.set_event("cam1-pgm", true).unwrap();
    let state = get(format!("/x-nmos/events/v1.0/sources/{source_id}/state")).await;
    assert_eq!(state["payload"]["value"], true);
    assert_eq!(state["identity"]["flow_id"], flow_id.to_string());
    assert_eq!(node.event_value("cam1-pgm"), Some(true));
    assert!(node.set_event("nope", true).is_err());
    // A PATCH to the sender keeps its own parameters.
    let (status, _, staged) = call(
        &r,
        "PATCH",
        &format!("/x-nmos/connection/v1.2/single/senders/{sender_id}/staged"),
        Some(json!({"transport_params": [{"connection_uri": "auto"}], "activation": {"mode": "activate_immediate"}})),
    )
    .await;
    assert_eq!(status, 200, "{staged}");
    assert_eq!(
        staged["transport_params"][0]["ext_is_07_source_id"],
        source_id.to_string()
    );
    // Erasing the source stops serving it.
    node.erase(ResourceType::Source, "cam2-pgm").unwrap();
    assert_eq!(
        get("/x-nmos/events/v1.0/sources/".into()).await,
        json!([format!("{source_id}/")])
    );
    assert!(node.connections().iter().all(|c| c.key != "cam1-pgm"));
}

#[tokio::test]
async fn receiver_wired_to_the_client() {
    let (source, _) = source_node().await;
    source.set_event("cam1-pgm", true).unwrap();

    let client = EventsClient::new();
    let seen: Arc<Mutex<Vec<EventActivation>>> = Arc::default();
    let log = seen.clone();
    let implementation = NodeImplementation::new(mxl_handler)
        .on_event_activation(move |a| {
            log.lock().unwrap().push(a.clone());
            Box::pin(async move {
                if a.connection_uri
                    .as_deref()
                    .is_some_and(|u| u.contains("reject"))
                {
                    Err(Rejected("no".into()))
                } else {
                    Ok(())
                }
            })
        })
        .events_client(client.clone());
    let port = free_port();
    let node = Node::new(settings(port), implementation).unwrap();
    node.insert_device(Device::new("replay", "Replay")).unwrap();
    node.insert_event_receiver(
        EventReceiver::boolean("lsm-a-pgm", "replay").label("LSM A Tally Program"),
    )
    .unwrap();
    let receiver_id = node.resource_id(ResourceType::Receiver, "lsm-a-pgm");
    let r = node.router();
    let (_, _, doc) = call(
        &r,
        "GET",
        &format!("/x-nmos/node/v1.3/receivers/{receiver_id}"),
        None,
    )
    .await;
    assert_eq!(doc["transport"], "urn:x-nmos:transport:websocket");
    assert_eq!(doc["format"], "urn:x-nmos:format:data");
    assert_eq!(
        doc["caps"],
        json!({"media_types": ["application/json"], "event_types": ["boolean"]})
    );
    assert_eq!(
        doc["subscription"],
        json!({"sender_id": null, "active": false})
    );
    assert_eq!(doc["label"], "LSM A Tally Program");

    let mut tally = client.watch("lsm-a-pgm");
    let staged_url = format!("/x-nmos/connection/v1.2/single/receivers/{receiver_id}/staged");

    // Connect: late join brings the state.
    let body = connect_body(&source, "cam1-pgm", &node, receiver_id).await;
    let (status, _, resp) = call(&r, "PATCH", &staged_url, Some(body)).await;
    assert_eq!(status, 200, "{resp}");
    let s = wait_for(&mut tally, "late join", |s| s.value == Some(true)).await;
    assert_eq!(s.link, Link::Ok);
    let cam1 = source.resource_id(ResourceType::Source, "cam1-pgm");
    assert_eq!(s.source_id, Some(cam1));
    let a = seen.lock().unwrap().last().cloned().unwrap();
    assert_eq!(a.role, Role::Receiver);
    assert_eq!(a.key, "lsm-a-pgm");
    assert_eq!(a.source_id, Some(cam1));
    assert_eq!(
        a.peer_id,
        Some(source.resource_id(ResourceType::Sender, "cam1-pgm"))
    );
    assert_eq!(a.connection_uri, Some(source.events_connection_uri()));
    let (_, _, active) = call(
        &r,
        "GET",
        &format!("/x-nmos/connection/v1.2/single/receivers/{receiver_id}/active"),
        None,
    )
    .await;
    assert_eq!(
        active["transport_params"][0]["ext_is_07_source_id"],
        cam1.to_string()
    );
    assert_eq!(active["master_enable"], true);
    let (_, _, doc) = call(
        &r,
        "GET",
        &format!("/x-nmos/node/v1.3/receivers/{receiver_id}"),
        None,
    )
    .await;
    assert_eq!(doc["subscription"]["active"], true);

    // A change, with its origin.
    let origin = Timestamp::new(1_800_000_000, 1);
    source.set_event_at("cam1-pgm", false, origin).unwrap();
    let s = wait_for(&mut tally, "change", |s| s.value == Some(false)).await;
    assert_eq!(s.origin_timestamp, Some(origin));

    // Re-activate to another source: its state, never the old one.
    source.set_event("cam2-pgm", true).unwrap();
    let body = connect_body(&source, "cam2-pgm", &node, receiver_id).await;
    let (status, _, _) = call(&r, "PATCH", &staged_url, Some(body)).await;
    assert_eq!(status, 200);
    let cam2 = source.resource_id(ResourceType::Source, "cam2-pgm");
    assert_eq!(client.state("lsm-a-pgm").source_id, Some(cam2));
    wait_for(&mut tally, "other source", |s| {
        s.value == Some(true) && s.source_id == Some(cam2)
    })
    .await;

    // A rejected activation leaves the subscription alone and answers 500.
    let (status, _, _) = call(
        &r,
        "PATCH",
        &staged_url,
        Some(json!({"activation": {"mode": "activate_immediate"},
                    "transport_params": [{"connection_uri": "ws://reject.example/x-nmos/events/ws"}]})),
    )
    .await;
    assert_eq!(status, 500);
    assert_eq!(client.state("lsm-a-pgm").source_id, Some(cam2));

    // Disconnect: off, not lost.
    let (status, _, _) = call(
        &r,
        "PATCH",
        &staged_url,
        Some(json!({"sender_id": null, "master_enable": false, "activation": {"mode": "activate_immediate"},
                    "transport_params": [{"connection_uri": null, "ext_is_07_source_id": null, "ext_is_07_rest_api_url": null}]})),
    )
    .await;
    assert_eq!(status, 200);
    let s = client.state("lsm-a-pgm");
    assert_eq!((s.value, s.link), (None, Link::None));
    let (_, _, doc) = call(
        &r,
        "GET",
        &format!("/x-nmos/node/v1.3/receivers/{receiver_id}"),
        None,
    )
    .await;
    assert_eq!(
        doc["subscription"],
        json!({"sender_id": null, "active": false})
    );

    // MXL bad parameters are refused on an IS-07 receiver.
    let (status, _, _) = call(
        &r,
        "PATCH",
        &staged_url,
        Some(json!({"transport_params": [{"mxl_flow_id": null}]})),
    )
    .await;
    assert_eq!(status, 400);
    assert!(node.connections().iter().all(|c| c.key != "lsm-a-pgm"));
}

#[tokio::test]
async fn shutdown_closes_the_websockets() {
    let (source, _) = source_node().await;
    let client = EventsClient::new();
    let mut tally = client.watch("k");
    client.subscribe(
        "k",
        source.events_connection_uri(),
        source.resource_id(ResourceType::Source, "cam1-pgm"),
    );
    wait_for(&mut tally, "state", |s| s.value == Some(false)).await;
    source.shutdown(Duration::from_secs(1)).await;
    wait_for(&mut tally, "lost", |s| s.link == Link::Lost).await;
}
