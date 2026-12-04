//! `is07_kit::connect`/`disconnect` against a real event receiver node, the
//! source being a node like `is07-fake-source`.

use std::time::Duration;

use mxl_nmos::nmos_events::{EventsClient, Link};
use mxl_nmos::{
    Device, EventReceiver, EventSource, Node, NodeImplementation, ResourceType, Settings,
};

async fn node(label: &str, implementation: NodeImplementation) -> (Node, String) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut settings = Settings::new(label, port);
    settings.host = Some("127.0.0.1".parse().unwrap());
    settings.registration = false;
    let node = Node::new(settings, implementation).unwrap();
    let server = node.bind(([127, 0, 0, 1], port).into()).await.unwrap();
    tokio::spawn(server.run());
    (
        node,
        format!("http://127.0.0.1:{port}/x-nmos/connection/v1.2/single"),
    )
}

#[tokio::test]
async fn connect_and_disconnect_a_receiver() {
    let reject_mxl = || {
        NodeImplementation::new(|_| Box::pin(async { Err(mxl_nmos::Rejected("no MXL".into())) }))
    };
    let (source, source_api) = node("source", reject_mxl()).await;
    source.insert_device(Device::new("d", "Fake")).unwrap();
    source
        .insert_event_source(EventSource::boolean("Program", "d").label("Program"))
        .unwrap();
    source.set_event("Program", true).unwrap();

    let client = EventsClient::new();
    let (receiver, receiver_api) =
        node("receiver", reject_mxl().events_client(client.clone())).await;
    receiver
        .insert_device(Device::new("d", "Function"))
        .unwrap();
    receiver
        .insert_event_receiver(EventReceiver::boolean("tally", "d").label("Cam 1 Tally Program"))
        .unwrap();

    let sender_url = format!(
        "{source_api}/senders/{}",
        source.resource_id(ResourceType::Sender, "Program")
    );
    let receiver_url = format!(
        "{receiver_api}/receivers/{}/",
        receiver.resource_id(ResourceType::Receiver, "tally")
    );
    let mut tally = client.watch("tally");
    is07_kit::connect(&receiver_url, &sender_url).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        tally.wait_for(|s| s.value == Some(true)),
    )
    .await
    .expect("state after connect")
    .unwrap();
    is07_kit::disconnect(&receiver_url).await.unwrap();
    assert_eq!(client.state("tally").link, Link::None);
    assert!(
        is07_kit::connect(&receiver_url, &format!("{source_api}/senders/not-an-id"))
            .await
            .is_err()
    );
}
