//! The client against the server, in process: late join, changes, resubscribe
//! to another source, the server going away (link lost) and coming back
//! (state again), and the 12 s link timeout under tokio's paused clock.

use std::net::SocketAddr;
use std::time::Duration;

use futures::StreamExt;
use nmos_events::{
    BooleanSource, ClientConfig, EventSources, EventsClient, Link, SubscriptionState, Timestamp,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use uuid::Uuid;

async fn serve(sources: &EventSources, addr: SocketAddr) -> (SocketAddr, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = sources.router();
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (addr, task)
}

async fn wait_for(
    rx: &mut watch::Receiver<SubscriptionState>,
    what: &str,
    pred: impl FnMut(&SubscriptionState) -> bool,
) -> SubscriptionState {
    let found = match tokio::time::timeout(Duration::from_secs(30), rx.wait_for(pred)).await {
        Ok(Ok(state)) => Some(state.clone()),
        _ => None,
    };
    found.unwrap_or_else(|| panic!("timed out waiting for {what}; state {:?}", rx.borrow()))
}

fn fast() -> ClientConfig {
    ClientConfig {
        health_interval: Duration::from_millis(100),
        link_timeout: Duration::from_millis(500),
        backoff_min: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        connect_timeout: Duration::from_secs(1),
    }
}

#[tokio::test]
async fn client_against_server() {
    let sources = EventSources::new();
    let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
    sources.insert(BooleanSource::new(a, "Cam 1 Program").value(true));
    sources.insert(BooleanSource::new(b, "Cam 2 Program"));
    let (addr, server) = serve(&sources, "127.0.0.1:0".parse().unwrap()).await;
    let uri = format!("ws://{addr}/x-nmos/events/ws");

    let client = EventsClient::with_config(fast());
    let mut changes = client.changes();
    let mut k = client.watch("k");

    // Late join: the state comes with the subscription.
    client.subscribe("k", &uri, a);
    let s = wait_for(&mut k, "late join", |s| s.value == Some(true)).await;
    assert_eq!(s.link, Link::Ok);
    assert_eq!(s.source_id, Some(a));
    assert!(s.received.is_some() && s.creation_timestamp.is_some());
    assert!(s.latency().is_some());
    let (key, _) = changes.recv().await.unwrap();
    assert_eq!(key, "k");

    // A change, with the caller's origin timestamp.
    let origin = Timestamp::new(1_800_000_000, 42);
    sources.set_at(a, false, origin).unwrap();
    let s = wait_for(&mut k, "change", |s| s.value == Some(false)).await;
    assert_eq!(s.origin_timestamp, Some(origin));

    // Health replies keep a quiet link alive past the link timeout.
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(client.state("k").link, Link::Ok);
    assert_eq!(client.state("k").value, Some(false));

    // Another source on the same connection: the old value is gone at once.
    client.subscribe("k", &uri, b);
    let now = client.state("k");
    assert_eq!(now.value, None);
    assert_eq!(now.source_id, Some(b));
    wait_for(&mut k, "state of b", |s| {
        s.value == Some(false) && s.source_id == Some(b)
    })
    .await;
    sources.set(a, true).unwrap();
    sources.set(b, true).unwrap();
    wait_for(&mut k, "b on", |s| s.value == Some(true)).await;

    // Two keys on one source of one connection.
    let mut k2 = client.watch("k2");
    client.subscribe("k2", &uri, b);
    wait_for(&mut k2, "second key", |s| s.value == Some(true)).await;

    // The server goes away: lost, value unknown.
    sources.close_connections();
    server.abort();
    let _ = server.await;
    let s = wait_for(&mut k, "lost", |s| s.link == Link::Lost).await;
    assert_eq!(s.value, None);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        client.state("k").link,
        Link::Lost,
        "reconnects fail while it is away"
    );

    // It comes back on the same port: the client resubscribes and gets the state.
    sources.set(b, false).unwrap();
    let (_, server) = serve(&sources, addr).await;
    let s = wait_for(&mut k, "state after reconnect", |s| {
        s.link == Link::Ok && s.value == Some(false)
    })
    .await;
    assert_eq!(s.source_id, Some(b));
    wait_for(&mut k2, "second key after reconnect", |s| {
        s.value == Some(false)
    })
    .await;

    // Unsubscribe: not connected, not lost.
    client.unsubscribe("k");
    let s = client.state("k");
    assert_eq!((s.value, s.link), (None, Link::None));
    sources.set(b, true).unwrap();
    wait_for(&mut k2, "k2 still follows", |s| s.value == Some(true)).await;
    assert_eq!(client.state("k").value, None);
    server.abort();
}

/// A WebSocket server that accepts and reads, and never answers.
async fn silent_server() -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await else {
                    return;
                };
                while let Some(Ok(_)) = ws.next().await {}
            });
        }
    });
    addr
}

#[tokio::test(start_paused = true)]
async fn link_lost_after_12_s_without_messages() {
    let addr = silent_server().await;
    let client = EventsClient::new();
    let mut k = client.watch("k");
    client.subscribe("k", format!("ws://{addr}/x-nmos/events/ws"), Uuid::new_v4());
    wait_for(&mut k, "open", |s| s.link == Link::Ok).await;
    let opened = tokio::time::Instant::now();
    wait_for(&mut k, "lost", |s| s.link == Link::Lost).await;
    let after = opened.elapsed();
    assert!(
        after >= Duration::from_secs(11) && after <= Duration::from_secs(13),
        "lost after {after:?}"
    );
    // It reconnects by itself. (How fast is checked in real time above: under
    // the paused clock, time jumps ahead while the handshake waits for the socket.)
    wait_for(&mut k, "reopened", |s| s.link == Link::Ok).await;
}
