//! AMWA NMOS IS-07 v1.0 events over the WebSocket transport, for boolean
//! sources (tally).
//!
//! - [`protocol`]: the messages (state, subscription, health, TAI timestamps).
//! - Source side, [`EventSources`]: boolean sources by IS-04 Source id, their
//!   state, the Events API and the WebSocket server as an axum [`axum::Router`]
//!   to mount on the node's HTTP server.
//! - Receiver side, [`EventsClient`]: subscriptions keyed by the caller's key,
//!   one WebSocket per `connection_uri`, health every 5 s, link lost after 12 s,
//!   reconnect with backoff; delivers value and link per key.
//!
//! The crate registers nothing: the IS-04 Sources, Flows, Senders and Receivers
//! belong to the node (see the `events` feature of `mxl-nmos`).
//!
//! ```no_run
//! use nmos_events::{BooleanSource, EventSources, EventsClient};
//! use uuid::Uuid;
//!
//! # async fn run() -> std::io::Result<()> {
//! // Source side.
//! let sources = EventSources::new();
//! let id = Uuid::new_v4();
//! sources.insert(BooleanSource::new(id, "Cam 1 Program"));
//! let listener = tokio::net::TcpListener::bind("0.0.0.0:7105").await?;
//! tokio::spawn(async move { axum::serve(listener, sources.router()).await });
//!
//! // Receiver side.
//! let client = EventsClient::new();
//! let mut tally = client.watch("cam1-program");
//! client.subscribe("cam1-program", "ws://10.0.0.5:7105/x-nmos/events/ws", id);
//! while tally.changed().await.is_ok() {
//!     let state = tally.borrow().clone();
//!     println!("value {:?}, link {}", state.value, state.link);
//! }
//! # Ok(())
//! # }
//! ```

mod client;
pub mod protocol;
mod server;

pub use client::{ClientConfig, EventsClient, Link, SubscriptionState};
pub use protocol::Timestamp;
pub use server::{
    BooleanSource, EventSources, ServerOptions, UnknownSource, EVENTS_API_PATH, WS_PATH,
};
