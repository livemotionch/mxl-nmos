//! The source side: boolean event sources, their state, the IS-07 Events API
//! and the IS-07 WebSocket server.
//!
//! [`EventSources`] holds the sources by IS-04 Source id. [`EventSources::router`]
//! serves
//!
//! - the Events API: `/x-nmos/events/v1.0/sources/`, `…/sources/{id}/type`,
//!   `…/sources/{id}/state`;
//! - the WebSocket `/x-nmos/events/ws`: a `subscription` command replaces the
//!   connection's subscriptions and is answered with the current state of every
//!   subscribed source; a `health` command is answered with a `health` message;
//!   changes of subscribed sources are pushed; a connection that falls behind
//!   the change broadcast gets the current state of all its sources again. A
//!   connection that sends nothing for [`ServerOptions::client_timeout`] is closed.
//!
//! No IS-04 resources: the node that owns the sources registers them.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::protocol::{ControlMessage, StateMessage, Timestamp, BOOLEAN};

/// The path of the WebSocket on the node's HTTP server.
pub const WS_PATH: &str = "/x-nmos/events/ws";

/// The base path of the Events API.
pub const EVENTS_API_PATH: &str = "/x-nmos/events/v1.0/";

/// A boolean event source as the application declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BooleanSource {
    /// IS-04 Source id.
    pub id: Uuid,
    /// IS-04 Flow id, sent in `identity.flow_id`.
    pub flow_id: Option<Uuid>,
    /// Label (logs only; the IS-04 Source carries the label).
    pub label: String,
    /// Initial value.
    pub value: bool,
    /// When the initial value became true; `None`: now.
    pub origin: Option<Timestamp>,
}

impl BooleanSource {
    /// A source with value `false`.
    pub fn new(id: Uuid, label: impl Into<String>) -> Self {
        Self {
            id,
            flow_id: None,
            label: label.into(),
            value: false,
            origin: None,
        }
    }

    /// Set the Flow id.
    pub fn flow(mut self, flow_id: Uuid) -> Self {
        self.flow_id = Some(flow_id);
        self
    }

    /// Set the initial value.
    pub fn value(mut self, value: bool) -> Self {
        self.value = value;
        self
    }
}

/// No source with this id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownSource(pub Uuid);

impl fmt::Display for UnknownSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "no event source {}", self.0)
    }
}

impl std::error::Error for UnknownSource {}

/// Options of the WebSocket server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerOptions {
    /// A connection that sends nothing for this long is closed (IS-07: clients
    /// send a health command every 5 s). `None`: never.
    pub client_timeout: Option<Duration>,
    /// Capacity of the change broadcast; a connection that falls further behind
    /// gets the current state of all its sources again.
    pub capacity: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            client_timeout: Some(Duration::from_secs(12)),
            capacity: 1024,
        }
    }
}

#[derive(Debug, Clone)]
struct Entry {
    flow_id: Option<Uuid>,
    label: String,
    value: bool,
    origin: Timestamp,
}

impl Entry {
    fn message(&self, id: Uuid, creation: Timestamp) -> StateMessage {
        StateMessage::boolean(id, self.flow_id, self.value, self.origin, creation)
    }
}

struct Inner {
    options: ServerOptions,
    sources: Mutex<BTreeMap<Uuid, Entry>>,
    updates: broadcast::Sender<StateMessage>,
    /// Bumped by [`EventSources::close_connections`].
    closing: watch::Sender<u64>,
}

/// Boolean event sources and their IS-07 Events API and WebSocket server.
/// Cheap to clone; all clones share the sources.
#[derive(Clone)]
pub struct EventSources {
    inner: Arc<Inner>,
}

impl Default for EventSources {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EventSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSources")
            .field("sources", &self.ids().len())
            .finish_non_exhaustive()
    }
}

impl EventSources {
    /// No sources, default options.
    pub fn new() -> Self {
        Self::with_options(ServerOptions::default())
    }

    /// No sources.
    pub fn with_options(options: ServerOptions) -> Self {
        let (updates, _) = broadcast::channel(options.capacity.max(1));
        Self {
            inner: Arc::new(Inner {
                options,
                sources: Mutex::new(BTreeMap::new()),
                updates,
                closing: watch::channel(0).0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<Uuid, Entry>> {
        self.inner
            .sources
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    /// Add a source, or update the label and Flow id of an existing one (its
    /// value is then kept; use [`EventSources::set`] to change it).
    pub fn insert(&self, source: BooleanSource) {
        let mut sources = self.lock();
        match sources.get_mut(&source.id) {
            Some(entry) => {
                entry.flow_id = source.flow_id;
                entry.label = source.label;
            }
            None => {
                let now = Timestamp::now();
                sources.insert(
                    source.id,
                    Entry {
                        flow_id: source.flow_id,
                        label: source.label,
                        value: source.value,
                        origin: source.origin.unwrap_or(now),
                    },
                );
            }
        }
    }

    /// Remove a source. Subscribers get no more messages for it.
    pub fn remove(&self, id: Uuid) -> bool {
        self.lock().remove(&id).is_some()
    }

    /// Whether the source exists.
    pub fn contains(&self, id: Uuid) -> bool {
        self.lock().contains_key(&id)
    }

    /// The ids of all sources.
    pub fn ids(&self) -> Vec<Uuid> {
        self.lock().keys().copied().collect()
    }

    /// The label of a source.
    pub fn label(&self, id: Uuid) -> Option<String> {
        self.lock().get(&id).map(|e| e.label.clone())
    }

    /// The value of a source.
    pub fn value(&self, id: Uuid) -> Option<bool> {
        self.lock().get(&id).map(|e| e.value)
    }

    /// The current state of a source, as a state message created now.
    pub fn state(&self, id: Uuid) -> Option<StateMessage> {
        self.lock()
            .get(&id)
            .map(|e| e.message(id, Timestamp::now()))
    }

    /// Set the value, with `origin_timestamp` now. See [`EventSources::set_at`].
    pub fn set(&self, id: Uuid, value: bool) -> Result<bool, UnknownSource> {
        self.set_at(id, value, Timestamp::now())
    }

    /// Set the value of a source that changed at `origin` (for tally: when the
    /// switcher reported it). A change is pushed to every subscriber; setting
    /// the value it already has does nothing. Returns whether it changed.
    pub fn set_at(&self, id: Uuid, value: bool, origin: Timestamp) -> Result<bool, UnknownSource> {
        let message = {
            let mut sources = self.lock();
            let entry = sources.get_mut(&id).ok_or(UnknownSource(id))?;
            if entry.value == value {
                return Ok(false);
            }
            let now = Timestamp::now();
            entry.value = value;
            entry.origin = origin;
            entry.message(id, now)
        };
        // No receiver is not an error.
        let _ = self.inner.updates.send(message);
        Ok(true)
    }

    /// Every change, as pushed to the WebSocket clients.
    pub fn changes(&self) -> broadcast::Receiver<StateMessage> {
        self.inner.updates.subscribe()
    }

    /// Send `shutdown` to every WebSocket client and close the connections
    /// (before the server stops; new connections are still accepted).
    pub fn close_connections(&self) {
        self.inner.closing.send_modify(|n| *n += 1);
    }

    /// The Events API and the WebSocket, at their absolute paths
    /// (`/x-nmos/events/…`), to merge into the node's router.
    pub fn router(&self) -> Router {
        let list = |items: &'static [&'static str]| move || async move { Json(json!(items)) };
        Router::new()
            .route("/x-nmos/events", get(list(&["v1.0/"])))
            .route("/x-nmos/events/", get(list(&["v1.0/"])))
            .route("/x-nmos/events/v1.0", get(list(&["sources/"])))
            .route("/x-nmos/events/v1.0/", get(list(&["sources/"])))
            .route("/x-nmos/events/v1.0/sources", get(sources_list))
            .route("/x-nmos/events/v1.0/sources/", get(sources_list))
            .route("/x-nmos/events/v1.0/sources/{id}", get(source_base))
            .route("/x-nmos/events/v1.0/sources/{id}/", get(source_base))
            .route("/x-nmos/events/v1.0/sources/{id}/type", get(source_type))
            .route("/x-nmos/events/v1.0/sources/{id}/type/", get(source_type))
            .route("/x-nmos/events/v1.0/sources/{id}/state", get(source_state))
            .route("/x-nmos/events/v1.0/sources/{id}/state/", get(source_state))
            .route(WS_PATH, get(ws_upgrade))
            .with_state(self.clone())
    }

    fn known(&self, id: &str) -> Option<Uuid> {
        let id = Uuid::parse_str(id.trim_end_matches('/')).ok()?;
        self.contains(id).then_some(id)
    }
}

fn not_found(debug: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"code": 404, "error": "Not Found", "debug": debug})),
    )
        .into_response()
}

async fn sources_list(State(s): State<EventSources>) -> Json<Value> {
    Json(Value::Array(
        s.ids().iter().map(|id| json!(format!("{id}/"))).collect(),
    ))
}

async fn source_base(State(s): State<EventSources>, Path(id): Path<String>) -> Response {
    match s.known(&id) {
        Some(_) => Json(json!(["state/", "type/"])).into_response(),
        None => not_found("event source not found"),
    }
}

async fn source_type(State(s): State<EventSources>, Path(id): Path<String>) -> Response {
    match s.known(&id) {
        Some(_) => Json(json!({"type": BOOLEAN})).into_response(),
        None => not_found("event source not found"),
    }
}

async fn source_state(State(s): State<EventSources>, Path(id): Path<String>) -> Response {
    match s.known(&id).and_then(|id| s.state(id)) {
        Some(state) => Json(state).into_response(),
        None => not_found("event source not found"),
    }
}

async fn ws_upgrade(State(s): State<EventSources>, ws: WebSocketUpgrade) -> Response {
    ws.on_upgrade(move |socket| ws_session(s, socket))
}

fn text(value: &impl serde::Serialize) -> Message {
    Message::Text(serde_json::to_string(value).unwrap_or_default().into())
}

/// The ids of a subscription command; ids that are not UUIDs are skipped.
fn subscription_ids(command: &Value) -> BTreeSet<Uuid> {
    command
        .get("sources")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_str)
                .filter_map(|id| Uuid::parse_str(id).ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn ws_session(s: EventSources, socket: WebSocket) {
    let (mut tx, mut rx) = socket.split();
    let mut updates = s.inner.updates.subscribe();
    let mut closing = s.inner.closing.subscribe();
    closing.mark_unchanged();
    let timeout = s.inner.options.client_timeout;
    let far = Duration::from_secs(86_400 * 365);
    let mut deadline = tokio::time::Instant::now() + timeout.unwrap_or(far);
    let mut subscribed: BTreeSet<Uuid> = BTreeSet::new();
    // The current state of every subscribed source.
    let snapshot = |subscribed: &BTreeSet<Uuid>| -> Vec<Message> {
        subscribed
            .iter()
            .filter_map(|id| s.state(*id))
            .map(|m| text(&m))
            .collect()
    };
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                tracing::debug!("IS-07 client sent nothing for {timeout:?}; closing");
                let _ = tx.send(Message::Close(None)).await;
                return;
            }
            changed = closing.changed() => {
                if changed.is_ok() {
                    let _ = tx.send(text(&ControlMessage::shutdown())).await;
                }
                let _ = tx.send(Message::Close(None)).await;
                return;
            }
            msg = rx.next() => {
                let Some(Ok(msg)) = msg else { return };
                deadline = tokio::time::Instant::now() + timeout.unwrap_or(far);
                let Message::Text(body) = msg else {
                    if matches!(msg, Message::Close(_)) {
                        return;
                    }
                    continue;
                };
                let Ok(command) = serde_json::from_str::<Value>(body.as_str()) else { continue };
                let replies = match command.get("command").and_then(Value::as_str) {
                    Some("subscription") => {
                        subscribed = subscription_ids(&command);
                        tracing::debug!("IS-07 subscription to {} sources", subscribed.len());
                        snapshot(&subscribed)
                    }
                    Some("health") => {
                        let origin = command
                            .get("timestamp")
                            .and_then(Value::as_str)
                            .and_then(|t| t.parse().ok())
                            .unwrap_or_else(Timestamp::now);
                        vec![text(&ControlMessage::health(origin))]
                    }
                    _ => Vec::new(),
                };
                for reply in replies {
                    if tx.send(reply).await.is_err() {
                        return;
                    }
                }
            }
            update = updates.recv() => {
                let replies = match update {
                    Ok(m) if subscribed.contains(&m.identity.source_id) => vec![text(&m)],
                    Ok(_) => Vec::new(),
                    Err(broadcast::error::RecvError::Lagged(_)) => snapshot(&subscribed),
                    Err(broadcast::error::RecvError::Closed) => return,
                };
                for reply in replies {
                    if tx.send(reply).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    async fn get(router: &Router, uri: &str) -> (StatusCode, Value) {
        let resp = router
            .clone()
            .oneshot(
                axum::http::Request::get(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    #[test]
    fn set_pushes_only_changes() {
        let s = EventSources::new();
        let id = Uuid::new_v4();
        let flow = Uuid::new_v4();
        s.insert(BooleanSource::new(id, "Cam 1 Program").flow(flow));
        let mut rx = s.changes();
        assert_eq!(s.set(id, false), Ok(false));
        assert!(rx.try_recv().is_err());
        let origin = Timestamp::new(1_000, 7);
        assert_eq!(s.set_at(id, true, origin), Ok(true));
        let m = rx.try_recv().unwrap();
        assert_eq!(m.identity.source_id, id);
        assert_eq!(m.identity.flow_id, Some(flow));
        assert!(m.payload.value);
        assert_eq!(m.timing.origin_timestamp, Some(origin));
        assert!(m.timing.creation_timestamp > origin);
        assert_eq!(s.value(id), Some(true));
        let other = Uuid::new_v4();
        assert_eq!(s.set(other, true), Err(UnknownSource(other)));
        // Re-inserting keeps the value.
        s.insert(BooleanSource::new(id, "renamed"));
        assert_eq!(s.value(id), Some(true));
        assert_eq!(s.label(id).as_deref(), Some("renamed"));
        assert!(s.remove(id));
        assert!(!s.contains(id));
    }

    #[tokio::test]
    async fn events_api() {
        let s = EventSources::new();
        let id = Uuid::new_v4();
        s.insert(BooleanSource::new(id, "x").value(true));
        let r = s.router();
        assert_eq!(get(&r, "/x-nmos/events/").await.1, json!(["v1.0/"]));
        assert_eq!(get(&r, "/x-nmos/events/v1.0/").await.1, json!(["sources/"]));
        assert_eq!(
            get(&r, "/x-nmos/events/v1.0/sources/").await.1,
            json!([format!("{id}/")])
        );
        assert_eq!(
            get(&r, &format!("/x-nmos/events/v1.0/sources/{id}/"))
                .await
                .1,
            json!(["state/", "type/"])
        );
        assert_eq!(
            get(&r, &format!("/x-nmos/events/v1.0/sources/{id}/type"))
                .await
                .1,
            json!({"type": "boolean"})
        );
        let (status, state) = get(&r, &format!("/x-nmos/events/v1.0/sources/{id}/state")).await;
        assert_eq!(status, 200);
        assert_eq!(state["payload"]["value"], true);
        assert_eq!(state["message_type"], "state");
        assert_eq!(state["identity"]["source_id"], id.to_string());
        let (status, err) = get(&r, "/x-nmos/events/v1.0/sources/nope/type").await;
        assert_eq!(status, 404);
        assert_eq!(err["code"], 404);
        let (status, _) = get(
            &r,
            &format!("/x-nmos/events/v1.0/sources/{}/state", Uuid::new_v4()),
        )
        .await;
        assert_eq!(status, 404);
    }
}
