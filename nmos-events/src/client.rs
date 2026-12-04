//! The receiver side: a client that holds IS-07 subscriptions keyed by the
//! caller's key (one per receiver) and delivers the state of each.
//!
//! - One WebSocket per `connection_uri` carries every subscription on it. Each
//!   change of that set sends the full list in one `subscription` command.
//! - A `health` command every [`ClientConfig::health_interval`] (5 s).
//! - The link is lost when nothing arrives for [`ClientConfig::link_timeout`]
//!   (12 s, IS-07 §5.2) or the connection fails; the client then reconnects
//!   with a backoff from [`ClientConfig::backoff_min`] to
//!   [`ClientConfig::backoff_max`] (1 s → 5 s) and subscribes again.
//!
//! **Delivery:** per key a [`tokio::sync::watch`] channel of
//! [`SubscriptionState`] ([`EventsClient::watch`]), and all changes of all keys
//! on one [`tokio::sync::broadcast`] channel ([`EventsClient::changes`]).
//!
//! What a key reports:
//!
//! | situation | `value` | `link` |
//! | --- | --- | --- |
//! | not subscribed (or unsubscribed) | `None` | [`Link::None`] |
//! | subscribed, the WebSocket not (yet) open | `None` | [`Link::Lost`] |
//! | the WebSocket open, no state of the source yet | `None` | [`Link::Ok`] |
//! | a state arrived | `Some(v)` | [`Link::Ok`] |
//! | link lost (timeout, close, connection failure) | `None` | [`Link::Lost`] |
//!
//! A new subscription (another source or URI) clears the value at once: a value
//! is never one of the previous source.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, SystemTime};

use futures::{SinkExt, StreamExt};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::protocol::{Command, ServerMessage, Timestamp};

/// Timing of the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfig {
    /// Interval of `health` commands (5 s).
    pub health_interval: Duration,
    /// The link is lost after this long without any message (12 s).
    pub link_timeout: Duration,
    /// First reconnect delay (1 s).
    pub backoff_min: Duration,
    /// Longest reconnect delay (5 s).
    pub backoff_max: Duration,
    /// A connection attempt (TCP and WebSocket handshake) fails after this long (5 s).
    pub connect_timeout: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            health_interval: Duration::from_secs(5),
            link_timeout: Duration::from_secs(12),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

/// The state of the link that carries a subscription.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Link {
    /// Not subscribed: no source is connected (tally off, not lost).
    #[default]
    None,
    /// The WebSocket is open and carries the subscription.
    Ok,
    /// The WebSocket is not open, failed, or was silent for the link timeout.
    Lost,
}

impl Link {
    /// `none`, `ok` or `lost`, as in the status of the tally contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Ok => "ok",
            Self::Lost => "lost",
        }
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What one key reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubscriptionState {
    /// The source's value; `None`: unknown (not subscribed, no state yet, link lost).
    pub value: Option<bool>,
    /// The link.
    pub link: Link,
    /// `origin_timestamp` of the state the value comes from.
    pub origin_timestamp: Option<Timestamp>,
    /// `creation_timestamp` of the state the value comes from.
    pub creation_timestamp: Option<Timestamp>,
    /// When that state was received (realtime clock).
    pub received: Option<SystemTime>,
    /// The subscribed `connection_uri`.
    pub connection_uri: Option<String>,
    /// The subscribed source.
    pub source_id: Option<Uuid>,
}

impl SubscriptionState {
    /// Receipt − `creation_timestamp`, for the tally latency metric. `None`
    /// without a state, or when the sender's clock is ahead.
    pub fn latency(&self) -> Option<Duration> {
        let received = Timestamp::from_system_time(self.received?);
        received.since(self.creation_timestamp?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Sub {
    uri: String,
    source: Uuid,
}

struct Conn {
    sources: watch::Sender<BTreeSet<Uuid>>,
    link: Link,
    task: JoinHandle<()>,
}

struct State {
    subs: BTreeMap<String, Sub>,
    conns: HashMap<String, Conn>,
    keys: HashMap<String, watch::Sender<SubscriptionState>>,
}

struct Shared {
    config: ClientConfig,
    state: Mutex<State>,
    changes: broadcast::Sender<(String, SubscriptionState)>,
}

impl Drop for Shared {
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        for conn in state.conns.values() {
            conn.task.abort();
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Update the state of `key` (creating its channel) and broadcast the change.
    fn update(&self, state: &mut State, key: &str, f: impl FnOnce(&mut SubscriptionState)) {
        let sender = state
            .keys
            .entry(key.to_string())
            .or_insert_with(|| watch::channel(SubscriptionState::default()).0);
        let mut changed = None;
        sender.send_if_modified(|s| {
            let before = s.clone();
            f(s);
            if *s != before {
                changed = Some(s.clone());
                true
            } else {
                false
            }
        });
        if let Some(s) = changed {
            let _ = self.changes.send((key.to_string(), s));
        }
    }

    fn keys_on(state: &State, uri: &str) -> Vec<String> {
        state
            .subs
            .iter()
            .filter(|(_, s)| s.uri == uri)
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn set_link(&self, uri: &str, link: Link) {
        let mut state = self.lock();
        match state.conns.get_mut(uri) {
            Some(conn) => conn.link = link,
            None => return,
        }
        for key in Self::keys_on(&state, uri) {
            self.update(&mut state, &key, |s| {
                s.link = link;
                if link != Link::Ok {
                    s.value = None;
                }
            });
        }
    }

    fn state_received(
        &self,
        uri: &str,
        source: Uuid,
        value: bool,
        origin: Timestamp,
        creation: Timestamp,
    ) {
        let received = SystemTime::now();
        let mut state = self.lock();
        let keys: Vec<String> = state
            .subs
            .iter()
            .filter(|(_, s)| s.uri == uri && s.source == source)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            self.update(&mut state, &key, |s| {
                s.value = Some(value);
                s.link = Link::Ok;
                s.origin_timestamp = Some(origin);
                s.creation_timestamp = Some(creation);
                s.received = Some(received);
            });
        }
    }
}

/// IS-07 subscriptions keyed by the caller's key. Cheap to clone; all clones
/// share the subscriptions. The connections stop when the last clone is dropped.
#[derive(Clone)]
pub struct EventsClient {
    shared: Arc<Shared>,
}

impl Default for EventsClient {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EventsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.lock();
        f.debug_struct("EventsClient")
            .field("subscriptions", &state.subs.len())
            .field("connections", &state.conns.len())
            .finish()
    }
}

impl EventsClient {
    /// A client with the IS-07 timing (health 5 s, lost after 12 s, backoff 1–5 s).
    pub fn new() -> Self {
        Self::with_config(ClientConfig::default())
    }

    /// A client with other timing (tests).
    pub fn with_config(config: ClientConfig) -> Self {
        Self {
            shared: Arc::new(Shared {
                config,
                state: Mutex::new(State {
                    subs: BTreeMap::new(),
                    conns: HashMap::new(),
                    keys: HashMap::new(),
                }),
                changes: broadcast::channel(1024).0,
            }),
        }
    }

    /// Subscribe `key` to `source_id` on the WebSocket at `connection_uri`,
    /// replacing what `key` was subscribed to. Must be called inside a tokio
    /// runtime (it may start a connection task). Subscribing a key again to
    /// the same source changes nothing.
    pub fn subscribe(
        &self,
        key: impl Into<String>,
        connection_uri: impl Into<String>,
        source_id: Uuid,
    ) {
        let key = key.into();
        let sub = Sub {
            uri: connection_uri.into(),
            source: source_id,
        };
        let shared = &self.shared;
        let mut state = shared.lock();
        if state.subs.get(&key) == Some(&sub) {
            return;
        }
        let old = state.subs.insert(key.clone(), sub.clone());
        if let Some(old) = old.filter(|o| o.uri != sub.uri) {
            self.sync_conn(&mut state, &old.uri, false);
        }
        // Always a subscription command: the server answers it with the current
        // state of every source, also of one another key already subscribed.
        self.sync_conn(&mut state, &sub.uri, true);
        let link = state.conns.get(&sub.uri).map_or(Link::Lost, |c| c.link);
        shared.update(&mut state, &key, |s| {
            *s = SubscriptionState {
                value: None,
                link,
                connection_uri: Some(sub.uri.clone()),
                source_id: Some(sub.source),
                ..SubscriptionState::default()
            };
        });
    }

    /// Remove the subscription of `key`: its value becomes `None` and its link
    /// [`Link::None`]. A connection without subscriptions is closed.
    pub fn unsubscribe(&self, key: &str) {
        let mut state = self.shared.lock();
        if let Some(old) = state.subs.remove(key) {
            self.sync_conn(&mut state, &old.uri, false);
        }
        self.shared
            .update(&mut state, key, |s| *s = SubscriptionState::default());
    }

    /// The state of `key`.
    pub fn state(&self, key: &str) -> SubscriptionState {
        self.shared
            .lock()
            .keys
            .get(key)
            .map(|s| s.borrow().clone())
            .unwrap_or_default()
    }

    /// A watch of `key`'s state (also before it is subscribed).
    pub fn watch(&self, key: &str) -> watch::Receiver<SubscriptionState> {
        let mut state = self.shared.lock();
        state
            .keys
            .entry(key.to_string())
            .or_insert_with(|| watch::channel(SubscriptionState::default()).0)
            .subscribe()
    }

    /// Every change of every key, as `(key, state)`.
    pub fn changes(&self) -> broadcast::Receiver<(String, SubscriptionState)> {
        self.shared.changes.subscribe()
    }

    /// The subscribed keys.
    pub fn keys(&self) -> Vec<String> {
        self.shared.lock().subs.keys().cloned().collect()
    }

    /// Bring the connection to `uri` in line with the subscriptions on it:
    /// start it, send the new source list (also when unchanged with `force`),
    /// or stop it.
    fn sync_conn(&self, state: &mut State, uri: &str, force: bool) {
        let sources: BTreeSet<Uuid> = state
            .subs
            .values()
            .filter(|s| s.uri == uri)
            .map(|s| s.source)
            .collect();
        if sources.is_empty() {
            if let Some(conn) = state.conns.remove(uri) {
                conn.task.abort();
            }
            return;
        }
        match state.conns.get(uri) {
            Some(conn) => {
                conn.sources.send_if_modified(|s| {
                    let changed = force || *s != sources;
                    *s = sources;
                    changed
                });
            }
            None => {
                let (tx, rx) = watch::channel(sources);
                let task = tokio::spawn(run_connection(
                    Arc::downgrade(&self.shared),
                    uri.to_string(),
                    rx,
                    self.shared.config,
                ));
                state.conns.insert(
                    uri.to_string(),
                    Conn {
                        sources: tx,
                        link: Link::Lost,
                        task,
                    },
                );
            }
        }
    }
}

/// Why a session ended.
#[derive(Debug)]
enum Ended {
    Timeout,
    Closed,
    Error(String),
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("no message within the link timeout"),
            Self::Closed => f.write_str("closed"),
            Self::Error(err) => f.write_str(err),
        }
    }
}

async fn run_connection(
    shared: Weak<Shared>,
    uri: String,
    mut sources: watch::Receiver<BTreeSet<Uuid>>,
    config: ClientConfig,
) {
    let mut backoff = config.backoff_min;
    loop {
        let attempt = tokio::time::timeout(
            config.connect_timeout,
            tokio_tungstenite::connect_async(uri.as_str()),
        )
        .await;
        match attempt {
            Ok(Ok((ws, _))) => {
                let Some(s) = shared.upgrade() else { return };
                s.set_link(&uri, Link::Ok);
                drop(s);
                tracing::debug!("IS-07 connected to {uri}");
                backoff = config.backoff_min;
                let ended = session(&shared, &uri, ws, &mut sources, config).await;
                tracing::info!("IS-07 link to {uri} lost: {ended}");
            }
            Ok(Err(err)) => tracing::debug!("IS-07 connection to {uri} failed: {err}"),
            Err(_) => tracing::debug!("IS-07 connection to {uri} timed out"),
        }
        let Some(s) = shared.upgrade() else { return };
        s.set_link(&uri, Link::Lost);
        drop(s);
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(config.backoff_max);
    }
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn command(command: &Command) -> Message {
    Message::Text(serde_json::to_string(command).unwrap_or_default().into())
}

async fn session(
    shared: &Weak<Shared>,
    uri: &str,
    ws: Ws,
    sources: &mut watch::Receiver<BTreeSet<Uuid>>,
    config: ClientConfig,
) -> Ended {
    let (mut tx, mut rx) = ws.split();
    let list: Vec<Uuid> = sources.borrow_and_update().iter().copied().collect();
    if let Err(err) = tx
        .send(command(&Command::Subscription { sources: list }))
        .await
    {
        return Ended::Error(err.to_string());
    }
    let mut health = tokio::time::interval_at(
        Instant::now() + config.health_interval,
        config.health_interval,
    );
    health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut deadline = Instant::now() + config.link_timeout;
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => return Ended::Timeout,
            _ = health.tick() => {
                let cmd = Command::Health { timestamp: Timestamp::now() };
                if let Err(err) = tx.send(command(&cmd)).await {
                    return Ended::Error(err.to_string());
                }
            }
            changed = sources.changed() => {
                if changed.is_err() {
                    let _ = tx.send(Message::Close(None)).await;
                    return Ended::Closed;
                }
                let list: Vec<Uuid> = sources.borrow_and_update().iter().copied().collect();
                if let Err(err) = tx.send(command(&Command::Subscription { sources: list })).await {
                    return Ended::Error(err.to_string());
                }
            }
            msg = rx.next() => {
                let msg = match msg {
                    None => return Ended::Closed,
                    Some(Err(err)) => return Ended::Error(err.to_string()),
                    Some(Ok(msg)) => msg,
                };
                deadline = Instant::now() + config.link_timeout;
                match msg {
                    Message::Text(text) => match ServerMessage::parse(text.as_str()) {
                        Some(ServerMessage::State(m)) => {
                            let Some(s) = shared.upgrade() else { return Ended::Closed };
                            s.state_received(uri, m.identity.source_id, m.payload.value, m.origin(), m.timing.creation_timestamp);
                        }
                        Some(ServerMessage::Shutdown(_)) => return Ended::Closed,
                        _ => {}
                    },
                    Message::Close(_) => return Ended::Closed,
                    _ => {}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn link_names() {
        assert_eq!(Link::None.to_string(), "none");
        assert_eq!(Link::Ok.as_str(), "ok");
        assert_eq!(Link::Lost.as_str(), "lost");
        assert_eq!(Link::default(), Link::None);
    }

    #[test]
    fn latency_from_creation_to_receipt() {
        let now = SystemTime::now();
        let s = SubscriptionState {
            creation_timestamp: Some(Timestamp::from_system_time(now - Duration::from_millis(40))),
            received: Some(now),
            ..SubscriptionState::default()
        };
        let latency = s.latency().unwrap();
        assert!(latency >= Duration::from_millis(39) && latency <= Duration::from_millis(41));
        assert_eq!(SubscriptionState::default().latency(), None);
    }

    #[tokio::test]
    async fn subscribe_and_unsubscribe_bookkeeping() {
        // Nothing listens there: the link stays lost, the bookkeeping is what counts.
        let c = EventsClient::new();
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let w = c.watch("pgm");
        assert_eq!(w.borrow().link, Link::None);
        c.subscribe("pgm", "ws://127.0.0.1:9/x-nmos/events/ws", a);
        c.subscribe("pvw", "ws://127.0.0.1:9/x-nmos/events/ws", b);
        let s = c.state("pgm");
        assert_eq!(s.link, Link::Lost);
        assert_eq!(s.value, None);
        assert_eq!(s.source_id, Some(a));
        assert_eq!(c.shared.lock().conns.len(), 1, "one connection per URI");
        let sources = c
            .shared
            .lock()
            .conns
            .values()
            .next()
            .unwrap()
            .sources
            .borrow()
            .clone();
        assert_eq!(sources, BTreeSet::from([a, b]));
        c.subscribe("pvw", "ws://127.0.0.1:10/x-nmos/events/ws", b);
        assert_eq!(c.shared.lock().conns.len(), 2);
        c.unsubscribe("pgm");
        assert_eq!(
            c.shared.lock().conns.len(),
            1,
            "the empty connection is closed"
        );
        assert_eq!(c.state("pgm"), SubscriptionState::default());
        assert_eq!(c.keys(), vec!["pvw".to_string()]);
    }
}
