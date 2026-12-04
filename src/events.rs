//! IS-07 events as node resources (feature `events`).
//!
//! - **Event sources** ([`Node::insert_event_source`]): one call inserts a boolean
//!   IS-04 Source (`urn:x-nmos:format:data`, `event_type: boolean`), its Flow
//!   (`application/json`) and a Sender on `urn:x-nmos:transport:websocket`, all
//!   with the same key. The Sender's IS-05 `active` carries `connection_uri` (the
//!   node's `/x-nmos/events/ws`), `connection_authorization: false`,
//!   `ext_is_07_source_id` and `ext_is_07_rest_api_url`. The node's HTTP server
//!   serves the Events API and the WebSocket ([`nmos_events::EventSources`]),
//!   and the Device lists the `urn:x-nmos:control:events/v1.0` control. Set the
//!   value with [`Node::set_event`] or [`Node::set_event_at`].
//! - **Event receivers** ([`Node::insert_event_receiver`]): a Receiver on
//!   `urn:x-nmos:transport:websocket` (`caps.media_types: ["application/json"]`,
//!   `caps.event_types: ["boolean"]`) whose IS-05 constraints are the four
//!   parameters above. An activation calls
//!   [`NodeImplementation::on_event_activation`] with an [`EventActivation`]
//!   (not the MXL handler). [`NodeImplementation::events_client`] instead wires
//!   every event receiver to an [`nmos_events::EventsClient`] keyed by the
//!   receiver's key, so the application only watches value and link.
//!
//! IS-07 Senders and Receivers are not part of [`Node::connections`] and
//! [`Node::restore`]: their controller activates them again.

use std::sync::Arc;

use futures::future::BoxFuture;
use nmos_events::{BooleanSource, EventSources, EventsClient, Timestamp};
use uuid::Uuid;

use crate::activation::{
    ActiveConnection, Cause, NodeImplementation, Rejected, Role, StagedConnection,
};
use crate::model::{ConnectionState, Transport, WsAuth, WsParams};
use crate::node::{Node, WsActivation};
use crate::resources::{Flow, Format, Receiver, ReceiverCaps, ResourceType, Sender, Source, Tags};
use crate::Error;

/// The media type of IS-07 event Flows and Receivers.
pub const MEDIA_TYPE_JSON: &str = "application/json";

/// A boolean IS-07 event source: an IS-04 Source, Flow and WebSocket Sender
/// that share one key.
#[derive(Debug, Clone, PartialEq)]
pub struct EventSource {
    /// Stable application key of the Source, the Flow and the Sender.
    pub key: String,
    /// Key of the Device.
    pub device_key: String,
    /// Label of the Source, Flow and Sender (e.g. `Cam 1 Program`).
    pub label: String,
    /// Description.
    pub description: String,
    /// Tags of the Source, Flow and Sender.
    pub tags: Tags,
}

impl EventSource {
    /// A boolean event source.
    pub fn boolean(key: impl Into<String>, device_key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            device_key: device_key.into(),
            label: String::new(),
            description: String::new(),
            tags: Tags::new(),
        }
    }

    /// Set the label.
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = label.into();
        self
    }

    /// Set the description.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }
}

/// An IS-07 event Receiver on the WebSocket transport.
#[derive(Debug, Clone, PartialEq)]
pub struct EventReceiver {
    /// Stable application key.
    pub key: String,
    /// Key of the Device.
    pub device_key: String,
    /// Label (e.g. `LSM A Tally Program`).
    pub label: String,
    /// Description.
    pub description: String,
    /// Tags.
    pub tags: Tags,
    /// IS-04 `caps.event_types`.
    pub event_types: Vec<String>,
}

impl EventReceiver {
    /// A Receiver of boolean events.
    pub fn boolean(key: impl Into<String>, device_key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            device_key: device_key.into(),
            label: String::new(),
            description: String::new(),
            tags: Tags::new(),
            event_types: vec![nmos_events::protocol::BOOLEAN.to_string()],
        }
    }

    /// Set the label.
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = label.into();
        self
    }

    /// Set the description.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }
}

/// The parameters of one activation of an IS-07 WebSocket Sender or Receiver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventActivation {
    /// Sender or Receiver.
    pub role: Role,
    /// The application's key of the resource.
    pub key: String,
    /// The NMOS id of the resource.
    pub nmos_id: Uuid,
    /// `master_enable`. `false` is a disconnect.
    pub master_enable: bool,
    /// `sender_id` of a Receiver, `receiver_id` of a Sender.
    pub peer_id: Option<Uuid>,
    /// `connection_uri`: the WebSocket to subscribe on.
    pub connection_uri: Option<String>,
    /// `ext_is_07_source_id`: the IS-04 Source to subscribe to.
    pub source_id: Option<Uuid>,
    /// `ext_is_07_rest_api_url`: the source's Events API URL.
    pub rest_api_url: Option<String>,
    /// Why the callback is called.
    pub cause: Cause,
}

impl EventActivation {
    /// `(connection_uri, source_id)` when this activation connects a Receiver;
    /// `None` when it disconnects it (or is a Sender's).
    pub fn subscription(&self) -> Option<(&str, Uuid)> {
        match (
            self.role,
            self.master_enable,
            &self.connection_uri,
            self.source_id,
        ) {
            (Role::Receiver, true, Some(uri), Some(source)) => Some((uri.as_str(), source)),
            _ => None,
        }
    }
}

impl From<WsActivation> for EventActivation {
    fn from(a: WsActivation) -> Self {
        Self {
            role: a.role,
            key: a.key,
            nmos_id: a.nmos_id,
            master_enable: a.master_enable,
            peer_id: a.peer_id,
            connection_uri: a.params.connection_uri,
            source_id: a.params.source_id,
            rest_api_url: a.params.rest_api_url,
            cause: a.cause,
        }
    }
}

/// Called for every activation of an IS-07 Sender or Receiver. Without one,
/// activations are accepted. `Err` fails the activation with 500.
pub type EventActivationHandler =
    Arc<dyn Fn(EventActivation) -> BoxFuture<'static, Result<(), Rejected>> + Send + Sync>;

impl NodeImplementation {
    /// The callback for activations of IS-07 WebSocket Senders and Receivers.
    pub fn on_event_activation<F>(mut self, f: F) -> Self
    where
        F: Fn(EventActivation) -> BoxFuture<'static, Result<(), Rejected>> + Send + Sync + 'static,
    {
        self.on_event_activation = Some(Arc::new(f));
        self
    }

    /// Wire every event Receiver to `client`, keyed by the Receiver's key: an
    /// activation that connects it subscribes the key to `ext_is_07_source_id`
    /// on `connection_uri`, a disconnect unsubscribes it. A handler set before
    /// with [`NodeImplementation::on_event_activation`] is called first; when
    /// it rejects, the client is left as it was. Watch the values with
    /// [`EventsClient::watch`] (key = Receiver key).
    pub fn events_client(mut self, client: EventsClient) -> Self {
        let inner = self.on_event_activation.take();
        self.on_event_activation = Some(Arc::new(move |activation: EventActivation| {
            let inner = inner.clone();
            let client = client.clone();
            Box::pin(async move {
                if let Some(handler) = inner {
                    handler(activation.clone()).await?;
                }
                if activation.role == Role::Receiver {
                    match activation.subscription() {
                        Some((uri, source)) => {
                            client.subscribe(activation.key.clone(), uri, source)
                        }
                        None => client.unsubscribe(&activation.key),
                    }
                }
                Ok(())
            })
        }));
        self
    }
}

impl Node {
    /// The node's IS-07 sources (served on the node's HTTP server).
    pub fn event_sources(&self) -> &EventSources {
        &self.inner.events
    }

    /// The `connection_uri` of this node's IS-07 Senders:
    /// `ws://<host>:<port>/x-nmos/events/ws` (`wss` with HTTPS).
    pub fn events_connection_uri(&self) -> String {
        let model = self.model();
        let scheme = if self.settings().https { "wss" } else { "ws" };
        format!(
            "{scheme}://{}:{}{}",
            model.host,
            self.settings().port,
            nmos_events::WS_PATH
        )
    }

    /// Insert a boolean event source: Source, Flow and WebSocket Sender with
    /// `source.key`, or update them (the value is kept). The value starts `false`.
    pub fn insert_event_source(&self, source: EventSource) -> Result<(), Error> {
        let ws_uri = self.events_connection_uri();
        let key = source.key.clone();
        let (source_id, flow_id) = self.mutate(|m| {
            let mut nmos_source = Source::data(&key, &source.device_key);
            nmos_source.label = source.label.clone();
            nmos_source.description = source.description.clone();
            nmos_source.tags = source.tags.clone();
            m.insert_source(nmos_source)?;
            m.event_sources.insert(key.clone());
            let mut flow = Flow::data(&key, &key, &source.device_key, MEDIA_TYPE_JSON);
            flow.label = source.label.clone();
            flow.description = source.description.clone();
            flow.tags = source.tags.clone();
            m.insert_flow(flow)?;
            m.event_flows.insert(key.clone());
            let previous = m
                .senders
                .get(&key)
                .map(|e| e.conn.clone())
                .filter(|c| c.transport == Transport::Websocket);
            m.insert_sender(Sender {
                key: key.clone(),
                flow_key: Some(key.clone()),
                device_key: source.device_key.clone(),
                label: source.label.clone(),
                description: source.description.clone(),
                tags: source.tags.clone(),
                mxl_flow_id: None,
                mxl_domain_id: None,
            })?;
            let source_id = m.id(ResourceType::Source, &key);
            let flow_id = m.id(ResourceType::Flow, &key);
            let base = m.base_url(self.settings());
            let params = WsParams {
                connection_uri: Some(ws_uri.clone()),
                authorization: WsAuth::Bool(false),
                source_id: Some(source_id),
                rest_api_url: Some(format!(
                    "{base}{}sources/{source_id}/",
                    nmos_events::EVENTS_API_PATH
                )),
            };
            let conn = m
                .conn_mut(Role::Sender, &key)
                .expect("the sender was just inserted");
            *conn = previous.unwrap_or_else(|| ConnectionState {
                transport: Transport::Websocket,
                staged: StagedConnection {
                    master_enable: true,
                    ..StagedConnection::default()
                },
                active: ActiveConnection {
                    master_enable: true,
                    ..ActiveConnection::default()
                },
                ..ConnectionState::default()
            });
            conn.staged_ws = params.clone();
            conn.active_ws = params;
            Ok((source_id, flow_id))
        })?;
        self.inner
            .events
            .insert(BooleanSource::new(source_id, source.label).flow(flow_id));
        Ok(())
    }

    /// Insert an IS-07 WebSocket Receiver, or update it (its connection state is
    /// kept).
    pub fn insert_event_receiver(&self, receiver: EventReceiver) -> Result<(), Error> {
        let now = self.inner.implementation.clock.now();
        self.mutate(|m| {
            let previous = m
                .receivers
                .get(&receiver.key)
                .map(|e| e.conn.clone())
                .filter(|c| c.transport == Transport::Websocket);
            m.insert_receiver(
                Receiver {
                    key: receiver.key.clone(),
                    device_key: receiver.device_key.clone(),
                    label: receiver.label.clone(),
                    description: receiver.description.clone(),
                    tags: receiver.tags.clone(),
                    format: Format::Data,
                    caps: ReceiverCaps {
                        media_types: vec![MEDIA_TYPE_JSON.to_string()],
                        ..ReceiverCaps::default()
                    },
                },
                now,
            )?;
            let entry = m
                .receivers
                .get_mut(&receiver.key)
                .expect("the receiver was just inserted");
            entry.conn = previous.unwrap_or_else(|| ConnectionState {
                transport: Transport::Websocket,
                ..ConnectionState::default()
            });
            entry.event_types = receiver.event_types.clone();
            Ok(())
        })
    }

    fn event_source_id(&self, key: &str) -> Result<Uuid, Error> {
        let model = self.model();
        if !model.event_sources.contains(key) {
            return Err(Error::UnknownResource {
                typ: ResourceType::Source,
                key: key.to_string(),
            });
        }
        Ok(model.id(ResourceType::Source, key))
    }

    /// Set the value of the event source `key` (`origin_timestamp` now).
    /// Returns whether it changed; a change is pushed to every subscriber.
    pub fn set_event(&self, key: &str, value: bool) -> Result<bool, Error> {
        self.set_event_at(key, value, Timestamp::now())
    }

    /// Set the value of the event source `key` that changed at `origin` (for
    /// tally: when the switcher reported it).
    pub fn set_event_at(&self, key: &str, value: bool, origin: Timestamp) -> Result<bool, Error> {
        let id = self.event_source_id(key)?;
        self.inner
            .events
            .set_at(id, value, origin)
            .map_err(|_| Error::UnknownResource {
                typ: ResourceType::Source,
                key: key.to_string(),
            })
    }

    /// The value of the event source `key`.
    pub fn event_value(&self, key: &str) -> Option<bool> {
        let id = self.event_source_id(key).ok()?;
        self.inner.events.value(id)
    }

    /// Drop the IS-07 sources whose IS-04 Source was erased.
    pub(crate) fn sync_event_sources(&self) {
        let wanted: Vec<Uuid> = {
            let model = self.model();
            model
                .event_sources
                .iter()
                .map(|k| model.id(ResourceType::Source, k))
                .collect()
        };
        for id in self.inner.events.ids() {
            if !wanted.contains(&id) {
                self.inner.events.remove(id);
            }
        }
    }
}
