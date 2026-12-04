//! IS-07 v1.0 messages: TAI timestamps, `state` messages of `boolean` sources,
//! the client's `subscription` and `health` commands and the server's `health`,
//! `reboot` and `shutdown` messages.

use std::fmt;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

/// TAI − UTC since 1 January 2017.
pub const TAI_UTC_OFFSET_SECS: u64 = 37;

/// The IS-07 `event_type` of a boolean source.
pub const BOOLEAN: &str = "boolean";

/// A TAI timestamp, `<seconds>:<nanoseconds>` on the wire.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp {
    /// Whole seconds since the TAI epoch.
    pub secs: u64,
    /// Nanoseconds, below one second.
    pub nanos: u32,
}

impl Timestamp {
    /// `secs` seconds and `nanos` nanoseconds (nanoseconds above one second carry over).
    pub fn new(secs: u64, nanos: u32) -> Self {
        Self {
            secs: secs + u64::from(nanos / 1_000_000_000),
            nanos: nanos % 1_000_000_000,
        }
    }

    /// Now: the system's realtime clock plus the TAI − UTC offset of 37 s.
    pub fn now() -> Self {
        Self::from_system_time(SystemTime::now())
    }

    /// The TAI time of a realtime clock reading.
    pub fn from_system_time(time: SystemTime) -> Self {
        let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
        Self {
            secs: since.as_secs() + TAI_UTC_OFFSET_SECS,
            nanos: since.subsec_nanos(),
        }
    }

    /// As a duration since the TAI epoch.
    pub fn as_duration(self) -> Duration {
        Duration::new(self.secs, self.nanos)
    }

    /// How long from `earlier` until this time; `None` when `earlier` is later.
    pub fn since(self, earlier: Timestamp) -> Option<Duration> {
        self.as_duration().checked_sub(earlier.as_duration())
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.secs, self.nanos)
    }
}

/// The text is not `<seconds>:<nanoseconds>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseTimestampError(String);

impl fmt::Display for ParseTimestampError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "'{}' is not a TAI timestamp <seconds>:<nanoseconds>",
            self.0
        )
    }
}

impl std::error::Error for ParseTimestampError {}

impl FromStr for Timestamp {
    type Err = ParseTimestampError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let err = || ParseTimestampError(text.to_string());
        let (secs, nanos) = text.split_once(':').ok_or_else(err)?;
        let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        if !digits(secs) || !digits(nanos) {
            return Err(err());
        }
        let secs: u64 = secs.parse().map_err(|_| err())?;
        let nanos: u32 = nanos.parse().map_err(|_| err())?;
        if nanos >= 1_000_000_000 {
            return Err(err());
        }
        Ok(Self { secs, nanos })
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// `identity` of a state message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identity {
    /// The IS-04 Source id.
    pub source_id: Uuid,
    /// The IS-04 Flow id, if the source has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<Uuid>,
}

/// `timing` of a state message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timing {
    /// When the message was created (sent).
    pub creation_timestamp: Timestamp,
    /// When the event happened (for tally: when the switcher reported it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_timestamp: Option<Timestamp>,
    /// The media time the event applies to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_timestamp: Option<Timestamp>,
}

/// `payload` of a boolean state message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BooleanPayload {
    /// The value.
    pub value: bool,
}

/// An IS-07 `state` message of a `boolean` source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMessage {
    /// Source and flow.
    pub identity: Identity,
    /// Always [`BOOLEAN`].
    pub event_type: String,
    /// Timestamps.
    pub timing: Timing,
    /// The value.
    pub payload: BooleanPayload,
    /// Always `state`.
    pub message_type: String,
}

impl StateMessage {
    /// A boolean state message.
    pub fn boolean(
        source_id: Uuid,
        flow_id: Option<Uuid>,
        value: bool,
        origin: Timestamp,
        creation: Timestamp,
    ) -> Self {
        Self {
            identity: Identity { source_id, flow_id },
            event_type: BOOLEAN.to_string(),
            timing: Timing {
                creation_timestamp: creation,
                origin_timestamp: Some(origin),
                sync_timestamp: None,
            },
            payload: BooleanPayload { value },
            message_type: "state".to_string(),
        }
    }

    /// `origin_timestamp`, or `creation_timestamp` when it is missing.
    pub fn origin(&self) -> Timestamp {
        self.timing
            .origin_timestamp
            .unwrap_or(self.timing.creation_timestamp)
    }
}

/// A command from a client to the WebSocket server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "lowercase")]
pub enum Command {
    /// Replace the client's subscriptions with `sources`.
    Subscription {
        /// IS-04 Source ids.
        sources: Vec<Uuid>,
    },
    /// A heartbeat; the server answers with a `health` message.
    Health {
        /// When the client sent it.
        timestamp: Timestamp,
    },
}

/// `timing` of a health, reboot or shutdown message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthTiming {
    /// The client's `timestamp` (health), or when the event happened.
    pub origin_timestamp: Timestamp,
    /// When the message was created.
    pub creation_timestamp: Timestamp,
}

/// A message from the server that is not a state message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlMessage {
    /// `health`, `reboot` or `shutdown`.
    pub message_type: String,
    /// Timestamps.
    pub timing: HealthTiming,
}

impl ControlMessage {
    /// The answer to a health command sent at `origin`.
    pub fn health(origin: Timestamp) -> Self {
        Self {
            message_type: "health".to_string(),
            timing: HealthTiming {
                origin_timestamp: origin,
                creation_timestamp: Timestamp::now(),
            },
        }
    }

    /// The server is about to stop.
    pub fn shutdown() -> Self {
        let now = Timestamp::now();
        Self {
            message_type: "shutdown".to_string(),
            timing: HealthTiming {
                origin_timestamp: now,
                creation_timestamp: now,
            },
        }
    }
}

/// Any message a client may receive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerMessage {
    /// A state message of a boolean source.
    State(StateMessage),
    /// The answer to a health command.
    Health(ControlMessage),
    /// The server reboots.
    Reboot(ControlMessage),
    /// The server shuts down.
    Shutdown(ControlMessage),
    /// Something else (a state of another event type, an unknown message type).
    Other(serde_json::Value),
}

impl ServerMessage {
    /// Parse a text frame. `None`: not JSON.
    pub fn parse(text: &str) -> Option<Self> {
        let value: serde_json::Value = serde_json::from_str(text).ok()?;
        let kind = value.get("message_type").and_then(|v| v.as_str());
        let parsed = match kind {
            Some("state") if value.get("event_type").and_then(|v| v.as_str()) == Some(BOOLEAN) => {
                serde_json::from_value(value.clone()).ok().map(Self::State)
            }
            Some("health") => serde_json::from_value(value.clone()).ok().map(Self::Health),
            Some("reboot") => serde_json::from_value(value.clone()).ok().map(Self::Reboot),
            Some("shutdown") => serde_json::from_value(value.clone())
                .ok()
                .map(Self::Shutdown),
            _ => None,
        };
        Some(parsed.unwrap_or(Self::Other(value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn timestamps_round_trip_and_reject_garbage() {
        let t: Timestamp = "1700000037:5".parse().unwrap();
        assert_eq!(t, Timestamp::new(1_700_000_037, 5));
        assert_eq!(t.to_string(), "1700000037:5");
        for bad in ["", "1", "1:", ":1", "1.5:0", "-1:0", "1:1000000000", "a:b"] {
            assert!(bad.parse::<Timestamp>().is_err(), "{bad}");
        }
        assert_eq!(
            Timestamp::new(1, 1_500_000_000),
            Timestamp::new(2, 500_000_000)
        );
        let now = Timestamp::now();
        assert!(now.secs > 1_700_000_000);
        assert_eq!(
            Timestamp::new(3, 0).since(Timestamp::new(1, 500_000_000)),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(Timestamp::new(1, 0).since(Timestamp::new(2, 0)), None);
    }

    #[test]
    fn state_message_wire_format() {
        let src = Uuid::from_u128(1);
        let flow = Uuid::from_u128(2);
        let m = StateMessage::boolean(
            src,
            Some(flow),
            true,
            Timestamp::new(10, 1),
            Timestamp::new(10, 2),
        );
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(
            v,
            json!({
                "identity": {"source_id": src.to_string(), "flow_id": flow.to_string()},
                "event_type": "boolean",
                "timing": {"creation_timestamp": "10:2", "origin_timestamp": "10:1"},
                "payload": {"value": true},
                "message_type": "state"
            })
        );
        match ServerMessage::parse(&v.to_string()) {
            Some(ServerMessage::State(back)) => assert_eq!(back, m),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn commands_wire_format() {
        let a = Uuid::from_u128(7);
        let sub = Command::Subscription { sources: vec![a] };
        assert_eq!(
            serde_json::to_value(&sub).unwrap(),
            json!({"command": "subscription", "sources": [a.to_string()]})
        );
        let health = Command::Health {
            timestamp: Timestamp::new(5, 6),
        };
        assert_eq!(
            serde_json::to_value(&health).unwrap(),
            json!({"command": "health", "timestamp": "5:6"})
        );
        let back: Command =
            serde_json::from_value(json!({"command": "health", "timestamp": "5:6"})).unwrap();
        assert_eq!(back, health);
    }

    #[test]
    fn other_messages_parse() {
        let h = ControlMessage::health(Timestamp::new(1, 2));
        let text = serde_json::to_string(&h).unwrap();
        assert!(
            matches!(ServerMessage::parse(&text), Some(ServerMessage::Health(m)) if m.timing.origin_timestamp == Timestamp::new(1, 2))
        );
        let s = serde_json::to_string(&ControlMessage::shutdown()).unwrap();
        assert!(matches!(
            ServerMessage::parse(&s),
            Some(ServerMessage::Shutdown(_))
        ));
        let number =
            json!({"message_type": "state", "event_type": "number", "payload": {"value": 1}});
        assert!(matches!(
            ServerMessage::parse(&number.to_string()),
            Some(ServerMessage::Other(_))
        ));
        assert!(ServerMessage::parse("not json").is_none());
    }
}
