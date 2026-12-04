# nmos-events

AMWA NMOS IS-07 v1.0 events over the WebSocket transport, for boolean sources (tally).
Part of the [mxl-nmos](https://github.com/livemotionch/mxl-nmos) workspace (Livemotion fork).

- `EventSources`: boolean sources by IS-04 Source id, their state, the Events API
  (`/x-nmos/events/v1.0/sources/{id}/{type,state}`) and the WebSocket
  (`/x-nmos/events/ws`) as an axum router to mount on the node's HTTP server.
- `EventsClient`: subscriptions keyed by the caller's key; one WebSocket per
  `connection_uri`, health every 5 s, link lost after 12 s, reconnect 1 s → 5 s;
  delivers value and link per key on `tokio::sync::watch` channels.
- `protocol`: the IS-07 messages and TAI timestamps.

No IS-04 registration: the node that owns the sources registers them (the `events`
feature of `mxl-nmos` does).

```toml
nmos-events = { git = "https://github.com/livemotionch/mxl-nmos", tag = "v0.2.0-lm.1" }
```

Licence: `MIT OR Apache-2.0`.
