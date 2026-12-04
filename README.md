# mxl-nmos

An AMWA NMOS Node for MXL media functions, in Rust: the IS-04 v1.3 Node API, the
IS-05 v1.2 Connection API and the BCP-007-03 MXL transport
(`urn:x-nmos:transport:mxl`), with registration to a static IS-04 registry.

Used by the media functions in [mxl-stack](https://github.com/LeeO86/mxl-stack), a collection of open-source MXL media functions.

This is the Livemotion fork (`livemotionch/mxl-nmos`). It adds IS-07 events over
WebSocket (tally): the [`nmos-events`](nmos-events) crate, the `events` feature of
`mxl-nmos` and an IS-07 conformance kit ([`is07-kit`](is07-kit)). The repository is a
Cargo workspace of these three crates; `mxl-nmos` stays at the root with its API
unchanged.

It was extracted from the NMOS node of [`LeeO86/strom`](https://github.com/LeeO86/strom)
(see [`docs/extraction-plan.md`](docs/extraction-plan.md)) and is used by Strom and by
[`LeeO86/mxl-audio-mixer`](https://github.com/LeeO86/mxl-audio-mixer).

The crate knows nothing about media. MXL domain and flow ids are UUIDs here; the
application reads and writes MXL itself and keeps its own MXL domain files. There is no
GStreamer, MXL SDK or application model in the crate.

## Use

Depend on a release tag, never on a branch:

```toml
[dependencies]
mxl-nmos = { git = "https://github.com/livemotionch/mxl-nmos", tag = "v0.2.0-lm.1" }
# DNS-SD (mDNS) registry browsing and node advertisement, off by default:
# mxl-nmos = { git = "…", tag = "v0.2.0-lm.1", features = ["dns-sd"] }
# IS-07 event sources and receivers as node resources (see below):
# mxl-nmos = { git = "…", tag = "v0.2.0-lm.1", features = ["events"] }
# Only IS-07 (no node), e.g. next to another NMOS node implementation:
# nmos-events = { git = "https://github.com/livemotionch/mxl-nmos", tag = "v0.2.0-lm.1" }
```

The API follows the nmos-cpp nodes of the sibling media functions: one call per
resource, callbacks on a builder.

```rust,ignore
use mxl_nmos::*;

let mut settings = Settings::new("Audio Mixer", 3312);
settings.apply_env()?;                         // the platform names below; Err → exit 78
let node = Node::new(settings, NodeImplementation::new(|activation| Box::pin(async move {
        // Apply activation.mxl_domain_id / mxl_flow_id / master_enable to ONE
        // receiver or sender. Accept even if the flow does not exist yet.
        Ok(())
    }))
    .domains(|| my_visible_mxl_domains())      // Vec<MxlDomain { id, label, path }>
    .on_connections_changed(|all| save_under_config(all)))?;

node.insert_device(Device::new("mixer", "Mixer"))?;
node.insert_receiver(Receiver::mxl("in-1", "mixer", Format::Audio,
                                   vec![media_types::AUDIO_FLOAT32.into()]))?;
node.insert_source(Source::audio("pgm", "mixer", vec![Channel::new("L"), Channel::new("R")]))?;
node.insert_flow(Flow::audio("pgm", "pgm", "mixer", media_types::AUDIO_FLOAT32,
                             Rational::new(48_000, 1), Some(32)))?;
node.insert_sender(Sender::mxl("pgm", "pgm", "mixer"))?;
node.restore(load_from_config()).await;        // G9: re-applies connections via the callback

let server = node.bind(([0, 0, 0, 0], node.settings().port).into()).await?; // Err → exit 75
node.start_registration();
tokio::spawn(server.run());                    // or merge node.router() into your own axum app
// /readyz: node.is_registered(). /livez must not depend on it.
// SIGTERM: node.shutdown(timeout).await deletes every resource, the Node last.
```

A complete node is in [`examples/mxl_node.rs`](examples/mxl_node.rs): one MXL video
sender, one audio receiver, a fake activation handler, registration.

```sh
NMOS_HOST_ADDRESS=192.0.2.10 NMOS_REGISTRY_ADDRESS=192.0.2.20 NMOS_REGISTRY_PORT=8010 \
    cargo run --example mxl_node
```

## IS-07 events (feature `events`)

IS-07 v1.0 over the WebSocket transport, for boolean sources (tally). The wire contract
is the one of lm-mxl-stack `docs/tally-is07.md` §4.2.1.

**Event sources.** `insert_event_source` inserts a boolean Source
(`urn:x-nmos:format:data`, `event_type: boolean`), its Flow (`application/json`) and a
Sender on `urn:x-nmos:transport:websocket`, all with the same key. The Sender's IS-05
`active` carries the four parameters receivers copy; the node's HTTP server serves the
Events API (`/x-nmos/events/v1.0/sources/{id}/{type,state}`) and the WebSocket
(`/x-nmos/events/ws`); the Device lists the `urn:x-nmos:control:events/v1.0` control.

```rust,ignore
node.insert_event_source(EventSource::boolean("cam1-pgm", "mixer").label("Cam 1 Program"))?;
node.set_event("cam1-pgm", true)?;                        // origin_timestamp now
node.set_event_at("cam1-pgm", false, origin_of_the_cut)?; // nmos_events::Timestamp (TAI)
```

```json
GET /x-nmos/connection/v1.2/single/senders/{id}/active
{"receiver_id": null, "master_enable": true,
 "activation": {"mode": null, "requested_time": null, "activation_time": null},
 "transport_params": [{
   "connection_uri": "ws://<host>:<port>/x-nmos/events/ws",
   "connection_authorization": false,
   "ext_is_07_source_id": "<source id>",
   "ext_is_07_rest_api_url": "http://<host>:<port>/x-nmos/events/v1.0/sources/<source id>/"}]}
```

**Event receivers.** `insert_event_receiver` inserts a Receiver on
`urn:x-nmos:transport:websocket` (`format: data`, `caps: {"media_types":
["application/json"], "event_types": ["boolean"]}`) whose IS-05 constraints are
`connection_uri`, `connection_authorization`, `ext_is_07_source_id`,
`ext_is_07_rest_api_url`. Its activations go to `on_event_activation` (not to the MXL
handler) as an `EventActivation { role, key, nmos_id, master_enable, peer_id,
connection_uri, source_id, rest_api_url, cause }`. Or let the crate subscribe for you:

```rust,ignore
let client = nmos_events::EventsClient::new();
let node = Node::new(settings, NodeImplementation::new(mxl_handler)
    .events_client(client.clone()))?;            // connect → subscribe, disconnect → unsubscribe
node.insert_event_receiver(EventReceiver::boolean("lsm-a-pgm", "replay")
    .label("LSM A Tally Program"))?;
let mut tally = client.watch("lsm-a-pgm");       // key = receiver key
while tally.changed().await.is_ok() {
    let s = tally.borrow().clone();              // s.value: Option<bool>, s.link: ok|lost|none
}
```

IS-07 Senders and Receivers are not in `connections()`/`restore()`: their controller
activates them again after a restart.

### `nmos-events`

The crate behind the feature, usable alone (no IS-04 in it):

- `EventSources`: boolean sources by IS-04 Source id (`insert`, `set`, `set_at`,
  `value`, `state`, `remove`, `changes()`), `router()` for the Events API and the
  WebSocket (current state of every subscribed source on each `subscription` command,
  `health` answers, pushes on change, everything again after a lag; closes a client
  silent for 12 s), `close_connections()` sends `shutdown`.
- `EventsClient`: `subscribe(key, connection_uri, source_id)`, `unsubscribe(key)`; one
  WebSocket per `connection_uri` with every subscription on it (the full list on each
  change), `health` every 5 s, *lost* after 12 s without a message or on a failed
  connection, reconnect with backoff 1 s → 5 s and subscribe again. Per key a
  `tokio::sync::watch` of `SubscriptionState { value, link, origin_timestamp,
  creation_timestamp, received, connection_uri, source_id }` (`watch(key)`), and all
  changes on one broadcast (`changes()`). `value` is `None` while unknown (no state yet,
  link lost, not subscribed); `link` is `None` when not subscribed, `Lost` until the
  WebSocket is open and after it fails, `Ok` while it is open.
- `protocol`: the messages and TAI `Timestamp`s.

## IS-07 conformance kit (`is07-kit`)

Two binaries for any function's CI (`cargo install --git
https://github.com/livemotionch/mxl-nmos --tag v0.2.0-lm.1 is07-kit`):

```sh
# An NMOS node with boolean IS-07 sources (default: Program Preview). Prints one JSON
# line per source: name, source_id, flow_id, sender_id, connection_uri, value.
# NMOS_REGISTRY_ADDRESS/NMOS_REGISTRY_PORT register it; RUST_LOG=nmos_events=debug
# logs subscriptions.
is07-fake-source --port 7105 --host 10.0.0.5 "Cam 1 Program" "Cam 1 Preview"
curl -X PUT -H 'content-type: application/json' -d '{"value": true}' \
    http://10.0.0.5:7105/fake/sources/Cam%201%20Program
curl http://10.0.0.5:7105/fake/sources                   # ids and values

# Connect a function's receiver to a sender over IS-05 (the sender's active filtered by
# the receiver's constraints, sender_id, master_enable, activate_immediate), and back.
is07-probe connect http://10.0.0.7:3312/x-nmos/connection/v1.2/single/receivers/<id> \
                   http://10.0.0.5:7105/x-nmos/connection/v1.2/single/senders/<id>
is07-probe disconnect http://10.0.0.7:3312/x-nmos/connection/v1.2/single/receivers/<id>

# Watch a source: a JSON line per change; with --expect exit 0 when seen, 1 at the timeout.
is07-probe watch ws://10.0.0.5:7105/x-nmos/events/ws <source_id> --expect true --timeout 5
```

The function under test reports its tally through its own status API; the scenarios
every receiver passes are in lm-mxl-stack `docs/tally-is07.md` §7.1.

## Settings

`Settings::apply_env` reads these names (G1, G3–G6). Blank values count as unset; an
invalid value is an error, and the application exits with code 78. An application may
also fill `Settings` itself (Strom does, to keep its own aliases and config file).

| Variable | Default | Meaning |
| --- | --- | --- |
| `NMOS_SEED` | unset | Every id is UUIDv5-derived from it: the node from the seed, the other resources from the node id and the application's resource key. Same seed, same ids after a restart. |
| `NMOS_LABEL` | the application's | Node label, and the prefix of every Device label. |
| `NMOS_TAGS` | `{}` | JSON object of tag name → array of strings, added to the Node and every Device. |
| `NMOS_HOST_ADDRESS` | first non-loopback IPv4 | IPv4 literal announced in `href`, `api.endpoints` and Device `controls`. Never a name, `0.0.0.0` or loopback. |
| `NMOS_PORT` | the application's | Port of the Node and Connection APIs. |
| `NMOS_REGISTRY_ADDRESS`, `NMOS_REGISTRY_PORT` | unset | Static registry (both or neither); the address is an IPv4 literal or a DNS name. Unset: no registration. |
| `NMOS_QUERY_ADDRESS`, `NMOS_QUERY_PORT` | registry address, registration port + 1 | Query API used for readiness; the address is an IPv4 literal or a DNS name. |
| `NMOS_DNS_SD` | `false` | mDNS registry browsing and node advertisement. Needs the `dns-sd` feature; off means neither, and nothing needs Avahi or D-Bus. |

Other `Settings` fields with their defaults: `heartbeat` 5 s, `activation_timeout`
2 s, `registry_timeout` 2 s, `registration` true, `https` false, `id_path` (file for a
random node id when there is no seed), `service_name_prefix` (mDNS instance name).

## Behaviour

- **Node API v1.3 and Connection API v1.2** under `/x-nmos`: `staged`, `active`,
  `constraints` (the visible domain ids; never `auto`), `transporttype`, `transportfile`
  404 for MXL senders, empty `interface_bindings`, `/bulk/senders` and
  `/bulk/receivers`, immediate and scheduled (absolute and relative) activations, the
  NMOS error format, CORS headers on every response including errors and `OPTIONS`.
- **Activation callback, per resource.** Called once for each Sender or Receiver
  activated (single, bulk, scheduled, restore) with the resolved `mxl_domain_id`, its
  directory, `mxl_flow_id`, `master_enable` and the peer id. `Ok` means the application
  took the parameters, not that media flows: a Receiver whose flow does not exist yet is
  accepted and waits for it. Only on `Ok` does the crate update `active`, the IS-04
  `subscription` and `version`. `Err(Rejected)` or the timeout answers 500 with the
  reason and leaves `active` unchanged. Nothing is restarted by the crate.
- **`master_enable: false`** is a normal activation, not a reject.
- **`auto`.** A Sender's `auto` resolves to its configured `mxl_domain_id` /
  `mxl_flow_id` (a Sender without a configured flow id gets a random one, once), else
  the only visible domain. Receivers accept `auto` only for `mxl_domain_id`.
  `NodeImplementation::on_resolve_auto` replaces these rules. The MXL flow id may differ
  from the IS-04 Flow id (BCP-007-03).
- **Scheduled activations use TAI.** Absolute times are compared with `CLOCK_TAI`;
  relative ones count from the TAI now. The PATCH answers 202 and `staged` is locked
  (423) until the activation ran or a PATCH with `activation.mode: null` cancelled it.
  The host's kernel TAI offset must be set (37 s), as on the platform nodes; otherwise
  `CLOCK_TAI` equals UTC and every TAI time is 37 s off.
  `clock::tai_utc_offset_secs()` tells the application.
- **Bulk.** Every entry is staged and activated on its own; one reject or error fails
  only that entry (per-entry `code`, `error`, `debug`); the response is 200.
- **Versions** are TAI and strictly increasing per resource, even for two changes in the
  same nanosecond, and change on every activation.
- **Registration**: Node → Device → Source → Flow → Sender/Receiver; changes are pushed as
  they happen; deletion in reverse order with the Node last. A heartbeat 404 registers
  everything again in order. A 200 on the first Node POST (a stale registration) deletes
  the old Node and registers afresh. Failures back off from 1 s, doubling to 10 s, or move
  to the next registry found by DNS-SD.
- **Readiness vs liveness.** `is_registered()` is true when the last registration and
  heartbeat succeeded and, with a Query API configured, the Query API lists the node. It is
  for `/readyz` only; nothing in the crate makes liveness depend on the registry.
- **Shutdown.** `shutdown(timeout)` stops registering and DELETEs every resource, the Node
  last, within the timeout (G8).
- **Persistence (G9).** `connections()` returns the active state of every Sender and
  Receiver (serde); `on_connections_changed` is called after each activation;
  `restore()` re-applies saved connections through the callback at start.

## Tests

`cargo test -p mxl-nmos -p nmos-events` and `cargo test --workspace --all-features` run
the workspace (with `events`: the IS-07 resources against the schemas, a source node and
a receiver node over a real WebSocket, the client against the server: late join, change,
resubscribe, server gone → lost, back → state, the 12 s timeout on a paused clock).
`cargo test` runs the unit tests, the IS-05 state machine on an injected TAI clock, the
IS-04 resource and version rules, registration against a mock registry, and validates
every served document against the official AMWA schemas (`tests/schemas`). CI also runs:

- `ci/registry-it.sh`: the crate against an nmos-cpp registry container (register,
  heartbeats, re-registration after a registry restart, Query API readiness,
  deregistration);
- `ci/amwa.sh off|on`: AMWA nmos-testing IS-04-01, IS-05-01, IS-05-02 and BCP-007-03-01
  against the example node, with DNS-SD off (nmos-cpp registry) and on (the tool's mock
  registries). Every result that is not a Pass is listed with its reason in
  `ci/amwa-expected-off.json` / `ci/amwa-expected-on.json`; any other result fails.

See [`docs/development.md`](docs/development.md) for the local set-up.

## Licence

`MIT OR Apache-2.0`, at your option: [`LICENSE-MIT`](LICENSE-MIT),
[`LICENSE-APACHE`](LICENSE-APACHE).

The code was extracted from the NMOS node of `LeeO86/strom` (at `c2e27a6`), a fork of
Eyevinn's Strom. Strom is dual-licensed `MIT OR Apache-2.0`, and the NMOS module was
contributed to the fork under that licence, so the crate keeps the same dual licence.
Both licence files are copied from Strom unchanged, with their copyright notices. The
history of the extracted files is kept (imported with `git filter-repo`).

The AMWA schemas in `tests/schemas` are Apache-2.0 and keep the specifications'
`LICENSE` and `NOTICE` files.
