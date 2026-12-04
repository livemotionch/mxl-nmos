# Changelog

## 0.2.0 (Livemotion fork, tag `v0.2.0-lm.1`) - 2026-12-04

- The repository is a Cargo workspace: `mxl-nmos` (root, API unchanged),
  `nmos-events` 0.1.0 and `is07-kit` 0.1.0.
- `nmos-events`: IS-07 v1.0 over WebSocket for boolean sources. `EventSources`
  (Events API and WebSocket server as an axum router), `EventsClient`
  (subscriptions keyed by the caller's key, one WebSocket per `connection_uri`,
  health every 5 s, lost after 12 s, reconnect 1 s → 5 s), `protocol` (messages,
  TAI timestamps).
- `mxl-nmos` feature `events`: `Node::insert_event_source` (boolean Source, Flow and
  WebSocket Sender; IS-05 `active` with `connection_uri`, `connection_authorization`,
  `ext_is_07_source_id`, `ext_is_07_rest_api_url`; Events API and WebSocket on the
  node's server; the Device's `urn:x-nmos:control:events/v1.0`), `set_event`,
  `set_event_at`, `event_value`, `Node::insert_event_receiver` (WebSocket Receiver,
  `caps.event_types`, IS-05 constraints of the four parameters),
  `NodeImplementation::on_event_activation` (`EventActivation`) and
  `NodeImplementation::events_client` (receivers wired to an `EventsClient`).
  Without the feature nothing changes.
- `is07-kit`: `is07-fake-source` and `is07-probe` for the IS-07 conformance scenarios.
- Internal: IS-05 handling is per transport (MXL or WebSocket); IS-07 Senders and
  Receivers are not part of `connections()`/`restore()`.

## 0.1.1 - 2026-10-11

- `NMOS_REGISTRY_ADDRESS` and `NMOS_QUERY_ADDRESS` accept a DNS name (for example a
  Kubernetes Service name) as well as an IPv4 literal. `NMOS_HOST_ADDRESS` stays an
  IPv4 literal.
- Scheduled activations call the handler at their time, not up to about 1 ms
  later: the activation is prepared 2 ms early and the last wait blocks on the
  system clock (`Clock::block_until`) instead of tokio's 1 ms timer. A reader of
  `/active` right after the time saw the old state (AMWA IS-05-01 test_28 warned
  "later than expected" in about 15 % of the runs against the mixer).

## 0.1.0 - 2026-10-11

First release: the NMOS node of `LeeO86/strom` 1.0.1 as a standalone crate.

- IS-04 v1.3 Node API, IS-05 v1.2 Connection API, BCP-007-03 MXL transport.
- One resource per call (`insert_device`, `insert_source`, `insert_flow`,
  `insert_sender`, `insert_receiver`, `erase`), as the siblings' nmos-cpp nodes.
- Activation callback per resource with a timeout; accept/reject; `active`,
  `subscription` and `version` change only on accept.
- Scheduled activations (absolute, relative) on `CLOCK_TAI`, with 423 locking and
  cancellation; per-entry bulk results.
- Registration in order, heartbeats, re-registration after a 404 or a stale 200,
  backoff, Query API readiness, deregistration of every resource with the Node last.
- `Settings::apply_env` for the platform names; DNS-SD behind the `dns-sd` feature,
  off by default.
- Persistence hook (`connections`, `on_connections_changed`, `restore`).

Changes against Strom 1.0.1's built-in node:

- `version` and `activation_time` are TAI (`CLOCK_TAI`), not UTC; versions strictly
  increase and change on every activation.
- Scheduled activations work (they answered 400 before).
- A heartbeat 404 re-registers; deregistration uses the plural IS-04 paths
  (`/resource/nodes/{id}`) and deletes every resource.
- The Node `href` is the API base URL; Devices list the Connection API in `controls`;
  audio Sources carry `channels`; bulk errors carry `error` and `debug`.
- DNS-SD browses `_nmos-register._tcp` (v1.3) as well and advertises the node only in
  peer-to-peer mode, with `api_auth`.
