# ADR-0002: MQTT Discovery is the bridge↔Home Assistant contract

- **Status:** Accepted
- **Date:** 2026-05-18 (revised after live capture)

## Context

briihass needs to surface beacon presence into Home Assistant. Options:

1. **Custom HA integration** — Python module in HA's `custom_components/`.
2. **MQTT Discovery** — bridge publishes to well-known topics on the
   already-running Mosquitto broker; HA's MQTT integration auto-creates
   entities.
3. **HA REST API** — bridge POSTs to HA's `/api/states/...`.

## Decision

Use **MQTT Discovery**. Bridge publishes:

- `homeassistant/device_tracker/briihass_<beacon-id>/config` — retained,
  HA Discovery JSON describing the entity.
- `homeassistant/device_tracker/briihass_<beacon-id>/state` — retained,
  the AP-derived zone label (e.g. `zone_a`); `not_home` is the only
  non-zone fallback. See [ADR-0006](0006-presence-model-closest-ap-wins.md)
  for the state machine.
- `homeassistant/device_tracker/briihass_<beacon-id>/attributes` —
  retained, JSON with the rich per-event context.

`<beacon-id>` = `<uuid_without_dashes>_<major>_<minor>`, lowercased.

## Attribute schema (verified field names from /ingest payload)

The /ingest payload carries AP metadata directly, so the attributes
object can mirror it cheaply:

```json
{
  "ap_mac":      "aa:bb:cc:00:00:01",          // from gateway_euid, lowercased
  "ap_name":     "AP-C",                // from ap_name
  "ap_location": "Test Residence",           // from ap_location
  "ap_model":    "R770",                        // from ap_model
  "rssi":        -50,                           // from events[].rssi
  "uuid":        "fda50693-a4e2-4fb1-afcf-c6eb07647825",
  "major":       10065,
  "minor":       26049,
  "tx_power":    -3,
  "last_seen":   "2026-05-18T06:30:43.452Z"    // from event timestamp (ms→ISO)
}
```

Latitude/longitude/altitude are also available and can be added to
attributes if a use case appears (e.g., HA map card). For v1 we keep
them out to avoid leaking precise residence coordinates onto MQTT
unnecessarily.

## Rationale

- **No HA code to deploy or version.** Custom integrations drag HA
  upgrade compatibility into our release cycle. MQTT Discovery is a
  stable HA contract.
- **Mosquitto already runs in the cluster** with HA already wired to it.
- **Loose coupling.** HA can be down for an upgrade and beacon state
  resumes from retained MQTT messages on restart.
- **REST API rejected** because it requires a long-lived HA token
  managed outside the GitOps flow.

## Consequences

**Positive**
- Decouples release cycles of briihass and HA.
- Trivial to test via `mosquitto_sub`.
- Multi-consumer: Node-RED or any other MQTT client can subscribe.

**Negative**
- Runtime dependency on Mosquitto for the publish path. Mitigated by
  connect retry plus a full state re-assert on every (re)connect (see
  the 2026-11-12 broker-outage addendum).

## Resolved — gateway_euid ↔ AP MAC mapping

**Identity, no normalization required.** The /ingest payload's
`gateway_euid` (e.g. `AA:BB:CC:00:00:01`) is exactly one of the MACs
that appears in /heartbeat's `Online` list. They are the same string.
The bridge can use `gateway_euid` directly as the AP identifier
internally; we lowercase it only for the outbound MQTT attribute to
match typical HA conventions.

Because the /ingest payload also carries `ap_name`, `ap_location`, and
`ap_model`, **the bridge does not need to ask vSmartZone anything to
enrich a beacon event**. See ADR-0005 for the resulting deferral.

## Addendum (2026-05-26, Phase 3) — Entity removal

The original ADR didn't cover the inverse of "create entity on first
sighting". Phase 3 adds operator-driven demote (`/admin/devices`):
when a beacon is removed from the allowlist, the bridge publishes an
**empty retained payload** to the same Discovery config topic. Per
the official HA docs
(https://www.home-assistant.io/integrations/mqtt/#discovery-messages),
this is the canonical "delete this entity" signal; HA cleans up the
linked state + attributes topics on its own. The bridge also clears
the in-memory `seen` map for that beacon, so a later re-promote
re-asserts a fresh Discovery config on the next sighting.

Implementation: `mqtt.Publisher.RemoveEntity(BeaconID)`. Tested in
`publisher_test.go::TestPublisher_RemoveEntityClearsRetainedTopics`.

## Addendum (2026-05-27, Phase 4 / BLE Scan) — device-based discovery

Phase 4 (BLE Scan migration, see [ADR-0008](0008-generalized-packet-derived-identity.md))
revises the topic scheme to Home Assistant's recommended **device-based
discovery** and corrects a device_tracker pitfall. Verified against the
official HA MQTT docs (https://www.home-assistant.io/integrations/mqtt/
and `.../device_tracker.mqtt/`).

**One config message per device.** Instead of separate
`device_tracker/.../{config,state,attributes}` topics, the bridge
publishes a single retained
`homeassistant/device/<entity_id>/config` whose payload carries `dev`
(device) + `o` (origin) + `cmps` (components): a `device_tracker` plus
`sensor`s for RSSI, battery voltage, and temperature — all grouped under
one HA device. `<entity_id>` = `briihass_<kind>_<key>` (the polymorphic
identity, ADR-0008; e.g. `briihass_ibeacon_<uuid_no_dashes>_<major>_<minor>`).
Sensor components are declared **lazily** — voltage/temperature are added
(config re-published) only once that telemetry first appears, so beacons
without it get no empty sensors. `source_type` is `bluetooth_le`.

**device_tracker reads a BARE state string; sensors read JSON.** HA does
**not** apply `value_template` to a `device_tracker` declared via
device-based discovery (confirmed live: a tracker fed a JSON state with a
correct `value_template` rendered the whole JSON blob as a custom
location). Therefore:

- `briihass/<entity_id>/state` — **bare** zone label / `not_home` (the
  tracker's `state_topic`, no `value_template`). The 004b-proven approach.
- `briihass/<entity_id>/telemetry` — JSON `{state, rssi, voltage,
  temperature, ap_mac, ap_name, …}`; the sensors read it via
  `value_template` (sensors honor it reliably) and it backs the tracker's
  `json_attributes_topic`.

**Availability via Last-Will.** The bridge sets an MQTT LWT on
`briihass/bridge/availability` (`offline`, retained) and publishes
`online` on connect; every device config references it via `availability`,
so HA marks entities unavailable if the bridge dies.

**Discovery self-heal.** The bridge subscribes to HA's birth topic
(`homeassistant/status`); on `online` it clears its `seen` set and
re-asserts every device's config + state (the HA-recommended repave
trigger). A manual **"Resync HA"** admin button does the same for the
case where a single entity was deleted in HA without an HA restart.

**Migration cleanup.** On first config publish per entity the bridge
empty-retains the legacy 004b `homeassistant/device_tracker/<entity_id>/*`
topics (same `unique_id`) so the stale per-component config doesn't
collide with — and mask — the device-based config.

Implementation: `mqtt/discovery.go` (`BuildDeviceDiscovery`, `BuildState`,
topic helpers), `mqtt/publisher.go` (birth subscribe, LWT, lazy growth,
`ResyncDiscovery`). Tested in `publisher_test.go`
(`TestPublisher_TrackerStateIsBareString`, `…LazyTelemetryGrowth`,
`…ResyncDiscovery`).

## Addendum (2026-05-29, Phase 5) — tracker is home/not_home; area is a sensor

The Phase 4 scheme published the AP-derived zone label (`zone_a`, `zone_b`) as
the bare `device_tracker` state. **That is broken by construction.** Verified
against the official HA docs
(https://www.home-assistant.io/integrations/device_tracker.mqtt/,
https://www.home-assistant.io/integrations/device_tracker/): a `device_tracker`
is treated as **home** — for person entities, `zone.home`, and
`from: not_home → home` automations — **only** when its state is exactly `home`
(or a `payload_home` override). Any other string is a *custom location* that
reads as not-home, so the bridge never satisfied a single home/away automation.

HA cannot encode both "home/away" and "which AP/area" in the one tracker state.
The canonical HA pattern (ESPresense / the `mqtt_room` integration,
https://www.home-assistant.io/integrations/mqtt_room/) is a `device_tracker` for
`home`/`not_home` **plus** a separate sensor for the room/area. HA *Areas* are
not a dynamic channel — `suggested_area`/`sa`
(https://www.home-assistant.io/integrations/mqtt/) is read once at device
creation and can't follow a moving beacon.

**Decision (Phase 5):** split presence across two components on the same HA
device, with the presence engine unchanged:

- **`device_tracker`** — bare state `home` (whenever the engine resolved any
  area label, i.e. presence at any AP) or `not_home`. This is the load-bearing
  state automations key on. `briihass/<entity_id>/state`, no `value_template`.
- **`sensor` "Area"** (component `<entity_id>_area`) — the AP-derived area label,
  or `not_home` while away. **Always present** (every tracked beacon resolves an
  area). Reads `{{ value_json.area }}` from the telemetry topic.

The telemetry JSON field `state` was renamed `area` to match. The closest-AP
state machine (ADR-0006) is untouched; only the MQTT publish mapping changed
(`mqtt/discovery.go` `trackerState()` + the area sensor; `mqtt/publisher.go`
writes `trackerState(ev.State)` to the tracker topic). Tested in
`publisher_test.go` (`TestTrackerState`, `TestBuildState`,
`TestBuildDeviceDiscovery`, `TestPublisher_TrackerStateIsBareString`) and
`ingest/integration_test.go` (`TestEnd2End_CapturedCorpus`).

## Addendum (2026-11): ingest-freshness availability

The MQTT LWT only fires when the TCP/MQTT session dies, so a broken ingest
path (vRIoT stopped POSTing, Traefik route or allowlist broken) left HA showing
`online` while presence decayed to `not_home`. For the garage use case that's a
false departure for every vehicle. The contract now has two availability
signals:

- **Beacon devices** list two availability topics with `availability_mode: all`:
  `briihass/bridge/availability` (LWT, unchanged) and
  `briihass/bridge/ingest_availability`. The bridge publishes the second one
  `offline` when `/ingest` has been silent for longer than
  `BRIIHASS_INGEST_STALE_AFTER` (default 30 s; normal traffic is ~1–2 POSTs/s),
  and `online` again on the first POST after a stall, immediately with no
  hysteresis. Both states are published at QoS 1, retained, and republished
  every 10 s, so a lost publish heals within one period. A terminating
  rollout pod can't fight the live one, because it loses traffic at SIGTERM
  and is killed (`terminationGracePeriodSeconds: 30`) before it could go stale.
  `/heartbeat` (75 s cadence) does not count toward freshness.
- **Bridge device** `briihass_bridge`: an "Ingest OK" `binary_sensor`
  (`device_class: connectivity`, `ON`/`OFF` on `briihass/bridge/ingest`).
  Last-ingest and last-heartbeat are its attributes (see the 2026-11-12
  logbook addendum; they were originally `timestamp` sensors).
  Its availability is the LWT only, so it stays visible and reads `OFF` while
  ingest is broken.
- **Telemetry sensors** (RSSI, area, voltage, temperature) carry
  `expire_after: 90` (4.5 telemetry-pump ticks), so a wedged pump with a live
  session still ends in `unavailable`. `device_tracker` has no `expire_after`.
- **Optional telemetry fields** are read with `{{ value_json.X | default(none) }}`.
  A missing key renders `None`, so the sensor reads `unknown` instead of logging a
  template warning, and the empty payload is no longer silently ignored.

  The bridge telemetry (the Ingest OK attributes) is published on every
  Ingest OK transition and at most every 60 s otherwise, to limit HA
  recorder churn.

**Hard contract for HA automations.** Every ingest outage of 30 s or more
ends with each present car going `unavailable → home` (and each away car
going `unavailable → not_home`) when ingest recovers. That recovery is not
an arrival or a departure. Any trigger on `to: home` / `to: not_home`, or
on the area sensor, MUST set `not_from: [unavailable, unknown]`, or it will
fire, for example opening the garage door, on every recovery. Triggers on
`from: home` should likewise set `not_to: [unavailable, unknown]`.

## Addendum (2026-11-12): outage presence state supersedes "always unavailable"

The #30 addendum above made every whole-bridge ingest outage take the
beacon devices `unavailable`. That is now one of four operator-selected
modes, a GLOBAL tunable `outage_presence_state` (admin `/admin/tunables`,
Postgres `tunables_defaults`, hot-applied). What HA sees once `/ingest` has
been silent for `BRIIHASS_INGEST_STALE_AFTER` (30 s):

| mode | tracker state topic | area sensor | RSSI / voltage / temp | `ingest_availability` |
|---|---|---|---|---|
| **`away`** (default) | `not_home` | `not_home` | `unknown` | `online` |
| `unknown` | `None` (payload_reset → `unknown`) | `unknown` | `unknown` | `online` |
| `unavailable` | `None` (masked) | `unknown` (masked) | `unknown` (masked) | `offline` → device `unavailable` |
| `hold` | unchanged | unchanged | unchanged | `online` |

In every mode the bridge "Ingest OK" binary_sensor goes `OFF`; in `hold` it
is the only signal. The discovery shape is mode-independent: beacon devices
still declare both availability topics (`availability_mode: all`), the
tracker declares `payload_reset: "None"` explicitly, and the area sensor
now reads `{{ value_json.area | default(none) }}` (the field is omitted
while outage-held as unknown). Outage-held telemetry JSON omits
`rssi`/`voltage`/`temperature` and carries `"outage": "away"|"unknown"`;
the voltage/temperature components stay declared (no entity churn). In
`unavailable` mode the outage payloads are published under the offline
availability so that on recovery the devices come back as `unknown`, not
as a stale frozen `home`.

**Recovery and catch-up.** The first POST after a stale outage brings
`ingest_availability` back `online` (unavailable mode) and opens the
`restore_catchup_s` window (default 5 s; ADR-0006 addendum). A beacon
sighted inside it publishes its true state immediately; one still unsighted
when it closes publishes `not_home`.

**Hard contract for HA automations (replaces the #30 one above):**

- **`away` (default):** recovery produces *real* `not_home → home` edges
  for cars that are present. Arrival automations (garage door) fire on
  recovery. This is deliberate: the car was re-detected, and the alternative
  modes trade that for an outage-flavoured state every automation must
  filter. Use the `outage` attribute or the Ingest OK sensor as a condition
  if an automation must not fire on an outage-driven edge.
- **`unknown`:** automations that trigger on `home` MUST handle
  `unknown → home` explicitly (e.g. `not_from: [unknown]`), or they fire
  when ingest recovers. The admin UI shows this warning when `unknown` or
  `unavailable` is selected (with the `not_from: [unavailable, unknown]`
  example, correct for both).
- **`unavailable`:** as the #30 contract: `not_from: [unavailable, unknown]`
  (recovery now shows `unknown` during catch-up, then the true state).
- **`hold`:** no outage edges at all; a car that left during the outage
  goes `home → not_home` when the catch-up window closes.

## Addendum 2026-11-12 — per-pod client IDs and multi-instance availability

**Problem.** Every pod connected with the fixed client ID `briihass`. During
a rolling deploy (`maxSurge:1`, `maxUnavailable:0`) old and new pods overlap,
so Mosquitto's session takeover kicked each pod off in turn while paho
auto-reconnect kept reclaiming the ID. That showed up as repeated
`connection lost: EOF` drops plus LWT `offline` → `online` flaps in HA.

**Client ID.** `MQTT_CLIENT_ID` is used verbatim if set. Otherwise the ID is
`briihass-<instance>`, where `<instance>` is `POD_NAME` (Downward API),
falling back to `os.Hostname()`. A pod name that already starts with
`briihass-` is used as-is rather than doubled. The ID is resolved once per
process, so paho reconnects resume the same persistent
(`CleanSession=false`) session. A pod name is longer than the 23 bytes
MQTT 3.1.1 guarantees, but Mosquitto accepts it. We don't truncate, since
truncating could make IDs collide again.

**Multi-instance availability.** All instances share
`briihass/bridge/availability`.
- **Owner topic.** On connect an instance publishes its client ID, retained,
  to `briihass/bridge/owner` before it publishes `online`.
- **Self-heal.** Each instance subscribes to the availability topic. If a
  live instance that is not shutting down sees `offline` (an old pod's LWT,
  or a shutdown `offline` that landed late), it republishes `online`
  (retained, QoS 1). Bursts coalesce, at most one republish per second.
  An instance only publishes `offline` after its own shutdown flag is set,
  so two live instances can't loop.
- **Shutdown.** On SIGTERM, MQTT is closed first in the drain, ahead of the
  HTTP and Postgres steps. `Close` disables the self-heal. It then publishes
  `offline` only if this instance still owns the bridge, which is the
  scale-down case. In a rollout the new pod already owns the bridge, so the
  old one stays silent and HA sees no availability change. Every tracker
  stays `home`, with no `unavailable → home` edge for arrival automations
  to misfire on. `Close` then unsubscribes and sends a clean DISCONNECT, so
  no LWT fires. If ownership is stale (the old pod reconnected after the
  new one), the self-heal repairs the resulting `offline` within about a
  second.

**Orphaned sessions.** Each pod leaves a persistent session behind under its
own client ID. `Close` unsubscribes first, so nothing queues for the dead
ID. The broker should still set `persistent_client_expiration` so those
sessions get reaped (set it in the broker's `mosquitto.conf`).

Implementation: `mqtt/clientid.go` (`ResolveClientID`), `mqtt/publisher.go`
(`onAvailabilityMessage`, `selfHeal`, `onOwnerMessage`, `Close`). Tested in
`clientid_test.go` and `availability_test.go`.

## Addendum (2026-11-12): bridge timestamps are attributes, not sensors

The "Last ingest" and "Last vRIoT heartbeat" `timestamp` sensors put an
entry in HA's logbook on every bridge telemetry publish (about once a
minute each). Marking them `entity_category: diagnostic` does not help:
HA's logbook only hides a sensor that has a `unit_of_measurement` or a
`state_class`, and a `timestamp` sensor may have neither.

The bridge device now has one entity, "Ingest OK". Its
`json_attributes_topic` is `briihass/bridge/telemetry`, so `last_ingest`,
`last_heartbeat` and `ingest_ok` are attributes of it. Attribute changes
never reach the logbook, and the entity's state changes only on a real
outage. The telemetry JSON and its publish cadence are unchanged. The two
old components are published as platform-only removal stubs
(`{"p": "sensor"}`), which is HA's device-based discovery way to delete a
component. They stay in the config so an HA that missed one publish still
converges.

Templates read the timestamps with
`state_attr('binary_sensor.briihass_bridge_ingest_ok', 'last_ingest')`.
Prometheus (`briihass_last_*_timestamp_seconds`) is unaffected.

Implementation: `mqtt/discovery.go` (`BuildBridgeDiscovery`,
`removedComponent`). Tested in `TestBuildBridgeDiscovery`.

## Addendum (2026-11-12): broker outages (connect retry + re-assert)

Two gaps from the critical-logic audit:

- **Broker down at startup.** paho's `AutoReconnect` only covers a
  connection that was established once. If Mosquitto was unreachable when
  the pod started, the first `Connect` failed and nothing retried it, so
  the bridge stayed disconnected until the pod restarted. The client now
  sets `ConnectRetry` (every 5 s) so the first connect retries too.
- **State changes during a reconnect.** paho silently drops a QoS 0
  publish while it is reconnecting, and a publish on a socket that died
  before paho noticed is lost too. The change stayed missing in HA until
  the next 20 s telemetry pump.

What the bridge does now:

- Every (re)connect fires the same re-assert hook as an HA birth message
  (`engine.RepublishAll`), so all current state is published as soon as
  the connection is back. Nothing has to wait for the pump.
- While the connection is down, the publisher's drain skips events
  (`briihass_mqtt_skipped_total`) rather than handing them to paho. Replaying a backlog
  of stale presence edges late would be worse than dropping them: the
  re-assert publishes the current truth instead.
- Connection checks use paho's `IsConnectionOpen`, not `IsConnected`.
  With connect retry and auto-reconnect, `IsConnected` is also true while
  paho is still trying, so `briihass_mqtt_connected` would have read 1
  through an outage. The gauge now reads 0 whenever the socket is down,
  and is suitable for alerting.
- A demote made while disconnected is parked (`pendingRemoves`) and
  replayed on reconnect, so the empty retained config still lands and HA
  drops the device. The reconnect clears the publisher's seen set, so
  `RepublishOrphans` could not find it otherwise. An event for a parked
  beacon (re-promoted meanwhile) cancels its remove.
- The re-assert hook is wired after warm-boot restore. A first connect
  before that fires nothing, on purpose: the engine is still cold, and
  the startup catch-up window publishes everything when it closes.

Implementation: `mqtt/publisher.go` (`clientOptions`, `connectionOpen`,
`SetOnHAOnline`, `Run`). Tested in `connect_retry_test.go`.
