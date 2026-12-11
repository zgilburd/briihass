// Package mqtt publishes briihass presence events to a Mosquitto broker
// using Home Assistant's device-based MQTT Discovery convention. Each
// tracked beacon becomes one HA device: a device_tracker whose state is
// the bare string "home"/"not_home" (HA only treats exactly "home" as
// home), plus sensors (RSSI, battery voltage, temperature, and the
// AP-derived area label) that read a separate JSON telemetry topic.
// See ADR-0002 (Phase 4 and Phase 5 addenda) for the contract.
//
// The publisher owns a single MQTT connection (paho.mqtt.golang) and runs
// in a dedicated goroutine fed by a bounded channel (BufferSize; the oldest
// event drops on overflow, counted). paho retries the broker connection
// from the first connect on. While it is down, the drain skips events
// rather than buffering them, and every (re)connect re-asserts every
// beacon's current state (SetOnHAOnline -> engine.RepublishAll). See the
// ADR-0002 2026-11-12 broker-outage addendum.
//
// Topic shape:
//
//	homeassistant/device/<entity-id>/config       (retained) device + components
//	homeassistant/device/briihass_bridge/config   (retained) bridge device (Ingest OK)
//	briihass/<entity-id>/state                    (retained) bare home/not_home
//	briihass/<entity-id>/telemetry                (retained) JSON for sensors + tracker attributes
//	briihass/bridge/availability                  (retained) online/offline, LWT-backed
//	briihass/bridge/owner                         (retained) client ID of the newest instance
//	briihass/bridge/ingest_availability           (retained) online; offline only in "unavailable" outage mode
//	briihass/bridge/ingest                        (retained) Ingest OK binary_sensor ON/OFF
//	briihass/bridge/telemetry                     (retained) Ingest OK attributes JSON
//
// Where <entity-id> = briihass_<kind>_<key> (ids.BeaconKey.EntityID; e.g.
// iBeacon -> briihass_ibeacon_<uuid_no_dashes>_<major>_<minor>). The bridge
// does not publish a gateway health/heartbeat topic; /heartbeat data is
// shown on the admin page and as the Ingest OK last_heartbeat attribute.
package mqtt
