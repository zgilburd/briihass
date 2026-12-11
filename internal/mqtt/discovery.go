package mqtt

import (
	"encoding/json"
	"time"

	"briihass/internal/config"
	"briihass/internal/presence"
)

// bridgeAvailabilityTopic is the single bridge-wide availability topic.
// Backed by the MQTT Last-Will (set to "offline" retained on connect)
// and published "online" once connected. Every device's discovery config
// references it so HA marks all entities unavailable if briihass dies.
const bridgeAvailabilityTopic = "briihass/bridge/availability"

// bridgeOwnerTopic (retained) carries the client ID of the most recently
// connected bridge instance. With per-pod client IDs, two instances
// overlap during a rolling deploy; the departing one publishes the bridge
// "offline" on shutdown only if it is still the owner. Not referenced by
// any HA discovery config.
const bridgeOwnerTopic = "briihass/bridge/owner"

// ingestAvailabilityTopic is the second availability topic every beacon
// device requires (availability_mode: all). In outage_presence_state
// "unavailable" mode the bridge publishes it "offline" when /ingest has
// been silent past the watchdog threshold, so a broken ingest path renders
// every tracker/sensor unavailable; every other mode keeps it
// "online" and publishes the outage state on the trackers instead (see
// ingestPayloads). Kept separate from the LWT topic so the bridge's own
// "Ingest OK" sensor stays available and reports the outage.
const ingestAvailabilityTopic = "briihass/bridge/ingest_availability"

// Bridge-level device: an "Ingest OK" connectivity binary_sensor plus
// last-ingest / last-heartbeat timestamps.
const (
	bridgeEntityID       = "briihass_bridge"
	bridgeIngestTopic    = "briihass/bridge/ingest"    // "ON" | "OFF"
	bridgeTelemetryTopic = "briihass/bridge/telemetry" // JSON, see bridgeTelemetry
	payloadIngestOK      = "ON"
	payloadIngestStale   = "OFF"
)

// sensorExpireAfterS makes HA mark the telemetry sensors unavailable if
// the bridge stops publishing telemetry entirely (wedged engine/pump with
// the MQTT session still alive). 4.5x the 20 s telemetry-pump cadence.
// device_tracker has no expire_after; the availability topics cover it.
const sensorExpireAfterS = 90

const (
	payloadOnline  = "online"
	payloadOffline = "offline"
)

const (
	// trackerHome / trackerNotHome are the only two device_tracker states
	// briihass publishes. HA treats a device_tracker as "home" (for person
	// entities, zone.home, and from/to: home automations) ONLY when its
	// state is exactly "home"; any other string is a custom location that
	// reads as not-home. The AP-derived area label therefore lives on a
	// separate "area" sensor (see BuildDeviceDiscovery), not the tracker
	// state. See ADR-0002 Phase 5 addendum.
	trackerHome    = "home"
	trackerNotHome = "not_home"
	// trackerReset is the device_tracker payload_reset (HA's default,
	// declared explicitly in discovery). With no GPS attributes on the
	// tracker, a reset renders the state "unknown". Published while a
	// beacon is outage-held in "unknown"/"unavailable" mode.
	trackerReset = "None"
)

// trackerState maps a presence state to the bare device_tracker payload:
// "home" whenever the beacon is in presence at any AP (the engine resolved
// an area label), "not_home" otherwise. The granular area label is carried
// separately on the telemetry topic for the area sensor.
//
// An outage-held event (ev.Outage != OutageNone) maps to not_home in away
// mode and to the reset payload (state "unknown") otherwise.
func trackerState(ev presence.PresenceEvent) string {
	switch ev.Outage {
	case presence.OutageUnknown:
		return trackerReset
	case presence.OutageAway:
		return trackerNotHome
	}
	if ev.State.IsNotHome() {
		return trackerNotHome
	}
	return trackerHome
}

// EntityID is the stable identifier used as the discovery object_id, the
// HA device identifier, and the unique_id stem. Delegates to the
// packet-derived identity's own collision-free encoding
// (briihass_<kind>_<sanitized key>).
func EntityID(id presence.BeaconKey) string {
	return id.EntityID()
}

// deviceConfigTopic is the device-based discovery config topic
// (homeassistant/device/<object_id>/config). One retained message per
// beacon declares the whole device (tracker + sensors).
func deviceConfigTopic(prefix string, id presence.BeaconKey) string {
	return prefix + "/device/" + EntityID(id) + "/config"
}

// stateTopic carries the device_tracker's BARE state string
// ("home" or "not_home"). HA does NOT apply value_template to a
// device_tracker declared via device-based discovery, so the tracker
// must read a plain string here — not a JSON document. The AP-derived
// area label rides the telemetry topic (read by the area sensor), not
// this topic.
func stateTopic(id presence.BeaconKey) string {
	return "briihass/" + EntityID(id) + "/state"
}

// telemetryTopic carries the JSON telemetry document that the sensors
// read via value_template (sensors honor value_template reliably) and
// that backs the tracker's json_attributes_topic.
func telemetryTopic(id presence.BeaconKey) string {
	return "briihass/" + EntityID(id) + "/telemetry"
}

// legacyTopics are the 004b-era per-component topics. Cleared (empty
// retained) on demote/resync so retained configs from the old scheme
// don't linger as HA ghost entities after the switch to device-based
// discovery. Remove once every environment has rolled past 004c.
func legacyTopics(prefix string, id presence.BeaconKey) []string {
	base := prefix + "/device_tracker/" + EntityID(id)
	return []string{base + "/config", base + "/state", base + "/attributes"}
}

// --- device-based discovery config (HA "device" schema) ---------------

type deviceDiscovery struct {
	Device           deviceBlock          `json:"dev"`
	Origin           originBlock          `json:"o"`
	Availability     []availabilityBlock  `json:"availability,omitempty"`
	AvailabilityMode string               `json:"availability_mode,omitempty"`
	Components       map[string]component `json:"cmps"`
}

type deviceBlock struct {
	Identifiers  []string `json:"ids"`
	Name         string   `json:"name"`
	Manufacturer string   `json:"mf"`
	Model        string   `json:"mdl"`
}

type originBlock struct {
	Name string `json:"name"`
	URL  string `json:"url,omitempty"`
}

type availabilityBlock struct {
	Topic               string `json:"topic"`
	PayloadAvailable    string `json:"payload_available,omitempty"`
	PayloadNotAvailable string `json:"payload_not_available,omitempty"`
}

// component is one entity inside the device's cmps map. Fields are
// omitempty so a device_tracker and a sensor share the struct without
// emitting irrelevant keys.
type component struct {
	Platform            string `json:"p"`
	UniqueID            string `json:"unique_id,omitempty"` // empty only on a removal stub (removedComponent)
	Name                string `json:"name,omitempty"`
	SourceType          string `json:"source_type,omitempty"`
	DeviceClass         string `json:"device_class,omitempty"`
	UnitOfMeasurement   string `json:"unit_of_measurement,omitempty"`
	StateClass          string `json:"state_class,omitempty"`
	EntityCategory      string `json:"entity_category,omitempty"`
	StateTopic          string `json:"state_topic,omitempty"` // empty only on a removal stub
	ValueTemplate       string `json:"value_template,omitempty"`
	JSONAttributesTopic string `json:"json_attributes_topic,omitempty"`
	PayloadOn           string `json:"payload_on,omitempty"`
	PayloadOff          string `json:"payload_off,omitempty"`
	PayloadReset        string `json:"payload_reset,omitempty"`
	ExpireAfter         int    `json:"expire_after,omitempty"`
}

// optionalTemplate renders a value_template for a statePayload field that
// may be omitted (omitempty). A bare {{ value_json.<f> }} on a missing key
// renders an empty string, which HA's MQTT sensor silently ignores
// (freezing the last value) while logging a template-variable warning on
// every render. default(none) renders "None" instead, which HA maps to
// the sensor state "unknown", with no warning.
func optionalTemplate(field string) string {
	return "{{ value_json." + field + " | default(none) }}"
}

// BuildDeviceDiscovery renders the retained device-based discovery
// payload. The tracker + RSSI components are always present; voltage and
// temperature are included only when withVoltage / withTemp is set
// (lazy growth — see publisher.handle), so a beacon that never reports
// telemetry (e.g. a named device) gets no empty battery/temperature
// sensor.
func BuildDeviceDiscovery(prefix string, ev presence.PresenceEvent, withVoltage, withTemp bool) deviceDiscovery {
	id := ev.Beacon
	entity := EntityID(id)
	st := stateTopic(id)
	tel := telemetryTopic(id)

	cmps := map[string]component{
		// The device_tracker reads the BARE state string (no value_template
		// — HA ignores it for device_tracker under device-based discovery)
		// and surfaces the telemetry JSON as its attributes.
		entity: {
			Platform:            "device_tracker",
			UniqueID:            entity,
			SourceType:          "bluetooth_le",
			StateTopic:          st,
			JSONAttributesTopic: tel,
			PayloadReset:        trackerReset,
		},
		entity + "_rssi": {
			Platform:          "sensor",
			UniqueID:          entity + "_rssi",
			Name:              "RSSI",
			DeviceClass:       "signal_strength",
			UnitOfMeasurement: "dBm",
			StateClass:        "measurement",
			EntityCategory:    "diagnostic",
			StateTopic:        tel,
			ValueTemplate:     optionalTemplate("rssi"),
			ExpireAfter:       sensorExpireAfterS,
		},
		// The area sensor carries the AP-derived area label (or "not_home"
		// while away). The tracker state is a bare home/not_home value, so
		// the granular AP-derived location lives here instead. Always
		// present (not lazy) since every tracked beacon resolves an area.
		// optionalTemplate: the field is omitted while outage-held in
		// unknown/unavailable mode, so the sensor reads "unknown".
		entity + "_area": {
			Platform:      "sensor",
			UniqueID:      entity + "_area",
			Name:          "Area",
			StateTopic:    tel,
			ValueTemplate: optionalTemplate("area"),
			ExpireAfter:   sensorExpireAfterS,
		},
	}
	if withVoltage {
		cmps[entity+"_voltage"] = component{
			Platform:          "sensor",
			UniqueID:          entity + "_voltage",
			Name:              "Battery voltage",
			DeviceClass:       "voltage",
			UnitOfMeasurement: "mV",
			StateClass:        "measurement",
			EntityCategory:    "diagnostic",
			StateTopic:        tel,
			ValueTemplate:     optionalTemplate("voltage"),
			ExpireAfter:       sensorExpireAfterS,
		}
	}
	if withTemp {
		cmps[entity+"_temperature"] = component{
			Platform:          "sensor",
			UniqueID:          entity + "_temperature",
			Name:              "Temperature",
			DeviceClass:       "temperature",
			UnitOfMeasurement: "°C",
			StateClass:        "measurement",
			StateTopic:        tel,
			ValueTemplate:     optionalTemplate("temperature"),
			ExpireAfter:       sensorExpireAfterS,
		}
	}
	return deviceDiscovery{
		Device: deviceBlock{
			Identifiers:  []string{entity},
			Name:         ev.BeaconName,
			Manufacturer: "briihass",
			Model:        "BLE presence bridge",
		},
		Origin: originBlock{Name: "briihass", URL: "https://github.com/briihass/briihass"},
		// Both must be online: the bridge process is connected (LWT) AND
		// ingest availability (offline only while stale in "unavailable"
		// outage mode). Either failing renders the device unavailable.
		Availability: []availabilityBlock{
			{Topic: bridgeAvailabilityTopic, PayloadAvailable: payloadOnline, PayloadNotAvailable: payloadOffline},
			{Topic: ingestAvailabilityTopic, PayloadAvailable: payloadOnline, PayloadNotAvailable: payloadOffline},
		},
		AvailabilityMode: "all",
		Components:       cmps,
	}
}

// bridgeDeviceConfigTopic is the bridge device's discovery config topic.
func bridgeDeviceConfigTopic(prefix string) string {
	return prefix + "/device/" + bridgeEntityID + "/config"
}

// removedComponent is HA's device-based-discovery removal stub: a
// component carrying only its platform tells HA to delete that entity.
// Kept in the config permanently (harmless once removed) so an HA that
// missed one publish still converges.
func removedComponent(platform string) component {
	return component{Platform: platform}
}

// BuildBridgeDiscovery renders the bridge-level device: one "Ingest OK"
// connectivity binary_sensor. Its availability is the LWT topic ONLY, so
// it stays visible (reading OFF) exactly when ingest is broken.
//
// last_ingest / last_heartbeat ride the telemetry JSON as ATTRIBUTES of
// Ingest OK (json_attributes_topic), not as timestamp sensors. HA's
// logbook only hides sensors with a unit or state_class, which a
// timestamp sensor cannot have, so the former Last ingest / Last vRIoT
// heartbeat sensors logged an entry on every ~60 s telemetry publish.
// Attribute changes never reach the logbook; Ingest OK's state changes
// only on a real outage. The two old components are published as removal
// stubs so HA deletes the entities.
func BuildBridgeDiscovery() deviceDiscovery {
	return deviceDiscovery{
		Device: deviceBlock{
			Identifiers:  []string{bridgeEntityID},
			Name:         "briihass bridge",
			Manufacturer: "briihass",
			Model:        "BLE presence bridge",
		},
		Origin: originBlock{Name: "briihass", URL: "https://github.com/briihass/briihass"},
		Availability: []availabilityBlock{{
			Topic: bridgeAvailabilityTopic, PayloadAvailable: payloadOnline, PayloadNotAvailable: payloadOffline,
		}},
		Components: map[string]component{
			bridgeEntityID + "_ingest": {
				Platform:            "binary_sensor",
				UniqueID:            bridgeEntityID + "_ingest",
				Name:                "Ingest OK",
				DeviceClass:         "connectivity",
				EntityCategory:      "diagnostic",
				StateTopic:          bridgeIngestTopic,
				PayloadOn:           payloadIngestOK,
				PayloadOff:          payloadIngestStale,
				JSONAttributesTopic: bridgeTelemetryTopic,
			},
			bridgeEntityID + "_last_ingest":    removedComponent("sensor"),
			bridgeEntityID + "_last_heartbeat": removedComponent("sensor"),
		},
	}
}

// IngestHealth is the ingest-freshness state the publisher surfaces.
type IngestHealth struct {
	OK            bool
	LastIngest    time.Time // zero = none since boot
	LastHeartbeat time.Time // zero = none since boot
}

type bridgeTelemetry struct {
	IngestOK      bool   `json:"ingest_ok"`
	LastIngest    string `json:"last_ingest,omitempty"`
	LastHeartbeat string `json:"last_heartbeat,omitempty"`
}

func buildBridgeTelemetry(h IngestHealth) bridgeTelemetry {
	t := bridgeTelemetry{IngestOK: h.OK}
	if !h.LastIngest.IsZero() {
		t.LastIngest = h.LastIngest.UTC().Format(time.RFC3339)
	}
	if !h.LastHeartbeat.IsZero() {
		t.LastHeartbeat = h.LastHeartbeat.UTC().Format(time.RFC3339)
	}
	return t
}

// ingestPayloads maps health to (ingest_availability, Ingest OK)
// payloads. Only the "unavailable" outage mode takes the beacon devices'
// ingest availability offline; every other mode keeps them available
// (their trackers carry the outage state instead) and the bridge "Ingest
// OK" sensor alone reports the outage.
func ingestPayloads(ok bool, mode config.OutagePresenceState) (avail, state string) {
	if ok {
		return payloadOnline, payloadIngestOK
	}
	if mode.Effective() == config.OutageUnavailable {
		return payloadOffline, payloadIngestStale
	}
	return payloadOnline, payloadIngestStale
}

// --- single JSON state payload ----------------------------------------

// statePayload is the one JSON document published to the device's
// telemetry topic. Every sensor's value_template (area, rssi, voltage,
// temperature) reads a field from it, and it backs the tracker's
// json_attributes_topic. Absent telemetry fields are omitted; the
// optional-field templates (optionalTemplate) render them as "None", so
// the corresponding sensor reads "unknown" rather than a stale value.
type statePayload struct {
	Area         string   `json:"area,omitempty"` // AP-derived area label or "not_home"; omitted when outage-held as unknown
	RSSI         *int     `json:"rssi,omitempty"`
	Voltage      *int     `json:"voltage,omitempty"`
	Temperature  *float64 `json:"temperature,omitempty"`
	APMac        string   `json:"ap_mac,omitempty"`
	APName       string   `json:"ap_name,omitempty"`
	RSSIEWMA     float64  `json:"rssi_ewma,omitempty"`
	RSSIEffect   float64  `json:"rssi_effective,omitempty"`
	LastSeen     string   `json:"last_seen,omitempty"`
	StickyActive bool     `json:"sticky_active"`
	EmittedAt    string   `json:"emitted_at"`
	// Outage is "away" / "unknown" while the beacon is outage-held (ingest
	// stale, or catch-up and not yet re-sighted); omitted otherwise. Lets
	// automations tell an outage-driven not_home from a real departure.
	Outage string `json:"outage,omitempty"`
}

// BuildState renders the JSON state document from a presence event.
// RSSI (the value the signal_strength sensor plots) is the rounded EWMA
// of the current published AP; it is omitted when the beacon is not_home
// so the sensor reads "unknown" while away (via optionalTemplate's
// default(none)) rather than freezing on the last in-range value.
//
// An outage-held event renders the outage representation: area
// "not_home" (away) or omitted (unknown), and no RSSI / voltage /
// temperature, so every numeric sensor reads "unknown" rather than a
// value from before the outage.
func BuildState(ev presence.PresenceEvent) statePayload {
	if ev.Outage != presence.OutageNone {
		s := statePayload{
			Outage:    ev.Outage.String(),
			EmittedAt: ev.EmittedAt.UTC().Format(time.RFC3339),
		}
		if ev.Outage == presence.OutageAway {
			s.Area = presence.NotHome.String()
		}
		return s
	}
	s := statePayload{
		Area:         ev.State.String(),
		Voltage:      ev.BatteryMV,
		Temperature:  ev.TemperatureC,
		APMac:        ev.APMac,
		APName:       ev.APName,
		StickyActive: ev.StickyActive,
		EmittedAt:    ev.EmittedAt.UTC().Format(time.RFC3339),
	}
	if ev.State != presence.NotHome && ev.APMac != "" {
		r := int(roundTo(ev.RSSIEWMA, 0))
		s.RSSI = &r
		s.RSSIEWMA = roundTo(ev.RSSIEWMA, 2)
		s.RSSIEffect = roundTo(ev.RSSIEffective, 2)
	}
	if !ev.LastSeen.IsZero() {
		s.LastSeen = ev.LastSeen.UTC().Format(time.RFC3339)
	}
	return s
}

// marshalCompactFn is the JSON-marshal seam. Defaults to json.Marshal;
// tests can swap it to exercise the marshal-failure path.
var marshalCompactFn = func(v any) ([]byte, error) {
	return json.Marshal(v)
}

func marshalCompact(v any) ([]byte, error) {
	return marshalCompactFn(v)
}

// roundTo trims a float to n decimal places.
func roundTo(v float64, n int) float64 {
	p := 1.0
	for i := 0; i < n; i++ {
		p *= 10
	}
	return float64(int64(v*p+sign(v)*0.5))/p + 0
}

func sign(v float64) float64 {
	if v < 0 {
		return -1
	}
	return 1
}
