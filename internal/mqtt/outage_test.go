package mqtt

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"briihass/internal/config"
	"briihass/internal/presence"
)

// Outage presence state (ADR-0002 / ADR-0006 outage addenda): how an
// outage-held event renders, and which modes take the devices'
// ingest_availability offline.

func outageEvent(view presence.OutageView) presence.PresenceEvent {
	ev := sampleDeparture(sampleArrival().Beacon)
	batt, temp := 3714, 21.5
	ev.BatteryMV, ev.TemperatureC = &batt, &temp
	ev.LastSeen = time.Time{}
	ev.Outage = view
	return ev
}

func TestTrackerState_Outage(t *testing.T) {
	if got := trackerState(outageEvent(presence.OutageAway)); got != "not_home" {
		t.Errorf("away outage tracker = %q, want not_home", got)
	}
	if got := trackerState(outageEvent(presence.OutageUnknown)); got != "None" {
		t.Errorf("unknown outage tracker = %q, want the reset payload None", got)
	}
}

func TestBuildState_Outage(t *testing.T) {
	away := BuildState(outageEvent(presence.OutageAway))
	if away.Area != "not_home" || away.Outage != "away" {
		t.Errorf("away outage state = %+v", away)
	}
	unk := BuildState(outageEvent(presence.OutageUnknown))
	if unk.Area != "" || unk.Outage != "unknown" {
		t.Errorf("unknown outage state = %+v", unk)
	}
	for name, s := range map[string]statePayload{"away": away, "unknown": unk} {
		// Numeric sensors must read unknown (fields omitted), not the
		// last known battery/temperature from before the outage.
		if s.RSSI != nil || s.Voltage != nil || s.Temperature != nil {
			t.Errorf("%s: numeric fields must be omitted, got %+v", name, s)
		}
		raw, _ := json.Marshal(s)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		for _, k := range []string{"rssi", "voltage", "temperature"} {
			if _, ok := m[k]; ok {
				t.Errorf("%s: JSON carries %q: %s", name, k, raw)
			}
		}
		if name == "unknown" {
			if _, ok := m["area"]; ok {
				t.Errorf("unknown: area must be omitted (sensor -> unknown): %s", raw)
			}
		}
	}
	// Live events carry no outage marker.
	raw, _ := json.Marshal(BuildState(sampleArrival()))
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	if _, ok := m["outage"]; ok {
		t.Errorf("live event carries outage field: %s", raw)
	}
}

func TestBuildDeviceDiscovery_TrackerResetAndAreaGuard(t *testing.T) {
	ev := sampleArrival()
	entity := EntityID(ev.Beacon)
	d := BuildDeviceDiscovery("homeassistant", ev, false, false)
	if got := d.Components[entity].PayloadReset; got != "None" {
		t.Errorf("tracker payload_reset = %q, want None", got)
	}
	if got := d.Components[entity+"_area"].ValueTemplate; got != "{{ value_json.area | default(none) }}" {
		t.Errorf("area value_template = %q", got)
	}
	// Availability shape is mode-independent (both topics, mode all); the
	// mode only changes what is published on ingest_availability.
	if len(d.Availability) != 2 || d.AvailabilityMode != "all" {
		t.Errorf("availability = %+v mode %q", d.Availability, d.AvailabilityMode)
	}
}

func TestIngestPayloads_PerMode(t *testing.T) {
	cases := []struct {
		mode      config.OutagePresenceState
		ok        bool
		wantAvail string
		wantState string
	}{
		{"", false, "online", "OFF"},
		{config.OutageAway, false, "online", "OFF"},
		{config.OutageUnknown, false, "online", "OFF"},
		{config.OutageHold, false, "online", "OFF"},
		{config.OutageUnavailable, false, "offline", "OFF"},
		{config.OutageUnavailable, true, "online", "ON"},
		{config.OutageAway, true, "online", "ON"},
	}
	for _, tc := range cases {
		a, s := ingestPayloads(tc.ok, tc.mode)
		if a != tc.wantAvail || s != tc.wantState {
			t.Errorf("ingestPayloads(%v, %q) = (%s, %s), want (%s, %s)", tc.ok, tc.mode, a, s, tc.wantAvail, tc.wantState)
		}
	}
}

// End-to-end through a broker: default mode keeps devices available while
// stale; a live switch to "unavailable" takes them offline at once.
func TestPublisher_IngestHealthPerOutageMode(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "pub-outage-mode", Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Connect(); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	last := func(topic string) string {
		s := rec.snapshot()[topic]
		if len(s) == 0 {
			return ""
		}
		return string(s[len(s)-1])
	}
	waitFor(t, 2*time.Second, func() bool { return last(bridgeIngestTopic) == "ON" })

	p.SetIngestHealth(IngestHealth{OK: false})
	if !waitFor(t, 2*time.Second, func() bool { return last(bridgeIngestTopic) == "OFF" }) {
		t.Fatal("Ingest OK not OFF")
	}
	if got := last(ingestAvailabilityTopic); got != "online" {
		t.Errorf("default (away) mode: ingest_availability = %q while stale, want online", got)
	}

	p.SetOutageMode(config.OutageUnavailable)
	if !waitFor(t, 2*time.Second, func() bool { return last(ingestAvailabilityTopic) == "offline" }) {
		t.Errorf("live switch to unavailable did not take ingest_availability offline")
	}
	p.SetOutageMode(config.OutageHold)
	if !waitFor(t, 2*time.Second, func() bool { return last(ingestAvailabilityTopic) == "online" }) {
		t.Errorf("live switch to hold did not restore ingest_availability")
	}
}

// Outage events keep the voltage/temperature components declared (no
// HA entity churn) while publishing the outage payloads.
func TestPublisher_OutageEventShape(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "pub-outage-shape", Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Connect(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)
	defer p.Close()

	ev := outageEvent(presence.OutageUnknown)
	p.Publish(ev)
	st, tel, cfg := stateTopic(ev.Beacon), telemetryTopic(ev.Beacon), deviceConfigTopic("homeassistant", ev.Beacon)
	if !waitFor(t, 2*time.Second, func() bool {
		s := rec.snapshot()
		return len(s[st]) >= 1 && len(s[tel]) >= 1 && len(s[cfg]) >= 1
	}) {
		t.Fatal("missing publishes")
	}
	if got := string(rec.snapshot()[st][0]); got != "None" {
		t.Errorf("tracker = %q, want None", got)
	}
	var d deviceDiscovery
	if err := json.Unmarshal(rec.snapshot()[cfg][0], &d); err != nil {
		t.Fatal(err)
	}
	entity := EntityID(ev.Beacon)
	if _, ok := d.Components[entity+"_voltage"]; !ok {
		t.Error("voltage component not declared for an outage event carrying BatteryMV")
	}
	if _, ok := d.Components[entity+"_temperature"]; !ok {
		t.Error("temperature component not declared")
	}
}
