package admin

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"briihass/internal/config"
	"briihass/internal/ids"
	"briihass/internal/presence"
	"briihass/internal/store"
)

var statusNow = time.Date(2026, 11, 13, 12, 4, 31, 0, time.UTC)

func carSnapshot(held bool) presence.BeaconSnapshot {
	batt, temp := 3020, 18.5
	return presence.BeaconSnapshot{
		Beacon:       ids.MustNewIBeaconKey("f7826da6-4fa2-4e98-8024-bc5b712e1e4a", 100, 7),
		Name:         "example_car",
		CurrentZone:  "garage",
		CurrentAP:    "aa:bb:cc:00:00:01",
		LastArrival:  statusNow.Add(-18 * time.Second),
		StickyActive: !held,
		OutageHeld:   held,
		BatteryMV:    &batt,
		TemperatureC: &temp,
		APs: []presence.APSnapshot{
			{Mac: "aa:bb:cc:00:00:02", Name: "Driveway", Zone: "driveway", LastRSSI: -79, EWMARSSI: -77.4, EffectiveRSSI: -77.4, LastSightingTs: statusNow.Add(-1100 * time.Millisecond), InPresence: true},
			{Mac: "aa:bb:cc:00:00:01", Name: "Garage", Zone: "garage", LastRSSI: -58, EWMARSSI: -60.2, EffectiveRSSI: -60.2, LastSightingTs: statusNow.Add(-800 * time.Millisecond), InPresence: true},
			{Mac: "aa:bb:cc:00:00:03", Name: "Kitchen", LastRSSI: -91, EWMARSSI: -90.1, EffectiveRSSI: -96.1, LastSightingTs: statusNow.Add(-8 * time.Second)},
		},
	}
}

func newStatusServer(t *testing.T, h presence.IngestHealth, mode config.OutagePresenceState, b ...presence.BeaconSnapshot) *Server {
	t.Helper()
	tun := sampleTunables()
	tun.Defaults.OutagePresenceState = mode
	fe := &fakeEngine{snap: presence.EngineSnapshot{AsOf: statusNow, Beacons: b}}
	srv, err := New(Options{
		User: "admin", Pass: "hunter2",
		Engine:          &healthEngine{fakeEngine: fe, h: h},
		Store:           &fakeStore{tun: tun},
		CurrentTunables: tun,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		BuildCommit:     "abc1234",
		Zones: &fakeZonesStore{zones: []store.Zone{
			mustZone("aa:bb:cc:00:00:01", "garage", ""),
			mustZone("aa:bb:cc:00:00:02", "driveway", ""),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func mustContain(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(body, w) {
			t.Errorf("missing %q", w)
		}
	}
}

func TestStatus_HomeBeaconCard(t *testing.T) {
	srv := newStatusServer(t, presence.IngestHealth{}, config.OutageAway, carSnapshot(false))
	body := getBody(t, srv, "/admin/status")
	mustContain(t, body,
		`<span class="state home" title="Home Assistant device_tracker state">home</span>`,
		`in <b class="mono">garage</b>`,
		`<span class="kind">iBeacon</span>`,
		"<dt>Arrived</dt><dd>12:04:13 UTC, 18 s ago</dd>",
		"<dt>Held home for</dt><dd>1 min 42 s more</dd>",
		"<dt>Battery</dt><dd>3.02 V</dd>",
		"<dt>Temperature</dt><dd>18.5 °C</dd>",
		`<span class="tag">closest</span>`,
		`<span class="muted mono">driveway</span>`,
		// -60.2 dBm on the -100..-40 scale; floor -95.
		`<span class="fill" style="width: 66.3%"></span>`,
		`<span class="floor" style="left: 8.3%"></span>`,
		// Kitchen: effective -96.1, smoothed -90.1 => 6 dB lost to decay.
		`<span class="decay" style="left: 6.5%; width: 10%"></span>`,
		"0.8 s ago",
		`<div class="sig-dbm">−60</div>`,
		"floor −95",
		`<noscript><meta http-equiv="refresh" content="5"></noscript>`,
	)
	if strings.Contains(body, "ZgotmplZ") {
		t.Error("a template value was rejected by the escaper (ZgotmplZ)")
	}
	if strings.Index(body, ">Garage<") > strings.Index(body, ">Driveway<") {
		t.Error("APs must be sorted strongest first")
	}
	if strings.Contains(body, `class="banner`) {
		t.Error("no banner while ingest is receiving")
	}
}

func TestStatus_HeldStatePerMode(t *testing.T) {
	cases := []struct {
		mode config.OutagePresenceState
		want string
	}{
		{config.OutageAway, "not_home"},
		{config.OutageUnknown, "unknown"},
		{config.OutageUnavailable, "unavailable"},
		{config.OutageHold, "home"}, // HA keeps the last (frozen) state
	}
	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			h := presence.IngestHealth{ReceivedSinceStart: true, SinceLastPOST: 47 * time.Second, Frozen: true, Outage: true}
			srv := newStatusServer(t, h, tc.mode, carSnapshot(true))
			body := getBody(t, srv, "/admin/status")
			mustContain(t, body,
				`<span class="state held" title="Home Assistant device_tracker state">`+tc.want+`</span>`,
				`was in <b class="mono">garage</b>`,
				`<div class="banner warn" role="status">`,
				"Ingest has been silent for 47 s.",
				`href="/admin/tunables#outage"`,
				`<div class="signals frozen">`,
				`<div class="sig-age">frozen</div>`,
			)
			if strings.Contains(body, "Held home for") || strings.Contains(body, `class="tag">closest`) {
				t.Error("a held beacon must not show the hold countdown or a closest AP")
			}
		})
	}
}

func TestStatus_Banners(t *testing.T) {
	cases := []struct {
		name string
		h    presence.IngestHealth
		want string
	}{
		{"no POST since start", presence.IngestHealth{SinceLastPOST: 3 * time.Hour, Frozen: true, Outage: true},
			"No ingest POST since the bridge started 3 h ago."},
		{"frozen", presence.IngestHealth{ReceivedSinceStart: true, SinceLastPOST: 8 * time.Second, Frozen: true, OutageAfter: 30 * time.Second},
			"If ingest stays silent for 30 s, the outage state takes effect."},
		{"catchup", presence.IngestHealth{Catchup: true, CatchupLeft: 3 * time.Second},
			"Ingest is back. The catch-up window closes in 3.0 s."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := getBody(t, newStatusServer(t, tc.h, config.OutageAway, carSnapshot(false)), "/admin/status")
			mustContain(t, body, tc.want)
		})
	}
}

func TestStatus_CatchupHeldWithoutSightings(t *testing.T) {
	b := carSnapshot(true)
	b.APs = nil
	h := presence.IngestHealth{Catchup: true, CatchupLeft: 3 * time.Second}
	body := getBody(t, newStatusServer(t, h, config.OutageAway, b), "/admin/status")
	mustContain(t, body, "Not yet resolved present since ingest came back.", "Waiting for the first sighting after the outage.")
}

func TestStatus_Fragment(t *testing.T) {
	srv := newStatusServer(t, presence.IngestHealth{SinceLastPOST: time.Second}, config.OutageAway, carSnapshot(false))
	body := getBody(t, srv, "/admin/status?fragment=1")
	mustContain(t, body, `<div class="health"`, `<main id="status-main">`, "example_car")
	for _, no := range []string{"<html", "<head", "<script", `<nav`} {
		if strings.Contains(body, no) {
			t.Errorf("fragment must not contain %q", no)
		}
	}
	if full := getBody(t, srv, "/admin/status"); !strings.Contains(full, "fetch('/admin/status?fragment=1'") {
		t.Error("full page must carry the live refresh script")
	}
}

func TestTrackPct(t *testing.T) {
	for in, want := range map[float64]float64{-100: 0, -130: 0, -40: 100, -10: 100, -70: 50, -95: 8.3} {
		if got := trackPct(in); got != want {
			t.Errorf("trackPct(%v) = %v, want %v", in, got, want)
		}
	}
}

// In unavailable mode the device is unavailable only while the outage
// lasts; during catch-up a held beacon carries the reset payload.
func TestStatus_UnavailableModeDuringCatchupIsUnknown(t *testing.T) {
	h := presence.IngestHealth{ReceivedSinceStart: true, Catchup: true, CatchupLeft: 3 * time.Second}
	body := getBody(t, newStatusServer(t, h, config.OutageUnavailable, carSnapshot(true)), "/admin/status")
	mustContain(t, body, `<span class="state held" title="Home Assistant device_tracker state">unknown</span>`)
}

func TestStatus_MQTTDownShowsUnavailable(t *testing.T) {
	srv := newStatusServer(t, presence.IngestHealth{ReceivedSinceStart: true}, config.OutageAway, carSnapshot(false))
	srv.opts.MQTT = func() MQTTStatus { return MQTTStatus{Connected: false} }
	body := getBody(t, srv, "/admin/status")
	mustContain(t, body,
		`<span class="state held" title="Home Assistant device_tracker state">unavailable</span>`,
		"The bridge is disconnected from MQTT.")
}

func TestStatus_MQTTDownBannerWinsOverOutage(t *testing.T) {
	h := presence.IngestHealth{ReceivedSinceStart: true, SinceLastPOST: 47 * time.Second, Frozen: true, Outage: true}
	srv := newStatusServer(t, h, config.OutageAway, carSnapshot(true))
	srv.opts.MQTT = func() MQTTStatus { return MQTTStatus{Connected: false} }
	body := getBody(t, srv, "/admin/status")
	mustContain(t, body, "The bridge is disconnected from MQTT.")
	if strings.Contains(body, "is being told every tracked beacon is not_home") {
		t.Error("the outage banner contradicts the unavailable pills while MQTT is down")
	}
}

// While frozen, the hold-after-arrival countdown is measured where the
// engine's clock stopped (EvalAt), not at wall time.
func TestStatus_HoldCountdownUsesEvalAt(t *testing.T) {
	b := carSnapshot(false)
	tun := sampleTunables()
	facts := beaconFacts(b, tun.ResolveFor(b.Name), statusNow.Add(60*time.Second), statusNow)
	for _, f := range facts {
		if f.Label == "Held home for" && f.Value != "1 min 42 s more" {
			t.Errorf("countdown = %q, want 1 min 42 s more", f.Value)
		}
	}
}

func TestStatus_HoldModeLabel(t *testing.T) {
	h := presence.IngestHealth{ReceivedSinceStart: true, Frozen: true, Outage: true}
	body := getBody(t, newStatusServer(t, h, config.OutageHold, carSnapshot(true)), "/admin/status")
	mustContain(t, body, "last state kept during the outage")
}

func TestDbmFunc(t *testing.T) {
	f := templateFuncs["dbm"].(func(any, int) string)
	for _, tc := range []struct {
		v    any
		p    int
		want string
	}{{-60.2, 0, "−60"}, {-77.45, 1, "−77.5"}, {-95, 0, "−95"}, {-0.2, 0, "0"}, {3, 0, "3"}} {
		if got := f(tc.v, tc.p); got != tc.want {
			t.Errorf("dbm(%v,%d) = %q, want %q", tc.v, tc.p, got, tc.want)
		}
	}
}
