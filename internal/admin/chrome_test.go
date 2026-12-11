package admin

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"briihass/internal/presence"
	"briihass/internal/store"
)

// healthEngine is a fakeEngine that also reports ingest health.
type healthEngine struct {
	*fakeEngine
	h presence.IngestHealth
}

func (h *healthEngine) IngestHealth() presence.IngestHealth { return h.h }

func getBody(t *testing.T, srv *Server, path string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.SetBasicAuth("admin", "hunter2")
	rr := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", path, rr.Code, rr.Body.String())
	}
	return rr.Body.String()
}

func newChromeServer(t *testing.T, h presence.IngestHealth, mqttUp bool, online, offline []string) *Server {
	t.Helper()
	srv, err := New(Options{
		User: "admin", Pass: "hunter2",
		Engine:          &healthEngine{fakeEngine: &fakeEngine{}, h: h},
		Store:           &fakeStore{tun: sampleTunables()},
		CurrentTunables: sampleTunables(),
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		BuildCommit:     "abc1234",
		MQTT:            func() MQTTStatus { return MQTTStatus{Connected: mqttUp, QueueCapacity: 1024} },
		Heartbeat:       func() ([]string, []string) { return online, offline },
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

func TestChrome_HealthPillsOnEveryPage(t *testing.T) {
	srv := newChromeServer(t, presence.IngestHealth{SinceLastPOST: 400 * time.Millisecond, ReceivedSinceStart: true}, true,
		[]string{"Garage", "Driveway"}, nil)
	for _, path := range []string{"/admin/status", "/admin/tunables"} {
		body := getBody(t, srv, path)
		for _, want := range []string{
			`<span class="pill" title="Last /ingest POST 0.4 s ago">Ingest <b>receiving</b></span>`,
			`MQTT <b>connected</b>`,
			`Gateways <b>2 of 2 online</b>`,
			`briihass build <code>abc1234</code>`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("%s: missing %q", path, want)
			}
		}
	}
}

func TestChrome_HealthPillStates(t *testing.T) {
	cases := []struct {
		name    string
		h       presence.IngestHealth
		mqttUp  bool
		offline []string
		want    []string
	}{
		{"silent", presence.IngestHealth{ReceivedSinceStart: true, SinceLastPOST: 47 * time.Second, Frozen: true, Outage: true}, true, nil,
			[]string{`class="pill warn"`, `Ingest <b>silent 47 s</b>`}},
		{"catching up", presence.IngestHealth{ReceivedSinceStart: true, Catchup: true, CatchupLeft: 3 * time.Second}, true, nil,
			[]string{`Ingest <b>catching up, 3.0 s left</b>`}},
		{"no POST since start", presence.IngestHealth{SinceLastPOST: 3 * time.Hour, Frozen: true, Outage: true, StartupCatchup: true, StartupWaiting: true}, true, nil,
			[]string{`title="No /ingest POST received since the bridge started 3 h ago">Ingest <b>no POST since start, 3 h</b>`}},
		{"startup counting down", presence.IngestHealth{ReceivedSinceStart: true, StartupCatchup: true, StartupLeft: 4 * time.Second}, true, nil,
			[]string{`Ingest <b>starting, 4.0 s left</b>`}},
		{"mqtt down", presence.IngestHealth{}, false, nil,
			[]string{`class="pill bad"`, `MQTT <b>disconnected</b>`}},
		{"gateway offline", presence.IngestHealth{}, true, []string{"Kitchen"},
			[]string{`title="Offline: Kitchen">Gateways <b>1 of 2 online</b>`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newChromeServer(t, tc.h, tc.mqttUp, []string{"Garage"}, tc.offline)
			body := getBody(t, srv, "/admin/status")
			for _, want := range tc.want {
				if !strings.Contains(body, want) {
					t.Errorf("missing %q", want)
				}
			}
		})
	}
}

func TestChrome_NoHeartbeatYetIsIdle(t *testing.T) {
	srv := newChromeServer(t, presence.IngestHealth{}, true, nil, nil)
	if body := getBody(t, srv, "/admin/status"); !strings.Contains(body, `<span class="pill idle">Gateways <b>no heartbeat yet</b>`) {
		t.Error("want idle gateways pill before the first heartbeat")
	}
}

func TestChrome_EngineWithoutHealthOmitsIngestPill(t *testing.T) {
	srv, _, _ := newTestServer(t)
	if body := getBody(t, srv, "/admin/status"); strings.Contains(body, "Ingest <b>") {
		t.Error("an engine without IngestHealth must not render an Ingest pill")
	}
}

func TestTunables_SavedNotice(t *testing.T) {
	srv, _, _ := newTestServer(t)
	if body := getBody(t, srv, "/admin/tunables"); strings.Contains(body, "Tuning saved") {
		t.Error("notice must not show without ?saved=1")
	}
	if body := getBody(t, srv, "/admin/tunables?saved=1"); !strings.Contains(body, "Tuning saved and applied") {
		t.Error("?saved=1 must render the save confirmation")
	}
}

func TestFmtDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{
		-time.Second:                   "0.0 s",
		400 * time.Millisecond:         "0.4 s",
		9990 * time.Millisecond:        "9.9 s",
		47 * time.Second:               "47 s",
		3 * time.Minute:                "3 min",
		3*time.Minute + 12*time.Second: "3 min 12 s",
		2*time.Hour + 5*time.Minute:    "2 h 5 min",
		2 * time.Hour:                  "2 h",
	} {
		if got := fmtDuration(d); got != want {
			t.Errorf("fmtDuration(%v) = %q, want %q", d, got, want)
		}
	}
}

// Every template must get the shared header: a title, exactly one current
// nav item, and the health pills.
func TestChrome_AllPages(t *testing.T) {
	rp := &fakeRawPostsStore{by: map[int64]*store.RawPost{7: {
		ID: 7, ReceivedAt: time.Date(2026, 5, 26, 12, 0, 0, 0, time.UTC), Endpoint: "/ingest",
		ContentEncoding: store.EncodingIdentity, Body: []byte(`{}`), BodySHA256: "deadbeef",
	}}}
	srv, err := New(Options{
		User: "admin", Pass: "hunter2",
		Engine:          &healthEngine{fakeEngine: &fakeEngine{}, h: presence.IngestHealth{ReceivedSinceStart: true}},
		Store:           &fakeStore{tun: sampleTunables()},
		CurrentTunables: sampleTunables(),
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Devices:         &fakeDevicesStore{},
		Zones:           &fakeZonesStore{},
		RawPosts:        rp,
		Settings:        &fakeSettingsStore{cur: mustSettings(t, 7, true, false)},
		SettingsSnap:    store.NewSettingsSnapshot(mustSettings(t, 7, true, false)),
		MQTT:            func() MQTTStatus { return MQTTStatus{Connected: true} },
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ path, title, current string }{
		{"/admin/status", "Status", "/admin/status"},
		{"/admin/devices", "Beacons", "/admin/devices"},
		{"/admin/devices/ibeacon.aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1/packets", "Packets", "/admin/devices"},
		{"/admin/posts/7", "POST body", "/admin/devices"},
		{"/admin/zones", "Areas", "/admin/zones"},
		{"/admin/tunables", "Tuning", "/admin/tunables"},
		{"/admin/settings", "Settings", "/admin/settings"},
	}
	for _, tc := range cases {
		t.Run(tc.title, func(t *testing.T) {
			body := getBody(t, srv, tc.path)
			if !strings.Contains(body, "<title>briihass · "+tc.title+"</title>") {
				t.Errorf("want title %q", tc.title)
			}
			if n := strings.Count(body, `aria-current="page"`); n != 1 {
				t.Errorf("current nav items = %d, want 1", n)
			}
			if !strings.Contains(body, `<a href="`+tc.current+`" aria-current="page">`) {
				t.Errorf("want %s marked current", tc.current)
			}
			if !strings.Contains(body, "MQTT <b>connected</b>") || !strings.Contains(body, "Ingest <b>receiving</b>") {
				t.Error("health pills missing")
			}
		})
	}
}

func TestRender_ByValuePageFailsLoudly(t *testing.T) {
	srv, _, _ := newTestServer(t)
	rr := httptest.NewRecorder()
	srv.render(rr, "status.html", statusPage{}) // by value: no chrome
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("by-value page rendered with status %d, want 500", rr.Code)
	}
}
