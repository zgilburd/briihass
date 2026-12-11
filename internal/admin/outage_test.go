package admin

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"briihass/internal/config"
	"briihass/internal/ids"
	"briihass/internal/presence"
)

func baseTunablesForm() url.Values {
	f := url.Values{}
	f.Set("default_alpha", "0.4")
	f.Set("default_grace_period_s", "5")
	f.Set("default_decay_rate_db_per_s", "2.0")
	f.Set("default_presence_floor_dbm", "-95")
	f.Set("default_t_away_max_s", "30")
	f.Set("default_sticky_after_arrival_s", "120")
	f.Set("default_hysteresis_db", "4.0")
	f.Set("default_confirm_count", "2")
	return f
}

func postTunables(t *testing.T, srv *Server, form url.Values) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/admin/tunables", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth("admin", "hunter2")
	rr := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rr, req)
	return rr
}

func getTunables(t *testing.T, srv *Server) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/admin/tunables", nil)
	req.SetBasicAuth("admin", "hunter2")
	rr := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET status = %d", rr.Code)
	}
	return rr.Body.String()
}

func TestAdmin_OutageControlsRendered(t *testing.T) {
	srv, _, _ := newTestServer(t)
	body := getTunables(t, srv)
	for _, want := range []string{
		`<select id="outage_presence_state" name="outage_presence_state">`,
		`<option value="away" selected>away (default)</option>`,
		`<option value="unknown">unknown</option>`,
		`<option value="unavailable">unavailable</option>`,
		`<option value="hold">hold</option>`,
		`name="restore_catchup_s"`,
		"fire arrival automations",
		// The automation warning is present but hidden for the default mode
		// (CSS :has() reveals it when "unknown"/"unavailable" is picked).
		`class="warning small outage-automation-warning" hidden`,
		"not_from: [unavailable, unknown]",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("tunables page missing %q", want)
		}
	}
}

func TestAdmin_OutageSettingPersistsAndApplies(t *testing.T) {
	srv, fe, st := newTestServer(t)
	form := baseTunablesForm()
	form.Set("outage_presence_state", "unknown")
	form.Set("restore_catchup_s", "12")
	if rr := postTunables(t, srv, form); rr.Code != http.StatusSeeOther {
		t.Fatalf("status = %d body=%s", rr.Code, rr.Body.String())
	}
	if st.lastSave == nil || st.lastSave.Defaults.OutagePresenceState != config.OutageUnknown || st.lastSave.Defaults.RestoreCatchupS != 12 {
		t.Fatalf("saved = %+v", st.lastSave)
	}
	if a := fe.lastApplied(); a == nil || a.Defaults.OutagePresenceState != config.OutageUnknown {
		t.Fatalf("engine not hot-reloaded with the new mode: %+v", a)
	}
	// Re-rendered page reflects the saved mode and shows the warning.
	body := getTunables(t, srv)
	if !strings.Contains(body, `<option value="unknown" selected>`) {
		t.Error("saved mode not selected on reload")
	}
	if strings.Contains(body, `outage-automation-warning" hidden`) {
		t.Error("automation warning hidden while unknown is selected")
	}
	if !strings.Contains(body, `name="restore_catchup_s" min="0" max="600" value="12"`) {
		t.Error("restore_catchup_s not pre-filled with the saved value")
	}
}

// The automation warning is server-rendered visible exactly for the modes
// whose recovery produces a <state> → home edge automations must filter
// (unknown, unavailable), and hidden for away and hold.
func TestAdmin_OutageWarningPerMode(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		visible bool
	}{
		{"away", false},
		{"unknown", true},
		{"unavailable", true},
		{"hold", false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			srv, _, _ := newTestServer(t)
			form := baseTunablesForm()
			form.Set("outage_presence_state", tc.mode)
			if rr := postTunables(t, srv, form); rr.Code != http.StatusSeeOther {
				t.Fatalf("status = %d body=%s", rr.Code, rr.Body.String())
			}
			body := getTunables(t, srv)
			if !strings.Contains(body, `<option value="`+tc.mode+`" selected>`) {
				t.Fatalf("mode %q not selected on reload", tc.mode)
			}
			if !strings.Contains(body, `class="warning small outage-automation-warning"`) {
				t.Fatal("automation warning element missing")
			}
			hidden := strings.Contains(body, `outage-automation-warning" hidden`)
			if hidden == tc.visible {
				t.Errorf("mode %q: warning hidden=%v, want visible=%v", tc.mode, hidden, tc.visible)
			}
		})
	}
}

// Omitting the outage fields (an older form / API client) keeps the
// current values rather than resetting them.
func TestAdmin_OutageSettingAbsentKeepsCurrent(t *testing.T) {
	srv, _, st := newTestServer(t)
	form := baseTunablesForm()
	form.Set("outage_presence_state", "hold")
	form.Set("restore_catchup_s", "9")
	postTunables(t, srv, form)
	if rr := postTunables(t, srv, baseTunablesForm()); rr.Code != http.StatusSeeOther {
		t.Fatalf("status = %d", rr.Code)
	}
	if d := st.lastSave.Defaults; d.OutagePresenceState != config.OutageHold || d.RestoreCatchupS != 9 {
		t.Errorf("absent fields reset the outage settings: %+v", d)
	}
}

func TestAdmin_OutageSettingValidation(t *testing.T) {
	cases := map[string][2]string{
		"bogus mode":       {"outage_presence_state", "gone"},
		"negative catchup": {"restore_catchup_s", "-1"},
		"huge catchup":     {"restore_catchup_s", "601"},
		"non-int catchup":  {"restore_catchup_s", "five"},
	}
	for name, kv := range cases {
		t.Run(name, func(t *testing.T) {
			srv, fe, st := newTestServer(t)
			form := baseTunablesForm()
			form.Set(kv[0], kv[1])
			rr := postTunables(t, srv, form)
			if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "Validation errors") {
				t.Fatalf("want validation error page, got %d", rr.Code)
			}
			if st.saveCnt != 0 || fe.lastApplied() != nil {
				t.Error("invalid outage setting was saved/applied")
			}
		})
	}
}

// A held beacon's frozen pre-outage zone must not be shown as its state.
func TestAdmin_StatusShowsOutageHeld(t *testing.T) {
	srv, fe, _ := newTestServer(t)
	fe.snap = presence.EngineSnapshot{
		AsOf: time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC),
		Beacons: []presence.BeaconSnapshot{{
			Beacon:      ids.MustNewIBeaconKey("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1", 1, 1),
			Name:        "tag_one",
			CurrentZone: "zone_a", CurrentAP: "aa:bb:cc:00:00:01",
			StickyActive: true, OutageHeld: true,
		}},
	}
	req := httptest.NewRequest(http.MethodGet, "/admin/status", nil)
	req.SetBasicAuth("admin", "hunter2")
	rr := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rr, req)
	body := rr.Body.String()
	// Default mode (away): HA has not_home, styled as held, with the
	// frozen area labelled as where it *was*.
	for _, want := range []string{
		`<span class="state held" title="Home Assistant device_tracker state">not_home</span>`,
		`was in <b class="mono">zone_a</b>`,
		"outage state",
		"not a real departure",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("held beacon: missing %q", want)
		}
	}
	if strings.Contains(body, ">home<") || strings.Contains(body, "Held home for") {
		t.Error("held beacon rendered as home / sticky")
	}
}
