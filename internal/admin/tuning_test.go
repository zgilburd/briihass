package admin

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"briihass/internal/config"
	"briihass/internal/store"
)

func TestDecayChart(t *testing.T) {
	r := config.Resolved{GracePeriodS: 5, DecayRateDbPerS: 2, PresenceFloorDbm: -95, TAwayMaxS: 30}
	c := newDecayChart(r, -70)
	if !c.Valid {
		t.Fatal("want a valid chart")
	}
	want := "A beacon last heard at −70 dBm stops counting as present at that AP after 17.5 s of silence: 5 s of grace, then 12.5 s of decay to the floor."
	if c.Readout != want {
		t.Errorf("readout = %q", c.Readout)
	}
	if c.EndLabel != "17.5 s" {
		t.Errorf("end label = %q", c.EndLabel)
	}
	// 3 points: flat through the grace period, then the decay line.
	if n := len(strings.Fields(c.Curve)); n != 3 {
		t.Errorf("curve points = %d (%s)", n, c.Curve)
	}
	// Floor -95 on the -100..-40 scale: 14 + 55/60*162 = 162.5.
	if c.FloorY != 162.5 {
		t.Errorf("FloorY = %v", c.FloorY)
	}

	// Longest silence cuts it off first.
	r.TAwayMaxS = 10
	if c := newDecayChart(r, -70); !strings.Contains(c.Readout, "the longest-silence limit ends it first at 10 s") {
		t.Errorf("t_away cut-off readout = %q", c.Readout)
	}

	// Decay 0 is valid: the signal never falls; t_away ends presence.
	r.DecayRateDbPerS = 0
	if c := newDecayChart(r, -70); !c.Valid || !strings.Contains(c.Readout, "until the longest-silence limit ends it at 10 s") || c.EndLabel != "10 s" {
		t.Errorf("decay 0: valid=%v readout=%q end=%q", c.Valid, c.Readout, c.EndLabel)
	}

	// Heard exactly at the floor counts (eff >= floor); below it never does.
	r.DecayRateDbPerS = 2
	if !newDecayChart(r, -95).Valid {
		t.Error("ex == floor must be present through the grace period")
	}
	if c := newDecayChart(r, -96); c.Valid || c.Curve != "" || !strings.Contains(c.Readout, "below the \u221295 dBm floor") {
		t.Errorf("ex < floor: valid=%v curve=%q readout=%q", c.Valid, c.Curve, c.Readout)
	}

	// A long t_away keeps the axis to a handful of ticks.
	r.TAwayMaxS = 86400
	if n := len(newDecayChart(r, -70).XTicks); n > chartMaxTicks+1 {
		t.Errorf("x ticks for t_away 86400 = %d", n)
	}

	r.TAwayMaxS = 10_000_000
	if n := len(newDecayChart(r, -70).XTicks); n > chartMaxTicks+1 {
		t.Errorf("x ticks for t_away 1e7 = %d", n)
	}

	// A floor off the fixed scale is clamped into the plot.
	r.PresenceFloorDbm = -127
	if c := newDecayChart(r, -70); c.FloorY > chartH-chartB {
		t.Errorf("FloorY %v is below the plot", c.FloorY)
	}
}

// Every input's min/max must accept everything Validate accepts, or the
// browser blocks saving a valid stored value (alpha 0.005 with min 0.01).
func TestTuning_InputBoundsMatchValidate(t *testing.T) {
	set := func(d *config.DefaultsBlock, key string, v float64) {
		switch key {
		case "alpha":
			d.Alpha = v
		case "grace_period_s":
			d.GracePeriodS = int(v)
		case "decay_rate_db_per_s":
			d.DecayRateDbPerS = v
		case "presence_floor_dbm":
			d.PresenceFloorDbm = int(v)
		case "t_away_max_s":
			d.TAwayMaxS = int(v)
		case "sticky_after_arrival_s":
			d.StickyAfterArrivalS = int(v)
		case "hysteresis_db":
			d.HysteresisDb = v
		case "confirm_count":
			d.ConfirmCount = int(v)
		default:
			t.Fatalf("unknown key %s", key)
		}
	}
	valid := func(key string, v float64) bool {
		tun := sampleTunables()
		set(&tun.Defaults, key, v)
		return tun.Validate() == nil
	}
	parse := func(s string) float64 {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	for _, f := range allTuneFields {
		const eps = 0.001
		if f.Min != "" {
			lo := parse(f.Min)
			if valid(f.Key, lo-1) {
				t.Errorf("%s: Validate accepts %v, below the input min %s", f.Key, lo-1, f.Min)
			}
			if !valid(f.Key, lo) && !valid(f.Key, lo+eps) {
				t.Errorf("%s: input min %s is above what Validate accepts", f.Key, f.Min)
			}
		}
		if f.Max != "" {
			hi := parse(f.Max)
			if !valid(f.Key, hi) {
				t.Errorf("%s: Validate rejects the input max %s", f.Key, f.Max)
			}
			if valid(f.Key, hi+1) {
				t.Errorf("%s: Validate accepts %v, above the input max %s", f.Key, hi+1, f.Max)
			}
		}
	}
	if !valid("alpha", 0.005) {
		t.Fatal("precondition: alpha 0.005 is valid")
	}
}

// An invalid chart (example below the floor) must not draw: SVG ignores
// the hidden attribute, so the group uses display="none".
func TestTuning_InvalidChartHidesGeometry(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.current.Defaults.PresenceFloorDbm = -60 // above the -70 example
	body := getBody(t, srv, "/admin/tunables")
	wantAll(t, body, `<g class="geom" display="none">`, "is below the \u221260 dBm floor")
}

func TestTuning_PageRendersGroupsChartAndOverrides(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.current.Beacons = map[string]config.Overrides{"tag_one": {StickyAfterArrivalS: ptrInt(180)}}
	body := getBody(t, srv, "/admin/tunables")
	wantAll(t, body,
		"How long a quiet beacon stays present",
		"Arrivals and area changes",
		"When ingest goes quiet",
		`<label for="default_sticky_after_arrival_s">Hold after arrival <code class="key">sticky_after_arrival_s</code></label>`,
		`<input type="number" id="default_decay_rate_db_per_s" name="default_decay_rate_db_per_s" step="any"`,
		`<svg id="decaychart"`,
		"1 override: hold after arrival 180 s",
		`<label class="set" for="beacon_tag_one_sticky_after_arrival_s">`,
		`name="beacon_tag_one_grace_period_s" min="0" value="" placeholder="`,
		`<tr data-mode="hold">`,
		`<pre class="snippet">`,
		`<button type="submit">Save tuning</button>`,
	)
	// The example input drives the chart only; it must not be submitted.
	if strings.Contains(body, `name="chart_example"`) {
		t.Error("chart example input must not be a form field")
	}
}

func TestSettings_PlainLabels(t *testing.T) {
	st := mustSettings(t, 7, true, false)
	srv := newSettingsServer(t, &fakeSettingsStore{cur: st}, store.NewSettingsSnapshot(st))
	rr := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rr, withAuth(httptest.NewRequest(http.MethodGet, "/admin/settings", nil)))
	body := rr.Body.String()
	wantAll(t, body,
		`Keep history for <code class="key">retention_days</code>`,
		`name="capture_per_event_hex"`,
		`name="capture_full_posts"`,
		"Save settings",
	)
}

func ptrInt(v int) *int { return &v }

func wantAll(t *testing.T, body string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(body, w) {
			t.Errorf("missing %q", w)
		}
	}
}
