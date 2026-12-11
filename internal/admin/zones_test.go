package admin

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"briihass/internal/store"
)

// newZonesServer wires the minimum surface needed to exercise zones.
// Reuses newPhase3Server (in devices_test.go) so we get the same fake
// engine + remover wiring as the promote/demote round-trip test.
func newZonesServer(t *testing.T, devs *fakeDevicesStore, zones *fakeZonesStore, eng *fakeEngine) *Server {
	t.Helper()
	return newPhase3Server(t, devs, zones, eng, &fakeRemover{})
}

// TestZones_UpsertRebuildsTopology covers the happy path: a valid
// zone POST persists to the store. Engine refresh is exercised via
// rebuildEngineTopology (validated against config.Topology.Validate),
// so a malformed MAC here would have failed the redirect.
func TestZones_UpsertRebuildsTopology(t *testing.T) {
	devs := &fakeDevicesStore{}
	zones := &fakeZonesStore{}
	eng := &fakeEngine{}
	s := newZonesServer(t, devs, zones, eng)

	form := url.Values{
		"action":     {"save"},
		"ap_mac":     {"aa:bb:cc:dd:ee:01"},
		"zone_label": {"zone_a"},
		"ap_name":    {"AP-1"},
	}
	req := withAuth(httptest.NewRequest(http.MethodPost, "/admin/zones", strings.NewReader(form.Encode())))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusSeeOther {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body.String())
	}
	if len(zones.zones) != 1 || zones.zones[0].ZoneLabel.String() != "zone_a" {
		t.Errorf("zone not persisted: %+v", zones.zones)
	}
	// Engine MUST have received the updated topology. A refactor that
	// dropped rebuildEngineTopology from the zones upsert path would
	// otherwise land green — and HA would silently see no new zone label.
	top, count := eng.lastAppliedTopology()
	if count != 1 {
		t.Fatalf("ApplyTopology call count: got %d want 1", count)
	}
	if top == nil || top.Zone("aa:bb:cc:dd:ee:01") != "zone_a" {
		t.Errorf("ApplyTopology zone wrong: zone=%q", top.Zone("aa:bb:cc:dd:ee:01"))
	}
}

// TestZones_RejectsMissingFields verifies form validation.
func TestZones_RejectsMissingFields(t *testing.T) {
	cases := []struct {
		name string
		form url.Values
	}{
		{"missing ap_mac", url.Values{"action": {"save"}, "zone_label": {"zone_a"}}},
		{"missing zone_label", url.Values{"action": {"save"}, "ap_mac": {"aa:bb:cc:dd:ee:01"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			zones := &fakeZonesStore{}
			s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})
			req := withAuth(httptest.NewRequest(http.MethodPost, "/admin/zones", strings.NewReader(tc.form.Encode())))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			rr := httptest.NewRecorder()
			s.Routes().ServeHTTP(rr, req)
			if rr.Code != http.StatusOK {
				t.Fatalf("expected re-rendered page, got %d", rr.Code)
			}
			if len(zones.zones) != 0 {
				t.Errorf("nothing should have been persisted; got %+v", zones.zones)
			}
		})
	}
}

// TestZones_DeleteRebuildsTopology covers the delete branch.
func TestZones_DeleteRebuildsTopology(t *testing.T) {
	zones := &fakeZonesStore{}
	zones.zones = append(zones.zones, mustZone("aa:bb:cc:dd:ee:01", "zone_a", "AP-1"))
	s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})

	form := url.Values{
		"action": {"delete"},
		"ap_mac": {"aa:bb:cc:dd:ee:01"},
	}
	req := withAuth(httptest.NewRequest(http.MethodPost, "/admin/zones", strings.NewReader(form.Encode())))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusSeeOther {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body.String())
	}
	if len(zones.zones) != 0 {
		t.Errorf("zone not deleted: %+v", zones.zones)
	}
}

func TestZones_RenderShowsKnownAndObservedAPRows(t *testing.T) {
	zones := &fakeZonesStore{
		zones: []store.Zone{mustZone("aa:bb:cc:dd:ee:01", "zone_a", "AP-1")},
		aps: map[string]string{
			"aa:bb:cc:dd:ee:01": "AP-1-observed",
			"aa:bb:cc:dd:ee:02": "AP-2",
		},
	}
	s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})

	req := withAuth(httptest.NewRequest(http.MethodGet, "/admin/zones", nil))
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body.String())
	}
	body := rr.Body.String()
	for _, want := range []string{
		"aa:bb:cc:dd:ee:01",
		"zone_a",
		"AP-1",
		"aa:bb:cc:dd:ee:02",
		"AP-2",
		`<span class="state held">Ignored</span>`, // AP-2 has no area
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("zones page missing %q: %s", want, body)
		}
	}
	if strings.Contains(body, "AP-1-observed") {
		t.Fatalf("known zone AP name should win over observed name: %s", body)
	}
}

// TestZones_RenderKnownAPWithoutNameBackfillsObserved is the inverse of the
// above: a known zone whose stored APName is empty should adopt the observed
// name from the rollup (zones.go merge: row.APName == "" -> backfill). This
// is the actual purpose of decorating known APs with observed names.
func TestZones_RenderKnownAPWithoutNameBackfillsObserved(t *testing.T) {
	zones := &fakeZonesStore{
		zones: []store.Zone{mustZone("aa:bb:cc:dd:ee:01", "zone_a", "")},
		aps: map[string]string{
			"aa:bb:cc:dd:ee:01": "observed-garage",
		},
	}
	s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})

	req := withAuth(httptest.NewRequest(http.MethodGet, "/admin/zones", nil))
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body.String())
	}
	if body := rr.Body.String(); !strings.Contains(body, "observed-garage") {
		t.Fatalf("known AP with empty name should backfill observed name: %s", body)
	}
}

// TestZones_RenderDegradesWhenObservedAPsErrors pins the graceful-degradation
// contract that pairs with the swallowed rollup write: if ListAPsSince errors
// (stale/wedged rollup), the page must still render known zone rows and surface
// the lookup failure in the error banner — never blank the zones page.
func TestZones_RenderDegradesWhenObservedAPsErrors(t *testing.T) {
	zones := &fakeZonesStore{
		zones:  []store.Zone{mustZone("aa:bb:cc:dd:ee:01", "zone_a", "AP-1")},
		apsErr: errors.New("rollup query boom"),
	}
	s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})

	req := withAuth(httptest.NewRequest(http.MethodGet, "/admin/zones", nil))
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status: %d body=%s", rr.Code, rr.Body.String())
	}
	body := rr.Body.String()
	for _, want := range []string{
		"aa:bb:cc:dd:ee:01", // known zone row still rendered
		"zone_a",
		"AP-1",
		"observed APs lookup failed", // error banner surfaces the failure
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("degraded zones page missing %q: %s", want, body)
		}
	}
}

// TestZones_RefreshEngineRoute exercises the manual-retry route used
// by the inline error banner.
func TestZones_RefreshEngineRoute(t *testing.T) {
	zones := &fakeZonesStore{}
	zones.zones = append(zones.zones, mustZone("aa:bb:cc:dd:ee:01", "zone_a", ""))
	s := newZonesServer(t, &fakeDevicesStore{}, zones, &fakeEngine{})

	req := withAuth(httptest.NewRequest(http.MethodPost, "/admin/zones/refresh-engine", nil))
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusSeeOther {
		t.Fatalf("refresh-engine status: %d, body=%s", rr.Code, rr.Body.String())
	}
}
