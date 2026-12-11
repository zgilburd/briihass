package admin

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"briihass/internal/ids"
	"briihass/internal/presence"
	"briihass/internal/store"
)

const (
	carKey   = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	guestKey = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb2_1_4012"
)

func beaconsFixture() (*fakeDevicesStore, *fakeEngine) {
	now := time.Now()
	devs := &fakeDevicesStore{devices: []store.DeviceSummary{
		{Kind: "ibeacon", Key: carKey, LastAPName: "Garage", LastRSSI: -58, LastSeen: now, SightingCnt: 9412, Tracked: true, BeaconName: "example_car"},
		{Kind: "ibeacon", Key: guestKey, LastAPName: "Driveway", LastRSSI: -71, LastSeen: now, SightingCnt: 418},
		{Kind: "name", Key: "TempSensor-Garage", LastAPName: "Garage", LastRSSI: -52, LastSeen: now, SightingCnt: 1902},
		{Kind: "name", Key: "LED-Strip-4F", LastAPName: "Kitchen", LastRSSI: -77, LastSeen: now, SightingCnt: 12},
	}, beacons: []store.Beacon{mustBeacon("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1", 1, 1, "example_car")}}
	eng := &fakeEngine{snap: presence.EngineSnapshot{AsOf: now, Beacons: []presence.BeaconSnapshot{{
		Beacon: ids.MustNewIBeaconKey("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1", 1, 1), Name: "example_car", CurrentZone: "garage",
	}}}}
	return devs, eng
}

func get(t *testing.T, s *Server, path string) string {
	t.Helper()
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, withAuth(httptest.NewRequest(http.MethodGet, path, nil)))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET %s = %d: %s", path, rr.Code, rr.Body.String())
	}
	return rr.Body.String()
}

func TestBeacons_TrackedRowShowsHAStateAndConfirm(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	body := get(t, s, "/admin/devices")
	mustContain(t, body,
		`<td data-l="Now"><span class="state home">home</span></td>`,
		`<span class="kind">iBeacon</span> <code>`+carKey+`</code>`,
		// Stop tracking is a two-step, no-JS confirm naming the beacon.
		`<summary class="btn danger small">Stop tracking</summary>`,
		`<button type="submit" class="danger small">Stop tracking example_car</button>`,
		`<input type="hidden" name="name" value="example_car">`,
		// Track opens a form with the original field names.
		`<input type="text" name="name" required`,
		`<input type="text" name="notes"`,
	)
	if strings.Contains(body, "onclick=") {
		t.Error("confirmations must not depend on JS")
	}
}

func TestBeacons_KindFilterAndSearch(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})

	body := get(t, s, "/admin/devices?window_n=1&window_unit=h")
	mustContain(t, body, ">All 3</a>", ">iBeacon 1</a>", ">Named 2</a>", "TempSensor-Garage", guestKey)

	body = get(t, s, "/admin/devices?window_n=1&window_unit=h&kind=name")
	mustContain(t, body, "TempSensor-Garage", "LED-Strip-4F", `<input type="hidden" name="kind" value="name">`,
		`href="/admin/devices?kind=name&amp;window_n=1&amp;window_unit=h" aria-current="true">Named 2</a>`)
	if strings.Contains(body, guestKey) {
		t.Error("kind=name must hide the iBeacon row")
	}
	if !strings.Contains(body, carKey) {
		t.Error("filters apply to the observed list only; tracked rows stay")
	}

	body = get(t, s, "/admin/devices?q=garage")
	mustContain(t, body, "TempSensor-Garage", ">All 1</a>", ">Named 1</a>")
	if strings.Contains(body, "LED-Strip-4F") || strings.Contains(body, guestKey) {
		t.Error("search must filter by key or AP name")
	}

	body = get(t, s, "/admin/devices?q=nothing-matches")
	mustContain(t, body, "Nothing matches the filter.")
}

func TestBeacons_Notices(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	mustContain(t, get(t, s, "/admin/devices?promoted=guest_car"), "Now tracking guest_car.")
	mustContain(t, get(t, s, "/admin/devices?demoted=1&name=example_car"), "Stopped tracking example_car.")
	mustContain(t, get(t, s, "/admin/devices?resynced=1"), "Discovery re-sent to Home Assistant")
	mustContain(t, get(t, s, "/admin/devices?demoted=nomqtt"), "Stopped tracking the beacon. No MQTT publisher is wired")
}

func TestBeacons_DemoteRedirectCarriesName(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	form := url.Values{"slug": {"ibeacon." + carKey}, "name": {"example_car"}}
	req := withAuth(httptest.NewRequest(http.MethodPost, "/admin/devices/demote", strings.NewReader(form.Encode())))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, req)
	if rr.Code != http.StatusSeeOther {
		t.Fatalf("demote = %d: %s", rr.Code, rr.Body.String())
	}
	if loc := rr.Header().Get("Location"); loc != "/admin/devices?demoted=1&name=example_car" {
		t.Errorf("Location = %q", loc)
	}
}

func TestAreas_SummaryAndSuggestions(t *testing.T) {
	_, eng := beaconsFixture()
	zones := &fakeZonesStore{
		zones: []store.Zone{mustZone("aa:bb:cc:dd:ee:01", "garage", "Garage"), mustZone("aa:bb:cc:dd:ee:02", "driveway", "Driveway")},
		aps:   map[string]string{"aa:bb:cc:dd:ee:03": "Upstairs hall"},
	}
	s := newZonesServer(t, &fakeDevicesStore{}, zones, eng)
	body := get(t, s, "/admin/zones?saved=1")
	mustContain(t, body,
		"<b>garage</b><span>1 AP, example_car is here</span>",
		"<b>driveway</b><span>1 AP, no beacons</span>",
		"<b>no area</b><span>1 AP ignored</span>",
		`<datalist id="area-list"><option value="driveway"></option><option value="garage"></option></datalist>`,
		`list="area-list"`,
		`<summary class="btn danger small">Remove area</summary>`,
		"Areas saved.",
		// The area input lives in another cell; it must stay bound to the
		// row's Save form or Save posts no zone_label.
		`<input type="text" form="zone-0" name="zone_label" value="garage"`,
		`<form method="post" action="/admin/zones" id="zone-0" class="rowform">`,
	)
}

// A tracked beacon not heard in the window must still be listed, with its
// HA state and a way to stop tracking it.
func TestBeacons_TrackedNotHeardInWindowStillListed(t *testing.T) {
	devs, eng := beaconsFixture()
	devs.devices[0].LastSeen = time.Now().Add(-3 * time.Hour) // example_car: outside the 15 min default
	eng.snap.Beacons[0].CurrentZone = ""
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	body := get(t, s, "/admin/devices")
	mustContain(t, body,
		"<td><b>example_car</b></td>",
		`<span class="state away">not_home</span>`,
		"Not heard in the last 15m",
		"Stop tracking example_car",
	)
	if strings.Contains(body, "No tracked beacons") {
		t.Error("an away tracked beacon must not read as 'No tracked beacons'")
	}
}

func TestBeacons_SightingsGrouped(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	mustContain(t, get(t, s, "/admin/devices?window_n=1&window_unit=h"), ">9,412</td>", ">1,902</td>")
}

func TestBeacons_WindowCappedNote(t *testing.T) {
	devs, eng := beaconsFixture()
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	mustContain(t, get(t, s, "/admin/devices?window_n=30&window_unit=d"), "so the window is capped at 7d.")
}

func TestBeacons_AllowlistErrorFallsBackToHeardRows(t *testing.T) {
	devs, eng := beaconsFixture()
	devs.listErr = errors.New("db down")
	s := newPhase3Server(t, devs, &fakeZonesStore{}, eng, &fakeRemover{})
	mustContain(t, get(t, s, "/admin/devices"), "showing only beacons heard in the window", "<td><b>example_car</b></td>")
}
