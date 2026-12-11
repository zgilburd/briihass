package admin

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"briihass/internal/store"

	"briihass/internal/parser"
)

func TestHexSegments(t *testing.T) {
	// Flags (02 01 06), a 16-bit UUID list (03 03 AA FE), then zero padding.
	walk, err := parser.ParseAdvertDebug("020106" + "0303AAFE" + "0000")
	if err != nil {
		t.Fatal(err)
	}
	segs, tlv := hexSegments(walk.Bytes, walk.Records)
	want := []hexSegment{{"02 01 06", "seg-a"}, {"03 03 AA FE", "seg-b"}, {"00 00", ""}}
	if len(segs) != len(want) {
		t.Fatalf("segments = %+v", segs)
	}
	for i := range want {
		if segs[i] != want[i] {
			t.Errorf("segment %d = %+v, want %+v", i, segs[i], want[i])
		}
	}
	if len(tlv) != 2 || tlv[0].Class != "seg-a" || tlv[1].Class != "seg-b" {
		t.Errorf("decoded rows must share the segment colours: %+v", tlv)
	}
}

func TestHexSegments_TruncatedTailUncoloured(t *testing.T) {
	// Second structure claims 5 bytes but only 2 follow.
	walk, _ := parser.ParseAdvertDebug("020106" + "05FF4C00")
	segs, _ := hexSegments(walk.Bytes, walk.Records)
	if len(segs) != 2 || segs[1].Class != "" || segs[1].Hex != "05 FF 4C 00" {
		t.Errorf("segments = %+v", segs)
	}
}

// Bad or missing hex falls back to a plain view with one notice.
func TestPackets_HexFallbacks(t *testing.T) {
	const uuid = "fda50693-a4e2-4fb1-afcf-c6eb07647825"
	key := uuid + "_10065_26049"
	devs := &fakeDevicesStore{
		beacons: []store.Beacon{mustBeacon(uuid, 10065, 26049, "tag_test")},
		observations: []store.Observation{
			{ID: 1, ObservedAt: time.Now(), Kind: "ibeacon", Key: key, RawHex: "ZZ01"},
			{ID: 2, ObservedAt: time.Now(), Kind: "ibeacon", Key: key},
		},
	}
	s := newPhase3Server(t, devs, &fakeZonesStore{}, &fakeEngine{}, &fakeRemover{})
	rr := httptest.NewRecorder()
	s.Routes().ServeHTTP(rr, withAuth(httptest.NewRequest(http.MethodGet, "/admin/devices/ibeacon."+key+"/packets", nil)))
	body := rr.Body.String()
	for _, want := range []string{`<pre class="hex">ZZ01</pre>`, "hex decode", "raw hex not captured"} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q", want)
		}
	}
	if n := strings.Count(body, "raw hex not captured"); n != 1 {
		t.Errorf("missing-hex notice shown %d times, want 1", n)
	}
}
