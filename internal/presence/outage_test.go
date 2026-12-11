package presence

import (
	"testing"
	"time"

	"briihass/internal/clock"
	"briihass/internal/config"
	"briihass/internal/ids"
)

// Whole-bridge ingest outage + restoration catch-up (ADR-0006 "outage
// presence state" addendum).

var beaconB = ids.MustNewIBeaconKey("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb2", 2, 2)

// twoBeaconTopology: two tracked beacons, two zones.
func twoBeaconTopology(t *testing.T) *config.Topology {
	t.Helper()
	a, err := config.NewTrackedBeacon(beaconA, "tag_one")
	if err != nil {
		t.Fatal(err)
	}
	b, err := config.NewTrackedBeacon(beaconB, "tag_two")
	if err != nil {
		t.Fatal(err)
	}
	top, err := config.NewTopology(map[string]string{
		"aa:bb:cc:00:00:01": "zone_a",
		"aa:bb:cc:00:00:02": "zone_b",
	}, []config.TrackedBeacon{a, b})
	if err != nil {
		t.Fatal(err)
	}
	return top
}

const (
	testFreeze = 5 * time.Second
	testStale  = 30 * time.Second
)

// outageEngine: both beacons home in zone_a, freeze + outage wired, mode
// and catch-up as given. Arrival events are drained.
func outageEngine(t *testing.T, mode config.OutagePresenceState, catchupS int) (*Engine, *clock.Fake, <-chan PresenceEvent) {
	t.Helper()
	tun := baseTunables()
	tun.Defaults.OutagePresenceState = mode
	tun.Defaults.RestoreCatchupS = catchupS
	e, clk, out := newEngine(t, twoBeaconTopology(t), tun)
	e.SetIngestFreezeAfter(testFreeze)
	e.SetIngestOutageAfter(testStale)
	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	sb := sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now())
	sb.Beacon, sb.BeaconName = beaconB, "tag_two"
	batt := 3000
	sb.BatteryMV = &batt
	e.Submit(sb)
	e.NoteIngestDone()
	if evs := drain(out); len(evs) != 2 {
		t.Fatalf("setup: want 2 arrivals, got %+v", evs)
	}
	return e, clk, out
}

// silence advances the clock one second at a time with Tick and no
// ingest, collecting events.
func silence(e *Engine, clk *clock.Fake, out <-chan PresenceEvent, d time.Duration) []PresenceEvent {
	var evs []PresenceEvent
	for el := time.Duration(0); el < d; el += time.Second {
		clk.Advance(time.Second)
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	return evs
}

func byBeacon(evs []PresenceEvent) map[BeaconKey][]PresenceEvent {
	m := map[BeaconKey][]PresenceEvent{}
	for _, ev := range evs {
		m[ev.Beacon] = append(m[ev.Beacon], ev)
	}
	return m
}

func TestOutage_EnterPublishesModeRepresentation(t *testing.T) {
	cases := []struct {
		mode config.OutagePresenceState
		want OutageView // OutageNone = nothing published
	}{
		{"", OutageAway}, // unset = default away
		{config.OutageAway, OutageAway},
		{config.OutageUnknown, OutageUnknown},
		{config.OutageUnavailable, OutageUnknown},
		{config.OutageHold, OutageNone},
	}
	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			e, clk, out := outageEngine(t, tc.mode, 5)
			// Under the stale threshold: frozen, nothing published.
			if evs := silence(e, clk, out, testStale); len(evs) != 0 {
				t.Fatalf("nothing may publish before stale, got %+v", evs)
			}
			evs := silence(e, clk, out, 2*time.Second)
			if tc.want == OutageNone {
				if len(evs) != 0 {
					t.Fatalf("hold must publish nothing, got %+v", evs)
				}
			} else {
				if len(evs) != 2 {
					t.Fatalf("want one outage event per beacon, got %+v", evs)
				}
				for _, ev := range evs {
					if ev.Outage != tc.want || ev.State != NotHome || ev.APMac != "" {
						t.Errorf("outage event = %+v, want view %v", ev, tc.want)
					}
				}
				// Telemetry is still carried (discovery shape) on tag_two.
				if bb := byBeacon(evs)[beaconB]; bb[0].BatteryMV == nil {
					t.Error("outage event dropped BatteryMV (needed to keep the voltage component declared)")
				}
			}
			if o, _ := e.OutageStatus(); !o {
				t.Error("OutageStatus outage = false after stale")
			}
			// Long outage: still nothing further, no decay departures.
			if evs := silence(e, clk, out, 10*time.Minute); len(evs) != 0 {
				t.Fatalf("no further events during the outage, got %+v", evs)
			}
			// The telemetry pump re-asserts the outage representation.
			e.RepublishAll()
			for _, ev := range drain(out) {
				if ev.Outage != tc.want {
					t.Errorf("RepublishAll during outage = %+v, want view %v", ev, tc.want)
				}
				if tc.want == OutageNone && ev.State != "zone_a" {
					t.Errorf("hold: RepublishAll must keep last state, got %q", ev.State)
				}
			}
		})
	}
}

func TestOutage_CatchupSightedPublishesImmediatelyUnsightedForcedAway(t *testing.T) {
	for _, mode := range config.OutagePresenceStates() {
		t.Run(string(mode), func(t *testing.T) {
			e, clk, out := outageEngine(t, mode, 5)
			silence(e, clk, out, 5*time.Minute)

			// Recovery POST sights tag_one only, at the OTHER zone's AP.
			e.NoteIngest()
			e.Submit(sighting(-65, "aa:bb:cc:00:00:02", "AP-B", clk.Now()))
			e.NoteIngestDone()
			evs := drain(out)
			if len(evs) != 1 || evs[0].Beacon != beaconA || evs[0].Outage != OutageNone ||
				evs[0].State != "zone_b" || !evs[0].StickyActive {
				t.Fatalf("sighted beacon must publish its true (fresh-arrival) state now, got %+v", evs)
			}
			if _, c := e.OutageStatus(); !c {
				t.Fatal("catch-up window should be open")
			}

			// During the window the unsighted beacon keeps the outage state.
			for i := 0; i < 4; i++ {
				clk.Advance(time.Second)
				e.NoteIngest()
				e.Tick()
				e.NoteIngestDone()
			}
			if evs := drain(out); len(evs) != 0 {
				t.Fatalf("no events inside the window, got %+v", evs)
			}
			e.RepublishAll()
			rep := byBeacon(drain(out))
			wantView := OutageUnknown
			switch mode {
			case config.OutageAway:
				wantView = OutageAway
			case config.OutageHold:
				wantView = OutageNone
			}
			if got := rep[beaconB][0]; got.Outage != wantView {
				t.Errorf("unsighted beacon during catch-up = %+v, want view %v", got, wantView)
			}
			if mode == config.OutageHold && rep[beaconB][0].State != "zone_a" {
				t.Errorf("hold: unsighted keeps last state, got %q", rep[beaconB][0].State)
			}
			if got := rep[beaconA][0]; got.Outage != OutageNone || got.State != "zone_b" {
				t.Errorf("sighted beacon republish = %+v", got)
			}

			// Window ends: unsighted forced straight to live not_home.
			clk.Advance(time.Second)
			e.Tick()
			evs = drain(out)
			if len(evs) != 1 || evs[0].Beacon != beaconB || evs[0].State != NotHome || evs[0].Outage != OutageNone {
				t.Fatalf("want tag_two forced to live not_home at window end, got %+v", evs)
			}
			if evs[0].BatteryMV == nil {
				t.Error("forced not_home dropped the last known battery")
			}
			if _, c := e.OutageStatus(); c {
				t.Error("catch-up still open after window")
			}
			// Frozen pre-outage RF state must not resurrect it.
			for i := 0; i < 60; i++ {
				clk.Advance(time.Second)
				e.NoteIngest()
				e.Tick()
			}
			for _, ev := range drain(out) {
				if ev.Beacon == beaconB {
					t.Fatalf("forced-away beacon must stay away without a sighting, got %+v", ev)
				}
			}
		})
	}
}

func TestOutage_CatchupZeroForcesAwayAfterRecoveringPost(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageHold, 0)
	silence(e, clk, out, time.Minute)

	e.NoteIngest()
	// A Tick landing between the recovering POST's NoteIngest and its
	// sightings must not force tag_one away (it is in this very POST).
	e.Tick()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("window 0 must not close before the recovering POST is done, got %+v", evs)
	}
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	e.NoteIngestDone()
	m := byBeacon(drain(out))
	if a := m[beaconA]; len(a) != 1 || a[0].State != "zone_a" {
		t.Errorf("tag_one: want home in zone_a, got %+v", a)
	}
	if b := m[beaconB]; len(b) != 1 || b[0].State != NotHome || b[0].Outage != OutageNone {
		t.Errorf("tag_two: want immediate not_home, got %+v", b)
	}
}

func TestOutage_UnarmedWindowStillCloses(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 2)
	silence(e, clk, out, time.Minute)
	drain(out)
	e.NoteIngest() // NoteIngestDone never called
	var evs []PresenceEvent
	for i := 0; i < 2+int(catchupArmGrace/time.Second)+1; i++ {
		clk.Advance(time.Second)
		e.NoteIngest()
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	if len(evs) != 2 {
		t.Fatalf("want both beacons forced away after the arm grace, got %+v", evs)
	}
}

// Gaps under the stale threshold keep #32's exact freeze/resume behavior:
// no outage, no catch-up, no reset.
func TestOutage_ShortGapUnchanged(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 5)
	if evs := silence(e, clk, out, 20*time.Second); len(evs) != 0 {
		t.Fatalf("short gap published %+v", evs)
	}
	e.NoteIngest()
	e.NoteIngestDone()
	if o, c := e.OutageStatus(); o || c {
		t.Fatalf("short gap entered outage=%v catchup=%v", o, c)
	}
	e.Tick()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("short gap recovery must resume silently, got %+v", evs)
	}
	for _, b := range e.Snapshot().Beacons {
		if b.CurrentZone != "zone_a" || len(b.APs) == 0 {
			t.Errorf("%s: frozen state not kept: %+v", b.Name, b)
		}
	}
}

func TestOutage_DisabledWithoutSetIngestOutageAfter(t *testing.T) {
	e, clk, out := newEngine(t, twoBeaconTopology(t), baseTunables())
	e.SetIngestFreezeAfter(testFreeze)
	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	drain(out)
	if evs := silence(e, clk, out, 10*time.Minute); len(evs) != 0 {
		t.Fatalf("outage handling must be opt-in, got %+v", evs)
	}
}

// Changing the mode mid-outage re-publishes held beacons in the new
// representation (hold restores the frozen live state).
func TestOutage_LiveModeChange(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 5)
	silence(e, clk, out, time.Minute)

	tun := baseTunables()
	tun.Defaults.OutagePresenceState = config.OutageUnknown
	tun.Defaults.RestoreCatchupS = 5
	e.ApplyTunables(tun)
	evs := drain(out)
	if len(evs) != 2 || evs[0].Outage != OutageUnknown || evs[1].Outage != OutageUnknown {
		t.Fatalf("switch to unknown: got %+v", evs)
	}

	hold := baseTunables()
	hold.Defaults.OutagePresenceState = config.OutageHold
	hold.Defaults.RestoreCatchupS = 5
	e.ApplyTunables(hold)
	evs = drain(out)
	if len(evs) != 2 || evs[0].Outage != OutageNone || evs[0].State != "zone_a" {
		t.Fatalf("switch to hold must restore the frozen state, got %+v", evs)
	}

	// Same mode re-applied: no churn.
	e.ApplyTunables(hold)
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("unchanged mode re-published %+v", evs)
	}
}

// A sighting that doesn't resolve the beacon present (below the presence
// floor, or from an AP with no zone) publishes nothing: the beacon stays
// held, and only the window closing forces not_home. Releasing it early
// would flap not_home -> home when a closer AP's POST lands a moment later.
func TestOutage_UnresolvedSightingStaysHeld(t *testing.T) {
	for _, mode := range []config.OutagePresenceState{config.OutageUnknown, config.OutageHold} {
		t.Run(string(mode), func(t *testing.T) {
			e, clk, out := outageEngine(t, mode, 30)
			silence(e, clk, out, time.Minute)
			drain(out)
			e.NoteIngest()
			e.Submit(sighting(-110, "aa:bb:cc:00:00:01", "AP-A", clk.Now())) // below floor
			e.Submit(sighting(-60, "aa:bb:cc:00:00:99", "AP-X", clk.Now()))  // unmapped AP
			e.NoteIngestDone()
			if evs := drain(out); len(evs) != 0 {
				t.Fatalf("unresolved sighting must publish nothing, got %+v", evs)
			}
			e.RepublishAll()
			for _, ev := range byBeacon(drain(out))[beaconA] {
				if mode == config.OutageHold && (ev.State != "zone_a" || ev.Outage != OutageNone) {
					t.Errorf("hold: held+re-sighted beacon must keep its frozen zone, got %+v", ev)
				}
				if mode == config.OutageUnknown && ev.Outage != OutageUnknown {
					t.Errorf("unknown: held beacon must keep the outage view, got %+v", ev)
				}
			}
			snap := snapshotFor(e, beaconA)
			if !snap.OutageHeld || snap.CurrentZone != "zone_a" {
				t.Errorf("snapshot must report held with the frozen zone, got %+v", snap)
			}
			// Window end, still unresolved: forced not_home.
			var evs []PresenceEvent
			for i := 0; i < 31; i++ {
				clk.Advance(time.Second)
				e.NoteIngest()
				e.Tick()
				e.NoteIngestDone()
				evs = append(evs, drain(out)...)
			}
			a := byBeacon(evs)[beaconA]
			if len(a) != 1 || a[0].State != NotHome || a[0].Outage != OutageNone {
				t.Fatalf("want one forced not_home at window end, got %+v", a)
			}
		})
	}
}

// Review repro: partial multi-AP recovery. Each POST is one gateway; the
// far AP posts first with a weak sighting, the near AP a few seconds
// later. No not_home may be published in between (hold mode would show
// home -> not_home -> home).
func TestOutage_PartialMultiAPRecoveryNoFlap(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageHold, 5)
	silence(e, clk, out, time.Minute)
	drain(out)

	// t+0: AP-B's POST — tag_one heard faintly (below floor), tag_two absent.
	e.NoteIngest()
	e.Submit(sighting(-110, "aa:bb:cc:00:00:02", "AP-B", clk.Now()))
	e.NoteIngestDone()
	// t+3: AP-A's POST — tag_one strong.
	var evs []PresenceEvent
	for i := 0; i < 3; i++ {
		clk.Advance(time.Second)
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	e.NoteIngestDone()
	evs = append(evs, drain(out)...)
	a := byBeacon(evs)[beaconA]
	if len(a) != 1 || a[0].State != "zone_a" {
		t.Fatalf("tag_one: want exactly one home(zone_a) event, no not_home first; got %+v", a)
	}
	if b := byBeacon(evs)[beaconB]; len(b) != 0 {
		t.Fatalf("tag_two must stay held inside the window, got %+v", b)
	}
}

// Must-fix 3: the catch-up window never closes while ingest is frozen,
// and the frozen part of a gap doesn't count toward it.
func TestOutage_CatchupDoesNotCloseWhileFrozen(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageHold, 10)
	silence(e, clk, out, time.Minute)
	drain(out)
	e.NoteIngest() // one recovering POST, then silence again
	e.NoteIngestDone()
	if evs := silence(e, clk, out, 25*time.Second); len(evs) != 0 {
		t.Fatalf("frozen gap must not force not_home, got %+v", evs)
	}
	if _, c := e.OutageStatus(); !c {
		t.Fatal("catch-up closed during a frozen gap")
	}
	// Ingest resumes: 5 s of live window elapsed before the freeze, the
	// frozen part (20 s) is excluded, so ~5 s remain.
	e.NoteIngest()
	e.NoteIngestDone()
	e.Tick()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("window must not close right after resume, got %+v", evs)
	}
	var evs []PresenceEvent
	for i := 0; i < 6; i++ {
		clk.Advance(time.Second)
		e.NoteIngest()
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	if len(evs) != 2 {
		t.Fatalf("want both beacons forced away once the live window ends, got %+v", evs)
	}
}

// Must-fix 1: a restart mid-outage restores the held state, so the new
// pod never republishes the frozen pre-outage zone (a false not_home ->
// home edge under away mode).
func TestOutage_RestartMidOutageRestoresHeld(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 5)
	silence(e, clk, out, time.Minute)
	drain(out)
	snap := e.Snapshot()
	for _, b := range snap.Beacons {
		if !b.OutageHeld {
			t.Fatalf("%s not reported held in snapshot", b.Name)
		}
	}

	// New pod: same topology + tunables, rehydrated from the snapshot.
	tun := baseTunables()
	tun.Defaults.OutagePresenceState = config.OutageAway
	tun.Defaults.RestoreCatchupS = 5
	out2 := make(chan PresenceEvent, 32)
	e2 := NewEngine(twoBeaconTopology(t), tun, clk, out2)
	e2.SetIngestFreezeAfter(testFreeze)
	e2.SetIngestOutageAfter(testStale)
	e2.RestoreState(snap.Beacons)
	e2.StartIngestClock()

	e2.RepublishAll() // telemetry pump / HA birth on the new pod
	for _, ev := range drain(out2) {
		if ev.Outage != OutageAway || ev.State != NotHome {
			t.Fatalf("restarted pod republished %+v, want the away outage state", ev)
		}
	}
	if o, _ := e2.OutageStatus(); !o {
		t.Fatal("restored held beacons must leave the engine in the outage")
	}
	// Recovery releases sighted beacons and forces the rest away.
	e2.NoteIngest()
	e2.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	e2.NoteIngestDone()
	if a := drain(out2); len(a) != 1 || a[0].Beacon != beaconA || a[0].State != "zone_a" {
		t.Fatalf("sighted beacon after restart: got %+v", a)
	}
	var evs []PresenceEvent
	for i := 0; i < 6; i++ {
		clk.Advance(time.Second)
		e2.NoteIngest()
		e2.Tick()
		evs = append(evs, drain(out2)...)
	}
	if b := byBeacon(evs)[beaconB]; len(b) != 1 || b[0].State != NotHome || b[0].Outage != OutageNone {
		t.Fatalf("unsighted beacon after restart: got %+v", b)
	}
}

// Nit: a beacon promoted mid-outage is held like the rest.
func TestOutage_PromotedDuringOutageIsHeld(t *testing.T) {
	tun := baseTunables()
	tun.Defaults.OutagePresenceState = config.OutageUnknown
	tun.Defaults.RestoreCatchupS = 5
	e, clk, out := newEngine(t, twoZoneTopology(), tun)
	e.SetIngestFreezeAfter(testFreeze)
	e.SetIngestOutageAfter(testStale)
	silence(e, clk, out, time.Minute)
	drain(out)
	e.ApplyTopology(twoBeaconTopology(t)) // promote tag_two
	drain(out)
	e.RepublishAll()
	if b := byBeacon(drain(out))[beaconB]; len(b) != 1 || b[0].Outage != OutageUnknown {
		t.Fatalf("promoted-during-outage beacon must show the outage state, got %+v", b)
	}
}

func snapshotFor(e *Engine, b BeaconKey) BeaconSnapshot {
	for _, s := range e.Snapshot().Beacons {
		if s.Beacon == b {
			return s
		}
	}
	return BeaconSnapshot{}
}

// Going stale again mid-catch-up re-holds every beacon.
func TestOutage_RestaleDuringCatchup(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 60)
	silence(e, clk, out, time.Minute)
	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	e.NoteIngestDone()
	drain(out)
	evs := silence(e, clk, out, testStale+2*time.Second)
	if len(evs) != 2 {
		t.Fatalf("re-stale must re-publish the outage state for both beacons, got %+v", evs)
	}
	if o, c := e.OutageStatus(); !o || c {
		t.Errorf("want outage=true catchup=false, got %v %v", o, c)
	}
}

// Review pass 2: hold mode, recover, weak sighting (RF reset, unresolved),
// re-stale before the window closes. The frozen zone must survive: no
// not_home from RepublishAll, and the snapshot stays (zone_a, held).
func TestOutage_RestaleAfterUnresolvedSightingKeepsFrozenZone(t *testing.T) {
	for _, mode := range []config.OutagePresenceState{config.OutageHold, config.OutageUnknown} {
		t.Run(string(mode), func(t *testing.T) {
			e, clk, out := outageEngine(t, mode, 60)
			silence(e, clk, out, time.Minute)
			e.NoteIngest()
			e.Submit(sighting(-110, "aa:bb:cc:00:00:01", "AP-A", clk.Now())) // weak: RF reset, stays held
			e.NoteIngestDone()
			drain(out)
			silence(e, clk, out, testStale+2*time.Second) // re-stale mid-window
			if o, _ := e.OutageStatus(); !o {
				t.Fatal("not back in the outage")
			}
			e.RepublishAll()
			for _, ev := range byBeacon(drain(out))[beaconA] {
				if mode == config.OutageHold && (ev.State != "zone_a" || ev.Outage != OutageNone) {
					t.Errorf("hold: re-stale published %+v, want frozen zone_a", ev)
				}
				if mode == config.OutageUnknown && ev.Outage != OutageUnknown {
					t.Errorf("unknown: re-stale published %+v", ev)
				}
			}
			if s := snapshotFor(e, beaconA); s.CurrentZone != "zone_a" || !s.OutageHeld {
				t.Errorf("snapshot = %+v, want zone_a + held", s)
			}
			// A second recovery's first sighting must again resolve cleanly.
			e.NoteIngest()
			e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
			e.NoteIngestDone()
			if a := byBeacon(drain(out))[beaconA]; len(a) != 1 || a[0].State != "zone_a" {
				t.Errorf("second recovery: got %+v", a)
			}
		})
	}
}

// Review pass 2 nit: booting into a restored outage holds a beacon that
// has no persisted row (tracked after the last flush).
func TestOutage_RestoreHoldsBeaconWithoutRow(t *testing.T) {
	tun := baseTunables()
	tun.Defaults.OutagePresenceState = config.OutageUnknown
	e, _, out := newEngine(t, twoBeaconTopology(t), tun)
	e.RestoreState([]BeaconSnapshot{{Beacon: beaconA, CurrentZone: "zone_a", OutageHeld: true}})
	e.RepublishAll()
	for _, ev := range drain(out) {
		if ev.Outage != OutageUnknown {
			t.Errorf("%s: want outage view after restored outage, got %+v", ev.BeaconName, ev)
		}
	}
	// Without a restored outage, an un-persisted beacon is NOT held.
	e2, _, out2 := newEngine(t, twoBeaconTopology(t), tun)
	e2.RestoreState([]BeaconSnapshot{{Beacon: beaconA, CurrentZone: "zone_a"}})
	e2.RepublishAll()
	for _, ev := range drain(out2) {
		if ev.Outage != OutageNone {
			t.Errorf("no restored outage: %s must not be held, got %+v", ev.BeaconName, ev)
		}
	}
}
