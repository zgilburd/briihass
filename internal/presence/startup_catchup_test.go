package presence

import (
	"testing"
	"time"

	"briihass/internal/clock"
	"briihass/internal/config"
	"briihass/internal/ids"
)

var beaconC = ids.MustNewIBeaconKey("cccccccc-cccc-cccc-cccc-ccccccccccc3", 3, 3)

// bootPod simulates a pod restart: a previous engine had both beacons
// home in zone_a; a new engine is built the way main builds it (startup
// catch-up armed, rehydrated, ingest clock started).
func bootPod(t *testing.T, mode config.OutagePresenceState, catchupS int, prevOutage bool) (*Engine, *clock.Fake, <-chan PresenceEvent) {
	t.Helper()
	prev, clk, prevOut := outageEngine(t, mode, catchupS)
	if prevOutage {
		silence(prev, clk, prevOut, time.Minute)
	}
	snaps := prev.Snapshot().Beacons

	tun := baseTunables()
	tun.Defaults.OutagePresenceState = mode
	tun.Defaults.RestoreCatchupS = catchupS
	out := make(chan PresenceEvent, 64)
	e := NewEngine(twoBeaconTopology(t), tun, clk, out)
	e.BeginStartupCatchup()
	e.SetIngestFreezeAfter(testFreeze)
	e.SetIngestOutageAfter(testStale)
	e.RestoreState(snaps)
	e.StartIngestClock()
	return e, clk, out
}

// livePost is one /ingest POST with no tracked sightings (other devices).
func livePost(e *Engine) {
	e.NoteIngest()
	e.NoteIngestDone()
}

// The window opens at the first /ingest POST, not at StartIngestClock
// (listener bind): a pod gets traffic only once Ready, seconds later.
func TestStartupCatchup_WindowOpensAtFirstIngest(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 7, false)
	if !e.StartupCatchupActive() {
		t.Fatal("startup catch-up should be active after boot")
	}
	// Not Ready yet: 4s with no POST. Ticks and an HA-birth republish
	// publish nothing and don't start the clock.
	for i := 0; i < 4; i++ {
		clk.Advance(time.Second)
		e.Tick()
	}
	e.RepublishAll()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("published before the first POST: %+v", evs)
	}
	// First POST at t=4s (no tracked sightings): window runs 4s..11s.
	for i := 0; i < 7; i++ {
		livePost(e)
		e.Tick()
		if i == 3 {
			e.RepublishAll()
		}
		clk.Advance(time.Second)
	}
	// t = 11s, 7s after the first POST.
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("no beacon state may publish inside the window, got %+v", evs)
	}
	livePost(e)
	e.Tick()
	m := byBeacon(drain(out))
	for _, b := range []BeaconKey{beaconA, beaconB} {
		if len(m[b]) != 1 || m[b][0].State != "zone_a" || m[b][0].Outage != OutageNone {
			t.Errorf("%v at expiry = %+v, want one live zone_a publish", b, m[b])
		}
	}
	if e.StartupCatchupActive() {
		t.Error("window should be closed")
	}
	// Afterwards everything publishes normally (HA birth / reconnect).
	e.RepublishAll()
	if evs := drain(out); len(evs) != 2 {
		t.Errorf("RepublishAll after catch-up: want 2 events, got %+v", evs)
	}
}

func TestStartupCatchup_SightedBeaconPublishesImmediately(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 7, false)
	clk.Advance(500 * time.Millisecond)
	e.NoteIngest()
	e.Submit(sighting(-65, "aa:bb:cc:00:00:02", "AP-B", clk.Now())) // tag_one moved to zone_b
	e.NoteIngestDone()
	evs := drain(out)
	if len(evs) != 1 || evs[0].Beacon != beaconA || evs[0].State != "zone_b" {
		t.Fatalf("sighted beacon must publish at once during catch-up, got %+v", evs)
	}
	e.RepublishAll()
	if evs := drain(out); len(evs) != 1 || evs[0].Beacon != beaconA {
		t.Fatalf("RepublishAll during catch-up must cover only the sighted beacon, got %+v", evs)
	}

	for i := 0; i < 7; i++ {
		clk.Advance(time.Second)
		livePost(e)
		e.Tick()
	}
	evs = drain(out)
	if len(evs) != 1 || evs[0].Beacon != beaconB || evs[0].State != "zone_a" {
		t.Fatalf("expiry should release only the unsighted beacon, got %+v", evs)
	}
}

func TestStartupCatchup_ZeroDisables(t *testing.T) {
	e, _, out := bootPod(t, config.OutageAway, 0, false)
	if e.StartupCatchupActive() {
		t.Fatal("restore_catchup_s=0 must not hold anything")
	}
	e.RepublishAll()
	if evs := drain(out); len(evs) != 2 {
		t.Fatalf("want both beacons published at once, got %+v", evs)
	}
}

// Cap: no POST ever arrives. The hold lasts until the stale outage
// begins, then ends in that same Tick, so HA gets the operator-chosen
// outage state on time (not the restored zone, and not later).
func TestStartupCatchup_NoIngestClosesAtOutage(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 7, false)
	evs := silence(e, clk, out, testStale)
	if len(evs) != 0 || !e.StartupCatchupActive() {
		t.Fatalf("before the stale threshold: want no publishes and hold active, got %+v", evs)
	}
	evs = silence(e, clk, out, time.Second)
	if e.StartupCatchupActive() {
		t.Fatal("hold should end when the outage begins")
	}
	if len(evs) != 2 {
		t.Fatalf("want 2 publishes at outage entry, got %+v", evs)
	}
	for _, ev := range evs {
		if ev.Outage != OutageAway || ev.State != NotHome {
			t.Fatalf("released as %+v, want the away outage view", ev)
		}
	}
}

// Cap without outage handling: StartupFirstIngestMax after arming.
func TestStartupCatchup_NoIngestNoOutageHandlingClosesAtMax(t *testing.T) {
	prev, clk, _ := outageEngine(t, config.OutageAway, 7)
	snaps := prev.Snapshot().Beacons
	tun := baseTunables()
	tun.Defaults.RestoreCatchupS = 7
	out := make(chan PresenceEvent, 64)
	e := NewEngine(twoBeaconTopology(t), tun, clk, out)
	e.BeginStartupCatchup()
	e.RestoreState(snaps)
	e.StartIngestClock()
	clk.Advance(StartupFirstIngestMax - time.Second)
	e.Tick()
	if !e.StartupCatchupActive() || len(drain(out)) != 0 {
		t.Fatal("must still hold just before StartupFirstIngestMax")
	}
	clk.Advance(time.Second)
	e.Tick()
	if e.StartupCatchupActive() {
		t.Fatal("must close at StartupFirstIngestMax with no ingest")
	}
	if evs := drain(out); len(evs) != 2 {
		t.Fatalf("want both restored beacons released, got %+v", evs)
	}
}

// Booting into a persisted outage: no POST yet and the engine is already
// in the outage, so the hold ends on the first Tick and the outage view
// is published (matching what HA already retains); the outage catch-up
// then handles recovery as usual.
func TestStartupCatchup_RestoredOutageReleasedAsOutageView(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 7, true)
	e.RepublishAll()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("held before the first Tick, got %+v", evs)
	}
	evs := silence(e, clk, out, time.Second)
	if len(evs) != 2 || e.StartupCatchupActive() {
		t.Fatalf("want 2 releases on the first Tick, got %+v", evs)
	}
	for _, ev := range evs {
		if ev.Outage != OutageAway || ev.State != NotHome {
			t.Fatalf("restored-outage beacon released as %+v, want away outage view", ev)
		}
	}
}

// main starts engine.Run (Tick) before StartIngestClock; the hold must not
// close (or arm) until StartIngestClock, and the window then still waits
// for the first POST.
func TestStartupCatchup_TickBeforeStartIngestClockDoesNotClose(t *testing.T) {
	prev, clk, _ := outageEngine(t, config.OutageAway, 7)
	snaps := prev.Snapshot().Beacons
	tun := baseTunables()
	tun.Defaults.RestoreCatchupS = 7
	out := make(chan PresenceEvent, 64)
	e := NewEngine(twoBeaconTopology(t), tun, clk, out)
	e.BeginStartupCatchup()
	e.RestoreState(snaps)
	clk.Advance(2 * StartupFirstIngestMax) // long boot (Postgres retries)
	e.Tick()
	if !e.StartupCatchupActive() {
		t.Fatal("hold closed before StartIngestClock")
	}
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("published before StartIngestClock: %+v", evs)
	}
	e.StartIngestClock()
	clk.Advance(2 * time.Second)
	livePost(e) // first POST at +2s
	for i := 0; i < 6; i++ {
		clk.Advance(time.Second)
		livePost(e)
		e.Tick()
	}
	if !e.StartupCatchupActive() || len(drain(out)) != 0 {
		t.Fatal("window must run restore_catchup_s from the first POST")
	}
	clk.Advance(time.Second)
	livePost(e)
	e.Tick()
	if evs := drain(out); len(evs) != 2 {
		t.Fatalf("want both released 7s after the first POST, got %+v", evs)
	}
}

// restore_catchup_s is read live: an admin edit mid-window moves the close.
// A beacon promoted mid-window is held like the rest and released at close.
func TestStartupCatchup_LiveWindowEditAndPromotion(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 7, false)
	livePost(e) // first POST: window opens at t=0
	clk.Advance(time.Second)
	livePost(e)
	e.Tick()

	tun := baseTunables()
	tun.Defaults.OutagePresenceState = config.OutageAway
	tun.Defaults.RestoreCatchupS = 2
	e.ApplyTunables(tun)

	c, err := config.NewTrackedBeacon(beaconC, "tag_three")
	if err != nil {
		t.Fatal(err)
	}
	a, _ := config.NewTrackedBeacon(beaconA, "tag_one")
	b, _ := config.NewTrackedBeacon(beaconB, "tag_two")
	top, err := config.NewTopology(map[string]string{
		"aa:bb:cc:00:00:01": "zone_a", "aa:bb:cc:00:00:02": "zone_b",
	}, []config.TrackedBeacon{a, b, c})
	if err != nil {
		t.Fatal(err)
	}
	e.ApplyTopology(top)
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("held beacons published on edit/promotion: %+v", evs)
	}

	clk.Advance(time.Second) // t = 2s: the edited window closes
	livePost(e)
	e.Tick()
	m := byBeacon(drain(out))
	if len(m[beaconA]) != 1 || len(m[beaconB]) != 1 || len(m[beaconC]) != 1 {
		t.Fatalf("want A, B and promoted C released at the edited 2s close, got %+v", m)
	}
	if m[beaconC][0].State != NotHome {
		t.Errorf("never-seen promoted beacon released as %+v, want not_home", m[beaconC][0])
	}
	if e.StartupCatchupActive() {
		t.Error("window should be closed")
	}
}

// A long window (admin may set up to 600s) must not outlive an outage that
// starts after the first POST: the hold ends at outage entry, so HA gets
// the outage state on time.
func TestStartupCatchup_OutageAfterFirstPostEndsHold(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageAway, 120, false)
	clk.Advance(2 * time.Second)
	livePost(e) // first POST, then ingest dies
	evs := silence(e, clk, out, testStale)
	if len(evs) != 0 || !e.StartupCatchupActive() {
		t.Fatalf("before the stale threshold: want hold and no publishes, got %+v", evs)
	}
	evs = silence(e, clk, out, 2*time.Second)
	if e.StartupCatchupActive() {
		t.Fatal("hold must end when the outage begins, not at the 120s window")
	}
	if len(evs) != 2 {
		t.Fatalf("want 2 outage publishes, got %+v", evs)
	}
	for _, ev := range evs {
		if ev.Outage != OutageAway || ev.State != NotHome {
			t.Fatalf("released as %+v, want away outage view", ev)
		}
	}
}

// Restored outage with the first POST arriving before the first Tick: the
// POST ends the outage (opening both the outage catch-up and the startup
// window). Unsighted beacons publish nothing until the windows close, and
// end at live not_home.
func TestStartupCatchup_RestoredOutageFirstPostBeforeTick(t *testing.T) {
	e, clk, out := bootPod(t, config.OutageUnknown, 7, true)
	livePost(e) // before any Tick
	for i := 0; i < 6; i++ {
		clk.Advance(time.Second)
		livePost(e)
		e.Tick()
	}
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("published inside the windows: %+v", evs)
	}
	clk.Advance(time.Second)
	livePost(e)
	e.Tick()
	m := byBeacon(drain(out))
	for _, b := range []BeaconKey{beaconA, beaconB} {
		evs := m[b]
		if len(evs) == 0 {
			t.Fatalf("%v: nothing published at window close", b)
		}
		if last := evs[len(evs)-1]; last.State != NotHome || last.Outage != OutageNone {
			t.Errorf("%v final publish = %+v, want live not_home", b, last)
		}
	}
	if e.StartupCatchupActive() {
		t.Error("startup window should be closed")
	}
}
