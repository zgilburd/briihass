package presence

import (
	"testing"
	"time"
)

// Ingest-silence freeze: a broken ingest path must never
// produce decay-driven departures, and recovery must not mass-depart.

func TestIngestFreeze_NoDepartureWhileSilent(t *testing.T) {
	e, clk, out := newEngine(t, twoZoneTopology(), baseTunables())
	e.SetIngestFreezeAfter(5 * time.Second)

	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	drain(out) // arrival

	// Total silence well past sticky (120s) and t_away_max (30s).
	for i := 0; i < 300; i++ {
		clk.Advance(time.Second)
		e.Tick()
	}
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("frozen engine must not depart, got %+v", evs)
	}
	if !e.IngestFrozen() {
		t.Error("IngestFrozen = false after 300s of silence")
	}
}

func TestIngestFreeze_RecoveryResumesWithoutMassDeparture(t *testing.T) {
	e, clk, out := newEngine(t, twoZoneTopology(), baseTunables())
	e.SetIngestFreezeAfter(5 * time.Second)

	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	drain(out)

	clk.Advance(10 * time.Minute)
	e.Tick()
	// Ingest resumes (a POST carrying other adverts, not this beacon yet).
	e.NoteIngest()
	if e.IngestFrozen() {
		t.Fatal("still frozen right after NoteIngest")
	}
	e.Tick()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("recovery must resume from pre-silence state, got %+v", evs)
	}
	if z := e.Snapshot().Beacons[0].CurrentZone; z != "zone_a" {
		t.Errorf("zone = %q, want zone_a held across the silence", z)
	}
}

func TestIngestFreeze_GenuineDepartureStillHappensWithLiveIngest(t *testing.T) {
	e, clk, out := newEngine(t, twoZoneTopology(), baseTunables())
	e.SetIngestFreezeAfter(5 * time.Second)

	e.NoteIngest()
	e.Submit(sighting(-60, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
	drain(out)

	// Ingest keeps flowing (other devices) but this beacon is gone.
	var evs []PresenceEvent
	for i := 0; i < 300; i++ {
		clk.Advance(time.Second)
		e.NoteIngest()
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	if len(evs) != 1 || evs[0].State != NotHome {
		t.Fatalf("want exactly one not_home departure with live ingest, got %+v", evs)
	}
}

func TestIngestFreeze_DisabledByDefault(t *testing.T) {
	e, clk, _ := newEngine(t, twoZoneTopology(), baseTunables())
	clk.Advance(time.Hour)
	if e.IngestFrozen() {
		t.Error("freeze must be off until SetIngestFreezeAfter")
	}
}

// TestIngestFreeze_NoPhantomArrivalAfterPreFreezeDeparture is the review
// regression for #32: a beacon that genuinely departs inside the
// pre-freeze window (ingest just went silent, Tick still running) must
// not be resurrected when ingest resumes. Shifting the clocks by the
// WHOLE gap undid that real decay and re-emitted an arrival with no new
// sighting; the shift must be gap - freezeAfter.
func TestIngestFreeze_NoPhantomArrivalAfterPreFreezeDeparture(t *testing.T) {
	const freeze = 5 * time.Second

	// run drives: beacon present (with live ingest) for 200 s, past the
	// 120 s sticky window; then live ingest WITHOUT the beacon for
	// liveAbsent; then total silence. Returns the engine, clock, and the
	// seconds-after-last-sighting at which not_home fired (0 = never).
	run := func(liveAbsent int, silence int) (*Engine, func(), <-chan PresenceEvent, int) {
		e, clk, out := newEngine(t, twoZoneTopology(), baseTunables())
		e.SetIngestFreezeAfter(freeze)
		for i := 0; i < 200; i++ {
			e.NoteIngest()
			e.Submit(sighting(-80, "aa:bb:cc:00:00:01", "AP-A", clk.Now()))
			clk.Advance(time.Second)
			e.Tick()
		}
		drain(out)
		departedAt := 0
		for s := 1; s <= liveAbsent+silence; s++ {
			if s <= liveAbsent {
				e.NoteIngest()
			}
			clk.Advance(time.Second)
			e.Tick()
			for _, ev := range drain(out) {
				if ev.State == NotHome && departedAt == 0 {
					departedAt = s
				}
			}
		}
		resume := func() {
			clk.Advance(10 * time.Minute)
			e.Tick()
			e.NoteIngest()
			e.Tick()
		}
		return e, resume, out, departedAt
	}

	// Calibrate: with ingest live throughout, when does it depart?
	_, _, _, liveDepart := run(300, 0)
	if liveDepart < 3 {
		t.Fatalf("calibration: departure at %ds, need >= 3 to place it inside the pre-freeze window", liveDepart)
	}

	// Stop ingest 2 s before that, so the departure lands in the 5 s
	// pre-freeze window.
	e, resume, out, depart := run(liveDepart-2, 30)
	if depart == 0 {
		t.Fatalf("departure should still fire inside the pre-freeze window")
	}
	resume()
	if evs := drain(out); len(evs) != 0 {
		t.Fatalf("phantom event after resume (no new sighting): %+v", evs)
	}
	if z := e.Snapshot().Beacons[0].CurrentZone; z != "" {
		t.Errorf("zone = %q after resume, want not_home", z)
	}
}

func TestStartIngestClock_DoesNotShiftRestoredSticky(t *testing.T) {
	e, clk, out := newEngine(t, twoZoneTopology(), baseTunables())
	e.SetIngestFreezeAfter(5 * time.Second)
	e.RestoreState([]BeaconSnapshot{{Beacon: beaconA, CurrentZone: "zone_a", CurrentAP: "aa:bb:cc:00:00:01"}})

	clk.Advance(20 * time.Second) // slow boot before the listener binds
	e.StartIngestClock()
	e.NoteIngest() // first POST: must not shift anything

	// With live ingest, the sticky window (120 s from restore) must
	// expire on schedule, i.e. boot time was not counted as silence.
	var evs []PresenceEvent
	for i := 0; i < 101; i++ { // through 121 s after restore
		clk.Advance(time.Second)
		e.NoteIngest()
		e.Tick()
		evs = append(evs, drain(out)...)
	}
	if len(evs) != 1 || evs[0].State != NotHome {
		t.Fatalf("restored sticky must expire 120 s after restore, got %+v", evs)
	}
}
