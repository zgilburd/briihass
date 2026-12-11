package presence

import (
	"testing"
	"time"

	"briihass/internal/config"
)

func TestIngestHealth_ThroughOutageAndCatchup(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 5)

	h := e.IngestHealth()
	if h.Frozen || h.Outage || h.Catchup || h.SinceLastPOST != 0 {
		t.Fatalf("receiving: got %+v", h)
	}
	if h.CatchupWindow != 5*time.Second {
		t.Errorf("CatchupWindow = %v, want 5s", h.CatchupWindow)
	}
	if h.FreezeAfter != testFreeze || h.OutageAfter != testStale {
		t.Errorf("thresholds = %v / %v", h.FreezeAfter, h.OutageAfter)
	}

	silence(e, clk, out, testFreeze+time.Second)
	h = e.IngestHealth()
	if !h.Frozen || h.Outage {
		t.Fatalf("frozen, not yet stale: got %+v", h)
	}
	if h.SinceLastPOST != testFreeze+time.Second {
		t.Errorf("SinceLastPOST = %v", h.SinceLastPOST)
	}

	silence(e, clk, out, testStale)
	if h = e.IngestHealth(); !h.Outage || !h.Frozen {
		t.Fatalf("stale: got %+v", h)
	}

	// Recovery opens the catch-up window.
	e.NoteIngest()
	e.NoteIngestDone()
	h = e.IngestHealth()
	if h.Outage || !h.Catchup || h.CatchupLeft != 5*time.Second || h.SinceLastPOST != 0 {
		t.Fatalf("catch-up start: got %+v", h)
	}
	clk.Advance(2 * time.Second)
	if h = e.IngestHealth(); h.CatchupLeft != 3*time.Second {
		t.Errorf("CatchupLeft after 2s = %v, want 3s", h.CatchupLeft)
	}
}

func TestIngestHealth_CatchupLeftZeroWhileFrozen(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 20)
	silence(e, clk, out, testStale+2*time.Second)
	e.NoteIngest()
	e.NoteIngestDone()
	silence(e, clk, out, testFreeze+time.Second) // frozen again mid-catch-up
	if h := e.IngestHealth(); !h.Catchup || !h.Frozen || h.CatchupLeft != 0 {
		t.Fatalf("frozen mid-catch-up: got %+v", h)
	}
}

func TestIngestHealth_StartupWindow(t *testing.T) {
	tun := baseTunables()
	tun.Defaults.RestoreCatchupS = 5
	e, clk, _ := newEngine(t, twoBeaconTopology(t), tun)
	e.BeginStartupCatchup()
	e.StartIngestClock()
	if h := e.IngestHealth(); !h.StartupCatchup || !h.StartupWaiting || h.ReceivedSinceStart {
		t.Fatalf("before first POST: got %+v", h)
	}
	e.NoteIngest()
	if !e.IngestHealth().ReceivedSinceStart {
		t.Fatal("ReceivedSinceStart must be set by the first POST")
	}
	clk.Advance(2 * time.Second)
	if h := e.IngestHealth(); h.StartupWaiting || h.StartupLeft != 3*time.Second {
		t.Fatalf("after first POST: got %+v", h)
	}
}

// While ingest is frozen the snapshot is evaluated where the engine's
// clocks stopped: no on-screen decay the engine will never apply.
func TestSnapshot_FrozenStopsDecayAtFreeze(t *testing.T) {
	e, clk, out := outageEngine(t, config.OutageAway, 5)
	silence(e, clk, out, testFreeze)
	atFreeze := e.Snapshot()
	silence(e, clk, out, 41*time.Second) // deep into the outage
	later := e.Snapshot()
	if !later.AsOf.After(atFreeze.AsOf) {
		t.Fatal("AsOf must keep moving")
	}
	if !later.EvalAt.Equal(atFreeze.AsOf) {
		t.Errorf("EvalAt = %v, want the freeze start %v", later.EvalAt, atFreeze.AsOf)
	}
	for i := range later.Beacons {
		for j, ap := range later.Beacons[i].APs {
			was := findAP(atFreeze, later.Beacons[i].Beacon, ap.Mac)
			if ap.EffectiveRSSI != was.EffectiveRSSI || ap.InPresence != was.InPresence {
				t.Errorf("beacon %d AP %d decayed while frozen: %+v, was %+v", i, j, ap, was)
			}
			if ap.Zone != "zone_a" {
				t.Errorf("AP zone = %q, want zone_a", ap.Zone)
			}
		}
	}
}

func findAP(s EngineSnapshot, b BeaconKey, mac string) APSnapshot {
	for _, bs := range s.Beacons {
		if bs.Beacon == b {
			for _, ap := range bs.APs {
				if ap.Mac == mac {
					return ap
				}
			}
		}
	}
	return APSnapshot{}
}
