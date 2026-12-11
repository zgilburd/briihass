package watchdog

import (
	"context"
	"sync"
	"testing"
	"time"

	"briihass/internal/clock"
)

func newTestWD(clk *clock.Fake, onChange func(Health)) *Watchdog {
	if onChange == nil {
		onChange = func(Health) {}
	}
	return New(Options{StaleAfter: 30 * time.Second, Clock: clk, OnChange: onChange})
}

func TestWatchdog_StartsHealthyWithBootGrace(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	w := newTestWD(clk, nil)
	if h, changed := w.Check(); !h.OK || changed {
		t.Fatalf("at boot: %+v changed=%v, want OK", h, changed)
	}
	clk.Advance(29 * time.Second)
	if h, _ := w.Check(); !h.OK {
		t.Fatal("stale inside the boot grace window")
	}
	clk.Advance(2 * time.Second)
	if h, changed := w.Check(); h.OK || !changed {
		t.Fatalf("31s with no ingest since boot: %+v changed=%v, want stale edge", h, changed)
	}
}

func TestWatchdog_StaleAfterSilenceThenRecoversOnFirstIngest(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	w := newTestWD(clk, nil)
	w.NoteIngest()

	clk.Advance(30 * time.Second)
	if h, _ := w.Check(); !h.OK {
		t.Fatal("exactly at threshold must still be OK")
	}
	clk.Advance(time.Second)
	h, changed := w.Check()
	if h.OK || !changed {
		t.Fatalf("want fresh->stale edge, got %+v changed=%v", h, changed)
	}
	if _, changed := w.Check(); changed {
		t.Error("second Check while stale must not report another edge")
	}

	w.NoteIngest()
	if h := w.Health(); !h.OK || !h.LastIngest.Equal(clk.Now()) {
		t.Fatalf("first ingest after a stall must flip healthy at once, got %+v", h)
	}
}

func TestWatchdog_HeartbeatDoesNotCountAsFresh(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	w := newTestWD(clk, nil)
	w.NoteIngest()
	clk.Advance(31 * time.Second)
	w.NoteHeartbeat()
	h, _ := w.Check()
	if h.OK {
		t.Fatal("heartbeat alone must not keep ingest fresh")
	}
	if !h.LastHeartbeat.Equal(clk.Now()) {
		t.Errorf("LastHeartbeat = %v, want %v", h.LastHeartbeat, clk.Now())
	}
}

// TestWatchdog_RunPublishesRecoveryImmediately drives Run with real
// tickers but a fake clock: the recovery publish must come from the
// NoteIngest signal, not wait for a check tick.
func TestWatchdog_RunPublishesRecoveryImmediately(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	var mu sync.Mutex
	var got []Health
	w := New(Options{
		StaleAfter:     30 * time.Second,
		CheckEvery:     time.Hour, // never fires during the test
		RepublishEvery: time.Hour,
		Clock:          clk,
		OnChange: func(h Health) {
			mu.Lock()
			got = append(got, h)
			mu.Unlock()
		},
	})
	// Force stale before Run so the initial publish is the stale state.
	clk.Advance(31 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)

	waitLen := func(n int) bool {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			l := len(got)
			mu.Unlock()
			if l >= n {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}
	if !waitLen(1) {
		t.Fatal("no initial publish")
	}
	w.NoteIngest()
	if !waitLen(2) {
		t.Fatal("recovery not published promptly")
	}
	mu.Lock()
	defer mu.Unlock()
	if got[0].OK || !got[1].OK {
		t.Fatalf("publishes = %+v, want [stale, healthy]", got)
	}
}

func TestWatchdog_ZeroStaleAfterDisables(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	w := New(Options{StaleAfter: 0, Clock: clk, OnChange: func(Health) {}})
	clk.Advance(24 * time.Hour)
	if h, changed := w.Check(); !h.OK || changed {
		t.Fatalf("StaleAfter=0 must never go stale, got %+v changed=%v", h, changed)
	}
}

func TestWatchdog_StartReseedsBootGrace(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	w := newTestWD(clk, nil)
	clk.Advance(25 * time.Second) // slow boot
	w.Start()
	clk.Advance(25 * time.Second) // 50 s since New, 25 s since Start
	if h, _ := w.Check(); !h.OK {
		t.Fatal("boot time before Start must not count as silence")
	}
}

// TestWatchdog_RunRepublishesStaleOnCadence: stale is re-sent every
// RepublishEvery (not only on the edge) so a lost publish heals.
func TestWatchdog_RunRepublishesStaleOnCadence(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	var mu sync.Mutex
	var got []Health
	w := New(Options{
		StaleAfter:     30 * time.Second,
		CheckEvery:     5 * time.Millisecond,
		RepublishEvery: 10 * time.Second,
		Clock:          clk,
		OnChange: func(h Health) {
			mu.Lock()
			got = append(got, h)
			mu.Unlock()
		},
	})
	clk.Advance(31 * time.Second) // stale before Run
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(got) }
	deadline := time.Now().Add(2 * time.Second)
	for count() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)
	if n := count(); n != 1 {
		t.Fatalf("before the cadence elapses: %d publishes, want 1", n)
	}
	clk.Advance(10 * time.Second)
	for count() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) < 2 || got[1].OK {
		t.Fatalf("stale must be republished on the cadence, got %+v", got)
	}
}

// The first ingest and the first heartbeat since boot are reported at once
// (their timestamps reach HA without waiting for a periodic republish);
// later heartbeats on a healthy bridge are not.
func TestWatchdog_FirstIngestAndHeartbeatReportedImmediately(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	var mu sync.Mutex
	var got []Health
	w := New(Options{
		StaleAfter: 30 * time.Second, CheckEvery: time.Hour, RepublishEvery: time.Hour, Clock: clk,
		OnChange: func(h Health) { mu.Lock(); got = append(got, h); mu.Unlock() },
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(got) }
	waitN := func(n int) bool {
		for d := time.Now().Add(2 * time.Second); time.Now().Before(d); time.Sleep(5 * time.Millisecond) {
			if count() >= n {
				return true
			}
		}
		return false
	}
	if !waitN(1) {
		t.Fatal("no initial publish")
	}
	w.NoteIngest()
	if !waitN(2) {
		t.Fatal("first ingest not reported promptly")
	}
	w.NoteIngest() // not first, not a recovery
	w.NoteHeartbeat()
	if !waitN(3) {
		t.Fatal("first heartbeat not reported promptly")
	}
	w.NoteHeartbeat()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("got %d reports, want 3 (initial, first ingest, first heartbeat)", len(got))
	}
	if got[1].LastIngest.IsZero() || got[2].LastHeartbeat.IsZero() {
		t.Errorf("reports missing the new timestamp: %+v", got)
	}
}

// Audit #6: with an external Stale verdict the watchdog has no timer of
// its own; it reports exactly what the verdict says, in both directions,
// regardless of how long ingest has been silent by its own clock.
func TestWatchdog_ExternalStaleIsSoleSource(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	var mu sync.Mutex
	outage := false
	w := New(Options{
		StaleAfter: 30 * time.Second, // ignored when Stale is set
		Clock:      clk,
		OnChange:   func(Health) {},
		Stale: func() bool {
			mu.Lock()
			defer mu.Unlock()
			return outage
		},
	})
	set := func(v bool) { mu.Lock(); outage = v; mu.Unlock() }

	clk.Advance(5 * time.Minute) // own clock says stale; verdict says fresh
	if h, changed := w.Check(); !h.OK || changed {
		t.Fatalf("verdict fresh: %+v changed=%v, want OK and no edge", h, changed)
	}

	set(true)
	if h, changed := w.Check(); h.OK || !changed {
		t.Fatalf("verdict stale: %+v changed=%v, want fresh->stale edge", h, changed)
	}

	// A POST while the verdict still says stale must NOT flip OK on its
	// own (that was the disagreement window).
	w.NoteIngest()
	if h := w.Health(); h.OK {
		t.Fatal("NoteIngest flipped OK while the external verdict is still stale")
	}

	set(false)
	if h, changed := w.Check(); !h.OK || !changed {
		t.Fatalf("verdict recovered: %+v changed=%v, want stale->fresh edge", h, changed)
	}
}

// Recovery is signalled to Run immediately (not on the next tick) so HA
// sees Ingest OK on the first POST after an outage.
func TestWatchdog_ExternalStaleRecoveryPublishesAtOnce(t *testing.T) {
	clk := clock.NewFake(time.Unix(1_800_000_000, 0))
	var mu sync.Mutex
	outage := true
	got := make(chan Health, 8)
	w := New(Options{
		Clock:      clk,
		CheckEvery: time.Hour, // ticker never fires in this test
		OnChange:   func(h Health) { got <- h },
		Stale: func() bool {
			mu.Lock()
			defer mu.Unlock()
			return outage
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.Run(ctx)
	if h := <-got; h.OK {
		t.Fatalf("initial report %+v, want stale", h)
	}
	mu.Lock()
	outage = false // engine.NoteIngest ran first
	mu.Unlock()
	w.NoteIngest()
	select {
	case h := <-got:
		if !h.OK {
			t.Fatalf("recovery report %+v, want OK", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no immediate report after recovery")
	}
}
