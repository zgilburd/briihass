package mqtt

import (
	"encoding/json"
	"testing"
	"time"
)

func telemetryMsgs(r *recorder) []bridgeTelemetry {
	var out []bridgeTelemetry
	for _, b := range r.snapshot()[bridgeTelemetryTopic] {
		var t bridgeTelemetry
		if json.Unmarshal(b, &t) == nil {
			out = append(out, t)
		}
	}
	return out
}

func newHeldPub(t *testing.T, addr, id string, window time.Duration) *Publisher {
	t.Helper()
	p, err := New(Options{BrokerURL: "tcp://" + addr, Username: "u", Password: "p", ClientID: id, Logger: discardLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p.BeginStartupCatchup(window)
	return p
}

// Boot: the connect-time force publish and early watchdog reports must not
// replace the previous pod's retained telemetry with missing fields. Ingest
// health and availability still go out at once. Telemetry is released the
// moment both timestamps are known, unthrottled.
func TestStartupCatchup_TelemetryHeldUntilBothTimestamps(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-boot", 5*time.Second)
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	p.StartStartupCatchupClock()
	p.SetIngestHealth(IngestHealth{OK: true}) // watchdog's initial OnChange

	if !waitFor(t, 2*time.Second, func() bool {
		return rec.lastPayload(bridgeIngestTopic) == payloadIngestOK &&
			rec.lastPayload(ingestAvailabilityTopic) == payloadOnline &&
			rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline
	}) {
		t.Fatal("ingest health / availability must publish immediately at boot")
	}
	now := time.Now()
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: now}) // ingest seen, no heartbeat yet
	time.Sleep(300 * time.Millisecond)
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("telemetry published %d times before both timestamps were known", n)
	}

	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: now, LastHeartbeat: now})
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) == 1 }) {
		t.Fatal("telemetry not released once both timestamps were known")
	}
	got := telemetryMsgs(rec)[0]
	if got.LastIngest == "" || got.LastHeartbeat == "" {
		t.Errorf("released telemetry missing a field: %+v", got)
	}

	// Reconnect in the same process does not re-enter the hold: the
	// connect handler's forced publish goes straight out.
	p.cli.Disconnect(100)
	if err := p.Connect(); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 2 }) {
		t.Fatal("reconnect should re-publish telemetry without holding")
	}
}

// Option B: if the catch-up window ends before a heartbeat, the telemetry
// goes out with what this process has (last_ingest only); the first
// heartbeat afterwards publishes immediately, not after the 60 s throttle.
func TestStartupCatchup_TelemetryReleasedAtWindowEndThenHeartbeatImmediately(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-window", 300*time.Millisecond)
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	ing := time.Now()
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: ing})
	p.StartStartupCatchupClock()
	time.Sleep(150 * time.Millisecond)
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("published %d inside the catch-up window", n)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) == 1 }) {
		t.Fatal("telemetry not released at the end of the catch-up window")
	}
	if got := telemetryMsgs(rec)[0]; got.LastIngest == "" || got.LastHeartbeat != "" {
		t.Fatalf("window-end release = %+v, want last_ingest only", got)
	}

	// First heartbeat, well inside the 60 s throttle: published at once.
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: ing, LastHeartbeat: time.Now()})
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) == 2 }) {
		t.Fatal("first heartbeat did not bypass the telemetry throttle")
	}
	if got := telemetryMsgs(rec)[1]; got.LastHeartbeat == "" {
		t.Errorf("second telemetry = %+v, want last_heartbeat set", got)
	}
	// A later change with no new field stays throttled.
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: time.Now(), LastHeartbeat: time.Now()})
	time.Sleep(200 * time.Millisecond)
	if n := len(telemetryMsgs(rec)); n != 2 {
		t.Errorf("telemetry published %d times, want throttle to hold at 2", n)
	}
}

// Released while ingest is stale (OK=false, so lastBridgeOK matches and
// can't mask it): stale ends the hold immediately and the first telemetry
// goes out unthrottled.
func TestStartupCatchup_TelemetryReleasedWhileStale(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-stale", 200*time.Millisecond)
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	p.SetIngestHealth(IngestHealth{OK: false})
	p.StartStartupCatchupClock()
	// Stale ingest releases the hold at once (the engine ends its hold at
	// the same threshold); the connect handler's async forced publish may
	// add a second identical message.
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 1 }) {
		t.Fatal("telemetry not released while stale")
	}
	if got := telemetryMsgs(rec)[0]; got.IngestOK {
		t.Errorf("released telemetry = %+v, want ingest_ok false", got)
	}
}

// The window opens at the first /ingest, not at StartStartupCatchupClock:
// with no ingest, nothing is released at restore_catchup_s; after the
// first ingest, release comes restore_catchup_s later.
func TestStartupCatchup_TelemetryWindowOpensAtFirstIngest(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-first-ingest", 200*time.Millisecond)
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	p.StartStartupCatchupClock()
	p.SetIngestHealth(IngestHealth{OK: true}) // watchdog initial report, no ingest yet
	time.Sleep(500 * time.Millisecond)        // > window since arming
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("released %d before any ingest", n)
	}
	first := time.Now()
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: first}) // first POST
	time.Sleep(100 * time.Millisecond)
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("released %d inside the window opened by the first ingest", n)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) == 1 }) {
		t.Fatal("not released restore_catchup_s after the first ingest")
	}
	if el := time.Since(first); el < 200*time.Millisecond {
		t.Errorf("released %v after the first ingest, want >= window", el)
	}
}

// Cap: no ingest at all (and ingest still reported healthy) — released
// bootFirstIngestMax after arming.
func TestStartupCatchup_TelemetryNoIngestCap(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-cap", 100*time.Millisecond)
	p.bootFirstIngestMax = 400 * time.Millisecond
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	p.StartStartupCatchupClock()
	time.Sleep(250 * time.Millisecond)
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("released %d before the cap", n)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 1 }) {
		t.Fatal("not released at the first-ingest cap")
	}
}

// Once ingest has arrived the window runs its full length: the
// first-ingest cap must not cut it short.
func TestStartupCatchup_TelemetryCapIgnoredOnceIngestArrives(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-longwin", time.Second)
	p.bootFirstIngestMax = 300 * time.Millisecond
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	p.StartStartupCatchupClock()
	first := time.Now()
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: first})
	time.Sleep(600 * time.Millisecond) // past the cap, inside the window
	if n := len(telemetryMsgs(rec)); n != 0 {
		t.Fatalf("released %d at the first-ingest cap despite ingest", n)
	}
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 1 }) {
		t.Fatal("not released at the window end")
	}
	if el := time.Since(first); el < time.Second {
		t.Errorf("released after %v, want >= the 1s window", el)
	}
}

// The first ingest arrives while MQTT is down: the window still starts at
// that ingest, not at the reconnect.
func TestStartupCatchup_TelemetryWindowStartRecordedWhileDisconnected(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-offline-first", 400*time.Millisecond)
	p.StartStartupCatchupClock()
	first := time.Now()
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: first}) // not connected yet
	time.Sleep(250 * time.Millisecond)
	// Later ingests keep arriving while still disconnected.
	p.SetIngestHealth(IngestHealth{OK: true, LastIngest: time.Now()})
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 1 }) {
		t.Fatal("never released")
	}
	// Released at first+window (~400ms), not latest-ingest+window (~650ms).
	if el := time.Since(first); el > 600*time.Millisecond {
		t.Errorf("released %v after the first ingest, want ~window (start recorded while disconnected)", el)
	}
}

// restore_catchup_s = 0: no hold, the connect publishes telemetry at once.
func TestStartupCatchup_TelemetryZeroWindowNoHold(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := newHeldPub(t, addr, "briihass-nohold", 0)
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer p.Close()
	if !waitFor(t, 2*time.Second, func() bool { return len(telemetryMsgs(rec)) >= 1 }) {
		t.Fatal("window 0 must publish telemetry on connect")
	}
}
