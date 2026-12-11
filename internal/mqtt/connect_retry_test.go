package mqtt

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"briihass/internal/ids"
	"briihass/internal/presence"
)

// Audit #1: a broker that is down when the bridge starts must not leave
// it disconnected forever. paho's AutoReconnect only covers a connection
// that was established once; ConnectRetry covers the first one.
func TestPublisher_InitialConnectRetriesUntilBrokerUp(t *testing.T) {
	addr := freeAddr(t) // nothing listening yet
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "retry-pub", Logger: discardLogger(),
		ConnectTimeout: 300 * time.Millisecond, ConnectRetryInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var fired atomic.Int32
	p.SetOnHAOnline(func() { fired.Add(1) })
	if err := p.Connect(); err == nil {
		t.Fatal("Connect with no broker returned nil, want an error")
	}
	if p.Stats().Connected {
		t.Fatal("Stats().Connected = true while the broker is down (the briihass_mqtt_connected gauge would read 1)")
	}

	stop := startBrokerAt(t, addr)
	defer stop()
	defer func() { _ = p.Close() }()
	rec := newRecorder(t, addr)
	defer rec.close()

	if !waitFor(t, 5*time.Second, func() bool { return p.Stats().Connected }) {
		t.Fatal("publisher never connected after the broker came up")
	}
	if !waitFor(t, 2*time.Second, func() bool { return rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline }) {
		t.Errorf("bridge availability = %q, want %q after the late connect", rec.lastPayload(bridgeAvailabilityTopic), payloadOnline)
	}
	if !waitFor(t, 2*time.Second, func() bool { return fired.Load() >= 1 }) {
		t.Error("connect did not fire the state re-assert hook")
	}
}

// Audit #5: a state change made while the connection is down must not be
// lost until the next telemetry pump. The drain skips it (instead of
// handing it to paho to drop or park), the gauge reads disconnected, and
// the reconnect re-asserts current state through the OnHAOnline hook.
func TestPublisher_ReconnectReassertsState(t *testing.T) {
	addr := freeAddr(t)
	stop := startBrokerAt(t, addr)
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "reconnect-pub", Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var fired atomic.Int32
	p.SetOnHAOnline(func() { fired.Add(1) })
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return fired.Load() == 1 }) {
		t.Fatalf("hook fired %d times after the first connect, want 1", fired.Load())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	stop() // broker goes away; paho starts reconnecting
	if !waitFor(t, 5*time.Second, func() bool { return !p.Stats().Connected }) {
		t.Fatal("Stats().Connected stayed true after the broker stopped")
	}

	bk, err := ids.NewIBeaconKey("11111111-2222-3333-4444-555555555555", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	p.Publish(presence.PresenceEvent{Beacon: bk, BeaconName: "car", State: presence.NotHome, EmittedAt: time.Now()})
	if !waitFor(t, 2*time.Second, func() bool { return p.Stats().Skipped == 1 }) {
		t.Fatalf("Skipped = %d, want 1 (event drained while disconnected)", p.Stats().Skipped)
	}

	stop2 := startBrokerAt(t, addr)
	defer stop2()
	defer func() { _ = p.Close() }()
	if !waitFor(t, 10*time.Second, func() bool { return p.Stats().Connected }) {
		t.Fatal("publisher never reconnected")
	}
	if !waitFor(t, 2*time.Second, func() bool { return fired.Load() == 2 }) {
		t.Errorf("hook fired %d times after reconnect, want 2 (re-assert on every connect)", fired.Load())
	}
}

// A demote made while the broker is down must still remove the HA device
// once the bridge reconnects. The reconnect clears seenIDs, so without the
// pending-remove replay nothing (RepublishAll, RepublishOrphans) would
// ever send the empty retained config, leaving a ghost device.
func TestPublisher_RemoveWhileDisconnectedReplaysOnReconnect(t *testing.T) {
	addr := freeAddr(t)
	stop := startBrokerAt(t, addr)
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "remove-pub", Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	gone, err := ids.NewIBeaconKey("11111111-2222-3333-4444-555555555555", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	back, err := ids.NewIBeaconKey("11111111-2222-3333-4444-555555555555", 3, 4)
	if err != nil {
		t.Fatal(err)
	}

	stop()
	if !waitFor(t, 5*time.Second, func() bool { return !p.Stats().Connected }) {
		t.Fatal("still connected after the broker stopped")
	}
	if err := p.RemoveEntity(ctx, gone); err != nil {
		t.Fatalf("RemoveEntity: %v", err)
	}
	// "back" is demoted, then seen again (re-promoted): its remove must be
	// cancelled, not replayed.
	if err := p.RemoveEntity(ctx, back); err != nil {
		t.Fatalf("RemoveEntity: %v", err)
	}
	p.Publish(presence.PresenceEvent{Beacon: back, BeaconName: "back", State: presence.NotHome, EmittedAt: time.Now()})
	if !waitFor(t, 2*time.Second, func() bool { return p.Stats().Skipped == 3 }) {
		t.Fatalf("Skipped = %d, want 3", p.Stats().Skipped)
	}

	stop2 := startBrokerAt(t, addr)
	defer stop2()
	defer func() { _ = p.Close() }()
	rec := newRecorder(t, addr)
	defer rec.close()

	goneTopic := deviceConfigTopic(p.opts.DiscoveryPrefix, gone)
	if !waitFor(t, 10*time.Second, func() bool {
		msgs := rec.snapshot()[goneTopic]
		return len(msgs) > 0 && len(msgs[len(msgs)-1]) == 0
	}) {
		t.Fatalf("no empty retained config on %s after reconnect (ghost device)", goneTopic)
	}
	time.Sleep(200 * time.Millisecond)
	for _, m := range rec.snapshot()[deviceConfigTopic(p.opts.DiscoveryPrefix, back)] {
		if len(m) == 0 {
			t.Error("re-promoted beacon's remove was replayed")
		}
	}
}

// #55 review: a stale event for a demoted beacon, still in flight while
// the broker is down, must NOT cancel the parked remove. Only an event
// for a beacon that is tracked again (re-promoted) may cancel it.
func TestPublisher_StaleEventDoesNotCancelParkedRemove(t *testing.T) {
	addr := freeAddr(t)
	stop := startBrokerAt(t, addr)
	p, err := New(Options{
		BrokerURL: "tcp://" + addr, Username: "u", Password: "p",
		ClientID: "stale-remove-pub", Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	gone, err := ids.NewIBeaconKey("11111111-2222-3333-4444-555555555555", 5, 6)
	if err != nil {
		t.Fatal(err)
	}
	p.SetIsTracked(func(b presence.BeaconKey) bool { return b != gone }) // demoted
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)

	stop()
	if !waitFor(t, 5*time.Second, func() bool { return !p.Stats().Connected }) {
		t.Fatal("still connected after the broker stopped")
	}
	if err := p.RemoveEntity(ctx, gone); err != nil {
		t.Fatalf("RemoveEntity: %v", err)
	}
	// Stale event emitted before the demote, drained after the remove.
	p.Publish(presence.PresenceEvent{Beacon: gone, BeaconName: "gone", State: presence.NotHome, EmittedAt: time.Now()})
	if !waitFor(t, 2*time.Second, func() bool { return p.Stats().Skipped == 2 }) {
		t.Fatalf("Skipped = %d, want 2", p.Stats().Skipped)
	}

	stop2 := startBrokerAt(t, addr)
	defer stop2()
	defer func() { _ = p.Close() }()
	rec := newRecorder(t, addr)
	defer rec.close()

	goneTopic := deviceConfigTopic(p.opts.DiscoveryPrefix, gone)
	if !waitFor(t, 10*time.Second, func() bool {
		msgs := rec.snapshot()[goneTopic]
		return len(msgs) > 0 && len(msgs[len(msgs)-1]) == 0
	}) {
		t.Fatalf("parked remove for %s was cancelled by a stale event (ghost device)", goneTopic)
	}
}
