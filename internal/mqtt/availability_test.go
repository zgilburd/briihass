package mqtt

import (
	"sync"
	"testing"
	"time"
)

// connectPub builds + connects a publisher against the embedded broker.
// The caller owns Close.
func connectPub(t *testing.T, addr, clientID string) *Publisher {
	t.Helper()
	p, err := New(Options{
		BrokerURL: "tcp://" + addr,
		Username:  "u", Password: "p",
		ClientID: clientID, Logger: discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := p.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return p
}

// waitSettledOwner waits until p has seen its OWN ownership claim come
// back on the owner topic, i.e. its connect handler's async owner publish
// reached the broker and its owner subscription is live. Connecting a
// second pod before that lets the first pod's late claim overwrite the
// second's retained owner, so the first never observes the handoff (the
// CI flake in TestPublisher_CloseNonOwnerStaysSilent). Real rollouts start
// pods seconds apart; this only bites back-to-back test connects.
func waitSettledOwner(t *testing.T, p *Publisher) {
	t.Helper()
	if !waitFor(t, 5*time.Second, func() bool { return p.currentOwner() == p.opts.ClientID }) {
		t.Fatalf("%s never observed its own owner claim (owner=%q)", p.opts.ClientID, p.currentOwner())
	}
}

// lastPayload returns the most recent payload the recorder saw on topic.
func (r *recorder) lastPayload(topic string) string {
	msgs := r.snapshot()[topic]
	if len(msgs) == 0 {
		return ""
	}
	return string(msgs[len(msgs)-1])
}

func (r *recorder) countPayload(topic, payload string) int {
	n := 0
	for _, m := range r.snapshot()[topic] {
		if string(m) == payload {
			n++
		}
	}
	return n
}

// publishRaw publishes from the recorder's own client (a stand-in for
// another bridge instance or a broker-fired LWT).
func (r *recorder) publishRaw(t *testing.T, topic, payload string) {
	t.Helper()
	tok := r.c.Publish(topic, 1, true, []byte(payload))
	if !tok.WaitTimeout(2*time.Second) || tok.Error() != nil {
		t.Fatalf("publish %s: %v", topic, tok.Error())
	}
}

func TestPublisher_ClaimsOwnerAndAnnouncesOnline(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := connectPub(t, addr, "briihass-pod-a")
	defer p.Close()

	if !waitFor(t, 2*time.Second, func() bool {
		return rec.lastPayload(bridgeOwnerTopic) == "briihass-pod-a" &&
			rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline
	}) {
		t.Fatalf("owner=%q avail=%q", rec.lastPayload(bridgeOwnerTopic), rec.lastPayload(bridgeAvailabilityTopic))
	}
	if !waitFor(t, 2*time.Second, func() bool { return p.ownsBridge() }) {
		t.Fatalf("publisher does not see itself as owner (owner=%q)", p.currentOwner())
	}
}

// A stray "offline" (old pod's LWT or shutdown publish landing after our
// "online") is answered with a retained "online".
func TestPublisher_AvailabilitySelfHeal(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := connectPub(t, addr, "briihass-pod-new")
	defer p.Close()
	if !waitFor(t, 2*time.Second, func() bool { return rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline }) {
		t.Fatal("no initial online")
	}
	before := rec.countPayload(bridgeAvailabilityTopic, payloadOnline)

	rec.publishRaw(t, bridgeAvailabilityTopic, payloadOffline)
	if !waitFor(t, 3*time.Second, func() bool {
		return rec.countPayload(bridgeAvailabilityTopic, payloadOnline) > before &&
			rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline
	}) {
		t.Fatalf("self-heal did not republish online; last=%q", rec.lastPayload(bridgeAvailabilityTopic))
	}

	// A burst of offlines inside the rate-limit window coalesces: it must
	// end online without one republish per message.
	healed := rec.countPayload(bridgeAvailabilityTopic, payloadOnline)
	for i := 0; i < 5; i++ {
		rec.publishRaw(t, bridgeAvailabilityTopic, payloadOffline)
	}
	if !waitFor(t, 4*time.Second, func() bool {
		return rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline &&
			rec.countPayload(bridgeAvailabilityTopic, payloadOnline) > healed
	}) {
		t.Fatalf("burst not healed; last=%q", rec.lastPayload(bridgeAvailabilityTopic))
	}
	time.Sleep(1500 * time.Millisecond) // let any straggling heal land
	if got := rec.countPayload(bridgeAvailabilityTopic, payloadOnline) - healed; got > 2 {
		t.Errorf("burst of 5 offlines produced %d onlines, want coalesced (<=2)", got)
	}

	// "online" never triggers anything (no loop on our own heal).
	settled := rec.countPayload(bridgeAvailabilityTopic, payloadOnline)
	rec.publishRaw(t, bridgeAvailabilityTopic, payloadOnline)
	time.Sleep(300 * time.Millisecond)
	if got := rec.countPayload(bridgeAvailabilityTopic, payloadOnline); got != settled+1 {
		t.Errorf("online echo: %d onlines, want %d (only ours)", got, settled+1)
	}
}

// Once shutting down, an "offline" is NOT healed.
func TestPublisher_SelfHealDisabledWhenShuttingDown(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := connectPub(t, addr, "briihass-pod-old")
	defer p.Close()
	if !waitFor(t, 2*time.Second, func() bool { return rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline }) {
		t.Fatal("no initial online")
	}
	p.shuttingDown.Store(true)
	before := rec.countPayload(bridgeAvailabilityTopic, payloadOnline)
	rec.publishRaw(t, bridgeAvailabilityTopic, payloadOffline)
	time.Sleep(500 * time.Millisecond)
	if got := rec.countPayload(bridgeAvailabilityTopic, payloadOnline); got != before {
		t.Errorf("shutting-down instance healed: onlines %d -> %d", before, got)
	}
}

// Rolling deploy: the old pod sees the new pod claim ownership, so its
// Close leaves availability alone (no HA blip); the new pod stays online.
func TestPublisher_CloseNonOwnerStaysSilent(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	oldPod := connectPub(t, addr, "briihass-pod-old")
	waitSettledOwner(t, oldPod)
	newPod := connectPub(t, addr, "briihass-pod-new")
	defer newPod.Close()
	if !waitFor(t, 5*time.Second, func() bool { return oldPod.currentOwner() == "briihass-pod-new" }) {
		t.Fatalf("old pod did not observe new owner (owner=%q)", oldPod.currentOwner())
	}

	_ = oldPod.Close()
	time.Sleep(300 * time.Millisecond)
	if n := rec.countPayload(bridgeAvailabilityTopic, payloadOffline); n != 0 {
		t.Errorf("non-owner Close published %d offline(s)", n)
	}
	if got := rec.lastPayload(bridgeAvailabilityTopic); got != payloadOnline {
		t.Errorf("availability = %q after handoff, want online", got)
	}
}

// Scale-down: the last (owning) instance publishes "offline" on Close and
// disconnects cleanly.
func TestPublisher_CloseOwnerPublishesOffline(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := connectPub(t, addr, "briihass-pod-only")
	if !waitFor(t, 2*time.Second, func() bool { return p.ownsBridge() && p.currentOwner() != "" }) {
		t.Fatal("never became owner")
	}
	_ = p.Close()
	if !waitFor(t, 2*time.Second, func() bool { return rec.lastPayload(bridgeAvailabilityTopic) == payloadOffline }) {
		t.Fatalf("owner Close did not publish offline; last=%q", rec.lastPayload(bridgeAvailabilityTopic))
	}
	time.Sleep(300 * time.Millisecond)
	if n := rec.countPayload(bridgeAvailabilityTopic, payloadOffline); n != 1 {
		t.Errorf("offline published %d times, want exactly 1 (no LWT on clean DISCONNECT)", n)
	}
}

// The race the self-heal exists for: the departing pod still believes it
// owns the bridge (it missed the new owner) and publishes "offline" after
// the new pod's "online". The survivor republishes "online".
func TestPublisher_SelfHealCoversOwnerRace(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	oldPod := connectPub(t, addr, "briihass-pod-old")
	waitSettledOwner(t, oldPod)
	newPod := connectPub(t, addr, "briihass-pod-new")
	defer newPod.Close()
	if !waitFor(t, 5*time.Second, func() bool { return oldPod.currentOwner() == "briihass-pod-new" }) {
		t.Fatal("old pod never saw new owner")
	}
	oldPod.owner.Store("briihass-pod-old") // simulate the missed handoff
	_ = oldPod.Close()

	if !waitFor(t, 2*time.Second, func() bool { return rec.countPayload(bridgeAvailabilityTopic, payloadOffline) == 1 }) {
		t.Fatal("old pod did not publish offline")
	}
	if !waitFor(t, 3*time.Second, func() bool { return rec.lastPayload(bridgeAvailabilityTopic) == payloadOnline }) {
		t.Fatalf("survivor did not self-heal; last=%q", rec.lastPayload(bridgeAvailabilityTopic))
	}
}

// Regression: a heal that passed its shuttingDown check must not land its
// retained "online" after Close's "offline" (scale-down would leave HA
// showing a dead bridge online). The heal is parked between its check and
// its publish while Close runs. Unguarded, Close publishes "offline", the
// afterCloseOffline hook releases the heal while still connected, and its
// "online" lands last. Guarded, Close blocks until the heal (released by
// the fallback timer) is acknowledged, so "offline" is last.
func TestPublisher_SelfHealCannotOutliveClose(t *testing.T) {
	addr, stop := startBroker(t)
	defer stop()
	rec := newRecorder(t, addr)
	defer rec.close()

	p := connectPub(t, addr, "briihass-pod-last")
	if !waitFor(t, 2*time.Second, func() bool { return p.ownsBridge() && p.currentOwner() != "" }) {
		t.Fatal("never became owner")
	}
	inHeal := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	doRelease := func() { once.Do(func() { close(release) }) }
	p.beforeHealPublish = func() {
		close(inHeal)
		<-release
	}
	p.afterCloseOffline = func() {
		doRelease()
		time.Sleep(300 * time.Millisecond) // still connected: let a racing heal publish
	}

	rec.publishRaw(t, bridgeAvailabilityTopic, payloadOffline) // triggers a heal
	select {
	case <-inHeal:
	case <-time.After(3 * time.Second):
		t.Fatal("heal never reached its publish")
	}

	closed := make(chan struct{})
	go func() {
		_ = p.Close() // SIGTERM arrives mid-heal
		close(closed)
	}()
	time.AfterFunc(200*time.Millisecond, doRelease) // fallback so a guarded Close can't deadlock
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}

	time.Sleep(300 * time.Millisecond) // let any straggling publish arrive
	if got := rec.lastPayload(bridgeAvailabilityTopic); got != payloadOffline {
		t.Fatalf("availability after scale-down Close = %q, want offline (heal outlived Close)", got)
	}
}
