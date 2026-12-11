package mqtt

import (
	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

// isolatingStore wraps paho's in-memory Store so the PublishPacket held in
// the store is never the same object paho's writer goroutine serializes.
//
// Why: with CleanSession(false), paho (v1.5.1) starts its comms workers
// (and fires OnConnect) BEFORE it calls resume(), which walks the store
// and sets p.Dup=true on every stored QoS>0 publish. A QoS 1 publish made
// in that window — our OnConnect availability/bridge publishes, or a
// presence event from Run — is stored AND concurrently being written by
// paho's outgoing goroutine, so resume() races with
// FixedHeader.pack() (a data race inside paho, flagged by -race).
//
// Storing a shallow copy at Put time (which paho calls on the publishing
// goroutine, before handing the packet to the writer) gives resume() its
// own object to mutate. Wire behavior is unchanged: a resumed packet is
// byte-identical to what paho would have resent; the Payload slice is
// shared but never mutated by paho.
type isolatingStore struct {
	paho.Store
}

func newIsolatingStore() paho.Store {
	return &isolatingStore{Store: paho.NewMemoryStore()}
}

func (s *isolatingStore) Put(key string, m packets.ControlPacket) {
	if pub, ok := m.(*packets.PublishPacket); ok {
		cp := *pub
		m = &cp
	}
	s.Store.Put(key, m)
}
