package mqtt

import (
	"testing"

	paho "github.com/eclipse/paho.mqtt.golang"
)

func TestResolveClientID(t *testing.T) {
	cases := []struct {
		name                      string
		override, pod, host, want string
	}{
		{"override verbatim", "my-bridge", "briihass-abc-123", "h", "my-bridge"},
		{"override trimmed", "  my-bridge ", "", "", "my-bridge"},
		{"override is not suffixed", "briihass", "briihass-abc-123", "", "briihass"},
		{"pod name already prefixed", "", "briihass-7d9f8c6b5-x2k4q", "h", "briihass-7d9f8c6b5-x2k4q"},
		{"pod name equals base", "", "briihass", "", "briihass"},
		{"pod name unprefixed", "", "bridge-0", "h", "briihass-bridge-0"},
		{"prefix must be a whole word", "", "briihassx-1", "", "briihass-briihassx-1"},
		{"hostname fallback", "", "", "laptop.local", "briihass-laptop.local"},
		{"hostname fallback prefixed", "", " ", "briihass-7d9f8c6b5-x2k4q", "briihass-7d9f8c6b5-x2k4q"},
		{"nothing available", "", "", "", "briihass"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := ResolveClientID(c.override, c.pod, c.host); got != c.want {
				t.Errorf("ResolveClientID(%q,%q,%q) = %q, want %q", c.override, c.pod, c.host, got, c.want)
			}
		})
	}
}

// Per-pod IDs exceed 23 bytes; MQTT 3.1 (paho's fallback when the version
// is not set explicitly) would make Mosquitto reject them and mask the real
// error. Inspect the options BEFORE paho.NewClient: NewClient defaults an
// unset version to 4 itself (recording it as non-explicit, which keeps the
// 3.1 fallback), so the client's OptionsReader can't tell the difference.
func TestPublisher_PinsMQTT311(t *testing.T) {
	p, err := New(Options{BrokerURL: "tcp://127.0.0.1:1", Username: "u", Password: "p", Logger: discardLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r := paho.NewOptionsReader(p.clientOptions())
	if v := r.ProtocolVersion(); v != 4 {
		t.Errorf("ProtocolVersion = %d, want 4 set explicitly (MQTT 3.1.1, no 3.1 fallback)", v)
	}
}
