package mqtt

import "strings"

// DefaultClientIDBase is the client-ID prefix used when MQTT_CLIENT_ID is
// unset and as the fallback when no instance name is available.
const DefaultClientIDBase = "briihass"

// ResolveClientID derives this process's MQTT client ID. Call it ONCE at
// startup and hand the result to Options.ClientID: paho's auto-reconnect
// reuses the same options, so a stable per-process ID is what lets a
// reconnect resume the same persistent (CleanSession=false) session.
//
// Semantics:
//   - override (MQTT_CLIENT_ID) non-empty → used verbatim. The operator owns
//     uniqueness; two replicas sharing one ID will knock each other off the
//     broker (session takeover) in a loop.
//   - otherwise the instance name (POD_NAME, falling back to os.Hostname())
//     makes the ID unique per pod: "briihass-<instance>". If the instance
//     name already starts with "briihass" (a Deployment pod name like
//     "briihass-7d9f8c6b5-x2k4q") it is used as-is rather than doubled.
//   - no instance name at all → "briihass".
//
// Length: MQTT 3.1.1 only guarantees brokers accept 1–23 byte IDs, and a
// pod name (~24+ bytes) exceeds that. Mosquitto accepts longer IDs under
// 3.1.1 (and 5), but NOT under MQTT 3.1, where it enforces the 23-byte
// limit. The publisher therefore pins protocol 3.1.1 (SetProtocolVersion(4))
// so paho never falls back to 3.1. Nothing is truncated — truncating could
// re-introduce collisions between pods that share a long prefix.
func ResolveClientID(override, podName, hostname string) string {
	if v := strings.TrimSpace(override); v != "" {
		return v
	}
	inst := strings.TrimSpace(podName)
	if inst == "" {
		inst = strings.TrimSpace(hostname)
	}
	if inst == "" {
		return DefaultClientIDBase
	}
	if inst == DefaultClientIDBase || strings.HasPrefix(inst, DefaultClientIDBase+"-") {
		return inst
	}
	return DefaultClientIDBase + "-" + inst
}
