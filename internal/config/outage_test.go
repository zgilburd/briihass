package config

import (
	"strings"
	"testing"
)

const outageBase = `
defaults:
  alpha: 0.4
  grace_period_s: 5
  decay_rate_db_per_s: 2.0
  presence_floor_dbm: -95
  t_away_max_s: 30
  sticky_after_arrival_s: 120
  hysteresis_db: 4.0
  confirm_count: 2
%s
beacons: {}
`

func outageYAML(extra string) []byte {
	return []byte(strings.Replace(outageBase, "%s", extra, 1))
}

// A seed that predates the outage knobs gets the documented defaults
// (away, 5 s) — not the zero values, which would disable catch-up.
func TestParseTunables_OutageDefaultsWhenOmitted(t *testing.T) {
	tun, err := ParseTunables(outageYAML(""))
	if err != nil {
		t.Fatal(err)
	}
	if tun.Defaults.OutagePresenceState != OutageAway {
		t.Errorf("outage_presence_state = %q, want away", tun.Defaults.OutagePresenceState)
	}
	if tun.Defaults.RestoreCatchupS != DefaultRestoreCatchupS {
		t.Errorf("restore_catchup_s = %d, want %d", tun.Defaults.RestoreCatchupS, DefaultRestoreCatchupS)
	}
}

func TestParseTunables_OutageExplicit(t *testing.T) {
	for _, m := range OutagePresenceStates() {
		tun, err := ParseTunables(outageYAML("  outage_presence_state: " + string(m) + "\n  restore_catchup_s: 0"))
		if err != nil {
			t.Fatalf("%s: %v", m, err)
		}
		if tun.Defaults.OutagePresenceState != m || tun.Defaults.RestoreCatchupS != 0 {
			t.Errorf("%s: got %+v", m, tun.Defaults)
		}
	}
}

func TestParseTunables_OutageErrors(t *testing.T) {
	cases := map[string]string{
		"bogus mode":     "  outage_presence_state: gone",
		"negative catch": "  restore_catchup_s: -1",
		"huge catch":     "  restore_catchup_s: 601",
	}
	for name, extra := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseTunables(outageYAML(extra)); err == nil {
				t.Fatal("want validation error")
			}
		})
	}
}

// Struct literals that never set the mode (tests, older callers) validate
// and resolve to the default.
func TestOutagePresenceState_EmptyIsDefault(t *testing.T) {
	var s OutagePresenceState
	if s.Valid() {
		t.Error(`"" must not be Valid on its own`)
	}
	if s.Effective() != OutageAway {
		t.Errorf("Effective() = %q, want away", s.Effective())
	}
	d := DefaultsBlock{Alpha: 0.4, TAwayMaxS: 1, ConfirmCount: 1, PresenceFloorDbm: -90}
	if err := validateDefaults(d); err != nil {
		t.Fatalf("empty mode should validate: %v", err)
	}
}
