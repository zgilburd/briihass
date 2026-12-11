package admin

import (
	"fmt"
	"math"
	"net/http"
	"sort"
	"time"

	"briihass/internal/config"
	"briihass/internal/presence"
)

// Signal tracks share one fixed scale so tracks compare across APs and
// beacons: trackMinDbm at the left edge, trackMaxDbm at the right.
const (
	trackMinDbm = -100.0
	trackMaxDbm = -40.0
)

type statusPage struct {
	chromed
	Now       time.Time
	Beacons   []statusBeacon
	Banner    *statusBanner
	Heartbeat statusHeartbeat
	MQTT      statusMQTT
	Ingest    *statusIngest
	// Fragment renders only the live region (health pills + main) for
	// the in-place refresh script.
	Fragment bool
}

// statusBanner is the whole-bridge banner shown while ingest is silent
// or catching up.
type statusBanner struct {
	Title string
	Body  string
	Link  bool // offer the link to the outage setting on Tuning
}

type statusIngest struct {
	SinceLastPOST string
}

type statusBeacon struct {
	Name      string
	KindLabel string
	Key       string

	// HAState is exactly what Home Assistant's device_tracker has:
	// home | not_home | unknown | unavailable. StateClass styles it.
	HAState    string
	StateClass string // home | away | held
	// Area is the AP-derived area label; while outage-held it is the
	// frozen pre-outage area (HA is not shown it).
	Area       string
	OutageHeld bool
	HeldLabel  string
	HeldNote   string

	Facts   []statusFact
	Floor   int
	FloorAt float64 // floor position on the track, percent
	Frozen  bool    // ingest frozen: tracks are dimmed, ages are stale
	APs     []statusAP
	Empty   string
}

type statusFact struct{ Label, Value string }

type statusAP struct {
	Mac           string
	Name          string
	Area          string
	Closest       bool
	LastRSSI      int
	EWMARSSI      float64
	EffectiveRSSI float64
	Age           string
	InPresence    bool
	// Track geometry, in percent of the track width.
	FillPct  float64
	DecayPct float64
}

type statusHeartbeat struct {
	Known   bool
	Online  []string
	Offline []string
}

type statusMQTT struct {
	Known         bool
	Connected     bool
	QueueDepth    int
	QueueCapacity int
	Dropped       uint64
	PublishOK     uint64
	PublishErr    uint64
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	snap := s.opts.Engine.Snapshot()
	tun := s.currentTunables()
	mode := tun.Defaults.OutagePresenceState.Effective()

	var health *presence.IngestHealth
	if hr, ok := s.opts.Engine.(IngestHealthReporter); ok {
		h := hr.IngestHealth()
		health = &h
	}
	view := s.haViewFrom(health)
	frozen := health != nil && (health.Frozen || health.Outage)
	catchup := health != nil && health.Catchup

	page := statusPage{
		Now:      snap.AsOf,
		Fragment: r.URL.Query().Get("fragment") == "1",
	}
	if health != nil {
		page.Banner = ingestBanner(*health, mode)
		page.Ingest = &statusIngest{SinceLastPOST: fmtDuration(health.SinceLastPOST) + " ago"}
		if !health.ReceivedSinceStart {
			page.Ingest.SinceLastPOST = "none since the bridge started " + page.Ingest.SinceLastPOST
		}
	}
	// MQTT down wins: HA then shows every entity unavailable, whatever
	// the ingest banner would say about the outage state.
	if view.bridgeOffline {
		page.Banner = &statusBanner{
			Title: "The bridge is disconnected from MQTT.",
			Body:  "Home Assistant shows every beacon as unavailable until it reconnects.",
		}
	}

	for _, b := range snap.Beacons {
		res := tun.ResolveFor(b.Name)
		entry := statusBeacon{
			Name:       b.Name,
			KindLabel:  kindLabel(string(b.Beacon.Kind())),
			Key:        b.Beacon.Key(),
			Area:       b.CurrentZone,
			OutageHeld: b.OutageHeld,
			Floor:      res.PresenceFloorDbm,
			FloorAt:    trackPct(float64(res.PresenceFloorDbm)),
			Frozen:     frozen,
		}
		entry.HAState, entry.StateClass = haState(b, view)
		if b.OutageHeld {
			entry.HeldNote = heldNote(b, mode, catchup)
			entry.HeldLabel = "outage state"
			if mode == config.OutageHold {
				entry.HeldLabel = "last state kept during the outage"
			}
		}
		entry.Facts = beaconFacts(b, res, snap.AsOf, snap.EvalAt)

		for _, ap := range b.APs {
			age := "never"
			switch {
			case frozen:
				age = "frozen"
			case !ap.LastSightingTs.IsZero():
				age = fmtDuration(snap.AsOf.Sub(ap.LastSightingTs)) + " ago"
			}
			fill := trackPct(ap.EffectiveRSSI)
			entry.APs = append(entry.APs, statusAP{
				Mac:           ap.Mac,
				Name:          ap.Name,
				Area:          ap.Zone,
				Closest:       !b.OutageHeld && ap.Mac == b.CurrentAP && b.CurrentZone != "",
				LastRSSI:      ap.LastRSSI,
				EWMARSSI:      ap.EWMARSSI,
				EffectiveRSSI: ap.EffectiveRSSI,
				Age:           age,
				InPresence:    ap.InPresence,
				FillPct:       fill,
				DecayPct:      math.Max(0, trackPct(ap.EWMARSSI)-fill),
			})
		}
		// Strongest (closest) first.
		sort.SliceStable(entry.APs, func(i, j int) bool {
			return entry.APs[i].EffectiveRSSI > entry.APs[j].EffectiveRSSI
		})
		if len(entry.APs) == 0 {
			entry.Empty = "No access point is hearing this beacon."
			if b.OutageHeld && catchup {
				entry.Empty = "Waiting for the first sighting after the outage."
			}
		}
		page.Beacons = append(page.Beacons, entry)
	}
	sort.SliceStable(page.Beacons, func(i, j int) bool {
		return page.Beacons[i].Name < page.Beacons[j].Name
	})

	if s.opts.Heartbeat != nil {
		on, off := s.opts.Heartbeat()
		page.Heartbeat = statusHeartbeat{Known: true, Online: on, Offline: off}
	}
	if s.opts.MQTT != nil {
		st := s.opts.MQTT()
		page.MQTT = statusMQTT{
			Known: true, Connected: st.Connected,
			QueueDepth: st.QueueDepth, QueueCapacity: st.QueueCapacity,
			Dropped: st.Dropped, PublishOK: st.PublishOK, PublishErr: st.PublishErr,
		}
	}

	s.render(w, "status.html", &page)
}

// haView is the bridge-wide context haState needs.
type haView struct {
	mode config.OutagePresenceState
	// outage: the stale outage is active (vs. the catch-up window, when
	// held beacons are still shown their outage representation but the
	// ingest availability topic is back online).
	outage bool
	// bridgeOffline: the MQTT connection is down, so the bridge LWT has
	// made every entity unavailable in Home Assistant.
	bridgeOffline bool
}

// haView reads the outage mode, outage state and MQTT link once per page.
// Without an IngestHealthReporter the outage is assumed active for held
// beacons (the conservative reading).
func (s *Server) haView() haView {
	var health *presence.IngestHealth
	if hr, ok := s.opts.Engine.(IngestHealthReporter); ok {
		h := hr.IngestHealth()
		health = &h
	}
	return s.haViewFrom(health)
}

// haViewFrom is haView for a caller that already read IngestHealth.
func (s *Server) haViewFrom(health *presence.IngestHealth) haView {
	v := haView{mode: s.currentTunables().Defaults.OutagePresenceState.Effective(), outage: true}
	if health != nil {
		v.outage = health.Outage
	}
	if s.opts.MQTT != nil {
		v.bridgeOffline = !s.opts.MQTT().Connected
	}
	return v
}

// haState maps a beacon snapshot to the device_tracker state Home
// Assistant actually has.
func haState(b presence.BeaconSnapshot, v haView) (state, class string) {
	if v.bridgeOffline {
		return "unavailable", "held"
	}
	live := "not_home"
	if b.CurrentZone != "" {
		live = "home"
	}
	if !b.OutageHeld {
		if live == "home" {
			return live, "home"
		}
		return live, "away"
	}
	switch v.mode {
	case config.OutageUnknown:
		return "unknown", "held"
	case config.OutageUnavailable:
		// The device is unavailable only while the outage lasts. In
		// catch-up the ingest availability is back online and a held
		// beacon carries the reset payload, so HA shows unknown.
		if v.outage {
			return "unavailable", "held"
		}
		return "unknown", "held"
	case config.OutageHold:
		return live, "held" // HA keeps the last state (the frozen zone)
	default: // away
		return "not_home", "held"
	}
}

func heldNote(b presence.BeaconSnapshot, mode config.OutagePresenceState, catchup bool) string {
	if catchup {
		return "Not yet resolved present since ingest came back. If no access point hears it strongly enough before the catch-up window closes, it goes to not_home as a real departure."
	}
	where := "not home"
	if b.CurrentZone != "" {
		where = "in " + b.CurrentZone
	}
	if mode == config.OutageHold {
		return "Ingest is silent and the outage state is Hold, so Home Assistant keeps the last state. This beacon was " + where + " when ingest went silent."
	}
	return "Home Assistant sees the outage state, not a real departure. This beacon was " + where + " when ingest went silent."
}

// beaconFacts: now is wall time (for "ago"); evalAt is where the engine
// evaluated the sticky window (the freeze start while ingest is frozen).
func beaconFacts(b presence.BeaconSnapshot, res config.Resolved, now, evalAt time.Time) []statusFact {
	if evalAt.IsZero() {
		evalAt = now
	}
	var f []statusFact
	if !b.LastArrival.IsZero() {
		label := "Last arrival"
		if b.CurrentZone != "" && !b.OutageHeld {
			label = "Arrived"
		}
		f = append(f, statusFact{label, b.LastArrival.UTC().Format("15:04:05") + " UTC, " + fmtDuration(now.Sub(b.LastArrival)) + " ago"})
	}
	if b.StickyActive && !b.OutageHeld {
		left := time.Duration(res.StickyAfterArrivalS)*time.Second - evalAt.Sub(b.LastArrival)
		if left > 0 {
			f = append(f, statusFact{"Held home for", fmtDuration(left) + " more"})
		}
	}
	if b.BatteryMV != nil {
		f = append(f, statusFact{"Battery", fmt.Sprintf("%.2f V", float64(*b.BatteryMV)/1000)})
	}
	if b.TemperatureC != nil {
		f = append(f, statusFact{"Temperature", fmt.Sprintf("%.1f °C", *b.TemperatureC)})
	}
	return f
}

// ingestBanner is the whole-bridge banner, or nil while ingest is fine.
func ingestBanner(h presence.IngestHealth, mode config.OutagePresenceState) *statusBanner {
	silentTitle := "Ingest has been silent for " + fmtDuration(h.SinceLastPOST) + "."
	if !h.ReceivedSinceStart {
		silentTitle = "No ingest POST since the bridge started " + fmtDuration(h.SinceLastPOST) + " ago."
	}
	switch {
	case h.Outage:
		var told string
		switch mode {
		case config.OutageUnknown:
			told = "Home Assistant is being told every tracked beacon is unknown, because the outage state is set to Unknown."
		case config.OutageUnavailable:
			told = "Every tracked beacon device is unavailable in Home Assistant, because the outage state is set to Unavailable."
		case config.OutageHold:
			told = "Home Assistant keeps every beacon's last state, because the outage state is set to Hold. The Ingest OK sensor is the only sign of the outage."
		default:
			told = "Home Assistant is being told every tracked beacon is not_home, because the outage state is set to Away."
		}
		return &statusBanner{
			Title: silentTitle,
			Body:  told + " Presence is frozen until POSTs resume.",
			Link:  true,
		}
	case h.Frozen:
		body := "Departures are paused until POSTs resume."
		if h.OutageAfter > 0 {
			body = "Departures are paused. If ingest stays silent for " + fmtDuration(h.OutageAfter) + ", the outage state takes effect."
		}
		return &statusBanner{Title: silentTitle, Body: body}
	case h.Catchup:
		return &statusBanner{
			Title: "Ingest is back. The catch-up window closes in " + fmtDuration(h.CatchupLeft) + ".",
			Body:  "A beacon that is heard again publishes its real state at once. Any beacon still not heard when the window closes goes to not_home.",
		}
	}
	return nil
}

// trackPct positions a dBm value on the fixed signal-track scale.
func trackPct(dbm float64) float64 {
	p := (dbm - trackMinDbm) / (trackMaxDbm - trackMinDbm) * 100
	return math.Round(math.Min(100, math.Max(0, p))*10) / 10
}

// kindLabel is the display name for a BeaconKey kind.
func kindLabel(kind string) string {
	switch kind {
	case "ibeacon":
		return "iBeacon"
	case "eddystone_uid":
		return "Eddystone UID"
	case "eddystone_url":
		return "Eddystone URL"
	case "name":
		return "Named"
	case "mfg":
		return "Manufacturer"
	}
	return kind
}
