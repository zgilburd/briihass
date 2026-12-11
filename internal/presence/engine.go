// Package presence is the per-beacon state machine: per-(beacon, AP)
// EWMA RSSI with linear decay, closest-AP-wins zone resolution, and a
// sticky-arrival window. See ADR-0006 for the design.
//
// Hard invariants (do not weaken):
//  1. not_home -> <any zone> publishes on the first qualifying sighting.
//  2. <any zone> -> not_home is suppressed for sticky_after_arrival_s
//     after each arrival.
package presence

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"briihass/internal/clock"
	"briihass/internal/config"
	"briihass/internal/ids"
)

// Engine owns the per-beacon state and emits PresenceEvents to out.
// All public methods are safe for concurrent callers; internal state
// is mutex-protected.
type Engine struct {
	mu  sync.Mutex
	top *config.Topology
	tun *config.Tunables
	clk clock.Clock
	out chan<- PresenceEvent

	beacons map[BeaconKey]*beaconState

	// resolved tunables cached per beacon name; refreshed on
	// ApplyTunables. The presence-engine path is hot, so we avoid
	// re-resolving on every sighting.
	resolved map[string]config.Resolved

	// Metric hooks (optional — nil-safe).
	OnUnknownBeacon func(b BeaconKey, ap string)
	OnUnknownAP     func(b BeaconKey, beaconName, ap string) // fired when an AP is in presence but missing from the zones map
	OnEventEmitted  func(PresenceEvent)
	OnEventDropped  func(PresenceEvent) // fired when the out channel was full

	// dropLogLast is the unix-nanos of the last drop-Warn log. Used to
	// rate-limit the log to one entry per minute so a wedged downstream
	// doesn't flood the logs but the operator still gets an in-process
	// signal even when no OnEventDropped hook is wired.
	dropLogLast atomic.Int64

	// Logger is used for the internal drop-Warn. Defaults to slog.Default
	// if unset; not exported to keep the API surface stable for now.
	Logger *slog.Logger

	// Ingest-silence freeze. lastIngestAt is the engine-clock
	// time of the most recent /ingest POST (NoteIngest), seeded to boot
	// time. While the bridge has heard nothing for longer than
	// freezeAfter, Tick does not run: no decay-driven departures can be
	// published off a broken ingest path. When ingest resumes, every
	// decay/sticky clock is shifted forward by the silence so the engine
	// resumes exactly where it stopped instead of mass-departing. 0
	// disables the freeze.
	lastIngestAt time.Time
	freezeAfter  time.Duration
	// ingestSeen is set by the first NoteIngest of this process, so the
	// admin UI can tell "silent since the last POST" from "no POST yet".
	ingestSeen bool

	// Whole-bridge ingest OUTAGE + restoration catch-up (ADR-0006
	// "outage presence state" addendum). outageAfter is the stale
	// threshold (the watchdog reads outageActive, so this is the only
	// timer); once ingest has been silent that long,
	// Tick enters the outage: every beacon is marked outageHeld and
	// published per tun.Defaults.OutagePresenceState. The first POST after
	// that starts the catch-up window (restore_catchup_s): a beacon
	// sighted inside it publishes its true state immediately; when it
	// ends, every beacon still unsighted is forced to not_home. 0 disables
	// outage handling entirely (gaps of any length keep the #32
	// freeze/resume behavior).
	outageAfter   time.Duration
	outageActive  bool
	catchupActive bool
	catchupStart  time.Time
	// catchupArmed is set once the POST that ended the outage has been
	// fully submitted (NoteIngestDone), so a catch-up window of 0 cannot
	// expire between that POST's NoteIngest and its own sightings.
	catchupArmed bool

	// Startup catch-up (restore_catchup_s, at process start). While
	// startupHold is set, emit drops events for beacons not sighted since
	// boot, so a fresh pod only publishes what it has actually ingested;
	// the previous pod's retained state stays in place for the rest.
	// StartIngestClock arms it (startupArmedAt); the window itself starts
	// at the first /ingest POST after that (startupStart), because the
	// listener binds before the pod is Ready and gets traffic. Tick closes
	// it restore_catchup_s later, publishing every still-unsighted
	// beacon's current view. If no POST ever arrives it closes when the
	// stale outage begins (the outage state is then what HA must see), or
	// StartupFirstIngestMax after arming when outage handling is off.
	startupHold    bool
	startupArmedAt time.Time
	startupStart   time.Time

	// emitSeq counts emit calls (under mu); used to detect "did this
	// recompute publish anything".
	emitSeq uint64
}

// catchupArmGrace bounds how long an un-armed catch-up window (a POST
// whose NoteIngestDone never ran) can outlive restore_catchup_s.
const catchupArmGrace = 10 * time.Second

// DefaultIngestFreezeAfter is the production value main passes to
// SetIngestFreezeAfter: how long the engine tolerates total ingest
// silence before freezing. /ingest normally arrives at ~1–2 POSTs/s (the
// BLE Scan plugin forwards every advert, tracked or not), so a 5 s gap
// already means the input is broken, and it is well under any sane
// t_away_max_s so no false departure slips out before the freeze.
const DefaultIngestFreezeAfter = 5 * time.Second

// dropLogMinInterval is the minimum gap between internal drop-Warn
// log entries. Set high enough that a stalled downstream cannot flood
// the log even if the engine emits at full rate, but low enough that
// the operator sees a fresh entry within the time-to-investigate.
const dropLogMinInterval = time.Minute

// NewEngine constructs an Engine. Beacons from topology are
// pre-registered so Submit can reject unknown beacons cheaply.
func NewEngine(top *config.Topology, tun *config.Tunables, clk clock.Clock, out chan<- PresenceEvent) *Engine {
	tracked := top.Beacons()
	e := &Engine{
		top:      top,
		tun:      tun,
		clk:      clk,
		out:      out,
		beacons:  make(map[BeaconKey]*beaconState, len(tracked)),
		resolved: make(map[string]config.Resolved, len(tracked)),
		// Boot counts as "just heard from ingest": a fresh pod gets one
		// freeze window to receive its first POST before Tick pauses.
		// The freeze itself is off until SetIngestFreezeAfter (main wires
		// it, normally to DefaultIngestFreezeAfter) so callers that never
		// call NoteIngest keep the pure decay model.
		lastIngestAt: clk.Now(),
	}
	for _, b := range tracked {
		id := b.ID()
		e.beacons[id] = newBeaconState(id, b.Name())
		e.resolved[b.Name()] = tun.ResolveFor(b.Name())
	}
	return e
}

// Submit processes one sighting. Synchronous; returns when state is
// updated. Any resulting event is sent to the out channel
// non-blockingly: if the channel is full, the event is dropped (and
// counted via OnEventDropped + a rate-limited internal Warn) rather
// than stalling the ingest path.
// Safe to call from many ingest goroutines.
func (e *Engine) Submit(s Sighting) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.handleSighting(s, e.clk.Now())
}

// Tick runs the fade-out / sticky-expiry checks. Run() calls this on
// a periodic schedule; callers can also drive it manually (admin UI
// "force recompute" button, tests).
//
// While ingest is silent (see NoteIngest) Tick is a no-op: departures are
// frozen so a broken ingest path cannot publish not_home.
func (e *Engine) Tick() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	if !e.outageActive && e.outageAfter > 0 && now.Sub(e.lastIngestAt) > e.outageAfter {
		e.enterOutageLocked(now)
	}
	// After outage entry, so a window closing in the same Tick releases the
	// outage view rather than the restored zone followed by the outage view.
	e.maybeEndStartupCatchupLocked(now)
	if e.ingestFrozenLocked(now) {
		return
	}
	e.maybeEndCatchupLocked(now)
	e.recomputeAll(now, "")
}

// SetIngestOutageAfter enables whole-bridge outage handling with stale
// threshold d (main passes BRIIHASS_INGEST_STALE_AFTER). The engine is the
// single source of truth for staleness: main's watchdog reports
// OutageStatus as HA's "Ingest OK" sensor rather than timing ingest
// itself, so the two can't disagree (audit #6); d <= 0
// disables it (the NewEngine default). Call before Run.
func (e *Engine) SetIngestOutageAfter(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if d < 0 {
		d = 0
	}
	e.outageAfter = d
}

// outageMode is the current global outage mode (live: read on every use,
// so an admin change applies to the next emit).
func (e *Engine) outageModeLocked() config.OutagePresenceState {
	return e.tun.Defaults.OutagePresenceState.Effective()
}

// enterOutageLocked marks every beacon outage-held and publishes its
// outage representation (nothing in hold mode). Re-entering from an
// unfinished catch-up window re-holds the beacons already sighted.
func (e *Engine) enterOutageLocked(now time.Time) {
	e.outageActive = true
	e.catchupActive = false
	mode := e.outageModeLocked()
	e.logger().Warn("ingest outage: holding presence", "mode", mode, "silent_for", now.Sub(e.lastIngestAt))
	for _, bs := range e.beacons {
		if bs.outageHeld && bs.outageRFReset {
			// Re-stale mid-catch-up for a beacon re-sighted but not yet
			// resolved: its pre-outage zone survives only in frozenZone.
			// Put it back before clearing the flag, or hold mode (and the
			// persisted snapshot, in every mode) would fall through to the
			// wiped currentZone and publish a false not_home.
			bs.currentZone, bs.currentAP = bs.frozenZone, bs.frozenAP
		}
		bs.outageHeld = true
		bs.outageRFReset = false
		if mode != config.OutageHold {
			e.emit(e.outageEventLocked(bs, now))
		}
	}
}

// maybeEndCatchupLocked closes the restoration catch-up window once
// restore_catchup_s has elapsed since recovery (and the recovering POST
// was fully processed): every beacon still unsighted is forced to
// not_home directly, rather than resuming its frozen pre-outage zone and
// decaying later (which would flap unknown -> home -> not_home in HA for
// a car that left during the outage).
//
// Never closes while ingest is frozen: forcing not_home off a silent
// ingest path is exactly what the freeze exists to prevent. The frozen
// part of a gap is also excluded from the window (shiftClocksLocked moves
// catchupStart).
func (e *Engine) maybeEndCatchupLocked(now time.Time) {
	if !e.catchupActive || e.ingestFrozenLocked(now) {
		return
	}
	window := time.Duration(e.tun.Defaults.RestoreCatchupS) * time.Second
	elapsed := now.Sub(e.catchupStart)
	if elapsed < window || (!e.catchupArmed && elapsed < window+catchupArmGrace) {
		return
	}
	e.catchupActive = false
	forced := 0
	for _, bs := range e.beacons {
		if !bs.outageHeld {
			continue
		}
		bs.outageHeld = false
		bs.outageRFReset = false
		bs.resetRF()
		e.emit(e.stateEventLocked(bs, now))
		forced++
	}
	e.logger().Info("ingest catch-up window closed", "forced_not_home", forced, "window", window)
}

// outageEventLocked is the outage representation of bs under the current
// mode. Callers skip hold mode (which publishes the live state).
func (e *Engine) outageEventLocked(bs *beaconState, now time.Time) PresenceEvent {
	view := OutageUnknown
	if e.outageModeLocked() == config.OutageAway {
		view = OutageAway
	}
	return PresenceEvent{
		Beacon: bs.id, BeaconName: bs.name, State: NotHome, EmittedAt: now,
		BatteryMV: bs.lastBatteryMV, TemperatureC: bs.lastTemperatureC,
		Outage: view,
	}
}

// publishViewLocked is the event that currently represents bs in HA:
// its outage representation while held (except hold mode), otherwise
// its live state.
func (e *Engine) publishViewLocked(bs *beaconState, now time.Time) PresenceEvent {
	if bs.outageHeld && e.outageModeLocked() != config.OutageHold {
		return e.outageEventLocked(bs, now)
	}
	if bs.outageHeld && bs.outageRFReset {
		// Hold mode, re-sighted but not yet resolved: keep the frozen zone.
		st := NotHome
		if bs.frozenZone != "" {
			st = ids.PresenceState(bs.frozenZone)
		}
		return PresenceEvent{
			Beacon: bs.id, BeaconName: bs.name, State: st, EmittedAt: now,
			BatteryMV: bs.lastBatteryMV, TemperatureC: bs.lastTemperatureC,
		}
	}
	return e.stateEventLocked(bs, now)
}

// NoteIngestDone marks the end of one /ingest POST (after all its
// sightings were submitted). It arms a pending catch-up window so a
// restore_catchup_s of 0 closes it only after the recovering POST's own
// sightings had their chance to publish. Safe to call for every POST.
func (e *Engine) NoteIngestDone() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.catchupActive {
		return
	}
	e.catchupArmed = true
	e.maybeEndCatchupLocked(e.clk.Now())
}

// OutageStatus reports whether a whole-bridge ingest outage is in
// progress and whether the post-recovery catch-up window is open.
func (e *Engine) OutageStatus() (outage, catchup bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.outageActive, e.catchupActive
}

// IngestHealth is a read-only view of the engine's ingest clock and
// outage state, for the admin UI's health header and banners.
type IngestHealth struct {
	// SinceLastPOST is the engine-clock time since the last /ingest POST,
	// or since StartIngestClock / boot when ReceivedSinceStart is false.
	SinceLastPOST time.Duration
	// ReceivedSinceStart: at least one /ingest POST arrived since this
	// process started.
	ReceivedSinceStart bool
	// Frozen: departures are paused because ingest has been silent past
	// the freeze threshold.
	Frozen bool
	// Outage: the whole-bridge stale outage is active (the outage state
	// is being published).
	Outage bool
	// Catchup: the post-outage restoration catch-up window is open.
	// CatchupLeft is the time left in it (0 once elapsed but still
	// waiting for the recovering POST to finish, or while frozen).
	Catchup     bool
	CatchupLeft time.Duration
	// StartupCatchup: the process-start catch-up window is open (only
	// beacons sighted since boot publish). StartupLeft is the time left
	// once the first POST has started the window; StartupWaiting is set
	// while no POST has arrived yet.
	StartupCatchup bool
	StartupWaiting bool
	StartupLeft    time.Duration
	// CatchupWindow is the configured restore_catchup_s.
	CatchupWindow time.Duration
	// FreezeAfter / OutageAfter are the configured freeze and stale
	// thresholds (0 = disabled).
	FreezeAfter time.Duration
	OutageAfter time.Duration
}

// IngestHealth reports the ingest clock and outage state. Read-only.
func (e *Engine) IngestHealth() IngestHealth {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	window := time.Duration(e.tun.Defaults.RestoreCatchupS) * time.Second
	h := IngestHealth{
		SinceLastPOST:      now.Sub(e.lastIngestAt),
		ReceivedSinceStart: e.ingestSeen,
		Frozen:             e.ingestFrozenLocked(now),
		Outage:             e.outageActive,
		Catchup:            e.catchupActive,
		StartupCatchup:     e.startupHold,
		CatchupWindow:      window,
		FreezeAfter:        e.freezeAfter,
		OutageAfter:        e.outageAfter,
	}
	if h.SinceLastPOST < 0 {
		h.SinceLastPOST = 0
	}
	if e.catchupActive && !h.Frozen {
		h.CatchupLeft = max(window-now.Sub(e.catchupStart), 0)
	}
	if e.startupHold {
		if e.startupStart.IsZero() {
			h.StartupWaiting = true
		} else {
			h.StartupLeft = max(window-now.Sub(e.startupStart), 0)
		}
	}
	return h
}

func (e *Engine) logger() *slog.Logger {
	if e.Logger != nil {
		return e.Logger
	}
	return slog.Default()
}

// SetIngestFreezeAfter enables the ingest-silence freeze with threshold
// d (normally DefaultIngestFreezeAfter); d <= 0 disables it (the
// NewEngine default). Call before Run.
func (e *Engine) SetIngestFreezeAfter(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if d < 0 {
		d = 0
	}
	e.freezeAfter = d
}

// NoteIngest records that an /ingest POST arrived (tracked beacons or
// not). Call once per POST, BEFORE submitting its sightings. If the
// engine was frozen, every per-AP sighting clock and sticky-arrival clock
// is shifted forward by the FROZEN part of the silence (gap minus
// freezeAfter): Tick kept running for the first freezeAfter of the gap,
// so that decay was real and must not be undone. Shifting the whole gap
// would resurrect a beacon that genuinely departed inside the pre-freeze
// window (a phantom arrival with no new sighting).
//
// Note the shift also moves the LastSightingTs the admin snapshot shows,
// by the frozen duration.
func (e *Engine) NoteIngest() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	if e.ingestFrozenLocked(now) {
		e.shiftClocksLocked(now.Sub(e.lastIngestAt) - e.freezeAfter)
	}
	if e.startupHold && !e.startupArmedAt.IsZero() && e.startupStart.IsZero() {
		e.startupStart = now
		e.logger().Info("startup catch-up window open (first ingest)",
			"after_listener", now.Sub(e.startupArmedAt),
			"window_s", e.tun.Defaults.RestoreCatchupS)
	}
	if e.outageActive {
		// Recovery from a whole-bridge outage: open the catch-up window.
		// Beacons stay outage-held until sighted (handleSighting) or the
		// window closes (maybeEndCatchupLocked).
		e.outageActive = false
		e.catchupActive = true
		e.catchupStart = now
		e.catchupArmed = false
		e.logger().Info("ingest recovered: catch-up window open",
			"silent_for", now.Sub(e.lastIngestAt),
			"window_s", e.tun.Defaults.RestoreCatchupS)
	}
	e.ingestSeen = true
	e.lastIngestAt = now
}

// StartIngestClock re-seeds the ingest-silence reference to now without
// shifting any clocks. Call immediately before the ingest listener binds:
// boot time (Postgres load, RestoreState, MQTT connect) is not ingest
// silence, and counting it would shift the restored sticky-arrival
// clocks into the future on the first POST.
func (e *Engine) StartIngestClock() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lastIngestAt = e.clk.Now()
	if e.startupHold && e.startupArmedAt.IsZero() {
		e.startupArmedAt = e.lastIngestAt
	}
}

// StartupFirstIngestMax bounds how long the startup catch-up waits for
// its first /ingest POST when whole-bridge outage handling is disabled
// (SetIngestOutageAfter not called). With outage handling on, the wait
// ends at the stale threshold instead. The publisher uses the same bound
// for the startup telemetry hold.
const StartupFirstIngestMax = 60 * time.Second

// BeginStartupCatchup puts a freshly constructed engine in startup
// catch-up: until restore_catchup_s after StartIngestClock, only beacons
// sighted since boot publish. Call once, right after NewEngine and before
// anything can emit (RestoreState, Run, the HA-birth RepublishAll). A
// restore_catchup_s of 0 disables it. One-shot per process: nothing
// re-enters it (MQTT reconnects and HA births publish normally once it
// has closed).
func (e *Engine) BeginStartupCatchup() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.tun.Defaults.RestoreCatchupS <= 0 {
		return
	}
	e.startupHold = true
}

// StartupCatchupActive reports whether the startup catch-up window is
// still open.
func (e *Engine) StartupCatchupActive() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.startupHold
}

// maybeEndStartupCatchupLocked closes the startup window once
// restore_catchup_s (read live, so an admin edit applies) has elapsed
// since the first /ingest POST, publishing the current view of every
// beacon that was held back. It closes early as soon as the engine is in
// a whole-bridge outage (stale threshold reached, whether or not a POST
// arrived first, or restored from a pre-restart outage). With no POST
// and outage handling off, it closes after StartupFirstIngestMax.
func (e *Engine) maybeEndStartupCatchupLocked(now time.Time) {
	if !e.startupHold || e.startupArmedAt.IsZero() {
		return
	}
	window := time.Duration(e.tun.Defaults.RestoreCatchupS) * time.Second
	reason := "window elapsed"
	switch {
	case e.outageActive:
		// Whole-bridge outage (stale threshold reached, before or after a
		// first POST, or restored at boot): HA must get the outage state now.
		reason = "outage"
	case !e.startupStart.IsZero():
		if now.Sub(e.startupStart) < window {
			return
		}
	case e.outageAfter <= 0 && now.Sub(e.startupArmedAt) >= StartupFirstIngestMax:
		reason = "no ingest; first-ingest wait exceeded"
	default:
		return
	}
	e.startupHold = false
	released := 0
	for _, bs := range e.beacons {
		if bs.sightedSinceBoot {
			continue // already publishing live
		}
		e.emit(e.publishViewLocked(bs, now))
		released++
	}
	e.logger().Info("startup catch-up window closed", "released_unsighted", released, "window", window, "reason", reason)
}

// IngestFrozen reports whether departures are currently frozen because
// ingest has been silent for longer than the freeze threshold.
func (e *Engine) IngestFrozen() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ingestFrozenLocked(e.clk.Now())
}

func (e *Engine) ingestFrozenLocked(now time.Time) bool {
	return e.freezeAfter > 0 && now.Sub(e.lastIngestAt) > e.freezeAfter
}

// shiftClocksLocked moves every time-since-sighting / time-since-arrival
// reference forward by d (the length of an ingest silence).
func (e *Engine) shiftClocksLocked(d time.Duration) {
	if d <= 0 {
		return
	}
	if e.catchupActive {
		e.catchupStart = e.catchupStart.Add(d)
	}
	for _, bs := range e.beacons {
		if !bs.lastArrivalTs.IsZero() {
			bs.lastArrivalTs = bs.lastArrivalTs.Add(d)
		}
		for _, ap := range bs.perAP {
			if !ap.lastSightingTs.IsZero() {
				ap.lastSightingTs = ap.lastSightingTs.Add(d)
			}
		}
	}
}

// ApplyTunables swaps in a new tunables document and refreshes the
// per-beacon Resolved cache. Called by the admin UI after a successful
// POST /admin/tunables (Postgres SaveAll). Nil-safe (no-op on nil).
func (e *Engine) ApplyTunables(tun *config.Tunables) {
	if tun == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	prevMode := e.outageModeLocked()
	e.tun = tun
	for _, bs := range e.beacons {
		e.resolved[bs.name] = tun.ResolveFor(bs.name)
	}
	// Live mode change mid-outage / mid-catch-up: re-publish every held
	// beacon in the new representation (hold mode restores the frozen
	// live state). A changed restore_catchup_s is read live by
	// maybeEndCatchupLocked.
	if (e.outageActive || e.catchupActive) && e.outageModeLocked() != prevMode {
		now := e.clk.Now()
		for _, bs := range e.beacons {
			if bs.outageHeld {
				e.emit(e.publishViewLocked(bs, now))
			}
		}
	}
	e.maybeEndCatchupLocked(e.clk.Now())
}

// ApplyTopology swaps in a new allowlist + zone map. Called by the
// admin UI after Promote/Demote/Upsert/DeleteZone. Newly added beacons
// get a fresh empty state; removed beacons have their state evicted
// (so a later re-promote starts clean). Existing beacon state is
// preserved in place — the EWMA values, sticky-arrival timestamp, and
// currently-published zone all remain so a topology refresh mid-arrival
// doesn't flap not_home (ADR-0006 garage-door regression scenario).
//
// Calling with nil is a no-op (defensive guard for paths that build
// topology from store errors).
func (e *Engine) ApplyTopology(top *config.Topology) {
	if top == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.top = top
	tracked := top.Beacons()
	keep := make(map[BeaconKey]struct{}, len(tracked))
	keepNames := make(map[string]struct{}, len(tracked))
	for _, b := range tracked {
		id := b.ID()
		keep[id] = struct{}{}
		keepNames[b.Name()] = struct{}{}
		if _, ok := e.beacons[id]; !ok {
			bs := newBeaconState(id, b.Name())
			// Promoted mid-outage / mid-catch-up: it hasn't been sighted
			// since ingest went stale either, so it is held like the rest
			// (shows the outage state; forced not_home if unsighted when
			// the window closes).
			bs.outageHeld = e.outageActive || e.catchupActive
			e.beacons[id] = bs
		} else {
			e.beacons[id].name = b.Name()
		}
		e.resolved[b.Name()] = e.tun.ResolveFor(b.Name())
	}
	for id := range e.beacons {
		if _, ok := keep[id]; !ok {
			delete(e.beacons, id)
		}
	}
	// Prune stale per-name entries from resolved so the map doesn't grow
	// unbounded across rename + demote cycles.
	for name := range e.resolved {
		if _, ok := keepNames[name]; !ok {
			delete(e.resolved, name)
		}
	}
	// Synthetic emit for any tracked beacon whose currently-published
	// zone label no longer matches its closest-AP-by-effective-RSSI
	// lookup against the new topology. This fires the moment the
	// operator applies a zone-label rename so HA doesn't have to wait
	// for the next sighting or Tick to see the new label.
	//
	// Precondition: only runs against beacons already in a published
	// zone (the `bs.currentZone == ""` continue below guards this).
	// We never resolve to "" here, so the sticky-arrival invariant
	// (not_home is suppressed during the window) is preserved by
	// construction.
	now := e.clk.Now()
	for _, bs := range e.beacons {
		if bs.currentZone == "" || bs.outageHeld {
			continue
		}
		tun := e.resolved[bs.name]
		closestAP, closestKey, closestEff, runnerUpDiff, ok := bs.closestInPresence(tun, now)
		if !ok {
			continue
		}
		newZone := e.top.Zone(closestKey)
		if newZone == "" || newZone == bs.currentZone {
			continue
		}
		bs.currentZone = newZone
		bs.currentAP = closestKey
		bs.candidateAP = ""
		bs.candidateCount = 0
		stickyActive := now.Sub(bs.lastArrivalTs) < time.Duration(tun.StickyAfterArrivalS)*time.Second
		e.emit(buildEvent(bs, closestAP, closestKey, closestEff, runnerUpDiff, now, stickyActive))
	}
}

// RepublishAll emits a current-state PresenceEvent for every tracked
// beacon WITHOUT changing any state. It is read-only w.r.t. the state
// machine (no recompute), so the sticky-arrival / decay invariants
// (ADR-0006) are untouched.
//
// Two callers: the periodic telemetry pump (continuous RSSI/battery/temp
// cadence between zone transitions) and the HA-repave path (birth message
// or admin "Resync HA") — after the publisher clears its seen set, the
// re-emitted events re-assert discovery config + state for every device.
func (e *Engine) RepublishAll() {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	for _, bs := range e.beacons {
		e.emit(e.publishViewLocked(bs, now))
	}
}

// stateEventLocked is bs's current LIVE state as an event, without
// changing any state (RepublishAll's per-beacon body).
func (e *Engine) stateEventLocked(bs *beaconState, now time.Time) PresenceEvent {
	tun := e.resolved[bs.name]
	sticky := bs.currentZone != "" &&
		now.Sub(bs.lastArrivalTs) < time.Duration(tun.StickyAfterArrivalS)*time.Second
	if bs.currentZone != "" {
		if ap, ok := bs.perAP[bs.currentAP]; ok {
			eff := effectiveRSSI(ap, now, tun)
			return buildEvent(bs, ap, bs.currentAP, eff, 0, now, sticky)
		}
		// Published zone but the backing AP state was evicted: re-assert
		// the zone label without AP/RSSI detail rather than flip to
		// not_home (which would be a false departure).
		return PresenceEvent{
			Beacon: bs.id, BeaconName: bs.name,
			State: ids.PresenceState(bs.currentZone), StickyActive: sticky,
			EmittedAt: now, BatteryMV: bs.lastBatteryMV, TemperatureC: bs.lastTemperatureC,
		}
	}
	return PresenceEvent{
		Beacon: bs.id, BeaconName: bs.name, State: NotHome,
		EmittedAt: now, BatteryMV: bs.lastBatteryMV, TemperatureC: bs.lastTemperatureC,
	}
}

// RestoreState rehydrates published zones from a persisted snapshot so a
// fresh pod boots warm. For each snapshot whose beacon is still tracked
// and whose zone is non-empty, it re-asserts the published zone + backing
// AP. Snapshots for beacons no longer on the allowlist are ignored (a
// stale row would re-create state for something we no longer track); a
// not_home snapshot leaves the zone cold (it already is). Last known
// telemetry (battery/temperature) is restored for EVERY tracked snapshot,
// not_home included, so the first post-boot publish still declares the
// HA voltage/temperature components instead of dropping them until the
// next TLM frame. Returns the number of zones restored.
//
// The restart is treated as a FRESH arrival (lastArrivalTs = now), not the
// persisted arrival time. A new pod's per-AP map starts empty, so the
// first Tick sees no AP in presence; if we trusted a persisted arrival
// time that had already aged past the sticky-arrival window, that Tick
// would publish a false not_home before the first live scan lands — the
// mid-deploy away-flap this whole feature exists to prevent. Granting a
// full sticky window (ADR-0006) holds the zone until live scans (~1–2/s)
// rebuild per-AP presence; a beacon that genuinely never reappears still
// ages out to not_home once the window expires.
//
// Must be called after NewEngine and before the ingest listener starts,
// while no other goroutine touches the engine.
func (e *Engine) RestoreState(snaps []BeaconSnapshot) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	n := 0
	persisted := make(map[BeaconKey]bool, len(snaps))
	defer func() {
		// Booting into a restored outage: a beacon with no persisted row
		// (first tracked after the last flush) hasn't been sighted since
		// ingest went stale either, so hold it like the rest.
		if !e.outageActive {
			return
		}
		for id, bs := range e.beacons {
			if !persisted[id] {
				bs.outageHeld = true
			}
		}
	}()
	for _, sn := range snaps {
		bs, ok := e.beacons[sn.Beacon]
		if !ok {
			continue
		}
		persisted[sn.Beacon] = true
		if sn.BatteryMV != nil {
			bs.lastBatteryMV = sn.BatteryMV
		}
		if sn.TemperatureC != nil {
			bs.lastTemperatureC = sn.TemperatureC
		}
		if sn.OutageHeld {
			// Persisted mid-outage: keep publishing the outage state, never
			// the frozen pre-outage zone (which would be a false not_home ->
			// home edge under away mode). The boot is treated as still in
			// the outage, so the first POST opens the catch-up window that
			// releases or force-departs it.
			bs.outageHeld = true
			e.outageActive = true
		}
		if sn.CurrentZone == "" {
			continue
		}
		bs.currentZone = sn.CurrentZone
		bs.currentAP = sn.CurrentAP
		bs.lastArrivalTs = now
		n++
	}
	return n
}

// IsTracked reports whether b is on the current allowlist. Used by the
// ingest path to decide whether to forward the sighting to Submit (and
// whether the observation row should be flagged tracked=true).
func (e *Engine) IsTracked(b BeaconKey) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	bs, ok := e.beacons[b]
	if !ok {
		return "", false
	}
	return bs.name, true
}

// Snapshot returns a point-in-time copy of every tracked beacon's
// state for read-only consumers (the admin UI). Safe to call from
// any goroutine; briefly acquires the engine mutex.
func (e *Engine) Snapshot() EngineSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clk.Now()
	// While ingest is frozen Tick does not run and the decay/sticky clocks
	// are shifted forward on recovery, so the engine's own view stops at
	// the moment the freeze began. Evaluate there, not at now, or the
	// snapshot shows decay the engine will never apply.
	evalAt := now
	if e.ingestFrozenLocked(now) {
		evalAt = e.lastIngestAt.Add(e.freezeAfter)
	}
	out := EngineSnapshot{AsOf: now, EvalAt: evalAt, Beacons: make([]BeaconSnapshot, 0, len(e.beacons))}
	for id, bs := range e.beacons {
		tun := e.resolved[bs.name]
		bsnap := BeaconSnapshot{
			Beacon:       id,
			Name:         bs.name,
			CurrentZone:  bs.currentZone,
			CurrentAP:    bs.currentAP,
			LastArrival:  bs.lastArrivalTs,
			StickyActive: bs.currentZone != "" && evalAt.Sub(bs.lastArrivalTs) < time.Duration(tun.StickyAfterArrivalS)*time.Second,
			BatteryMV:    bs.lastBatteryMV,
			TemperatureC: bs.lastTemperatureC,
			OutageHeld:   bs.outageHeld,
		}
		if bs.outageHeld && bs.outageRFReset {
			// Persist / display the frozen pre-outage zone, not the
			// in-progress rebuild (restart keeps hold mode's last state).
			bsnap.CurrentZone, bsnap.CurrentAP = bs.frozenZone, bs.frozenAP
			bsnap.StickyActive = false
		}
		for mac, ap := range bs.perAP {
			eff := effectiveRSSI(ap, evalAt, tun)
			bsnap.APs = append(bsnap.APs, APSnapshot{
				Mac:            mac,
				Name:           ap.apName,
				Zone:           e.top.Zone(mac),
				LastRSSI:       ap.lastRSSI,
				EWMARSSI:       ap.ewmaRSSI,
				EffectiveRSSI:  eff,
				LastSightingTs: ap.lastSightingTs,
				InPresence:     eff >= float64(tun.PresenceFloorDbm),
			})
		}
		out.Beacons = append(out.Beacons, bsnap)
	}
	return out
}

// EngineSnapshot is the read-only view of engine state exposed to the
// admin UI. All times are wall clock from the engine's Clock.
type EngineSnapshot struct {
	AsOf time.Time
	// EvalAt is when decay and the sticky window were evaluated: AsOf,
	// except while ingest is frozen, when it is the moment the freeze
	// began (the engine's clocks stop there).
	EvalAt  time.Time
	Beacons []BeaconSnapshot
}

// BeaconSnapshot is the per-beacon slice of the engine snapshot.
type BeaconSnapshot struct {
	Beacon       BeaconKey
	Name         string
	CurrentZone  string // "" means not_home
	CurrentAP    string
	LastArrival  time.Time
	StickyActive bool
	APs          []APSnapshot

	// Latest telemetry (nil when never reported).
	BatteryMV    *int
	TemperatureC *float64

	// OutageHeld: HA is being shown the ingest-outage state for this beacon
	// (not re-sighted as present since a stale outage). CurrentZone is then
	// the frozen pre-outage zone, NOT what HA sees (except in hold mode).
	OutageHeld bool
}

// APSnapshot is the per-(beacon, AP) slice — what an operator needs
// to see why an AP is/isn't in presence.
type APSnapshot struct {
	Mac            string
	Name           string
	Zone           string // the AP's area label from the topology ("" = none)
	LastRSSI       int
	EWMARSSI       float64
	EffectiveRSSI  float64
	LastSightingTs time.Time
	InPresence     bool
}

// Run drives Tick on a 1-second cadence until ctx is cancelled. Call
// from a goroutine; cancel ctx for graceful shutdown.
func (e *Engine) Run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			e.Tick()
		}
	}
}

// --- internal -----------------------------------------------------

// handleSighting must be called with the mutex held.
func (e *Engine) handleSighting(s Sighting, now time.Time) {
	bs, ok := e.beacons[s.Beacon]
	if !ok {
		// Unknown beacon — drop with optional metric hook.
		if e.OnUnknownBeacon != nil {
			e.OnUnknownBeacon(s.Beacon, s.APMac)
		}
		return
	}
	bs.sightedSinceBoot = true

	// Outage-held beacon (ingest went stale; catch-up window open). The
	// first sighting discards the stale pre-outage RF state so the beacon
	// rebuilds from post-recovery sightings only. It stays held — still
	// showing the outage state — until those sightings resolve it PRESENT
	// (an arrival in a mapped zone), which publishes its true state at
	// once. A sighting that doesn't (below the presence floor, unmapped
	// AP) publishes nothing: only the window closing forces not_home.
	// Releasing it early as not_home would flap not_home -> home when a
	// slower AP's POST lands a moment later (each POST is one gateway).
	if bs.outageHeld {
		if !bs.outageRFReset {
			bs.frozenZone, bs.frozenAP = bs.currentZone, bs.currentAP
			bs.resetRF()
			bs.outageRFReset = true
		}
		defer func() {
			if bs.currentZone != "" {
				bs.outageHeld = false
				bs.outageRFReset = false
			}
		}()
	}

	apKey := strings.ToLower(s.APMac)
	tun := e.resolved[bs.name]
	ap, fresh := bs.perAP[apKey]
	if !fresh {
		ap = &apState{
			apName:   s.APName,
			ewmaRSSI: float64(s.RSSI),
		}
		bs.perAP[apKey] = ap
	} else {
		// EWMA: new = alpha*raw + (1-alpha)*old
		ap.ewmaRSSI = tun.Alpha*float64(s.RSSI) + (1-tun.Alpha)*ap.ewmaRSSI
		ap.apName = s.APName // keep latest in case the operator renamed the AP
	}
	ap.lastRSSI = s.RSSI
	ap.lastSightingTs = now
	ap.lastSeenAt = s.At

	// Latest telemetry wins; absent fields preserve the last known value so
	// a beacon that interleaves iBeacon and TLM frames keeps its battery
	// reading between TLM frames.
	if s.BatteryMV != nil {
		bs.lastBatteryMV = s.BatteryMV
	}
	if s.TemperatureC != nil {
		bs.lastTemperatureC = s.TemperatureC
	}

	e.recomputeOne(bs, now, apKey)
}

// recomputeAll is the tick path: walk all beacons and re-evaluate
// for fade-outs. Hysteresis confirm counts are NOT advanced by ticks
// (per ADR-0006: K is consecutive sightings, not consecutive ticks).
func (e *Engine) recomputeAll(now time.Time, fromAP string) {
	for _, bs := range e.beacons {
		if bs.outageHeld {
			continue // outage representation held until sighted or catch-up ends
		}
		e.recomputeOne(bs, now, fromAP)
	}
}

// recomputeOne evaluates one beacon's state at time `now`. If
// fromAP != "", this came from a sighting and the hysteresis confirm
// counter can advance; otherwise (fromAP == "") it's a tick and
// confirm counters do not change.
func (e *Engine) recomputeOne(bs *beaconState, now time.Time, fromAP string) {
	tun := e.resolved[bs.name]

	closestAP, closestKey, closestEff, runnerUpDiff, inPresence := bs.closestInPresence(tun, now)

	// Sticky window check: only meaningful when we currently publish a zone.
	stickyActive := bs.currentZone != "" &&
		now.Sub(bs.lastArrivalTs) < time.Duration(tun.StickyAfterArrivalS)*time.Second

	// t_away_max_s safety bound: outside the sticky window, if no AP
	// has reported in this long, force not_home regardless of any
	// odd decay math.
	freshest := bs.freshestSightingTs()
	forceAway := !freshest.IsZero() &&
		now.Sub(freshest) > time.Duration(tun.TAwayMaxS)*time.Second &&
		!stickyActive

	// ---------- Case A: no AP in presence ----------
	if !inPresence || forceAway {
		if bs.currentZone == "" {
			// Already not_home, nothing to publish.
			return
		}
		if stickyActive && !forceAway {
			// Hold last published zone; sticky window is suppressing
			// the departure.
			return
		}
		// Departure edge: publish not_home.
		prevAP := bs.currentAP
		ev := PresenceEvent{
			Beacon:       bs.id,
			BeaconName:   bs.name,
			State:        NotHome,
			LastSeen:     freshest, // best info we have
			StickyActive: false,
			EmittedAt:    now,
		}
		// Carry forward the AP info from the previous published zone
		// for context, plus its last RSSI snapshot if still around.
		if ap, ok := bs.perAP[prevAP]; ok {
			ev.APMac = prevAP
			ev.APName = ap.apName
			ev.RSSIRaw = ap.lastRSSI
			ev.RSSIEWMA = ap.ewmaRSSI
			ev.RSSIEffective = effectiveRSSI(ap, now, tun)
			ev.LastSeen = ap.lastSeenAt
		}
		bs.currentZone = ""
		bs.currentAP = ""
		bs.candidateAP = ""
		bs.candidateCount = 0
		e.emit(ev)
		return
	}

	// At least one AP has presence.
	closestZone := e.top.Zone(closestKey)
	if closestZone == "" {
		// Closest AP is in presence but missing from the zones map —
		// the bridge can't publish a zone it can't name. Surface via
		// OnUnknownAP so an operator sees the misconfiguration; without
		// the hook this becomes a silent fade-out (the garage-door SLO
		// breaker).
		if e.OnUnknownAP != nil {
			e.OnUnknownAP(bs.id, bs.name, closestKey)
		}
		return
	}

	// ---------- Case B: arrival from not_home — IMMEDIATE ----------
	if bs.currentZone == "" {
		bs.currentZone = closestZone
		bs.currentAP = closestKey
		bs.lastArrivalTs = now
		bs.candidateAP = ""
		bs.candidateCount = 0
		e.emit(buildEvent(bs, closestAP, closestKey, closestEff, runnerUpDiff, now, true))
		return
	}

	// ---------- Case C: already in a zone — check for changes ----------

	// If the published-zone AP is no longer in presence, switch
	// immediately to the closest. No hysteresis: we cannot stay on
	// an AP that's faded out.
	currentAP, currentOK := bs.perAP[bs.currentAP]
	currentEff := -1e9
	if currentOK {
		currentEff = effectiveRSSI(currentAP, now, tun)
	}
	if !currentOK || currentEff < float64(tun.PresenceFloorDbm) {
		bs.currentZone = closestZone
		bs.currentAP = closestKey
		bs.candidateAP = ""
		bs.candidateCount = 0
		e.emit(buildEvent(bs, closestAP, closestKey, closestEff, runnerUpDiff, now, stickyActive))
		return
	}

	// Same AP still closest. Almost always nothing to publish — but
	// check for a zone-label drift first: an operator may have just
	// renamed the zone for this AP via /admin/zones, and Tick is the
	// load-bearing place to surface the new label when the closest
	// AP per RSSI hasn't reported in long enough that ApplyTopology's
	// synthetic emit would have skipped it.
	if closestKey == bs.currentAP {
		bs.candidateAP = ""
		bs.candidateCount = 0
		if closestZone != bs.currentZone {
			bs.currentZone = closestZone
			e.emit(buildEvent(bs, closestAP, closestKey, closestEff, runnerUpDiff, now, stickyActive))
		}
		return
	}

	// Different AP is closest. Compare zones.
	if closestZone == bs.currentZone {
		// Same zone, different AP — no public state change. Reset
		// candidate tracking but keep current AP (no need to flip).
		bs.candidateAP = ""
		bs.candidateCount = 0
		return
	}

	// Different zone. Apply hysteresis. Confirm counter only advances
	// on sightings, never on ticks.
	if fromAP == "" {
		return
	}

	gap := closestEff - currentEff
	if gap < tun.HysteresisDb {
		bs.candidateAP = ""
		bs.candidateCount = 0
		return
	}

	if bs.candidateAP == closestKey {
		bs.candidateCount++
	} else {
		bs.candidateAP = closestKey
		bs.candidateCount = 1
	}
	if bs.candidateCount < tun.ConfirmCount {
		return
	}

	// Confirmed — switch zones.
	bs.currentZone = closestZone
	bs.currentAP = closestKey
	bs.candidateAP = ""
	bs.candidateCount = 0
	e.emit(buildEvent(bs, closestAP, closestKey, closestEff, runnerUpDiff, now, stickyActive))
}

func buildEvent(bs *beaconState, ap *apState, apKey string, eff, runnerUpDiff float64, now time.Time, sticky bool) PresenceEvent {
	return PresenceEvent{
		Beacon:                    bs.id,
		BeaconName:                bs.name,
		State:                     ids.PresenceState(bs.currentZone),
		APMac:                     apKey,
		APName:                    ap.apName,
		RSSIRaw:                   ap.lastRSSI,
		RSSIEWMA:                  ap.ewmaRSSI,
		RSSIEffective:             eff,
		RSSIRunnerUpEffectiveDiff: runnerUpDiff,
		LastSeen:                  ap.lastSeenAt,
		StickyActive:              sticky,
		EmittedAt:                 now,
		BatteryMV:                 bs.lastBatteryMV,
		TemperatureC:              bs.lastTemperatureC,
	}
}

// emit invokes OnEventEmitted / OnEventDropped while the caller holds
// e.mu (every caller — handleSighting, ApplyTopology, Tick — locks
// before calling). Hook implementations MUST NOT re-enter the engine
// (Submit, ApplyTopology, Snapshot, IsTracked) or they will deadlock
// against their own caller. Today the only wired hooks publish to
// Prometheus and are safe; this comment is the contract for future
// additions.
func (e *Engine) emit(ev PresenceEvent) {
	if e.startupHold {
		if bs, ok := e.beacons[ev.Beacon]; ok && !bs.sightedSinceBoot {
			return // startup catch-up: keep the retained state for now
		}
	}
	e.emitSeq++
	if e.OnEventEmitted != nil {
		e.OnEventEmitted(ev)
	}
	if e.out == nil {
		return
	}
	// Non-blocking send: if downstream is wedged we'd rather drop than
	// stall the ingest path. The drop is recorded via OnEventDropped so
	// /metrics surfaces "events vanishing on the garage-door arrival
	// edge" — the alternative was a silent loss with no log or counter.
	//
	// Also emits a rate-limited Warn from inside the engine so a caller
	// that wires the engine without the OnEventDropped hook still gets
	// an in-process signal that events are being dropped.
	select {
	case e.out <- ev:
	default:
		if e.OnEventDropped != nil {
			e.OnEventDropped(ev)
		}
		e.maybeLogDrop(ev)
	}
}

// maybeLogDrop emits a Warn at most once per dropLogMinInterval. Cheap
// atomic-based throttle; under a saturated downstream this still
// produces one log entry per minute, never a flood. Uses the engine's
// injected Clock so tests with a fake clock can advance time
// deterministically across drop events.
func (e *Engine) maybeLogDrop(ev PresenceEvent) {
	now := e.clk.Now().UnixNano()
	prev := e.dropLogLast.Load()
	if prev != 0 && time.Duration(now-prev) < dropLogMinInterval {
		return
	}
	if !e.dropLogLast.CompareAndSwap(prev, now) {
		return // lost race; another goroutine just logged
	}
	logger := e.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("presence engine dropped event (out channel saturated)",
		"beacon", ev.BeaconName,
		"state", ev.State,
		"ap", ev.APMac,
		"throttle", dropLogMinInterval.String())
}

// effectiveRSSI applies the linear-decay model to a single AP's
// current EWMA + last-sighting age.
func effectiveRSSI(ap *apState, now time.Time, tun config.Resolved) float64 {
	if ap.lastSightingTs.IsZero() {
		return -1e9
	}
	age := now.Sub(ap.lastSightingTs).Seconds()
	grace := float64(tun.GracePeriodS)
	if age <= grace {
		return ap.ewmaRSSI
	}
	return ap.ewmaRSSI - tun.DecayRateDbPerS*(age-grace)
}
