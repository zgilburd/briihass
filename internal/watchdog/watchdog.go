// Package watchdog decides whether the bridge's BLE input is alive.
//
// The vRIoT BLE Scan plugin POSTs /ingest continuously (~1–2/s: every
// advert is forwarded, tracked or not), so total /ingest silence longer
// than a short threshold means the input path is broken (plugin stopped,
// Traefik route or allowlist broken, vRIoT down) rather than "nobody is
// home". The watchdog turns that into one fresh/stale signal that the MQTT
// publisher surfaces to Home Assistant. /heartbeat (~75 s
// cadence) is tracked for display only; it is too slow to gate freshness.
package watchdog

import (
	"context"
	"sync"
	"time"

	"briihass/internal/clock"
)

// DefaultStaleAfter is the /ingest silence after which ingest is stale.
const DefaultStaleAfter = 30 * time.Second

// DefaultRepublishEvery is how often the current state (healthy or stale)
// is re-sent without a transition, so a lost or out-of-order publish
// heals within one period. A terminating pod can't fight the live one:
// it loses traffic at SIGTERM and is killed (terminationGracePeriod 30 s)
// before it could go stale.
const DefaultRepublishEvery = 10 * time.Second

// Health is one ingest-health observation.
type Health struct {
	OK            bool
	LastIngest    time.Time // zero = none since boot
	LastHeartbeat time.Time // zero = none since boot
}

// Options configures a Watchdog.
type Options struct {
	StaleAfter time.Duration // 0 = never stale (check disabled); pass DefaultStaleAfter for the default
	// Stale, when set, is the single source of truth for the fresh/stale
	// verdict and StaleAfter is ignored. main wires it to the presence
	// engine's outage flag so the bridge "Ingest OK" sensor and the
	// engine's whole-bridge outage can never disagree (audit #6: two
	// independent 30 s timers on separate tickers could straddle a POST).
	// Must not call back into the Watchdog.
	Stale          func() bool
	RepublishEvery time.Duration // default DefaultRepublishEvery
	CheckEvery     time.Duration // default 1s
	Clock          clock.Clock   // default clock.Real
	// OnChange is called with the current Health on every fresh<->stale
	// transition, and every RepublishEvery. Required.
	OnChange func(Health)
}

// Watchdog tracks ingest freshness. NoteIngest / NoteHeartbeat are safe
// for concurrent callers; Run drives OnChange from one goroutine.
type Watchdog struct {
	opts Options

	mu            sync.Mutex
	bootAt        time.Time
	lastIngest    time.Time
	lastHeartbeat time.Time
	ok            bool
	recovered     chan struct{} // signalled on a stale->fresh NoteIngest, and on the first ingest/heartbeat since boot
}

// New returns a Watchdog that starts healthy: boot counts as fresh for
// one StaleAfter window so a rollout doesn't blip every entity
// unavailable before the first POST lands.
func New(opts Options) *Watchdog {
	if opts.StaleAfter < 0 {
		opts.StaleAfter = 0
	}
	if opts.RepublishEvery <= 0 {
		opts.RepublishEvery = DefaultRepublishEvery
	}
	if opts.CheckEvery <= 0 {
		opts.CheckEvery = time.Second
	}
	if opts.Clock == nil {
		opts.Clock = clock.Real{}
	}
	return &Watchdog{
		opts:      opts,
		bootAt:    opts.Clock.Now(),
		ok:        true,
		recovered: make(chan struct{}, 1),
	}
}

// Start re-seeds the boot grace reference to now. Call immediately
// before the ingest listener binds so boot time isn't counted as
// silence.
func (w *Watchdog) Start() {
	w.mu.Lock()
	w.bootAt = w.opts.Clock.Now()
	w.mu.Unlock()
}

// NoteIngest records an /ingest POST. A stale->fresh recovery is
// signalled to Run immediately (no waiting for the next check tick), so
// Home Assistant flips back to healthy on the first POST.
func (w *Watchdog) NoteIngest() {
	w.mu.Lock()
	first := w.lastIngest.IsZero()
	w.lastIngest = w.opts.Clock.Now()
	wasStale := !w.ok
	if w.opts.Stale == nil {
		w.ok = true
	}
	// With an external verdict, recovery is whatever Stale reports; the
	// signal below makes Run re-check (and publish) at once.
	w.mu.Unlock()
	// The first POST since boot also reports at once, so its timestamp
	// reaches HA without waiting for the next periodic republish.
	if wasStale || first {
		select {
		case w.recovered <- struct{}{}:
		default:
		}
	}
}

// NoteHeartbeat records a /heartbeat POST (display only). The first one
// since boot is reported at once (see NoteIngest).
func (w *Watchdog) NoteHeartbeat() {
	w.mu.Lock()
	first := w.lastHeartbeat.IsZero()
	w.lastHeartbeat = w.opts.Clock.Now()
	w.mu.Unlock()
	if first {
		select {
		case w.recovered <- struct{}{}:
		default:
		}
	}
}

// Health returns the current health, re-evaluating staleness.
func (w *Watchdog) Health() Health {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.evalLocked()
	return w.healthLocked()
}

func (w *Watchdog) healthLocked() Health {
	return Health{OK: w.ok, LastIngest: w.lastIngest, LastHeartbeat: w.lastHeartbeat}
}

// evalLocked applies the stale rule; returns true on a fresh->stale edge
// (and, with an external Stale verdict, on a stale->fresh edge too).
func (w *Watchdog) evalLocked() bool {
	if w.opts.Stale != nil {
		ok := !w.opts.Stale()
		changed := ok != w.ok
		w.ok = ok
		return changed
	}
	if w.opts.StaleAfter == 0 {
		return false // disabled: never stale
	}
	ref := w.lastIngest
	if ref.IsZero() {
		ref = w.bootAt
	}
	stale := w.opts.Clock.Now().Sub(ref) > w.opts.StaleAfter
	if stale && w.ok {
		w.ok = false
		return true
	}
	return false
}

// Check evaluates staleness once and reports the Health plus whether it
// changed (fresh->stale; either direction with an external Stale). Exposed for deterministic tests; Run calls it.
func (w *Watchdog) Check() (Health, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	changed := w.evalLocked()
	return w.healthLocked(), changed
}

// Run publishes the initial health, then transitions and periodic
// republishes, until ctx is done.
func (w *Watchdog) Run(ctx context.Context) {
	check := time.NewTicker(w.opts.CheckEvery)
	defer check.Stop()
	clk := w.opts.Clock
	h, _ := w.Check()
	w.opts.OnChange(h)
	lastSent := clk.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.recovered:
			h, _ := w.Check()
			w.opts.OnChange(h)
			lastSent = clk.Now()
		case <-check.C:
			h, changed := w.Check()
			if changed || clk.Now().Sub(lastSent) >= w.opts.RepublishEvery {
				w.opts.OnChange(h)
				lastSent = clk.Now()
			}
		}
	}
}
