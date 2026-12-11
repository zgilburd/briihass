// Package mqtt publishes briihass presence events to a Mosquitto
// broker using Home Assistant's MQTT Discovery convention. See
// ADR-0002 for the contract.
package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"briihass/internal/config"
	"briihass/internal/presence"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// OnMarshalFailed is the optional callback fired when a JSON marshal
// for an outbound payload fails. kind is "discovery" or "attributes".
// Wired to a labeled Prometheus counter in main; nil-safe.
type OnMarshalFailed func(kind string)

// Options configures the publisher.
type Options struct {
	// BrokerURL is the paho scheme://host:port, e.g.
	//   tcp://localhost:1883
	BrokerURL string

	// Username and Password authenticate against the broker.
	// Both required (run the broker with allow_anonymous false).
	Username string
	Password string

	// ClientID is the paho client identifier. Defaults to "briihass".
	// Must be unique per running instance (see ResolveClientID) and
	// stable for the life of the process.
	ClientID string

	// DiscoveryPrefix is the topic root HA's MQTT integration scans.
	// Defaults to "homeassistant".
	DiscoveryPrefix string

	// HABirthTopic is the topic HA publishes its birth/will message to
	// ("online"/"offline"). On "online" the publisher re-asserts all
	// discovery configs (the recommended HA repave trigger). Defaults to
	// "homeassistant/status".
	HABirthTopic string

	// BufferSize bounds the in-memory queue between the engine and the
	// drain goroutine. Oldest events drop on overflow. Default 5000. While
	// the broker is unreachable the drain skips events instead of
	// buffering them (see Run): every (re)connect re-asserts current state
	// via OnHAOnline, and replaying stale presence edges late would be
	// worse than dropping them.
	BufferSize int

	// ConnectTimeout caps how long Connect waits for the first connect.
	// Connect returning an error does NOT stop the client: it keeps
	// retrying every ConnectRetryInterval (paho ConnectRetry), and after
	// the first success reconnects use paho's exponential backoff.
	ConnectTimeout time.Duration

	// ConnectRetryInterval is the wait between initial connect attempts
	// while the broker has never been reached. Default 5s.
	ConnectRetryInterval time.Duration

	// Logger receives info/warn/error logs. Required.
	Logger *slog.Logger

	// OnMarshalFailed is called on each outbound JSON-marshal failure.
	// Optional; nil-safe.
	OnMarshalFailed OnMarshalFailed
}

func (o *Options) applyDefaults() {
	if o.ClientID == "" {
		o.ClientID = "briihass"
	}
	if o.DiscoveryPrefix == "" {
		o.DiscoveryPrefix = "homeassistant"
	}
	if o.HABirthTopic == "" {
		o.HABirthTopic = "homeassistant/status"
	}
	if o.BufferSize <= 0 {
		o.BufferSize = 5000
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 10 * time.Second
	}
	if o.ConnectRetryInterval <= 0 {
		o.ConnectRetryInterval = 5 * time.Second
	}
}

// Publisher owns a paho MQTT client and a bounded send queue. The
// pipeline produces PresenceEvents into Publish() and a single
// background goroutine in Run() drains them to the broker.
type Publisher struct {
	opts Options
	cli  paho.Client

	// queue carries (event, isFirstSeen) tuples. Tracked separately
	// from the engine so retained Discovery messages publish only on
	// first observation.
	queue chan queueItem

	// seen tracks entities we've already sent the device discovery config
	// for. Cleared on our reconnect AND on an HA birth ("online") message
	// so config is re-asserted. seenIDs is a parallel map keyed by the
	// same entityID so an orphan reconcile can reconstruct the BeaconKey
	// for a remove without re-parsing the slug. hasVoltage/hasTemp track
	// which optional sensor components have been declared per entity
	// (lazy growth — the config is re-published to add a component the
	// first time its telemetry appears). All four are cleared together.
	mu         sync.Mutex
	seen       map[string]struct{}
	seenIDs    map[string]presence.BeaconKey
	hasVoltage map[string]bool
	hasTemp    map[string]bool

	// ingest is the last health handed to SetIngestHealth (starts OK so
	// a fresh connect before the watchdog's first report doesn't mark
	// every device unavailable). Guarded by mu.
	ingest IngestHealth
	// outageMode decides whether stale ingest takes the beacon devices'
	// ingest_availability offline (only "unavailable"). Guarded by mu.
	outageMode config.OutagePresenceState

	// healthPubMu serializes every ingest-health publish (watchdog and
	// connect/birth paths) and each one re-reads p.ingest under it, so an
	// older value can never be published after a newer one.
	// lastBridgeTelemetry throttles the bridge telemetry (the Ingest OK
	// attributes; recorder churn); guarded by healthPubMu.
	healthPubMu         sync.Mutex
	lastBridgeTelemetry time.Time
	lastBridgeOK        bool

	// Startup catch-up hold for the bridge telemetry (guarded by
	// healthPubMu). The telemetry is ONE retained JSON message, so
	// publishing it before this process has seen an /ingest and a
	// /heartbeat would replace the previous pod's good timestamps with
	// missing fields (HA: unknown). See bootTelemetryHeldLocked for the
	// release rule. bootArmedAt is set by StartStartupCatchupClock;
	// bootWindowStart is the first /ingest time seen (the window opens at
	// the first POST, like the engine's); bootFirstIngestMax defaults to
	// presence.StartupFirstIngestMax (a field so tests can shorten it).
	bootTelemetryHold  bool
	bootCatchup        time.Duration
	bootArmedAt        time.Time
	bootWindowStart    time.Time
	bootFirstIngestMax time.Duration
	// lastTelemetryHadIngest/Heartbeat record which timestamp fields the
	// last published telemetry carried, so a field appearing for the first
	// time (e.g. the first /heartbeat after a catch-up release) publishes
	// at once instead of waiting out bridgeTelemetryEvery.
	lastTelemetryHadIngest    bool
	lastTelemetryHadHeartbeat bool

	// onMarshalFailed counts MQTT JSON-marshal failures by kind
	// ("discovery"|"state"). Optional; nil-safe. Wired in main to
	// reg.MQTTMarshalFailed.WithLabelValues so a stuck marshal path is
	// distinguishable from broker-side publish failures on /metrics.
	onMarshalFailed func(kind string)

	// onHAOnline (SetOnHAOnline) fires when an HA birth "online" message
	// arrives, on every MQTT (re)connect, and from ResyncDiscovery. Wired
	// in main to engine.RepublishAll so every device's config + state is
	// re-asserted. Nil-safe. Runs after the seen/declared maps are
	// cleared, so the re-emitted events re-publish discovery config.
	// Atomic: paho's connect handler can read it on its own goroutine at
	// any time (ConnectRetry), including while main is still wiring it.
	onHAOnline atomic.Pointer[func()]

	// isTracked reports whether a beacon is currently on the engine's
	// allowlist. handle drops any event for a beacon it rejects, so an
	// event that was already in flight when the beacon was demoted (in
	// the engine->publisher channel, or emitted by a concurrent
	// RepublishAll) can't re-publish a retained discovery config after
	// the demote's remove and resurrect the device in HA (audit #7).
	// Demote applies the new topology BEFORE enqueueing the remove, so
	// every stale event that reaches handle after the remove is rejected;
	// a re-promote makes the beacon tracked again with no extra step.
	// Set via SetIsTracked (main wires engine.IsTracked). Unset = publish
	// everything. Never called with p.mu held. Atomic like onHAOnline, so
	// wiring order against Run doesn't matter.
	isTracked atomic.Pointer[func(presence.BeaconKey) bool]

	dropped atomic.Uint64
	skipped atomic.Uint64

	// pendingRemoves holds demotes the drain skipped while disconnected,
	// keyed by entity ID. clearSeen on reconnect wipes seenIDs, so neither
	// RepublishAll (tracked beacons only) nor RepublishOrphans could find
	// them again; the connect handler and the drain replay them instead.
	// Guarded by mu.
	pendingRemoves map[string]presence.BeaconKey
	pubOK          atomic.Uint64
	pubErr         atomic.Uint64

	// shuttingDown is set at the top of Close. It disables the
	// availability self-heal so this instance's own shutdown "offline"
	// (and anything after it) is never answered with "online".
	shuttingDown atomic.Bool
	// healPending coalesces bursts of "offline" into one republish;
	// lastHeal (unix nanos) rate-limits republishes to selfHealMinInterval.
	healPending atomic.Bool
	lastHeal    atomic.Int64
	// availMu orders the self-heal against Close. selfHeal holds it across
	// its shuttingDown check AND the completion of its retained "online"
	// publish; Close takes it to set shuttingDown. So a heal either lands
	// (PUBACKed) before Close's "offline" or never publishes, and a heal can't
	// leave a scaled-down bridge showing online.
	availMu sync.Mutex
	// beforeHealPublish is a test hook run inside availMu just before the
	// heal publish. Nil in production.
	beforeHealPublish func()
	// afterCloseOffline is a test hook run by Close right after its
	// "offline" publish, before unsubscribe/disconnect. Nil in production.
	afterCloseOffline func()
	// owner is the last client ID seen on bridgeOwnerTopic (retained). The
	// most recently connected instance owns it; Close only publishes the
	// bridge "offline" if this instance still does.
	owner atomic.Value // string

	// OnDropped fires whenever enqueue had to drop an item (either the
	// oldest under saturation, or the incoming item when even the drop-
	// and-retry couldn't make room). Nil-safe. The publisher does not log
	// directly — a wedged broker would swamp the log; callers wire this
	// to a rate-limited Warn in main.
	OnDropped func(info DropInfo)
}

// DropInfo is the operator-facing description of a single drop event
// passed to Publisher.OnDropped. Kind is "event" or "remove"; the
// payload fields are populated based on which.
type DropInfo struct {
	Kind   string // "event" or "remove"
	Beacon presence.BeaconKey
	// State and APMac populated when Kind == "event".
	State string
	APMac string
}

// queueItem carries either a normal presence event (the common case)
// or a remove-entity request (when an operator demotes a beacon). The
// kind discriminator keeps the queue single-typed so the existing
// drop-oldest backpressure applies uniformly.
type queueItem struct {
	kind   queueItemKind
	ev     presence.PresenceEvent // valid when kind == queueEvent
	remove presence.BeaconKey     // valid when kind == queueRemove
}

type queueItemKind uint8

const (
	queueEvent queueItemKind = iota
	queueRemove
)

// New constructs a Publisher with the broker not yet connected. Call
// Connect() before Run() (or let Run() handle connect via paho's
// AutoReconnect).
func New(opts Options) (*Publisher, error) {
	opts.applyDefaults()
	if opts.BrokerURL == "" {
		return nil, errors.New("mqtt.Options: BrokerURL required")
	}
	if opts.Username == "" || opts.Password == "" {
		return nil, errors.New("mqtt.Options: Username and Password required (cluster Mosquitto has allow_anonymous false)")
	}
	if opts.Logger == nil {
		return nil, errors.New("mqtt.Options: Logger required")
	}

	p := &Publisher{
		opts:               opts,
		queue:              make(chan queueItem, opts.BufferSize),
		seen:               make(map[string]struct{}),
		seenIDs:            make(map[string]presence.BeaconKey),
		hasVoltage:         make(map[string]bool),
		hasTemp:            make(map[string]bool),
		pendingRemoves:     make(map[string]presence.BeaconKey),
		onMarshalFailed:    opts.OnMarshalFailed,
		ingest:             IngestHealth{OK: true},
		bootFirstIngestMax: presence.StartupFirstIngestMax,
		outageMode:         config.DefaultOutagePresenceState,
	}

	p.cli = paho.NewClient(p.clientOptions())
	return p, nil
}

// clientOptions builds the paho options for this publisher. Split out of
// New so tests can inspect the options BEFORE paho.NewClient, which fills
// in defaults (e.g. ProtocolVersion 4 when unset) and hides whether the
// version was pinned explicitly.
func (p *Publisher) clientOptions() *paho.ClientOptions {
	opts := p.opts
	return paho.NewClientOptions().
		AddBroker(opts.BrokerURL).
		SetClientID(opts.ClientID).
		SetUsername(opts.Username).
		SetPassword(opts.Password).
		// Pin MQTT 3.1.1. Unset, paho retries a refused 3.1.1 CONNECT as
		// MQTT 3.1, where Mosquitto rejects client IDs > 23 bytes (our
		// per-pod IDs are longer). That masks the real refusal (e.g. bad
		// credentials) as "identifier rejected".
		SetProtocolVersion(4).
		SetCleanSession(false).
		// See isolatingStore: works around a paho resume() data race.
		SetStore(newIsolatingStore()).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(30*time.Second).
		// Keep retrying the FIRST connect too. AutoReconnect only covers a
		// connection that was established once, so without this a broker
		// that is down when the pod starts leaves the bridge disconnected
		// for the life of the process.
		SetConnectRetry(true).
		SetConnectRetryInterval(opts.ConnectRetryInterval).
		SetConnectTimeout(opts.ConnectTimeout).
		SetOrderMatters(false).
		// Last-Will: if briihass drops, the broker publishes "offline" to
		// the bridge availability topic so HA marks every entity unavailable.
		SetBinaryWill(bridgeAvailabilityTopic, []byte(payloadOffline), 1, true).
		SetOnConnectHandler(func(c paho.Client) {
			opts.Logger.Info("mqtt connected", "broker", opts.BrokerURL)
			// Announce availability and force Discovery to be re-sent for
			// every known beacon (a fresh broker won't have our retained
			// config).
			// Claim bridge ownership before announcing online: a departing
			// instance that sees a newer owner skips its shutdown "offline".
			c.Publish(bridgeOwnerTopic, 1, true, []byte(opts.ClientID))
			c.Publish(bridgeAvailabilityTopic, 1, true, []byte(payloadOnline))
			p.clearSeen()
			p.publishBridgeAsync(c)
			// Replay demotes skipped while disconnected, ahead of the
			// re-assert so a re-promoted beacon's config lands after them.
			p.requeuePendingRemoves()
			// Re-assert every beacon's current state. Events the drain
			// skipped while disconnected, and QoS 0 publishes paho
			// dropped mid-reconnect or lost on a dying socket, would
			// otherwise stay missing until the next telemetry pump tick.
			// Own goroutine: RepublishAll takes the engine mutex.
			if f := p.onHAOnline.Load(); f != nil {
				go (*f)()
			}
			// Subscribe to HA's birth message so an HA restart / broker
			// re-add / reload re-asserts discovery even while our own
			// connection stays up (the recommended HA repave trigger).
			// Also watch our own availability topic (self-heal) and the
			// owner topic. Subscribes are resent on every (re)connect.
			for _, s := range []struct {
				topic string
				cb    paho.MessageHandler
			}{
				{opts.HABirthTopic, p.onBirthMessage},
				{bridgeAvailabilityTopic, p.onAvailabilityMessage},
				{bridgeOwnerTopic, p.onOwnerMessage},
			} {
				tok := c.Subscribe(s.topic, 1, s.cb)
				if tok.WaitTimeout(5*time.Second) && tok.Error() != nil {
					opts.Logger.Warn("mqtt subscribe failed", "topic", s.topic, "err", tok.Error())
				}
			}
		}).
		SetConnectionLostHandler(func(c paho.Client, err error) {
			opts.Logger.Warn("mqtt connection lost", "err", err)
		})
}

// SetIngestHealth records the watchdog's verdict and publishes it
// (retained): the beacon devices' ingest availability topic (offline only
// in "unavailable" outage mode, see SetOutageMode), the bridge
// "Ingest OK" binary_sensor, and the bridge telemetry JSON. Called from
// the watchdog goroutine on every transition and periodic republish;
// recovery is published immediately. Safe for concurrent use.
func (p *Publisher) SetIngestHealth(h IngestHealth) {
	p.mu.Lock()
	prev := p.ingest
	p.ingest = h
	p.mu.Unlock()
	if prev.OK != h.OK {
		p.opts.Logger.Warn("ingest health changed", "ingest_ok", h.OK, "last_ingest", h.LastIngest)
	}
	p.publishIngestHealth(false)
}

// SetOutageMode records the global outage_presence_state and, if it
// changed, re-publishes the ingest health so a live switch into or out of
// "unavailable" mode during an outage takes effect immediately. Safe for
// concurrent use; must not be called with the engine mutex held (it
// publishes synchronously).
func (p *Publisher) SetOutageMode(mode config.OutagePresenceState) {
	mode = mode.Effective()
	p.mu.Lock()
	changed := p.outageMode != mode
	p.outageMode = mode
	p.mu.Unlock()
	if changed {
		p.opts.Logger.Info("outage presence state set", "mode", mode)
		p.publishIngestHealth(false)
	}
}

// bridgeTelemetryEvery throttles the bridge telemetry (last_ingest /
// last_heartbeat, read as Ingest OK attributes): published on every
// ingest OK transition and at most this often otherwise (each publish is
// an HA recorder row).
const bridgeTelemetryEvery = 60 * time.Second

// publishIngestHealth publishes the CURRENT ingest health (read under
// healthPubMu, so concurrent callers can't reorder an older value after
// a newer one) at QoS 1, retained. All three topics use the same QoS so
// paho keeps them on one ordered outbound path (SetOrderMatters(false)
// can otherwise reorder across QoS levels). force re-sends the throttled bridge
// telemetry too (connect / HA birth).
func (p *Publisher) publishIngestHealth(force bool) {
	p.healthPubMu.Lock()
	defer p.healthPubMu.Unlock()
	p.mu.Lock()
	h := p.ingest
	mode := p.outageMode
	p.mu.Unlock()
	// Record the startup window's start even while disconnected, so a
	// broker outage at the first POST doesn't push the window later.
	p.noteBootIngestLocked(h)
	if !p.connectionOpen() {
		return // re-published from the connect handler
	}
	avail, state := ingestPayloads(h.OK, mode)
	p.publishQoS(ingestAvailabilityTopic, 1, []byte(avail), true)
	p.publishQoS(bridgeIngestTopic, 1, []byte(state), true)
	now := time.Now()
	if p.bootTelemetryHeldLocked(h, now) {
		return // released by a later call; first publish then is unthrottled
	}
	gained := (!h.LastIngest.IsZero() && !p.lastTelemetryHadIngest) ||
		(!h.LastHeartbeat.IsZero() && !p.lastTelemetryHadHeartbeat)
	if force || gained || h.OK != p.lastBridgeOK || p.lastBridgeTelemetry.IsZero() || now.Sub(p.lastBridgeTelemetry) >= bridgeTelemetryEvery {
		// Bridge payloads use json.Marshal directly, not the marshalCompact
		// test seam: fixed-shape structs that cannot fail, published off
		// the event path, which must not race a test swapping the seam.
		if body, err := json.Marshal(buildBridgeTelemetry(h)); err == nil {
			p.publishQoS(bridgeTelemetryTopic, 1, body, true)
			p.lastBridgeTelemetry = now
			p.lastBridgeOK = h.OK
			p.lastTelemetryHadIngest = !h.LastIngest.IsZero()
			p.lastTelemetryHadHeartbeat = !h.LastHeartbeat.IsZero()
		}
	}
}

// BeginStartupCatchup arms the startup telemetry hold. Call once, before
// Connect, with restore_catchup_s; 0 disables it (publish at once, the
// pre-catch-up behavior). Discovery, availability, the owner topic and
// the ingest health topics are never held.
func (p *Publisher) BeginStartupCatchup(window time.Duration) {
	if window <= 0 {
		return
	}
	p.healthPubMu.Lock()
	p.bootTelemetryHold = true
	p.bootCatchup = window
	p.healthPubMu.Unlock()
}

// StartStartupCatchupClock arms the hold's fallback deadline. Call where
// the engine's StartIngestClock is called (just before the ingest
// listener binds), so boot time isn't counted. The catch-up window itself
// opens at the first /ingest (see bootTelemetryHeldLocked). Idempotent.
func (p *Publisher) StartStartupCatchupClock() {
	p.healthPubMu.Lock()
	if !p.bootTelemetryHold || !p.bootArmedAt.IsZero() {
		p.healthPubMu.Unlock()
		return
	}
	p.bootArmedAt = time.Now()
	d := p.bootFirstIngestMax
	p.healthPubMu.Unlock()
	time.AfterFunc(d, func() { p.publishIngestHealth(false) })
}

// bootTelemetryHeldLocked is the startup telemetry release rule (the
// one place to change it). Rule (option B): hold during the startup
// catch-up window, which opens at the first /ingest this process sees
// (h.LastIngest, reported immediately by the watchdog) and lasts
// restore_catchup_s, matching the engine's window. Release early if both
// timestamps are known, or as soon as ingest is stale (the engine ends
// its hold at the same stale threshold, and HA must see the outage). If
// no ingest ever arrives, release bootFirstIngestMax after arming. A field
// still missing at release (usually last_heartbeat: vRIoT heartbeats
// come about every 75 s) publishes as soon as it first arrives (see
// "gained" in publishIngestHealth), not after the 60 s throttle.
// One-shot. Caller holds healthPubMu.
func (p *Publisher) bootTelemetryHeldLocked(h IngestHealth, now time.Time) bool {
	if !p.bootTelemetryHold {
		return false
	}
	p.noteBootIngestLocked(h)
	complete := !h.LastIngest.IsZero() && !h.LastHeartbeat.IsZero()
	windowDone := !p.bootWindowStart.IsZero() && !now.Before(p.bootWindowStart.Add(p.bootCatchup))
	// The first-ingest cap applies only while no ingest has been seen; once
	// the window has opened it runs its full restore_catchup_s.
	noIngest := p.bootWindowStart.IsZero() && !p.bootArmedAt.IsZero() &&
		!now.Before(p.bootArmedAt.Add(p.bootFirstIngestMax))
	if !complete && !windowDone && !noIngest && h.OK {
		return true
	}
	p.bootTelemetryHold = false
	return false
}

// noteBootIngestLocked opens the startup telemetry window at the first
// ingest timestamp this process reports, scheduling the release check for
// its end. One-shot. Caller holds healthPubMu.
func (p *Publisher) noteBootIngestLocked(h IngestHealth) {
	if !p.bootTelemetryHold || !p.bootWindowStart.IsZero() || h.LastIngest.IsZero() {
		return
	}
	p.bootWindowStart = h.LastIngest
	if wait := time.Until(h.LastIngest.Add(p.bootCatchup)); wait > 0 {
		time.AfterFunc(wait, func() { p.publishIngestHealth(false) })
	}
}

// IngestHealth returns the last health handed to SetIngestHealth.
func (p *Publisher) IngestHealth() IngestHealth {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ingest
}

// publishBridgeAsync (re-)asserts the bridge device config and the
// current ingest health. It runs on paho's callback goroutine (connect /
// HA birth), which must not block, so the config is fire-and-forget and
// the health goes through the serialized publishIngestHealth on its own
// goroutine.
func (p *Publisher) publishBridgeAsync(c paho.Client) {
	if c == nil {
		return
	}
	if body, err := json.Marshal(BuildBridgeDiscovery()); err == nil {
		c.Publish(bridgeDeviceConfigTopic(p.opts.DiscoveryPrefix), 1, true, body)
	}
	go p.publishIngestHealth(true)
}

// clearSeen resets all discovery-tracking maps so the next events
// re-publish device configs. Holds the mutex.
func (p *Publisher) clearSeen() {
	p.mu.Lock()
	p.seen = make(map[string]struct{})
	p.seenIDs = make(map[string]presence.BeaconKey)
	p.hasVoltage = make(map[string]bool)
	p.hasTemp = make(map[string]bool)
	p.mu.Unlock()
}

// onBirthMessage handles HA's birth/will publishes. On "online" it
// clears the seen/declared maps and triggers OnHAOnline (engine
// RepublishAll) so discovery is re-asserted. Runs on paho's callback
// goroutine, so it only clears state + triggers — never blocks.
func (p *Publisher) onBirthMessage(_ paho.Client, m paho.Message) {
	if strings.TrimSpace(string(m.Payload())) != payloadOnline {
		return
	}
	p.opts.Logger.Info("HA birth message received; re-asserting discovery",
		"topic", m.Topic())
	p.clearSeen()
	p.publishBridgeAsync(p.cli)
	p.fireHAOnline()
}

// ResyncDiscovery re-asserts all discovery config + state on demand
// (the admin "Resync HA" button). Clears the seen/declared maps and
// triggers OnHAOnline. Use after an HA-side change that didn't fire a
// birth message (e.g. a single entity manually deleted).
func (p *Publisher) ResyncDiscovery() {
	p.clearSeen()
	p.publishBridgeAsync(p.cli)
	p.fireHAOnline()
}

// SetOnHAOnline sets the re-assert hook (see onHAOnline). Safe to call
// at any time, before or after Connect.
func (p *Publisher) SetOnHAOnline(f func()) {
	if f == nil {
		p.onHAOnline.Store(nil)
		return
	}
	p.onHAOnline.Store(&f)
}

// SetIsTracked sets the allowlist check handle and notePending use to
// ignore events for demoted beacons (see isTracked). nil = track all.
func (p *Publisher) SetIsTracked(f func(presence.BeaconKey) bool) {
	if f == nil {
		p.isTracked.Store(nil)
		return
	}
	p.isTracked.Store(&f)
}

// tracked reports whether events for b should still publish. Must not be
// called with p.mu held (the check takes the engine mutex).
func (p *Publisher) tracked(b presence.BeaconKey) bool {
	if f := p.isTracked.Load(); f != nil {
		return (*f)(b)
	}
	return true
}

func (p *Publisher) fireHAOnline() {
	if f := p.onHAOnline.Load(); f != nil {
		(*f)()
	}
}

// connectionOpen reports whether the broker connection is up right now.
// Use this, not paho's IsConnected: with ConnectRetry + AutoReconnect,
// IsConnected also returns true while paho is still trying to connect or
// reconnect, which would make the connected gauge read 1 during an
// outage and send publishes into paho's store to wait out their timeout.
func (p *Publisher) connectionOpen() bool {
	return p.cli != nil && p.cli.IsConnectionOpen()
}

// Connect starts connecting to the broker and waits up to ConnectTimeout
// for the first connection, returning an error if it didn't come up in
// time (or nil). An error is not fatal: paho keeps retrying in the
// background (ConnectRetry) and reconnects automatically after that.
//
// Honors WaitTimeout's bool return — paho's token may have neither
// completed nor errored when WaitTimeout returns false (the broker
// is unreachable), so blindly returning tok.Error() in that case
// would mask the timeout as success and bypass the cold-start
// MQTTInitialConnectFailed counter.
func (p *Publisher) Connect() error {
	tok := p.cli.Connect()
	if !tok.WaitTimeout(p.opts.ConnectTimeout) {
		return fmt.Errorf("mqtt connect: timed out after %s", p.opts.ConnectTimeout)
	}
	return tok.Error()
}

// Publish enqueues an event for delivery. Non-blocking: if the queue
// is full, the OLDEST item is dropped to make room for the new one:
// better to lose the stalest event than wedge the ingest goroutine.
// (Broker outages are handled separately: see Run.)
func (p *Publisher) Publish(ev presence.PresenceEvent) {
	p.enqueue(queueItem{kind: queueEvent, ev: ev})
}

// enqueue is the shared backpressure path used by both Publish (events)
// and RemoveEntity (remove requests). Returns true when the item made
// it onto the queue, false when it was dropped under saturation.
func (p *Publisher) enqueue(item queueItem) bool {
	select {
	case p.queue <- item:
		return true
	default:
		var dropped queueItem
		droppedOldest := false
		select {
		case dropped = <-p.queue:
			p.dropped.Add(1)
			droppedOldest = true
		default:
		}
		select {
		case p.queue <- item:
			if droppedOldest && p.OnDropped != nil {
				p.OnDropped(dropInfoFrom(dropped))
			}
			return true
		default:
			p.dropped.Add(1)
			if p.OnDropped != nil {
				p.OnDropped(dropInfoFrom(item))
			}
			return false
		}
	}
}

func dropInfoFrom(item queueItem) DropInfo {
	switch item.kind {
	case queueRemove:
		return DropInfo{Kind: "remove", Beacon: item.remove}
	default:
		return DropInfo{
			Kind:   "event",
			Beacon: item.ev.Beacon,
			State:  item.ev.State.String(),
			APMac:  item.ev.APMac,
		}
	}
}

// Run drains the queue and publishes to MQTT until ctx is cancelled.
// Run blocks; call from a goroutine.
//
// While the broker connection is down, items are skipped (counted in
// Skipped), not published: paho would either drop them (QoS 0 while
// reconnecting) or park each in its store until the 5s publish wait
// expires, stalling the drain. Nothing is lost for good: every
// (re)connect re-asserts current state through OnHAOnline, and a skipped
// remove is kept in pendingRemoves and replayed once connected.
func (p *Publisher) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case item := <-p.queue:
			if !p.connectionOpen() {
				p.skipped.Add(1)
				p.notePending(item)
				continue
			}
			// Catch a remove parked after the connect handler already
			// requeued (the drain saw "down" just before the reconnect).
			p.flushPendingRemoves()
			switch item.kind {
			case queueRemove:
				p.handleRemove(item.remove)
			default:
				p.handle(item.ev)
			}
		}
	}
}

// notePending records a skipped item: a remove is parked for replay; an
// event for a parked beacon that is tracked again means it was
// re-promoted, so its remove is cancelled (the reconnect re-assert brings
// the device back). An event for a beacon that is NOT tracked is a stale
// one still in flight from before the demote; it must not cancel the
// remove, or the replay never happens and the ghost device stays in HA
// (#55 review, audit #7).
func (p *Publisher) notePending(item queueItem) {
	repromoted := false
	if item.kind != queueRemove {
		repromoted = p.tracked(item.ev.Beacon) // before p.mu: takes the engine mutex
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch item.kind {
	case queueRemove:
		p.pendingRemoves[EntityID(item.remove)] = item.remove
	default:
		if repromoted {
			delete(p.pendingRemoves, EntityID(item.ev.Beacon))
		}
	}
}

// takePendingRemoves empties and returns the parked removes.
func (p *Publisher) takePendingRemoves() []presence.BeaconKey {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pendingRemoves) == 0 {
		return nil
	}
	out := make([]presence.BeaconKey, 0, len(p.pendingRemoves))
	for _, b := range p.pendingRemoves {
		out = append(out, b)
	}
	p.pendingRemoves = make(map[string]presence.BeaconKey)
	return out
}

// requeuePendingRemoves moves parked removes back onto the queue (connect
// handler: must not block, so it enqueues). One that can't be enqueued
// (queue saturated) is parked again for the drain's flush.
func (p *Publisher) requeuePendingRemoves() {
	for _, b := range p.takePendingRemoves() {
		if !p.enqueue(queueItem{kind: queueRemove, remove: b}) {
			p.notePending(queueItem{kind: queueRemove, remove: b})
		}
	}
}

// flushPendingRemoves publishes parked removes inline (drain goroutine,
// connection open).
func (p *Publisher) flushPendingRemoves() {
	for _, b := range p.takePendingRemoves() {
		p.handleRemove(b)
	}
}

// closeWait bounds each broker round-trip Close waits on, so a wedged
// broker can't eat the pod's termination grace period.
const closeWait = time.Second

// Close leaves the broker gracefully. Call it at the START of the
// shutdown drain (Run has already exited on its context):
//
//  1. Stop the availability self-heal (shuttingDown) so this instance
//     never answers its own "offline".
//  2. If this instance still owns briihass/bridge/owner (no newer pod has
//     connected since — a scale-down, not a rolling handoff), publish the
//     retained "offline" so HA doesn't show a dead bridge as online. In a
//     rollout the replacement has already claimed ownership, so we stay
//     silent and HA never sees an availability blip (which would read as
//     an unavailable→home edge on every tracker). If the ordering ever
//     loses (e.g. this pod reconnected after the new one), the surviving
//     instance's self-heal republishes "online".
//  3. Unsubscribe, so the persistent session left behind under this
//     per-pod client ID doesn't queue HA birth / availability messages
//     until the broker expires it (persistent_client_expiration).
//  4. Clean DISCONNECT, so the broker does NOT fire the LWT.
func (p *Publisher) Close() error {
	// Under availMu: waits out any in-flight heal, so its "online" Publish
	// was already handed to paho's single FIFO outbound queue ahead of our
	// "offline", and no later heal can pass its shuttingDown check. This
	// can delay Close by up to closeWait (the heal's PUBACK wait), or longer
	// in the pathological case where paho's Publish blocks on a stalled
	// outbound queue (WriteTimeout, 30s default). Close's own Publish has
	// the same exposure.
	p.availMu.Lock()
	p.shuttingDown.Store(true)
	p.availMu.Unlock()
	if p.cli == nil {
		return nil
	}
	if p.connectionOpen() {
		if p.ownsBridge() {
			p.opts.Logger.Info("mqtt closing as bridge owner; publishing offline")
			p.cli.Publish(bridgeAvailabilityTopic, 1, true, []byte(payloadOffline)).WaitTimeout(closeWait)
			if p.afterCloseOffline != nil {
				p.afterCloseOffline()
			}
		} else {
			p.opts.Logger.Info("mqtt closing; newer instance owns the bridge, leaving availability alone",
				"owner", p.currentOwner())
		}
		p.cli.Unsubscribe(p.opts.HABirthTopic, bridgeAvailabilityTopic, bridgeOwnerTopic).WaitTimeout(closeWait)
	}
	// Disconnect unconditionally: the connection may be down while paho is
	// still retrying (initial connect or reconnect), and skipping Disconnect
	// then leaves that retry loop running after Close. paho's Disconnect
	// aborts a pending connect/reconnect and is a no-op on an
	// already-disconnected client.
	p.cli.Disconnect(250) // ms
	return nil
}

// selfHealMinInterval rate-limits availability self-heal republishes so a
// misbehaving peer spamming "offline" can't turn into a publish storm.
const selfHealMinInterval = time.Second

// onAvailabilityMessage is the availability self-heal. Two instances
// share briihass/bridge/availability during a rollout, so the departing
// pod's LWT (unclean exit) or its shutdown "offline" can land AFTER the
// new pod's "online" and leave HA showing every device unavailable. When
// a live, non-shutting-down instance sees "offline" it republishes
// "online" (retained, QoS 1).
//
// Loop safety: we only ever answer "offline" with "online", and this
// instance only publishes "offline" from Close, after shuttingDown is
// set — so two live instances can't ping-pong. Bursts coalesce into one
// pending republish, at most one per selfHealMinInterval. Runs on paho's
// callback goroutine, so the publish happens on its own goroutine.
func (p *Publisher) onAvailabilityMessage(_ paho.Client, m paho.Message) {
	if strings.TrimSpace(string(m.Payload())) != payloadOffline {
		return
	}
	if p.shuttingDown.Load() || !p.healPending.CompareAndSwap(false, true) {
		return
	}
	go p.selfHeal()
}

// selfHeal republishes "online" once the rate limit allows, unless the
// instance started shutting down or lost its connection meanwhile (the
// connect handler re-announces "online" on reconnect anyway).
func (p *Publisher) selfHeal() {
	if wait := time.Duration(p.lastHeal.Load()+int64(selfHealMinInterval)) - time.Duration(time.Now().UnixNano()); wait > 0 {
		time.Sleep(wait)
	}
	// Clear pending BEFORE publishing so an "offline" that lands after
	// this point schedules another (rate-limited) heal instead of being
	// swallowed.
	p.healPending.Store(false)
	// Check-and-publish under availMu so it can't interleave with Close.
	// The mutex orders the Publish calls. paho sends QoS 1 through one FIFO
	// outbound queue, and the broker processes a connection in order, so
	// this "online" reaches the broker before Close's "offline". If paho is
	// mid-reconnect, Disconnect discards both and the LWT stands. The PUBACK
	// wait is best effort (its timeout is ignored).
	p.availMu.Lock()
	defer p.availMu.Unlock()
	if p.shuttingDown.Load() || !p.connectionOpen() {
		return
	}
	if p.beforeHealPublish != nil {
		p.beforeHealPublish()
	}
	p.lastHeal.Store(time.Now().UnixNano())
	p.opts.Logger.Warn("bridge availability went offline while this instance is live; republishing online")
	p.cli.Publish(bridgeAvailabilityTopic, 1, true, []byte(payloadOnline)).WaitTimeout(closeWait)
}

// onOwnerMessage records the latest bridge owner (a client ID).
func (p *Publisher) onOwnerMessage(_ paho.Client, m paho.Message) {
	p.owner.Store(strings.TrimSpace(string(m.Payload())))
}

func (p *Publisher) currentOwner() string {
	v, _ := p.owner.Load().(string)
	return v
}

// ownsBridge reports whether this instance should publish the bridge
// "offline" on shutdown. An unknown owner (subscription never delivered)
// counts as owned: wrongly publishing "offline" is repaired by a
// surviving instance's self-heal, whereas wrongly staying silent on a
// real scale-down would leave HA showing a dead bridge online.
func (p *Publisher) ownsBridge() bool {
	o := p.currentOwner()
	return o == "" || o == p.opts.ClientID
}

// RemoveEntity wipes a previously-published device. Enqueues a
// queueRemove item; handleRemove on the drain goroutine publishes empty
// retained payloads to the device config + state topics (and the legacy
// 004b per-component topics) so HA removes the device and no stale
// retained payload leaks to the next subscribe.
//
// Returns ErrQueueFull if the publisher queue is saturated and the
// request was dropped. The caller (admin demote handler) should surface
// this so the operator can retry — the DB row is already deleted but
// the HA entity will linger until a successful remove publishes.
func (p *Publisher) RemoveEntity(ctx context.Context, beacon presence.BeaconKey) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !p.enqueue(queueItem{kind: queueRemove, remove: beacon}) {
		return ErrQueueFull
	}
	return nil
}

// handleRemove processes a queueRemove item: empty retained payloads on
// the device config + state topics (HA removes the whole device) plus
// the legacy 004b per-component topics so old retained configs don't
// linger as ghost entities after the device-based-discovery switch.
func (p *Publisher) handleRemove(beacon presence.BeaconKey) {
	entityID := EntityID(beacon)
	p.mu.Lock()
	delete(p.seen, entityID)
	delete(p.seenIDs, entityID)
	delete(p.hasVoltage, entityID)
	delete(p.hasTemp, entityID)
	p.mu.Unlock()
	p.publishOne(deviceConfigTopic(p.opts.DiscoveryPrefix, beacon), []byte{}, true)
	p.publishOne(stateTopic(beacon), []byte{}, true)
	p.publishOne(telemetryTopic(beacon), []byte{}, true)
	for _, t := range legacyTopics(p.opts.DiscoveryPrefix, beacon) {
		p.publishOne(t, []byte{}, true)
	}
}

// Stats returns operational counters useful for /metrics + /admin.
func (p *Publisher) Stats() Stats {
	return Stats{
		QueueDepth:    len(p.queue),
		QueueCapacity: cap(p.queue),
		Dropped:       p.dropped.Load(),
		Skipped:       p.skipped.Load(),
		PublishOK:     p.pubOK.Load(),
		PublishErr:    p.pubErr.Load(),
		Connected:     p.connectionOpen(),
	}
}

// Stats is the operator-visible health snapshot of the publisher.
type Stats struct {
	QueueDepth    int
	QueueCapacity int
	Dropped       uint64
	Skipped       uint64 // drained while disconnected (see Run)
	PublishOK     uint64
	PublishErr    uint64
	Connected     bool
}

// handle publishes one event: the device-based discovery config (on
// first sight, and re-published to grow voltage/temperature components
// the first time that telemetry appears) followed by the single JSON
// state document that drives the tracker + all sensors. Errors are
// logged + counted; we never block the engine on broker latency.
//
// seen/declared entries are set ONLY after a successful config marshal +
// publish attempt, so a transient marshal hiccup retries on the next
// event rather than leaving HA without a config forever.
func (p *Publisher) handle(ev presence.PresenceEvent) {
	entityID := EntityID(ev.Beacon)
	if !p.tracked(ev.Beacon) {
		// Demoted (or never tracked): publishing would re-create the
		// retained device config the demote just wiped (audit #7).
		p.opts.Logger.Debug("mqtt drop event for untracked beacon", "beacon", entityID)
		return
	}

	p.mu.Lock()
	_, alreadySeen := p.seen[entityID]
	hadVoltage := p.hasVoltage[entityID]
	hadTemp := p.hasTemp[entityID]
	p.mu.Unlock()

	// Grow the component set lazily: declare voltage/temperature the first
	// time their telemetry appears so non-TLM beacons get no empty sensors.
	withVoltage := hadVoltage || ev.BatteryMV != nil
	withTemp := hadTemp || ev.TemperatureC != nil
	needConfig := !alreadySeen || withVoltage != hadVoltage || withTemp != hadTemp

	if needConfig {
		body, err := marshalCompact(BuildDeviceDiscovery(p.opts.DiscoveryPrefix, ev, withVoltage, withTemp))
		if err != nil {
			p.opts.Logger.Error("mqtt marshal discovery", "err", err, "beacon", entityID)
			if p.onMarshalFailed != nil {
				p.onMarshalFailed("discovery")
			}
			return
		}
		p.publishOne(deviceConfigTopic(p.opts.DiscoveryPrefix, ev.Beacon), body, true)
		if !alreadySeen {
			// First config publish for this entity (this connection): clear
			// the legacy 004b per-component retained config, which shares
			// this device_tracker's unique_id and would otherwise collide
			// with (and mask) the device-based config in HA.
			for _, t := range legacyTopics(p.opts.DiscoveryPrefix, ev.Beacon) {
				p.publishOne(t, []byte{}, true)
			}
		}
		p.mu.Lock()
		p.seen[entityID] = struct{}{}
		p.seenIDs[entityID] = ev.Beacon
		p.hasVoltage[entityID] = withVoltage
		p.hasTemp[entityID] = withTemp
		p.mu.Unlock()
	}

	// The device_tracker reads a BARE state string (HA ignores
	// value_template for device_tracker under device-based discovery), and
	// HA only treats "home" as home — so the tracker carries home/not_home,
	// never the area label. The area label, sensors, and the tracker's
	// attributes read the JSON telemetry topic.
	p.publishOne(stateTopic(ev.Beacon), []byte(trackerState(ev)), true)

	body, err := marshalCompact(BuildState(ev))
	if err != nil {
		p.opts.Logger.Error("mqtt marshal telemetry", "err", err, "beacon", entityID)
		if p.onMarshalFailed != nil {
			p.onMarshalFailed("state")
		}
		return
	}
	p.publishOne(telemetryTopic(ev.Beacon), body, true)
}

func (p *Publisher) publishOne(topic string, payload []byte, retained bool) {
	p.publishQoS(topic, 0, payload, retained)
}

func (p *Publisher) publishQoS(topic string, qos byte, payload []byte, retained bool) {
	tok := p.cli.Publish(topic, qos, retained, payload)
	if !tok.WaitTimeout(5 * time.Second) {
		p.pubErr.Add(1)
		p.opts.Logger.Warn("mqtt publish timed out", "topic", topic)
		return
	}
	if err := tok.Error(); err != nil {
		p.pubErr.Add(1)
		p.opts.Logger.Warn("mqtt publish error", "topic", topic, "err", err)
		return
	}
	p.pubOK.Add(1)
}

// ErrQueueFull is returned by RemoveEntity when both the initial
// enqueue and the drop-oldest retry failed. The caller should treat
// this as a transient failure and retry; the broker connection may be
// stuck but recoverable.
var ErrQueueFull = fmt.Errorf("mqtt: publisher queue saturated")

// RepublishOrphans diffs the publisher's in-memory "seen" set against
// the caller-supplied authoritative known list and enqueues a remove
// for every entity that isn't in known. Used by the admin retry path:
// after a demote whose MQTT step failed (entity lingers in HA), the
// next refresh-engine click can self-heal by reconciling the actual
// set of published entities against the current allowlist.
//
// Returns the number of removes enqueued, plus the first ErrQueueFull
// encountered. The publisher stays consistent even if a partial
// reconcile is hit by saturation — the next call to RepublishOrphans
// will retry the remaining orphans.
//
// Stateless by design: the publisher does not track "I tried to
// remove entity X" between restarts. Re-running after a process
// bounce is correct because OnConnect clears seen (Discovery is
// re-asserted on the next event); a beacon demoted while the bridge
// was down will have its empty-payload remove sent on the next refresh.
func (p *Publisher) RepublishOrphans(ctx context.Context, known []presence.BeaconKey) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	keep := make(map[string]struct{}, len(known))
	for _, b := range known {
		keep[EntityID(b)] = struct{}{}
	}
	p.mu.Lock()
	orphans := make([]presence.BeaconKey, 0)
	for entityID, beaconID := range p.seenIDs {
		if _, ok := keep[entityID]; ok {
			continue
		}
		orphans = append(orphans, beaconID)
	}
	p.mu.Unlock()
	var firstErr error
	enq := 0
	for _, b := range orphans {
		if !p.enqueue(queueItem{kind: queueRemove, remove: b}) {
			if firstErr == nil {
				firstErr = ErrQueueFull
			}
			continue
		}
		enq++
	}
	return enq, firstErr
}
