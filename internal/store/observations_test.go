package store

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"briihass/internal/ids"
)

func TestObservations_InsertAndListDevicesSince(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	// One tracked + one observed-only beacon, two APs each.
	tracked, _ := NewBeacon(ids.MustNewIBeaconKey("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1", 1, 1), "tracked", "")
	if err := s.PromoteBeacon(ctx, tracked); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	obs := []Observation{
		{ObservedAt: now.Add(-30 * time.Second), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", RSSI: -50, Tracked: true},
		{ObservedAt: now.Add(-10 * time.Second), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-b", RSSI: -60, Tracked: true},
		{ObservedAt: now.Add(-5 * time.Second), Kind: "ibeacon", Key: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb2_2_2", APMac: "ap-a", RSSI: -70, Tracked: false},
	}
	if err := s.InsertObservations(ctx, obs); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	devs, err := s.ListDevicesSince(ctx, now.Add(-time.Minute))
	if err != nil {
		t.Fatalf("ListDevicesSince: %v", err)
	}
	if len(devs) != 2 {
		t.Fatalf("ListDevicesSince: want 2, got %d", len(devs))
	}
	var trackedDev, observed *DeviceSummary
	for i := range devs {
		if devs[i].Tracked {
			d := devs[i]
			trackedDev = &d
		} else {
			d := devs[i]
			observed = &d
		}
	}
	if trackedDev == nil || trackedDev.BeaconName != "tracked" || trackedDev.SightingCnt != 2 {
		t.Errorf("tracked: %+v", trackedDev)
	}
	if observed == nil || observed.SightingCnt != 1 || observed.LastAPMac != "ap-a" {
		t.Errorf("observed: %+v", observed)
	}
}

// TestObservations_InsertRejectsEmptyIdentity pins that
// InsertObservations rejects rows with an empty kind or key. Identity is
// packet-derived (kind,key); a row with no identity would never
// associate with an allowlist entry.
func TestObservations_InsertRejectsEmptyIdentity(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	obs := []Observation{
		{ObservedAt: now, Kind: "", Key: "", APMac: "ap-a", RSSI: -50, Tracked: false},
	}
	err := s.InsertObservations(ctx, obs)
	if err == nil {
		t.Fatal("expected error for empty identity")
	}
	if !contains(err.Error(), "kind, key") {
		t.Errorf("expected kind/key error message; got %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestObservations_PruneOlderThan(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-72 * time.Hour), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", RSSI: -50, Tracked: false},
		{ObservedAt: now.Add(-1 * time.Hour), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", RSSI: -50, Tracked: false},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	obs, rp, err := s.PruneOlderThan(ctx, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("PruneOlderThan: %v", err)
	}
	if obs != 1 || rp != 0 {
		t.Errorf("PruneOlderThan: obs=%d raw_posts=%d", obs, rp)
	}
}

func TestObservations_InsertUpdatesObservedAPRollup(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-time.Minute), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", APName: "old-name", RSSI: -50, Tracked: true},
		{ObservedAt: now.Add(-10 * time.Second), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", APName: "new-name", RSSI: -55, Tracked: true},
		{ObservedAt: now.Add(-30 * time.Second), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-b", APName: "kitchen", RSSI: -60, Tracked: true},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	var apName string
	var lastSeen time.Time
	if err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(ap_name, ''), last_seen
		  FROM observed_aps
		 WHERE ap_mac = 'ap-a'
	`).Scan(&apName, &lastSeen); err != nil {
		t.Fatalf("query observed_aps: %v", err)
	}
	if apName != "new-name" || !lastSeen.Equal(now.Add(-10*time.Second)) {
		t.Errorf("observed_aps ap-a: name=%q last_seen=%s", apName, lastSeen)
	}
}

func TestObservations_ListAPsSince(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-2 * time.Hour), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-old", APName: "old", RSSI: -50, Tracked: true},
		{ObservedAt: now.Add(-time.Minute), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true},
		{ObservedAt: now.Add(-30 * time.Second), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-b", APName: "kitchen", RSSI: -60, Tracked: true},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	aps, err := s.ListAPsSince(ctx, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("ListAPsSince: %v", err)
	}
	if aps["ap-a"] != "garage" || aps["ap-b"] != "kitchen" || aps["ap-old"] != "" {
		t.Errorf("ListAPsSince: %+v", aps)
	}
}

func TestObservations_ListAPsSinceDoesNotBackfillFromObservations(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO observations (observed_at, kind, key, ap_mac, ap_name, rssi, tracked)
		VALUES ($1, 'ibeacon', 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1', 'ap-direct', 'direct', -50, true)
	`, now); err != nil {
		t.Fatalf("insert direct observation: %v", err)
	}
	aps, err := s.ListAPsSince(ctx, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("ListAPsSince: %v", err)
	}
	if len(aps) != 0 {
		t.Fatalf("ListAPsSince should only use observed_aps rollup; got %+v", aps)
	}
}

func TestObservations_PruneOlderThanPrunesObservedAPRollup(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-72 * time.Hour), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-stale", APName: "stale", RSSI: -50, Tracked: false},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	obs, rp, err := s.PruneOlderThan(ctx, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("PruneOlderThan: %v", err)
	}
	if obs != 1 || rp != 0 {
		t.Errorf("PruneOlderThan: obs=%d raw_posts=%d", obs, rp)
	}
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observed_aps`).Scan(&count); err != nil {
		t.Fatalf("count observed_aps: %v", err)
	}
	if count != 0 {
		t.Fatalf("observed_aps stale rows = %d, want 0", count)
	}
}

// TestLatestObservedAPs is a pure-Go unit test (no DB) for the rollup
// reducer: multi-AP dedup, newer-wins, equal-timestamp tie-break, and
// the prefer-latest-non-empty-name invariant.
func TestLatestObservedAPs(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	obs := []Observation{
		// ap-a: older non-empty, then newer empty -> keep older name, advance last_seen.
		{APMac: "ap-a", APName: "garage", ObservedAt: base},
		{APMac: "ap-a", APName: "", ObservedAt: base.Add(10 * time.Second)},
		// ap-b: newer-wins between two non-empty names (out of slice order).
		{APMac: "ap-b", APName: "new", ObservedAt: base.Add(5 * time.Second)},
		{APMac: "ap-b", APName: "old", ObservedAt: base},
		// ap-c: equal-timestamp tie-break -> later slice entry wins.
		{APMac: "ap-c", APName: "first", ObservedAt: base},
		{APMac: "ap-c", APName: "second", ObservedAt: base},
		// ap-d: newer non-empty name FIRST, then a stale non-empty name,
		// then a blank that sets last_seen. Distinguishes the name-ordering
		// timestamp (+10s, the "new" name) from last_seen (+20s, the blank):
		// the stale "stale"@+5s must be rejected, and last_seen must still
		// advance to the blank's +20s. A reducer that ordered names off
		// last_seen instead of its own scratch timestamp would accept
		// "stale" here.
		{APMac: "ap-d", APName: "new", ObservedAt: base.Add(10 * time.Second)},
		{APMac: "ap-d", APName: "stale", ObservedAt: base.Add(5 * time.Second)},
		{APMac: "ap-d", APName: "", ObservedAt: base.Add(20 * time.Second)},
	}
	got := latestObservedAPs(obs)
	if len(got) != 4 {
		t.Fatalf("dedup: want 4 APs, got %d (%+v)", len(got), got)
	}
	if got["ap-a"].apName != "garage" {
		t.Errorf("ap-a name: want garage (blank must not clobber), got %q", got["ap-a"].apName)
	}
	if !got["ap-a"].lastSeen.Equal(base.Add(10 * time.Second)) {
		t.Errorf("ap-a last_seen: want +10s (max), got %s", got["ap-a"].lastSeen)
	}
	if got["ap-b"].apName != "new" {
		t.Errorf("ap-b name: want new (newer-wins regardless of slice order), got %q", got["ap-b"].apName)
	}
	if got["ap-c"].apName != "second" {
		t.Errorf("ap-c name: want second (equal-ts tie -> later wins), got %q", got["ap-c"].apName)
	}
	if got["ap-d"].apName != "new" {
		t.Errorf("ap-d name: want new (stale@+5s rejected vs name-ts +10s), got %q", got["ap-d"].apName)
	}
	if !got["ap-d"].lastSeen.Equal(base.Add(20 * time.Second)) {
		t.Errorf("ap-d last_seen: want +20s (blank advances it independent of name), got %s", got["ap-d"].lastSeen)
	}
}

// TestObservations_RollupCrossBatchMonotonic exercises the SQL guard
// (WHERE observed_aps.last_seen <= EXCLUDED.last_seen) across SEPARATE
// InsertObservations calls — the within-batch reducer cannot cover this.
// An out-of-order older batch must not regress last_seen or name; a newer
// batch must advance both.
func TestObservations_RollupCrossBatchMonotonic(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	key := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	// Batch 1: names the AP.
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-time.Minute), Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true},
	}); err != nil {
		t.Fatalf("batch1: %v", err)
	}
	// Batch 2: OLDER timestamp, different name — must NOT regress.
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-2 * time.Hour), Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "stale", RSSI: -60, Tracked: true},
	}); err != nil {
		t.Fatalf("batch2: %v", err)
	}
	name, lastSeen := queryObservedAP(t, s, "ap-a")
	if name != "garage" || !lastSeen.Equal(now.Add(-time.Minute)) {
		t.Errorf("after older batch: name=%q last_seen=%s; want garage / -1m (no regression)", name, lastSeen)
	}
	// Batch 3: NEWER timestamp, new name — must advance both.
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage2", RSSI: -55, Tracked: true},
	}); err != nil {
		t.Fatalf("batch3: %v", err)
	}
	name, lastSeen = queryObservedAP(t, s, "ap-a")
	if name != "garage2" || !lastSeen.Equal(now) {
		t.Errorf("after newer batch: name=%q last_seen=%s; want garage2 / now", name, lastSeen)
	}
}

// TestObservations_RollupEqualTimestampUpdatesName pins the `<=` (not `<`)
// in the upsert's monotonic guard (WHERE observed_aps.last_seen <=
// EXCLUDED.last_seen): a second batch with a timestamp EXACTLY equal to the
// stored last_seen but a corrected name must still apply the name. With a
// `<` guard this update would be silently rejected and every other rollup
// test would still pass — this is the cross-batch analogue of the reducer's
// ap-c equal-timestamp tie-break.
func TestObservations_RollupEqualTimestampUpdatesName(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	key := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true},
	}); err != nil {
		t.Fatalf("batch1: %v", err)
	}
	// Same timestamp, corrected name — the `<=` guard must let it through.
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage-renamed", RSSI: -55, Tracked: true},
	}); err != nil {
		t.Fatalf("batch2: %v", err)
	}
	name, lastSeen := queryObservedAP(t, s, "ap-a")
	if name != "garage-renamed" || !lastSeen.Equal(now) {
		t.Errorf("equal-ts batch: name=%q last_seen=%s; want garage-renamed / now (<= guard applies the update)", name, lastSeen)
	}
}

// TestObservations_RollupBlankNamePreservesName: a newer batch carrying a
// blank ap_name advances last_seen but the stored name is preserved via
// COALESCE(EXCLUDED.ap_name, observed_aps.ap_name).
func TestObservations_RollupBlankNamePreservesName(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Microsecond)
	key := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-time.Minute), Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true},
	}); err != nil {
		t.Fatalf("batch1: %v", err)
	}
	// Newer, but blank name: last_seen advances, name preserved.
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "", RSSI: -55, Tracked: true},
	}); err != nil {
		t.Fatalf("batch2: %v", err)
	}
	name, lastSeen := queryObservedAP(t, s, "ap-a")
	if name != "garage" || !lastSeen.Equal(now) {
		t.Errorf("name=%q last_seen=%s; want garage / now (name preserved, ts advanced)", name, lastSeen)
	}
}

// TestObservations_ListAPsSinceEmptyName: an AP whose only observation had
// an empty ap_name round-trips through ListAPsSince as "".
func TestObservations_ListAPsSinceEmptyName(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-time.Minute), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-noname", APName: "", RSSI: -50, Tracked: true},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	aps, err := s.ListAPsSince(ctx, now.Add(-time.Hour))
	if err != nil {
		t.Fatalf("ListAPsSince: %v", err)
	}
	name, ok := aps["ap-noname"]
	if !ok {
		t.Fatalf("ap-noname missing from %+v", aps)
	}
	if name != "" {
		t.Errorf("ap-noname name: want empty string, got %q", name)
	}
}

// TestObservations_PruneKeepsRecentObservedAP: an AP with both an old and a
// recent observation keeps its observed_aps row (last_seen recent) after a
// prune that removes the old observation rows.
func TestObservations_PruneKeepsRecentObservedAP(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	key := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	if err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now.Add(-72 * time.Hour), Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: false},
		{ObservedAt: now.Add(-1 * time.Minute), Kind: "ibeacon", Key: key, APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: false},
	}); err != nil {
		t.Fatalf("InsertObservations: %v", err)
	}
	obs, _, err := s.PruneOlderThan(ctx, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("PruneOlderThan: %v", err)
	}
	if obs != 1 {
		t.Errorf("pruned observations: want 1 (the 72h-old row), got %d", obs)
	}
	var apCount, obsCount int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observed_aps WHERE ap_mac='ap-a'`).Scan(&apCount); err != nil {
		t.Fatalf("count observed_aps: %v", err)
	}
	if apCount != 1 {
		t.Errorf("observed_aps rows for ap-a: want 1 (recent last_seen survives), got %d", apCount)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observations WHERE ap_mac='ap-a'`).Scan(&obsCount); err != nil {
		t.Fatalf("count observations: %v", err)
	}
	if obsCount != 1 {
		t.Errorf("observations rows for ap-a: want 1 (the recent one), got %d", obsCount)
	}
}

// TestObservations_InsertSwallowsRollupFailure: when the rollup upsert
// fails, InsertObservations still returns nil, the observation rows still
// persist, and the onRollupFailed hook fires. The failure is forced by
// dropping the observed_aps table so the upsert errors while the
// observations CopyFrom is unaffected.
func TestObservations_InsertSwallowsRollupFailure(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	var hookHits atomic.Int64
	s.SetOnRollupFailed(func() { hookHits.Add(1) })
	if _, err := s.pool.Exec(ctx, `DROP TABLE observed_aps`); err != nil {
		t.Fatalf("drop observed_aps: %v", err)
	}
	err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true},
	})
	if err != nil {
		t.Fatalf("InsertObservations must swallow rollup failure, got err=%v", err)
	}
	if hookHits.Load() != 1 {
		t.Errorf("onRollupFailed hook hits = %d, want 1", hookHits.Load())
	}
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observations WHERE ap_mac='ap-a'`).Scan(&n); err != nil {
		t.Fatalf("count observations: %v", err)
	}
	if n != 1 {
		t.Errorf("observations persisted: want 1, got %d", n)
	}
}

// TestObservations_RollupFailureRollsBackWholeBatch forces a mid-batch
// upsert failure (a CHECK constraint that rejects one AP in a multi-AP
// batch) to exercise upsertObservedAPs' drain-all-keep-firstErr loop with
// more than one queued result, and to pin the comment's claim that a pgx
// SendBatch runs in ONE implicit transaction: the first failing Exec aborts
// it, so NEITHER AP lands in observed_aps even though only one violated.
// The observation rows (CopyFrom, separate round trip) still persist, and
// the failure is swallowed + hooked.
func TestObservations_RollupFailureRollsBackWholeBatch(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	now := time.Now()
	var hookHits atomic.Int64
	s.SetOnRollupFailed(func() { hookHits.Add(1) })
	if _, err := s.pool.Exec(ctx,
		`ALTER TABLE observed_aps ADD CONSTRAINT no_bad_ap CHECK (ap_mac <> 'ap-bad')`); err != nil {
		t.Fatalf("add check constraint: %v", err)
	}
	key := "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1"
	err := s.InsertObservations(ctx, []Observation{
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-good", APName: "garage", RSSI: -50, Tracked: true},
		{ObservedAt: now, Kind: "ibeacon", Key: key, APMac: "ap-bad", APName: "rejected", RSSI: -55, Tracked: true},
	})
	if err != nil {
		t.Fatalf("InsertObservations must swallow rollup failure, got err=%v", err)
	}
	if hookHits.Load() != 1 {
		t.Errorf("onRollupFailed hook hits = %d, want 1", hookHits.Load())
	}
	var obsN, rollupN int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observations`).Scan(&obsN); err != nil {
		t.Fatalf("count observations: %v", err)
	}
	if obsN != 2 {
		t.Errorf("observations persisted: want 2 (CopyFrom unaffected), got %d", obsN)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observed_aps`).Scan(&rollupN); err != nil {
		t.Fatalf("count observed_aps: %v", err)
	}
	if rollupN != 0 {
		t.Errorf("observed_aps rows: want 0 (single implicit tx aborts; ap-good must NOT commit alongside ap-bad), got %d", rollupN)
	}
}

// TestObservations_WriterDoesNotDuplicateOnSwallowedRollupFailure is the
// end-to-end regression lock for the swallow decision. A rollup-upsert
// failure must NOT propagate out of InsertObservations: the
// ObservationsWriter retries on a returned error, and `observations` has no
// unique constraint, so a propagated error would re-run CopyFrom and DOUBLE
// every row. Forcing the failure (DROP observed_aps) and driving a real
// batch through the live writer, exactly one copy of the row must land. A
// future change that returns the rollup error instead of swallowing it
// would surface here as a duplicate.
func TestObservations_WriterDoesNotDuplicateOnSwallowedRollupFailure(t *testing.T) {
	s := testPostgres(t)
	ctx := context.Background()
	if _, err := s.pool.Exec(ctx, `DROP TABLE observed_aps`); err != nil {
		t.Fatalf("drop observed_aps: %v", err)
	}
	w := NewObservationsWriter(s, ObservationsWriterOptions{
		BufferSize:    8,
		MaxBatch:      4,
		FlushInterval: 20 * time.Millisecond,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { w.Run(runCtx); close(done) }()

	w.Submit(Observation{ObservedAt: time.Now(), Kind: "ibeacon", Key: "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1_1_1", APMac: "ap-a", APName: "garage", RSSI: -50, Tracked: true})

	// Wait for the row to land.
	deadline := time.After(3 * time.Second)
	var n int
	for {
		if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observations WHERE ap_mac='ap-a'`).Scan(&n); err != nil {
			t.Fatalf("count observations: %v", err)
		}
		if n >= 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("observation row never landed")
		default:
			time.Sleep(20 * time.Millisecond)
		}
	}
	// Give a (buggy) retry a flush interval or two to double-insert before
	// asserting the count is still exactly one.
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM observations WHERE ap_mac='ap-a'`).Scan(&n); err != nil {
		t.Fatalf("count observations: %v", err)
	}
	if n != 1 {
		t.Fatalf("observations rows for ap-a = %d, want exactly 1 (swallowed rollup must not trigger a duplicating writer retry)", n)
	}
}

// queryObservedAP reads the rollup row for one AP MAC, failing the test
// if it is absent.
func queryObservedAP(t *testing.T, s *Postgres, mac string) (string, time.Time) {
	t.Helper()
	var name string
	var lastSeen time.Time
	if err := s.pool.QueryRow(context.Background(),
		`SELECT COALESCE(ap_name,''), last_seen FROM observed_aps WHERE ap_mac=$1`, mac,
	).Scan(&name, &lastSeen); err != nil {
		t.Fatalf("query observed_aps %s: %v", mac, err)
	}
	return name, lastSeen
}
