package store

import (
	"context"
	"fmt"
	"time"

	"briihass/internal/ids"

	"github.com/jackc/pgx/v5"
)

// Observation is one BLE iBeacon advert as recorded by the bridge.
//
// Optional-field convention (asymmetric and intentional):
//   - TxPower and RawPostID are *T because their absence is
//     informational at the consumer (e.g. tx_power=nil means vRIoT
//     omitted the field on this advert; nil-vs-zero matters for
//     analytics).
//   - APName and RawHex are zero-value-as-absent (empty string). The
//     admin packets renderer paints an explicit "raw hex not captured
//     (capture_per_event_hex off when recorded)" notice when RawHex
//     is empty, so the distinction between "absent" and "empty
//     payload" is collapsed at the renderer; no downstream consumer
//     differentiates them. ap_name is similarly cosmetic.
//
// If a future consumer needs the absent/empty distinction for either
// string field, promote it to *string here AND update InsertObservations
// and ListObservationsForDevice (the COALESCE in the SQL preserves the
// distinction at the row level).
type Observation struct {
	ID         int64
	ObservedAt time.Time
	Kind       string // ids.Kind string (ibeacon, eddystone_uid, name, …)
	Key        string // canonical, kind-specific identity key
	APMac      string
	APName     string // zero-value-as-absent; see type doc
	RSSI       int
	TxPower    *int
	// Enrichment (Phase 4): populated when attributable to this identity
	// within the POST (e.g. an Eddystone-TLM frame from the same euid).
	// nil/empty means absent.
	BatteryMV    *int
	TemperatureC *float64
	LocalName    string
	RawHex       string // zero-value-as-absent; see type doc
	RawPostID    *int64 // may be nil when capture_full_posts is off
	Tracked      bool
}

// observedAP is the reduced rollup row for one AP within a batch.
// Invariant (latest-wins with name preservation): lastSeen is the MAX
// ObservedAt across the batch for this ap_mac; apName is the name from
// the most-recent observation that carried a NON-EMPTY name (so a later
// blank-named advert never clobbers a previously-good name). Both fields
// feed observed_aps (an empty apName persists as NULL and, via COALESCE on
// conflict, never overwrites a stored name); the timestamp used to order names within
// the batch is reduce-local scratch (see latestObservedAPs), not state on
// this type — so there is no apName/nameAt coupling to violate.
type observedAP struct {
	apName   string
	lastSeen time.Time
}

// InsertObservations writes a batch in two round trips: a pgx.CopyFrom
// for the observation rows (one round trip regardless of len(obs)) plus a
// pipelined SendBatch upsert into the observed_aps rollup (see
// upsertObservedAPs). Empty slices are no-ops. Returns an error if any row
// has an empty kind, key, or ap_mac; validation runs up front so a single
// bad row can't partially commit. The rollup upsert is best-effort — its
// failure is swallowed, see below.
func (s *Postgres) InsertObservations(ctx context.Context, obs []Observation) error {
	if len(obs) == 0 {
		return nil
	}
	// Validate the whole batch before touching the DB so a malformed row
	// doesn't open a transaction we'd need to roll back. kind+key must be
	// non-empty so observations join against `beacons` by string
	// equality; an empty identity would never associate with an
	// allowlist entry.
	for i, o := range obs {
		if o.Kind == "" || o.Key == "" || o.APMac == "" {
			return fmt.Errorf("Observation[%d]: kind, key and ap_mac required", i)
		}
	}
	rows := make([][]any, len(obs))
	for i, o := range obs {
		var apName any
		if o.APName != "" {
			apName = o.APName
		}
		var localName any
		if o.LocalName != "" {
			localName = o.LocalName
		}
		var rawHex any
		if o.RawHex != "" {
			rawHex = o.RawHex
		}
		var rawPostID any
		if o.RawPostID != nil {
			rawPostID = *o.RawPostID
		}
		var txPower any
		if o.TxPower != nil {
			txPower = *o.TxPower
		}
		var battery any
		if o.BatteryMV != nil {
			battery = *o.BatteryMV
		}
		var temp any
		if o.TemperatureC != nil {
			temp = *o.TemperatureC
		}
		rows[i] = []any{
			o.ObservedAt, o.Kind, o.Key,
			o.APMac, apName, o.RSSI, txPower, battery, temp, localName,
			rawHex, rawPostID, o.Tracked,
		}
	}
	cols := []string{"observed_at", "kind", "key", "ap_mac", "ap_name",
		"rssi", "tx_power", "battery_mv", "temperature_c", "local_name",
		"raw_hex", "raw_post_id", "tracked"}
	n, err := s.pool.CopyFrom(ctx,
		pgx.Identifier{"observations"}, cols, pgx.CopyFromRows(rows))
	if err != nil {
		return fmt.Errorf("copy observations: %w", err)
	}
	if int(n) != len(rows) {
		return fmt.Errorf("copy observations: wrote %d of %d rows", n, len(rows))
	}
	if err := s.upsertObservedAPs(ctx, obs); err != nil {
		// Swallow: InsertObservations is NOT idempotent. The CopyFrom
		// above has already committed the observation rows, and
		// `observations` has no unique constraint, so returning here
		// would make writer.go insertWithRetry re-run the full CopyFrom
		// and DUPLICATE every row. Keep the hot path successful and let
		// the next batch refresh the rollup. Surfaced via the
		// onRollupFailed hook (Prometheus counter) and a Warn that
		// escalates to Error after rollupFailEscalateAt consecutive failures.
		s.onRollupFailedHook(len(obs), err)
	} else {
		s.rollupSucceeded()
	}
	return nil
}

func latestObservedAPs(obs []Observation) map[string]observedAP {
	latest := make(map[string]observedAP, len(obs))
	// nameAt[mac] is the ObservedAt of the name currently stored in
	// latest[mac].apName. Reduce-local only — it orders names within the
	// batch so an out-of-order older non-empty name can't override a newer
	// one, but it is never persisted, so it isn't a field on observedAP.
	nameAt := make(map[string]time.Time, len(obs))
	for _, o := range obs {
		cur := latest[o.APMac] // zero value when first seen
		// Track the max timestamp independently of the name.
		if o.ObservedAt.After(cur.lastSeen) {
			cur.lastSeen = o.ObservedAt
		}
		// Prefer the most-recent NON-EMPTY name. !Before (>=) lets an
		// equal-timestamp non-empty name later in the slice win the tie
		// (latest-wins intent); an empty name never overwrites a stored one.
		if o.APName != "" && (cur.apName == "" || !o.ObservedAt.Before(nameAt[o.APMac])) {
			cur.apName = o.APName
			nameAt[o.APMac] = o.ObservedAt
		}
		latest[o.APMac] = cur
	}
	return latest
}

func (s *Postgres) upsertObservedAPs(ctx context.Context, obs []Observation) error {
	latest := latestObservedAPs(obs)
	if len(latest) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for mac, ap := range latest {
		var apName any
		if ap.apName != "" {
			apName = ap.apName
		}
		batch.Queue(`
			INSERT INTO observed_aps (ap_mac, ap_name, last_seen)
			VALUES ($1, $2, $3)
			ON CONFLICT (ap_mac) DO UPDATE SET
				ap_name = COALESCE(EXCLUDED.ap_name, observed_aps.ap_name),
				last_seen = EXCLUDED.last_seen
			WHERE observed_aps.last_seen <= EXCLUDED.last_seen
		`, mac, apName, ap.lastSeen)
	}

	br := s.pool.SendBatch(ctx, batch)
	// Drain every queued result before Close (an undrained result leaks
	// the connection). Keep only firstErr: a pgx batch runs in one implicit
	// transaction, so the first failing Exec aborts it and every later Exec
	// returns "current transaction is aborted" noise — firstErr is the root
	// cause, the rest are not worth joining.
	var firstErr error
	for range latest {
		if _, err := br.Exec(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := br.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if firstErr != nil {
		return fmt.Errorf("upsert observed_aps: %w", firstErr)
	}
	return nil
}

// DeviceSummary is one row in the /admin/devices listing.
type DeviceSummary struct {
	Kind        string
	Key         string
	LastAPMac   string
	LastAPName  string
	LastRSSI    int
	LastSeen    time.Time
	SightingCnt int64
	Tracked     bool   // true if currently in the allowlist
	BeaconName  string // populated when Tracked
}

// Domain projects a DeviceSummary into the canonical ids.BeaconKey. Rows
// come from observations whose (kind,key) was validated at write time;
// ok is false only for a corrupt row.
func (d DeviceSummary) Domain() (ids.BeaconKey, bool) {
	return ids.FromStoreKey(d.Kind, d.Key)
}

// ListDevicesSince returns one summary row per (kind,key) seen at or
// after `since`. The Tracked flag and BeaconName are joined from the
// beacons table.
func (s *Postgres) ListDevicesSince(ctx context.Context, since time.Time) ([]DeviceSummary, error) {
	rows, err := s.pool.Query(ctx, `
		WITH agg AS (
		  SELECT kind, key,
		         count(*)         AS sighting_cnt,
		         max(observed_at) AS last_seen
		    FROM observations
		   WHERE observed_at >= $1
		   GROUP BY kind, key
		),
		latest AS (
		  SELECT DISTINCT ON (o.kind, o.key)
		         o.kind, o.key, o.ap_mac, COALESCE(o.ap_name, '') AS ap_name, o.rssi, o.observed_at
		    FROM observations o
		   WHERE o.observed_at >= $1
		   ORDER BY o.kind, o.key, o.observed_at DESC
		)
		SELECT a.kind, a.key, l.ap_mac, l.ap_name, l.rssi, a.last_seen, a.sighting_cnt,
		       b.name IS NOT NULL AS tracked, COALESCE(b.name, '') AS beacon_name
		  FROM agg a
		  JOIN latest l USING (kind, key)
		  LEFT JOIN beacons b
		         ON b.kind = a.kind AND b.key = a.key
		 ORDER BY a.last_seen DESC
	`, since)
	if err != nil {
		return nil, fmt.Errorf("query devices: %w", err)
	}
	defer rows.Close()
	var out []DeviceSummary
	for rows.Next() {
		var d DeviceSummary
		if err := rows.Scan(&d.Kind, &d.Key, &d.LastAPMac, &d.LastAPName, &d.LastRSSI,
			&d.LastSeen, &d.SightingCnt, &d.Tracked, &d.BeaconName); err != nil {
			return nil, fmt.Errorf("scan device: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// ListObservationsForDevice returns up to limit recent observations
// for one (kind,key), newest first.
func (s *Postgres) ListObservationsForDevice(ctx context.Context, kind, key string, limit int) ([]Observation, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, observed_at, kind, key, ap_mac, COALESCE(ap_name, ''),
		       rssi, tx_power, battery_mv, temperature_c, COALESCE(local_name, ''),
		       COALESCE(raw_hex, ''), raw_post_id, tracked
		  FROM observations
		 WHERE kind = $1 AND key = $2
		 ORDER BY observed_at DESC
		 LIMIT $3
	`, kind, key, limit)
	if err != nil {
		return nil, fmt.Errorf("query observations: %w", err)
	}
	defer rows.Close()
	var out []Observation
	for rows.Next() {
		var o Observation
		var txp *int
		var battery *int
		var temp *float64
		var rawPostID *int64
		if err := rows.Scan(&o.ID, &o.ObservedAt, &o.Kind, &o.Key, &o.APMac, &o.APName,
			&o.RSSI, &txp, &battery, &temp, &o.LocalName, &o.RawHex, &rawPostID, &o.Tracked); err != nil {
			return nil, fmt.Errorf("scan observation: %w", err)
		}
		o.TxPower = txp
		o.BatteryMV = battery
		o.TemperatureC = temp
		o.RawPostID = rawPostID
		out = append(out, o)
	}
	return out, rows.Err()
}

// ListAPsSince returns AP MACs seen since `since`, paired with the
// most recent ap_name. Used by /admin/zones to surface "APs you can
// label" without operator typing.
func (s *Postgres) ListAPsSince(ctx context.Context, since time.Time) (map[string]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT ap_mac, COALESCE(ap_name, '')
		  FROM observed_aps
		 WHERE last_seen >= $1
		 ORDER BY ap_mac
	`, since)
	if err != nil {
		return nil, fmt.Errorf("query aps: %w", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var mac, name string
		if err := rows.Scan(&mac, &name); err != nil {
			return nil, fmt.Errorf("scan ap: %w", err)
		}
		out[mac] = name
	}
	return out, rows.Err()
}

// PruneOlderThan deletes rows older than `before` from observations,
// observed_aps, and raw_posts in a single transaction, so a partial
// failure rolls back and counts are returned only on full success.
// Run by the retention worker.
func (s *Postgres) PruneOlderThan(ctx context.Context, before time.Time) (observations, rawPosts int64, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("prune begin: %w", err)
	}
	defer tx.Rollback(ctx)

	tagObs, err := tx.Exec(ctx, `DELETE FROM observations WHERE observed_at < $1`, before)
	if err != nil {
		return 0, 0, fmt.Errorf("prune observations: %w", err)
	}
	tagAP, err := tx.Exec(ctx, `DELETE FROM observed_aps WHERE last_seen < $1`, before)
	if err != nil {
		return 0, 0, fmt.Errorf("prune observed_aps: %w", err)
	}
	tagRaw, err := tx.Exec(ctx, `DELETE FROM raw_posts WHERE received_at < $1`, before)
	if err != nil {
		return 0, 0, fmt.Errorf("prune raw_posts: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("prune commit: %w", err)
	}
	// observed_aps prune count is not part of the return signature (the
	// retention worker only reports observations + raw_posts); surface it
	// at Info — the production logger runs at LevelInfo, so a Debug line
	// would be invisible, making a misbehaving rollup prune (table growing
	// unbounded, or over-deleting and emptying /admin/zones) undetectable.
	// One line per prune cycle, off the hot path.
	s.log.Info("pruned observed_aps rollup", "rows", tagAP.RowsAffected())
	return tagObs.RowsAffected(), tagRaw.RowsAffected(), nil
}
