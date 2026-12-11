package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// PresenceStateRow is one persisted per-beacon presence snapshot: the
// last published zone, the AP backing it, and the sticky-arrival
// timestamp. CurrentZone == "" means not_home. LastArrival is the zero
// time when the beacon has never arrived (stored as NULL).
type PresenceStateRow struct {
	Kind        string
	Key         string
	CurrentZone string
	CurrentAP   string
	LastArrival time.Time
	// Last known telemetry; nil when the beacon never reported it.
	BatteryMV    *int
	TemperatureC *float64
	// OutageHeld: the beacon was held in its ingest-outage representation
	// (not re-sighted since a stale outage) when persisted, so a restart
	// mid-outage restores the outage state rather than republishing the
	// frozen pre-outage zone (ADR-0006 outage addendum).
	OutageHeld bool
}

// SavePresenceState replaces the persisted presence snapshot with rows
// in a single transaction. Full replace (not upsert) so a demoted
// beacon's row disappears on the next flush; an empty slice clears the
// table. kind/key are validated up front so a malformed row can't open
// a transaction we'd only have to roll back.
//
// During a rolling deploy two pods overlap and both flush. Under READ
// COMMITTED one side's DELETE+INSERT can then hit a duplicate-key error
// and roll back. That is harmless (the next ~5 s flush wins) but logs a
// warning; it is not a sign of corruption.
func (s *Postgres) SavePresenceState(ctx context.Context, rows []PresenceStateRow) error {
	for i, r := range rows {
		if r.Kind == "" || r.Key == "" {
			return fmt.Errorf("PresenceStateRow[%d]: kind and key required", i)
		}
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `DELETE FROM presence_state`); err != nil {
		return fmt.Errorf("clear presence_state: %w", err)
	}
	for _, r := range rows {
		var lastArrival any
		if !r.LastArrival.IsZero() {
			lastArrival = r.LastArrival
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO presence_state (kind, key, current_zone, current_ap, last_arrival_ts, battery_mv, temperature_c, outage_held, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
		`, r.Kind, r.Key, r.CurrentZone, r.CurrentAP, lastArrival, r.BatteryMV, r.TemperatureC, r.OutageHeld); err != nil {
			return fmt.Errorf("insert presence_state %s/%s: %w", r.Kind, r.Key, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// LoadPresenceState returns every persisted presence row. Called once at
// boot to rehydrate the engine before the ingest listener starts.
func (s *Postgres) LoadPresenceState(ctx context.Context) ([]PresenceStateRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT kind, key, current_zone, current_ap, last_arrival_ts, battery_mv, temperature_c, outage_held
		  FROM presence_state
	`)
	if err != nil {
		return nil, fmt.Errorf("query presence_state: %w", err)
	}
	defer rows.Close()
	var out []PresenceStateRow
	for rows.Next() {
		var r PresenceStateRow
		var lastArrival *time.Time
		if err := rows.Scan(&r.Kind, &r.Key, &r.CurrentZone, &r.CurrentAP, &lastArrival, &r.BatteryMV, &r.TemperatureC, &r.OutageHeld); err != nil {
			return nil, fmt.Errorf("scan presence_state: %w", err)
		}
		if lastArrival != nil {
			r.LastArrival = *lastArrival
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
