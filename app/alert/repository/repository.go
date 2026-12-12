// Package repository stores alerts in the engine database.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// Repository reads alerts through the database's reader pool. Inserts take
// the caller's transaction, because the engine commits an alert together with
// the fire state that explains it.
type Repository struct {
	db *storage.DB
}

// New returns a Repository on db.
func New(db *storage.DB) *Repository {
	return &Repository{db: db}
}

// Insert stores an alert inside the caller's transaction. A second insert with
// the same alert ID is ignored, so a replayed firing never creates a second row.
func (r *Repository) Insert(ctx context.Context, tx *sql.Tx, a alert.Alert) error {
	vals := []byte("{}")
	// A nil map would be stored as null; values is always an object.
	if a.Values != nil {
		var err error
		if vals, err = json.Marshal(a.Values); err != nil {
			return fmt.Errorf("encode values of alert %s: %w", a.ID, err)
		}
	}
	_, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO alerts (alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		a.ID, a.UserID, a.RuleID, a.Symbol,
		storage.ToUnixNano(a.TriggeredAt), storage.ToUnixNano(a.DetectedAt), string(vals))
	if err != nil {
		return fmt.Errorf("insert alert %s: %w", a.ID, err)
	}
	return nil
}

// Unix nanoseconds cover only these years; since comes from the client and
// can lie outside them, where UnixNano is undefined.
var (
	earliest = time.Unix(0, math.MinInt64)
	latest   = time.Unix(0, math.MaxInt64)
)

// List returns the user's alerts whose DetectedAt is at or after since, oldest
// first (by DetectedAt, then write order). A zero since returns all of them.
// Never nil: no alerts is an empty slice.
func (r *Repository) List(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error) {
	var from int64
	switch {
	case since.Before(earliest): // the zero time is here
		from = math.MinInt64
	case since.After(latest):
		from = math.MaxInt64
	default:
		from = storage.ToUnixNano(since)
	}

	rows, err := r.db.Reader().QueryContext(ctx, `
		SELECT alert_id, user_id, rule_id, symbol, triggered_at, detected_at, vals
		FROM alerts
		WHERE user_id = ? AND detected_at >= ?
		ORDER BY detected_at, seq`,
		userID, from)
	if err != nil {
		return nil, fmt.Errorf("list alerts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	// Non-nil so that an empty list marshals as [] rather than null.
	alerts := []alert.Alert{}
	for rows.Next() {
		var (
			a                       alert.Alert
			triggeredAt, detectedAt int64
			vals                    string
		)
		if err := rows.Scan(&a.ID, &a.UserID, &a.RuleID, &a.Symbol, &triggeredAt, &detectedAt, &vals); err != nil {
			return nil, fmt.Errorf("list alerts: %w", err)
		}
		a.TriggeredAt = storage.FromUnixNano(triggeredAt)
		a.DetectedAt = storage.FromUnixNano(detectedAt)
		// Decoded into a made map so that an alert without values has an empty map, not nil.
		a.Values = map[string]float64{}
		if err := json.Unmarshal([]byte(vals), &a.Values); err != nil {
			return nil, fmt.Errorf("decode values of alert %s: %w", a.ID, err)
		}
		alerts = append(alerts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list alerts: %w", err)
	}
	return alerts, nil
}
