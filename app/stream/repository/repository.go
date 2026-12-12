// Package repository stores what the tick engine must remember across a
// restart: the fire state of every rule on every symbol, and the last tick
// and the closed candles of the symbols whose ticks cannot be had again.
package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// BindingState is the fire state of one rule on one symbol.
type BindingState struct {
	RuleID string
	Symbol string
	// Active is the fire bit: the condition was true at the last evaluation.
	Active bool
	// Seen says the rule has been evaluated for the symbol at least once.
	Seen bool
	// Fires counts the firings so far; alert IDs are derived from it.
	Fires int64
}

// SymbolState is the last accepted tick of one symbol.
type SymbolState struct {
	Symbol    string
	LastTime  time.Time
	LastPrice float64
}

// Candle is one closed candle of a symbol whose ticks cannot be had again.
type Candle struct {
	Symbol   string
	Interval string
	Start    time.Time
	Close    float64
}

// Repository reads stream state through the database's reader pool. Writes
// take the caller's transaction, because the engine commits state together
// with the alerts it belongs to.
type Repository struct {
	db *storage.DB
}

// New returns a Repository on db.
func New(db *storage.DB) *Repository {
	return &Repository{db: db}
}

// SaveBinding inserts or replaces the fire state of one rule on one symbol.
func (r *Repository) SaveBinding(ctx context.Context, tx *sql.Tx, s BindingState) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO rule_state (rule_id, symbol, active, seen, fires)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (rule_id, symbol) DO UPDATE SET
			active = excluded.active, seen = excluded.seen, fires = excluded.fires`,
		s.RuleID, s.Symbol, s.Active, s.Seen, s.Fires)
	if err != nil {
		return fmt.Errorf("save state of rule %s on %s: %w", s.RuleID, s.Symbol, err)
	}
	return nil
}

// DeleteBindings removes the fire state of a rule on all of its symbols.
func (r *Repository) DeleteBindings(ctx context.Context, tx *sql.Tx, ruleID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM rule_state WHERE rule_id = ?`, ruleID); err != nil {
		return fmt.Errorf("delete state of rule %s: %w", ruleID, err)
	}
	return nil
}

// SaveSymbol inserts or replaces the last tick of a symbol.
func (r *Repository) SaveSymbol(ctx context.Context, tx *sql.Tx, s SymbolState) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO symbol_state (symbol, last_time, last_price)
		VALUES (?, ?, ?)
		ON CONFLICT (symbol) DO UPDATE SET
			last_time = excluded.last_time, last_price = excluded.last_price`,
		s.Symbol, storage.ToUnixNano(s.LastTime), s.LastPrice)
	if err != nil {
		return fmt.Errorf("save state of symbol %s: %w", s.Symbol, err)
	}
	return nil
}

// Bindings returns the fire state of every rule on every symbol (used once at
// startup).
func (r *Repository) Bindings(ctx context.Context) ([]BindingState, error) {
	rows, err := r.db.Reader().QueryContext(ctx, `SELECT rule_id, symbol, active, seen, fires FROM rule_state`)
	if err != nil {
		return nil, fmt.Errorf("load rule state: %w", err)
	}
	var states []BindingState
	for rows.Next() {
		var s BindingState
		if err := rows.Scan(&s.RuleID, &s.Symbol, &s.Active, &s.Seen, &s.Fires); err != nil {
			return nil, errors.Join(fmt.Errorf("load rule state: %w", err), rows.Close())
		}
		states = append(states, s)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("load rule state: %w", err)
	}
	return states, nil
}

// Symbols returns the last tick of every persisted symbol (used once at
// startup).
func (r *Repository) Symbols(ctx context.Context) ([]SymbolState, error) {
	rows, err := r.db.Reader().QueryContext(ctx, `SELECT symbol, last_time, last_price FROM symbol_state`)
	if err != nil {
		return nil, fmt.Errorf("load symbol state: %w", err)
	}
	var states []SymbolState
	for rows.Next() {
		var (
			s        SymbolState
			lastTime int64
		)
		if err := rows.Scan(&s.Symbol, &lastTime, &s.LastPrice); err != nil {
			return nil, errors.Join(fmt.Errorf("load symbol state: %w", err), rows.Close())
		}
		s.LastTime = storage.FromUnixNano(lastTime)
		states = append(states, s)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("load symbol state: %w", err)
	}
	return states, nil
}

// SaveCandle inserts a closed candle, or replaces its close if the candle is
// already stored: a late price can correct a candle after it has closed.
func (r *Repository) SaveCandle(ctx context.Context, tx *sql.Tx, c Candle) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO candles (symbol, interval, start, close)
		VALUES (?, ?, ?, ?)
		ON CONFLICT (symbol, interval, start) DO UPDATE SET close = excluded.close`,
		c.Symbol, c.Interval, storage.ToUnixNano(c.Start), c.Close)
	if err != nil {
		return fmt.Errorf("save %s candle of %s: %w", c.Interval, c.Symbol, err)
	}
	return nil
}

// Candles returns the most recent closed candles of a symbol on an interval,
// at most limit of them, oldest first (used at startup).
func (r *Repository) Candles(ctx context.Context, symbol, interval string, limit int) ([]Candle, error) {
	rows, err := r.db.Reader().QueryContext(ctx, `
		SELECT start, close FROM candles
		WHERE symbol = ? AND interval = ?
		ORDER BY start DESC LIMIT ?`, symbol, interval, limit)
	if err != nil {
		return nil, fmt.Errorf("load %s candles of %s: %w", interval, symbol, err)
	}
	var candles []Candle
	for rows.Next() {
		c := Candle{Symbol: symbol, Interval: interval}
		var start int64
		if err := rows.Scan(&start, &c.Close); err != nil {
			return nil, errors.Join(fmt.Errorf("load %s candles of %s: %w", interval, symbol, err), rows.Close())
		}
		c.Start = storage.FromUnixNano(start)
		candles = append(candles, c)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, fmt.Errorf("load %s candles of %s: %w", interval, symbol, err)
	}
	slices.Reverse(candles)
	return candles, nil
}
