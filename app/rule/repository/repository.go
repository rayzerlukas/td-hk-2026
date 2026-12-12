// Package repository stores rules in the engine database.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

const selectColumns = `SELECT rule_id, user_id, name, symbols, condition, created_at FROM rules`

// Repository reads rules through the database's reader pool. Writes take the
// caller's transaction, because the engine commits rule changes together with
// the rest of its batch.
type Repository struct {
	db *storage.DB
}

// New returns a Repository on db.
func New(db *storage.DB) *Repository {
	return &Repository{db: db}
}

// Insert stores a rule inside the caller's transaction.
func (r *Repository) Insert(ctx context.Context, tx *sql.Tx, rl rule.Rule) error {
	symbols, err := json.Marshal(rl.Symbols)
	if err != nil {
		return fmt.Errorf("encode symbols of rule %s: %w", rl.ID, err)
	}
	// seq is computed here rather than from created_at because two rules can
	// share a timestamp; the single writer makes MAX(seq)+1 race-free.
	_, err = tx.ExecContext(ctx, `
		INSERT INTO rules (rule_id, user_id, name, symbols, condition, created_at, seq)
		SELECT ?, ?, ?, ?, ?, ?, COALESCE(MAX(seq), 0) + 1 FROM rules`,
		rl.ID, rl.UserID, rl.Name, string(symbols), string(rl.Condition), storage.ToUnixNano(rl.CreatedAt))
	if err != nil {
		return fmt.Errorf("insert rule %s: %w", rl.ID, err)
	}
	return nil
}

// Delete removes the rule if it belongs to userID, inside the caller's transaction.
// found is false when there is no such rule for that user.
func (r *Repository) Delete(ctx context.Context, tx *sql.Tx, userID, ruleID string) (found bool, err error) {
	res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	if err != nil {
		return false, fmt.Errorf("delete rule %s: %w", ruleID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("delete rule %s: %w", ruleID, err)
	}
	return n > 0, nil
}

// List returns the user's rules, oldest first. Never nil: an empty result is an empty slice.
func (r *Repository) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	return r.query(ctx, selectColumns+` WHERE user_id = ? ORDER BY seq`, userID)
}

// Get returns one rule of the user.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (rule.Rule, bool, error) {
	row := r.db.Reader().QueryRowContext(ctx, selectColumns+` WHERE user_id = ? AND rule_id = ?`, userID, ruleID)
	rl, err := scan(row)
	if errors.Is(err, sql.ErrNoRows) {
		return rule.Rule{}, false, nil
	}
	if err != nil {
		return rule.Rule{}, false, fmt.Errorf("get rule %s: %w", ruleID, err)
	}
	return rl, true, nil
}

// All returns every rule of every user, oldest first (used once at startup).
func (r *Repository) All(ctx context.Context) ([]rule.Rule, error) {
	return r.query(ctx, selectColumns+` ORDER BY seq`)
}

func (r *Repository) query(ctx context.Context, query string, args ...any) ([]rule.Rule, error) {
	rows, err := r.db.Reader().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	defer func() { _ = rows.Close() }()

	// Non-nil so that an empty list marshals as [] rather than null.
	rules := []rule.Rule{}
	for rows.Next() {
		rl, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("list rules: %w", err)
		}
		rules = append(rules, rl)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list rules: %w", err)
	}
	return rules, nil
}

// scanner is what *sql.Row and *sql.Rows have in common, so one function
// decodes a rule for both Get and the list queries.
type scanner interface {
	Scan(dest ...any) error
}

func scan(s scanner) (rule.Rule, error) {
	var (
		rl                 rule.Rule
		symbols, condition string
		createdAt          int64
	)
	if err := s.Scan(&rl.ID, &rl.UserID, &rl.Name, &symbols, &condition, &createdAt); err != nil {
		return rule.Rule{}, err
	}
	if err := json.Unmarshal([]byte(symbols), &rl.Symbols); err != nil {
		return rule.Rule{}, fmt.Errorf("decode symbols of rule %s: %w", rl.ID, err)
	}
	rl.Condition = json.RawMessage(condition)
	rl.CreatedAt = storage.FromUnixNano(createdAt)
	return rl, nil
}
