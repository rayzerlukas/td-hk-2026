package storage

import (
	"context"
	"database/sql"
	"fmt"
)

// migrations is the schema history: entry i brings the database to
// user_version i+1. Entries are only ever appended, never edited, because a
// database that already passed an entry will not run it again.
var migrations = []string{
	`CREATE TABLE rules (
		-- Creation order, assigned by SQLite; created_at can tie. AUTOINCREMENT
		-- never hands out a number again, so a deleted rule's place is not reused.
		seq        INTEGER PRIMARY KEY AUTOINCREMENT,
		rule_id    TEXT NOT NULL UNIQUE,
		user_id    TEXT NOT NULL,
		name       TEXT NOT NULL,
		symbols    TEXT NOT NULL,   -- JSON array of strings
		condition  TEXT NOT NULL,   -- JSON, exactly as validated
		created_at INTEGER NOT NULL -- unix nanoseconds, UTC
	);
	CREATE INDEX rules_by_user ON rules (user_id, seq);`,

	`CREATE TABLE alerts (
		seq          INTEGER PRIMARY KEY AUTOINCREMENT, -- write order
		-- Derived from (rule, symbol, fire counter): a firing that is written
		-- twice is one row.
		alert_id     TEXT NOT NULL UNIQUE,
		user_id      TEXT NOT NULL,
		rule_id      TEXT NOT NULL,
		symbol       TEXT NOT NULL,
		triggered_at INTEGER NOT NULL, -- unix nanoseconds
		detected_at  INTEGER NOT NULL, -- unix nanoseconds
		vals         TEXT NOT NULL     -- JSON object: label → number
	);
	CREATE INDEX alerts_by_user ON alerts (user_id, detected_at, seq);

	-- The fire state of one rule on one symbol. A row exists once the rule
	-- has been evaluated for the symbol; it commits together with the alert
	-- it explains.
	CREATE TABLE rule_state (
		rule_id TEXT NOT NULL,
		symbol  TEXT NOT NULL,
		active  INTEGER NOT NULL, -- 1 while the condition is true: it fired and has not been false since
		seen    INTEGER NOT NULL, -- 1 once evaluated: from then on the rule has a previous tick
		fires   INTEGER NOT NULL, -- how many times it has fired
		PRIMARY KEY (rule_id, symbol)
	) WITHOUT ROWID;

	-- The last tick of every symbol whose ticks cannot be had again (EVAL:).
	CREATE TABLE symbol_state (
		symbol     TEXT PRIMARY KEY,
		last_time  INTEGER NOT NULL, -- unix nanoseconds
		last_price REAL NOT NULL
	) WITHOUT ROWID;`,

	`-- The closed candles of every symbol whose ticks cannot be had again
	-- (EVAL:), on every stream interval. They are the history its indicators
	-- are rebuilt from after a restart; the candle still being built follows
	-- from symbol_state.
	CREATE TABLE candles (
		symbol   TEXT NOT NULL,
		interval TEXT NOT NULL,
		start    INTEGER NOT NULL, -- unix nanoseconds
		close    REAL NOT NULL,
		PRIMARY KEY (symbol, interval, start)
	) WITHOUT ROWID;`,
}

// migrate brings db up to len(steps) and reports how many steps it applied.
// Each step commits together with its version number, so a crash between
// steps resumes at the first missing one.
func migrate(ctx context.Context, db *sql.DB, steps []string) (int, error) {
	var version int
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return 0, fmt.Errorf("read schema version: %w", err)
	}
	if version > len(steps) {
		// Older code on a newer schema could misread or overwrite what it does not know.
		return 0, fmt.Errorf("database schema version %d is newer than this build supports (%d)", version, len(steps))
	}

	applied := 0
	for i := version; i < len(steps); i++ {
		if err := applyStep(ctx, db, i+1, steps[i]); err != nil {
			return applied, err
		}
		applied++
	}
	return applied, nil
}

func applyStep(ctx context.Context, db *sql.DB, version int, step string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("migration %d: begin: %w", version, err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, step); err != nil {
		return fmt.Errorf("migration %d: %w", version, err)
	}
	// PRAGMA takes no bound parameters; version is an int, so formatting is safe.
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", version)); err != nil {
		return fmt.Errorf("migration %d: set version: %w", version, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("migration %d: commit: %w", version, err)
	}
	return nil
}
