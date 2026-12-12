package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openTest(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func countRules(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.Reader().QueryRow(`SELECT COUNT(*) FROM rules`).Scan(&n); err != nil {
		t.Fatalf("count rules: %v", err)
	}
	return n
}

func insertRule(ctx context.Context, tx *sql.Tx, id string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO rules (rule_id, user_id, name, symbols, condition, created_at)
		VALUES (?, 'u', 'n', '[]', '{}', 0)`, id)
	return err
}

func TestPragmas(t *testing.T) {
	db := openTest(t, t.TempDir())
	ctx := context.Background()

	// Hold every reader connection at once so each one is checked, not just
	// whichever the pool hands out first.
	var conns []*sql.Conn
	for range readerConns {
		c, err := db.reader.Conn(ctx)
		if err != nil {
			t.Fatalf("reader conn: %v", err)
		}
		defer func() { _ = c.Close() }()
		conns = append(conns, c)
	}
	writerConn, err := db.writer.Conn(ctx)
	if err != nil {
		t.Fatalf("writer conn: %v", err)
	}
	defer func() { _ = writerConn.Close() }()

	type handle struct {
		name string
		conn *sql.Conn
	}
	handles := []handle{{"writer", writerConn}}
	for i, c := range conns {
		handles = append(handles, handle{fmt.Sprintf("reader%d", i), c})
	}

	tests := []struct {
		pragma     string
		wantWriter string
		wantReader string
	}{
		{"journal_mode", "wal", "wal"},
		{"synchronous", "2", "2"}, // 2 is FULL
		{"busy_timeout", "5000", "5000"},
		{"foreign_keys", "1", "1"},
		{"query_only", "0", "1"},
	}
	for _, tt := range tests {
		for _, h := range handles {
			t.Run(tt.pragma+"/"+h.name, func(t *testing.T) {
				var got string
				if err := h.conn.QueryRowContext(ctx, "PRAGMA "+tt.pragma).Scan(&got); err != nil {
					t.Fatalf("PRAGMA %s: %v", tt.pragma, err)
				}
				want := tt.wantReader
				if h.name == "writer" {
					want = tt.wantWriter
				}
				if got != want {
					t.Errorf("PRAGMA %s = %q, want %q", tt.pragma, got, want)
				}
			})
		}
	}
}

func TestReaderRefusesWrite(t *testing.T) {
	db := openTest(t, t.TempDir())
	_, err := db.Reader().Exec(`INSERT INTO rules (rule_id, user_id, name, symbols, condition, created_at)
		VALUES ('r', 'u', 'n', '[]', '{}', 0)`)
	if err == nil {
		t.Fatal("write on reader succeeded, want error")
	}
	if n := countRules(t, db); n != 0 {
		t.Errorf("rules after refused write = %d, want 0", n)
	}
}

func TestUpdate(t *testing.T) {
	errFn := errors.New("fn failed")
	errPanic := errors.New("fn panicked")
	tests := []struct {
		name      string
		fn        func(ctx context.Context, tx *sql.Tx) error
		wantErr   error
		wantPanic bool
		wantRows  int
	}{
		{
			name:     "commits on nil",
			fn:       func(ctx context.Context, tx *sql.Tx) error { return insertRule(ctx, tx, "r1") },
			wantRows: 1,
		},
		{
			name: "rolls back on error",
			fn: func(ctx context.Context, tx *sql.Tx) error {
				if err := insertRule(ctx, tx, "r1"); err != nil {
					return err
				}
				return errFn
			},
			wantErr:  errFn,
			wantRows: 0,
		},
		{
			name: "rolls back on panic",
			fn: func(ctx context.Context, tx *sql.Tx) error {
				if err := insertRule(ctx, tx, "r1"); err != nil {
					return err
				}
				panic(errPanic)
			},
			wantPanic: true,
			wantRows:  0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := openTest(t, t.TempDir())
			ctx := context.Background()

			var err error
			recovered := func() (r any) {
				defer func() { r = recover() }()
				err = db.Update(ctx, func(tx *sql.Tx) error { return tt.fn(ctx, tx) })
				return nil
			}()

			if panicked := recovered != nil; panicked != tt.wantPanic {
				t.Fatalf("panicked = %v (%v), want %v", panicked, recovered, tt.wantPanic)
			}
			// The caller must see its own panic, not one raised by the rollback.
			if tt.wantPanic && recovered != errPanic {
				t.Fatalf("recovered %v, want the original panic %v", recovered, errPanic)
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Update error = %v, want %v", err, tt.wantErr)
			}
			if n := countRules(t, db); n != tt.wantRows {
				t.Errorf("rules = %d, want %d", n, tt.wantRows)
			}
			// The writer connection must be usable again after a rollback.
			if err := db.Update(ctx, func(tx *sql.Tx) error { return insertRule(ctx, tx, "after") }); err != nil {
				t.Errorf("Update after %s: %v", tt.name, err)
			}
		})
	}
}

func TestMigrate(t *testing.T) {
	ctx := context.Background()
	extra := append(append([]string{}, migrations...), `CREATE TABLE extra (x INTEGER)`)

	tests := []struct {
		name        string
		steps       [][]string // migrate is run once per entry, on the same database
		wantApplied []int
		wantVersion int
	}{
		{
			name:        "fresh database reaches latest version",
			steps:       [][]string{migrations},
			wantApplied: []int{len(migrations)},
			wantVersion: len(migrations),
		},
		{
			name:        "rerun applies nothing",
			steps:       [][]string{migrations, migrations},
			wantApplied: []int{len(migrations), 0},
			wantVersion: len(migrations),
		},
		{
			name:        "only missing steps are applied",
			steps:       [][]string{migrations, extra},
			wantApplied: []int{len(migrations), 1},
			wantVersion: len(extra),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := openTest(t, t.TempDir())
			// Reset to an empty schema so the test drives every step itself.
			resetSchema(t, db.writer)
			for i, steps := range tt.steps {
				applied, err := migrate(ctx, db.writer, steps)
				if err != nil {
					t.Fatalf("migrate run %d: %v", i, err)
				}
				if applied != tt.wantApplied[i] {
					t.Errorf("migrate run %d applied %d, want %d", i, applied, tt.wantApplied[i])
				}
			}
			var version int
			if err := db.writer.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
				t.Fatalf("read version: %v", err)
			}
			if version != tt.wantVersion {
				t.Errorf("user_version = %d, want %d", version, tt.wantVersion)
			}
		})
	}
}

// resetSchema drops every table and returns db to version 0.
func resetSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	// sqlite_sequence belongs to SQLite and cannot be dropped.
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("list tables: %v", err)
		}
		tables = append(tables, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatalf("list tables: %v", err)
	}
	for _, name := range tables {
		if _, err := db.Exec(`DROP TABLE ` + name); err != nil {
			t.Fatalf("drop %s: %v", name, err)
		}
	}
	if _, err := db.Exec(`PRAGMA user_version = 0`); err != nil {
		t.Fatalf("reset version: %v", err)
	}
}

// TestMigrateKeepsDeployedRules upgrades a database as the first release left
// it: the rules it holds must still be there next to the new tables.
func TestMigrateKeepsDeployedRules(t *testing.T) {
	ctx := context.Background()
	db := openTest(t, t.TempDir())
	resetSchema(t, db.writer)
	if _, err := migrate(ctx, db.writer, migrations[:1]); err != nil {
		t.Fatalf("migrate to version 1: %v", err)
	}
	if err := db.Update(ctx, func(tx *sql.Tx) error { return insertRule(ctx, tx, "deployed") }); err != nil {
		t.Fatalf("insert rule: %v", err)
	}

	applied, err := migrate(ctx, db.writer, migrations)
	if err != nil {
		t.Fatalf("migrate to latest: %v", err)
	}
	if want := len(migrations) - 1; applied != want {
		t.Errorf("applied %d steps, want %d", applied, want)
	}
	if n := countRules(t, db); n != 1 {
		t.Errorf("rules after upgrade = %d, want 1", n)
	}
	for _, table := range []string{"alerts", "rule_state", "symbol_state", "candles"} {
		var n int
		if err := db.Reader().QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&n); err != nil {
			t.Errorf("table %s after upgrade: %v", table, err)
		}
	}
}

func userVersion(t *testing.T, db *sql.DB) int {
	t.Helper()
	var v int
	if err := db.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		t.Fatalf("read user_version: %v", err)
	}
	return v
}

// TestOpenMigratesOnceAndKeepsData drives migrations through Open itself: a
// fresh directory ends at the latest version, and reopening it neither
// re-runs a step (which would fail on the existing table) nor loses rows.
func TestOpenMigratesOnceAndKeepsData(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if v := userVersion(t, db.writer); v != len(migrations) {
		t.Errorf("user_version after first Open = %d, want %d", v, len(migrations))
	}
	if err := db.Update(ctx, func(tx *sql.Tx) error { return insertRule(ctx, tx, "r1") }); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db = openTest(t, dir)
	if v := userVersion(t, db.writer); v != len(migrations) {
		t.Errorf("user_version after reopen = %d, want %d", v, len(migrations))
	}
	if n := countRules(t, db); n != 1 {
		t.Errorf("rules after reopen = %d, want 1", n)
	}
}

func TestOpenRejectsNewerSchema(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := db.writer.Exec("PRAGMA user_version = 99"); err != nil {
		t.Fatalf("set version: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	db, err = Open(dir)
	if err == nil {
		_ = db.Close()
		t.Fatal("Open on a newer schema succeeded, want error")
	}
	if !strings.Contains(err.Error(), "newer") {
		t.Errorf("error = %v, want it to mention the newer schema", err)
	}

	// The refused database must be left exactly as the newer build wrote it.
	raw, err := sql.Open("sqlite", "file:"+filepath.Join(dir, fileName))
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	defer func() { _ = raw.Close() }()
	if v := userVersion(t, raw); v != 99 {
		t.Errorf("user_version after refused Open = %d, want 99", v)
	}
}

// TestCommittedSurvivesWithoutClose stands in for kill -9: the first handle
// is never closed before a second one reads the file.
func TestCommittedSurvivesWithoutClose(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	first := openTest(t, dir)
	if err := first.Update(ctx, func(tx *sql.Tx) error { return insertRule(ctx, tx, "r1") }); err != nil {
		t.Fatalf("Update: %v", err)
	}

	second := openTest(t, dir)
	var id string
	if err := second.Reader().QueryRow(`SELECT rule_id FROM rules`).Scan(&id); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if id != "r1" {
		t.Errorf("rule_id = %q, want r1", id)
	}
}

// TestWriteTakesLockAtBegin checks the immediate transaction mode: the write
// lock must be held from BEGIN, before fn has written anything, so a write
// transaction cannot fail halfway on a lock it only asks for later.
func TestWriteTakesLockAtBegin(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, dir)
	ctx := context.Background()

	other, err := sql.Open("sqlite", "file:"+filepath.Join(dir, fileName)+"?_pragma=busy_timeout(0)")
	if err != nil {
		t.Fatalf("open second connection: %v", err)
	}
	defer func() { _ = other.Close() }()

	err = db.Update(ctx, func(*sql.Tx) error {
		if _, err := other.ExecContext(ctx, "BEGIN IMMEDIATE"); err == nil {
			_, _ = other.ExecContext(ctx, "ROLLBACK")
			t.Error("second writer got the lock while a write transaction was open")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
}

func TestReaderDoesNotBlockOnWriter(t *testing.T) {
	db := openTest(t, t.TempDir())
	ctx := context.Background()

	err := db.Update(ctx, func(tx *sql.Tx) error {
		if err := insertRule(ctx, tx, "uncommitted"); err != nil {
			return err
		}
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		done := make(chan error, 1)
		var n int
		go func() {
			done <- db.Reader().QueryRowContext(readCtx, `SELECT COUNT(*) FROM rules`).Scan(&n)
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("read during write: %v", err)
			}
			if n != 0 {
				t.Errorf("reader saw %d rules during an open write, want 0", n)
			}
		case <-readCtx.Done():
			t.Error("read blocked behind the open write transaction")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
}

func TestUnixNanoRoundTrip(t *testing.T) {
	dubai := time.FixedZone("Dubai", 4*60*60)
	tests := []struct {
		name string
		in   time.Time
	}{
		{"utc with nanoseconds", time.Date(2026, 12, 12, 15, 30, 0, 123456789, time.UTC)},
		{"other zone becomes utc", time.Date(2026, 12, 12, 19, 30, 0, 1, dubai)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FromUnixNano(ToUnixNano(tt.in))
			if !got.Equal(tt.in) {
				t.Errorf("round trip = %v, want %v", got, tt.in)
			}
			if got.Location() != time.UTC {
				t.Errorf("location = %v, want UTC", got.Location())
			}
		})
	}
}

// TestOpenFileKeepsFilesIndependent opens a second file next to engine.db:
// each gets its own schema and version, and a write transaction held open on
// one never blocks a write on the other.
func TestOpenFileKeepsFilesIndependent(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	engine := openTest(t, dir)
	other, err := OpenFile(dir, "other.db", []string{
		`CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
		`CREATE INDEX kv_by_v ON kv (v)`,
	})
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	t.Cleanup(func() { _ = other.Close() })

	if v := userVersion(t, other.writer); v != 2 {
		t.Errorf("other.db user_version = %d, want 2", v)
	}
	if v := userVersion(t, engine.writer); v != len(migrations) {
		t.Errorf("engine.db user_version = %d, want %d", v, len(migrations))
	}
	var n int
	if err := other.Reader().QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name = 'rules'`).Scan(&n); err != nil {
		t.Fatalf("look for rules in other.db: %v", err)
	}
	if n != 0 {
		t.Error("other.db has the engine's rules table")
	}

	err = engine.Update(ctx, func(tx *sql.Tx) error {
		if err := insertRule(ctx, tx, "r1"); err != nil {
			return err
		}
		writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return other.Update(writeCtx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(writeCtx, `INSERT INTO kv (k, v) VALUES ('a', 'b')`)
			return err
		})
	})
	if err != nil {
		t.Fatalf("write other.db inside an engine.db transaction: %v", err)
	}
	if n := countRules(t, engine); n != 1 {
		t.Errorf("engine rules = %d, want 1", n)
	}
	if err := other.Reader().QueryRow(`SELECT COUNT(*) FROM kv`).Scan(&n); err != nil {
		t.Fatalf("count kv: %v", err)
	}
	if n != 1 {
		t.Errorf("other.db rows = %d, want 1", n)
	}
}
