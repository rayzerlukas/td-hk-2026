// Package storage opens the engine's SQLite databases so that a single writer
// and concurrent readers never get in each other's way, and so that a kill -9
// leaves each at its last committed transaction.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	// Pure-Go driver: no cgo, so the binary stays static.
	_ "modernc.org/sqlite"
)

const (
	fileName = "engine.db"

	// Readers are GET handlers; a few connections are enough because WAL lets
	// them run alongside the writer instead of queueing behind it.
	readerConns = 4
)

// DB is one SQLite database file: one connection for writing, a small pool for reading.
type DB struct {
	writer *sql.DB
	reader *sql.DB
}

// Open opens (creating if needed) <dir>/engine.db, applies pragmas and migrations.
// It creates dir if it does not exist.
func Open(dir string) (*DB, error) {
	return OpenFile(dir, fileName, migrations)
}

// OpenFile opens (creating if needed) <dir>/<file> with the same pragmas and
// handles as Open and brings it to len(steps) with the given migrations. A
// second file lets a component write without ever waiting for, or delaying,
// the engine's commits, because SQLite locks per file.
func OpenFile(dir, file string, steps []string) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create database directory: %w", err)
	}
	path, err := filepath.Abs(filepath.Join(dir, file))
	if err != nil {
		return nil, fmt.Errorf("resolve database path: %w", err)
	}

	writer, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		return nil, fmt.Errorf("open writer: %w", err)
	}
	// One connection serialises every write in this process, so a write
	// transaction can never find the lock held by a sibling connection.
	writer.SetMaxOpenConns(1)

	ctx := context.Background()
	if _, err := migrate(ctx, writer, steps); err != nil {
		return nil, errors.Join(err, writer.Close())
	}

	// The reader is opened after migrating so it never sees a half-built schema.
	reader, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open reader: %w", err), writer.Close())
	}
	reader.SetMaxOpenConns(readerConns)
	reader.SetMaxIdleConns(readerConns)
	if err := reader.PingContext(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("open reader: %w", err), reader.Close(), writer.Close())
	}

	return &DB{writer: writer, reader: reader}, nil
}

// dsn puts the pragmas in the connection string because database/sql may open
// a new connection at any time, and every connection must carry them.
func dsn(path string, readOnly bool) string {
	q := url.Values{}
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "foreign_keys(ON)")
	if readOnly {
		q.Add("_pragma", "query_only(1)")
	} else {
		// BEGIN IMMEDIATE takes the write lock up front, so a transaction fails
		// at its start or not at all, never halfway with SQLITE_BUSY. Readers
		// must not get it: an immediate transaction there would lock out the writer.
		q.Set("_txlock", "immediate")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: q.Encode()}
	return u.String()
}

// Update runs fn in one write transaction on the single writer connection and
// commits it. If fn returns an error or panics, the transaction is rolled back
// and nothing is applied.
func (db *DB) Update(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := db.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin write transaction: %w", err)
	}
	// Runs on error and on panic; after a successful commit it is a no-op.
	defer func() { _ = tx.Rollback() }()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit write transaction: %w", err)
	}
	return nil
}

// Reader returns the handle for read-only queries. It never blocks on a writer.
func (db *DB) Reader() *sql.DB {
	return db.reader
}

// Close closes both handles.
func (db *DB) Close() error {
	return errors.Join(db.reader.Close(), db.writer.Close())
}

// ToUnixNano is how every repository stores a time, so that stored times sort
// as integers and survive a round trip without losing precision.
func ToUnixNano(t time.Time) int64 {
	return t.UnixNano()
}

// FromUnixNano reverses ToUnixNano. The result is in UTC because every time
// the engine writes to the wire is UTC.
func FromUnixNano(n int64) time.Time {
	return time.Unix(0, n).UTC()
}
