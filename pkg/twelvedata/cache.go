package twelvedata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// Cache stores API responses until they expire.
type Cache interface {
	// Get returns the entry for key unless it has expired at now.
	Get(ctx context.Context, key string, now time.Time) (body []byte, status int, ok bool, err error)
	// Put stores body with the API's status for key, replacing any entry.
	Put(ctx context.Context, key string, body []byte, status int, expires time.Time) error
}

const cacheFile = "cache.db"

// cacheMigrations is the schema history of cache.db; entries are only appended.
//
// Expired rows are never deleted, and need not be: a key is the request
// itself and carries no date, so tomorrow's answer to the same request
// overwrites today's. The table is bounded by the number of distinct
// requests the engine makes, not by how long it runs.
var cacheMigrations = []string{
	`CREATE TABLE responses (
		key        TEXT PRIMARY KEY, -- endpoint and sorted query, never the key
		status     INTEGER NOT NULL, -- 200, or the 400/404 of a "no such data" answer
		body       BLOB NOT NULL,
		expires_at INTEGER NOT NULL  -- unix nanoseconds
	) WITHOUT ROWID;`,
}

// SQLiteCache is the Cache in <dir>/cache.db.
type SQLiteCache struct {
	db *storage.DB
}

// NewSQLiteCache opens <dir>/cache.db. It is a separate file so that cache
// writes never wait for, or delay, the engine's commits.
func NewSQLiteCache(dir string) (*SQLiteCache, error) {
	db, err := storage.OpenFile(dir, cacheFile, cacheMigrations)
	if err != nil {
		return nil, fmt.Errorf("open cache: %w", err)
	}
	return &SQLiteCache{db: db}, nil
}

// RemoveSQLiteCache deletes the cache in dir: the database and the files
// SQLite keeps next to it. A cache holds nothing that cannot be fetched
// again, so a damaged one is thrown away rather than repaired. Files that
// are not there are not an error.
func RemoveSQLiteCache(dir string) error {
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(filepath.Join(dir, cacheFile+suffix)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Close closes the database.
func (c *SQLiteCache) Close() error {
	return c.db.Close()
}

// Get returns the entry for key unless it has expired at now.
func (c *SQLiteCache) Get(ctx context.Context, key string, now time.Time) ([]byte, int, bool, error) {
	var (
		body   []byte
		status int
	)
	err := c.db.Reader().QueryRowContext(ctx,
		`SELECT body, status FROM responses WHERE key = ? AND expires_at > ?`,
		key, storage.ToUnixNano(now)).Scan(&body, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, fmt.Errorf("read cache: %w", err)
	}
	return body, status, true, nil
}

// Put stores body with the API's status for key, replacing any entry.
func (c *SQLiteCache) Put(ctx context.Context, key string, body []byte, status int, expires time.Time) error {
	if body == nil {
		body = []byte{}
	}
	err := c.db.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO responses (key, status, body, expires_at) VALUES (?, ?, ?, ?)
			ON CONFLICT (key) DO UPDATE SET status = excluded.status, body = excluded.body, expires_at = excluded.expires_at`,
			key, status, body, storage.ToUnixNano(expires))
		return err
	})
	if err != nil {
		return fmt.Errorf("write cache: %w", err)
	}
	return nil
}
