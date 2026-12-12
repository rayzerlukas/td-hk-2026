package twelvedata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
var cacheMigrations = []string{
	`CREATE TABLE responses (
		key        TEXT PRIMARY KEY, -- endpoint and sorted query, never the key
		status     INTEGER NOT NULL, -- 200, or the 400/404 of a "no such data" answer
		body       BLOB NOT NULL,
		expires_at INTEGER NOT NULL  -- unix nanoseconds
	) WITHOUT ROWID;
	CREATE INDEX responses_by_expiry ON responses (expires_at);`,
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

// Prune deletes expired entries.
func (c *SQLiteCache) Prune(ctx context.Context, now time.Time) (int64, error) {
	var deleted int64
	err := c.db.Update(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM responses WHERE expires_at <= ?`, storage.ToUnixNano(now))
		if err != nil {
			return err
		}
		deleted, err = res.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("prune cache: %w", err)
	}
	return deleted, nil
}
