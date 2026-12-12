package twelvedata

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openTestCache(t *testing.T, dir string) *SQLiteCache {
	t.Helper()
	c, err := NewSQLiteCache(dir)
	if err != nil {
		t.Fatalf("NewSQLiteCache: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestSQLiteCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c := openTestCache(t, dir)
	expires := minute0.Add(time.Hour)

	if _, _, ok, err := c.Get(ctx, "/a?symbol=X", minute0); err != nil || ok {
		t.Fatalf("Get on an empty cache = ok %v, err %v; want a miss", ok, err)
	}
	if err := c.Put(ctx, "/a?symbol=X", []byte(`{"v":1}`), 200, expires); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := c.Put(ctx, "/a?symbol=Y", []byte("404 page not found"), 404, expires); err != nil {
		t.Fatalf("Put: %v", err)
	}

	tests := []struct {
		name       string
		key        string
		now        time.Time
		wantOK     bool
		wantBody   string
		wantStatus int
	}{
		{"data before expiry", "/a?symbol=X", expires.Add(-time.Nanosecond), true, `{"v":1}`, 200},
		{"no-data answer is kept like data", "/a?symbol=Y", minute0, true, "404 page not found", 404},
		{"expired at its expiry", "/a?symbol=X", expires, false, "", 0},
		{"other key", "/a?symbol=Z", minute0, false, "", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, status, ok, err := c.Get(ctx, tt.key, tt.now)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if ok != tt.wantOK || string(body) != tt.wantBody || status != tt.wantStatus {
				t.Errorf("Get = (%q, %d, %v), want (%q, %d, %v)", body, status, ok, tt.wantBody, tt.wantStatus, tt.wantOK)
			}
		})
	}

	// Put replaces, including the expiry.
	if err := c.Put(ctx, "/a?symbol=X", []byte(`{"v":2}`), 200, expires.Add(time.Hour)); err != nil {
		t.Fatalf("Put again: %v", err)
	}
	if body, _, ok, _ := c.Get(ctx, "/a?symbol=X", expires); !ok || string(body) != `{"v":2}` {
		t.Errorf("after replacing: Get = (%q, %v), want the new body", body, ok)
	}

	// Entries survive a restart.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c = openTestCache(t, dir)
	if _, err := os.Stat(filepath.Join(dir, "cache.db")); err != nil {
		t.Errorf("cache file: %v", err)
	}
	if _, _, ok, _ := c.Get(ctx, "/a?symbol=Y", minute0); !ok {
		t.Error("entry lost across reopening")
	}

	deleted, err := c.Prune(ctx, expires)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if deleted != 1 {
		t.Errorf("Prune deleted %d, want 1 (the expired no-data entry)", deleted)
	}
	if _, _, ok, _ := c.Get(ctx, "/a?symbol=X", expires); !ok {
		t.Error("Prune deleted an entry that had not expired")
	}
}
