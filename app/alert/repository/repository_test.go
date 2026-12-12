package repository_test

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/alert/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

func newRepo(t *testing.T) (*storage.DB, *repository.Repository) {
	t.Helper()
	db, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, repository.New(db)
}

// insert stores alerts in one transaction, the way the engine commits a batch.
func insert(t *testing.T, db *storage.DB, repo *repository.Repository, alerts ...alert.Alert) {
	t.Helper()
	ctx := context.Background()
	err := db.Update(ctx, func(tx *sql.Tx) error {
		for _, a := range alerts {
			if err := repo.Insert(ctx, tx, a); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func list(t *testing.T, repo *repository.Repository, userID string, since time.Time) []alert.Alert {
	t.Helper()
	alerts, err := repo.List(context.Background(), userID, since)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if alerts == nil {
		t.Fatal("List returned nil, want a non-nil slice")
	}
	return alerts
}

func ids(alerts []alert.Alert) []string {
	out := make([]string, len(alerts))
	for i, a := range alerts {
		out[i] = a.ID
	}
	return out
}

var base = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

// newAlert returns an alert of user detected at base plus offset.
func newAlert(id, user string, offset time.Duration) alert.Alert {
	return alert.Alert{
		ID: id, UserID: user, RuleID: "r_" + id, Symbol: "EVAL:A",
		TriggeredAt: base.Add(offset - time.Second),
		DetectedAt:  base.Add(offset),
		Values:      map[string]float64{"price": 1.5},
	}
}

func TestRoundTrip(t *testing.T) {
	db, repo := newRepo(t)
	want := alert.Alert{
		ID: "a_0123456789abcdef", UserID: "trader", RuleID: "r_fedcba9876543210", Symbol: "EVAL:EUR/USD",
		// Nanoseconds and a zone other than UTC: the stored instant is exact.
		TriggeredAt: time.Date(2026, 12, 12, 19, 0, 0, 480_123_457, time.FixedZone("GST", 4*3600)),
		DetectedAt:  time.Date(2026, 12, 12, 15, 4, 10, 12_000_001, time.UTC),
		Values:      map[string]float64{"price": 1.0852, "sma(close,20)": -0.000123, "big": 1e300},
	}
	insert(t, db, repo, want)

	got := list(t, repo, "trader", time.Time{})
	if len(got) != 1 {
		t.Fatalf("listed %d alerts, want 1", len(got))
	}
	a := got[0]
	if a.ID != want.ID || a.UserID != want.UserID || a.RuleID != want.RuleID || a.Symbol != want.Symbol {
		t.Errorf("alert = %+v, want %+v", a, want)
	}
	if !a.TriggeredAt.Equal(want.TriggeredAt) || a.TriggeredAt.Location() != time.UTC {
		t.Errorf("triggered_at = %v, want %v in UTC", a.TriggeredAt, want.TriggeredAt)
	}
	if !a.DetectedAt.Equal(want.DetectedAt) || a.DetectedAt.Location() != time.UTC {
		t.Errorf("detected_at = %v, want %v in UTC", a.DetectedAt, want.DetectedAt)
	}
	if !maps.Equal(a.Values, want.Values) {
		t.Errorf("values = %v, want %v", a.Values, want.Values)
	}
}

func TestNilValues(t *testing.T) {
	db, repo := newRepo(t)
	a := newAlert("a_1", "trader", 0)
	a.Values = nil
	insert(t, db, repo, a)

	got := list(t, repo, "trader", time.Time{})
	if len(got) != 1 {
		t.Fatalf("listed %d alerts, want 1", len(got))
	}
	if got[0].Values == nil || len(got[0].Values) != 0 {
		t.Errorf("values = %#v, want an empty, non-nil map", got[0].Values)
	}
}

func TestSince(t *testing.T) {
	db, repo := newRepo(t)
	since := base.Add(time.Minute)
	insert(t, db, repo,
		newAlert("before", "trader", time.Minute-time.Nanosecond),
		newAlert("at", "trader", time.Minute),
		newAlert("after", "trader", time.Minute+time.Nanosecond),
	)

	tests := []struct {
		name  string
		since time.Time
		want  []string
	}{
		{"zero is everything", time.Time{}, []string{"before", "at", "after"}},
		{"boundary is included", since, []string{"at", "after"}},
		{"boundary in another zone", since.In(time.FixedZone("GST", 4*3600)), []string{"at", "after"}},
		{"one nanosecond earlier", since.Add(-time.Nanosecond), []string{"before", "at", "after"}},
		{"after the last", since.Add(time.Hour), []string{}},
		// Beyond what unix nanoseconds can hold.
		{"year 1000", time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC), []string{"before", "at", "after"}},
		{"year 3000", time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ids(list(t, repo, "trader", tt.since)); !slices.Equal(got, tt.want) {
				t.Errorf("ids = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestOrder(t *testing.T) {
	db, repo := newRepo(t)
	// Written out of detected_at order, and three alerts share a detected_at:
	// those keep the order in which they were written.
	insert(t, db, repo,
		newAlert("late", "trader", 2*time.Second),
		newAlert("tie-1", "trader", time.Second),
		newAlert("early", "trader", 0),
	)
	insert(t, db, repo, newAlert("tie-2", "trader", time.Second))
	insert(t, db, repo, newAlert("tie-3", "trader", time.Second))

	want := []string{"early", "tie-1", "tie-2", "tie-3", "late"}
	if got := ids(list(t, repo, "trader", time.Time{})); !slices.Equal(got, want) {
		t.Errorf("ids = %q, want %q", got, want)
	}
}

func TestDuplicateIgnored(t *testing.T) {
	db, repo := newRepo(t)
	first := newAlert("a_1", "trader", 0)
	insert(t, db, repo, first)

	replay := first
	replay.DetectedAt = first.DetectedAt.Add(time.Hour)
	replay.Values = map[string]float64{"price": 99}
	// Within one transaction and in a later one.
	insert(t, db, repo, replay, replay)
	insert(t, db, repo, replay)

	got := list(t, repo, "trader", time.Time{})
	if len(got) != 1 {
		t.Fatalf("listed %d alerts, want 1", len(got))
	}
	if !got[0].DetectedAt.Equal(first.DetectedAt) || got[0].Values["price"] != 1.5 {
		t.Errorf("alert = %+v, want the first write kept", got[0])
	}
}

func TestUserIsolation(t *testing.T) {
	db, repo := newRepo(t)
	insert(t, db, repo,
		newAlert("a_1", "alice", 0),
		newAlert("b_1", "bob", time.Second),
		newAlert("a_2", "alice", 2*time.Second),
	)
	tests := []struct {
		user string
		want []string
	}{
		{"alice", []string{"a_1", "a_2"}},
		{"bob", []string{"b_1"}},
		{"carol", []string{}},
		{"Alice", []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.user, func(t *testing.T) {
			if got := ids(list(t, repo, tt.user, time.Time{})); !slices.Equal(got, tt.want) {
				t.Errorf("ids = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRolledBackInsertLeavesNothing(t *testing.T) {
	db, repo := newRepo(t)
	ctx := context.Background()
	failed := errors.New("later step failed")
	err := db.Update(ctx, func(tx *sql.Tx) error {
		if err := repo.Insert(ctx, tx, newAlert("a_1", "trader", 0)); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) {
		t.Fatalf("Update = %v, want %v", err, failed)
	}
	if got := list(t, repo, "trader", time.Time{}); len(got) != 0 {
		t.Errorf("listed %q after rollback, want nothing", ids(got))
	}
	// The ID is free again: the rolled-back row did not take it.
	insert(t, db, repo, newAlert("a_1", "trader", 0))
	if got := ids(list(t, repo, "trader", time.Time{})); !slices.Equal(got, []string{"a_1"}) {
		t.Errorf("ids = %q, want [a_1]", got)
	}
}
