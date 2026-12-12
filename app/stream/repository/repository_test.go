package repository_test

import (
	"context"
	"database/sql"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/stream/repository"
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

// update runs fn in one transaction, the way the engine commits a batch.
func update(t *testing.T, db *storage.DB, fn func(ctx context.Context, tx *sql.Tx) error) {
	t.Helper()
	ctx := context.Background()
	if err := db.Update(ctx, func(tx *sql.Tx) error { return fn(ctx, tx) }); err != nil {
		t.Fatalf("update: %v", err)
	}
}

func bindings(t *testing.T, repo *repository.Repository) []repository.BindingState {
	t.Helper()
	states, err := repo.Bindings(context.Background())
	if err != nil {
		t.Fatalf("Bindings: %v", err)
	}
	slices.SortFunc(states, func(a, b repository.BindingState) int {
		return strings.Compare(a.RuleID+"\x00"+a.Symbol, b.RuleID+"\x00"+b.Symbol)
	})
	return states
}

func symbols(t *testing.T, repo *repository.Repository) []repository.SymbolState {
	t.Helper()
	states, err := repo.Symbols(context.Background())
	if err != nil {
		t.Fatalf("Symbols: %v", err)
	}
	slices.SortFunc(states, func(a, b repository.SymbolState) int { return strings.Compare(a.Symbol, b.Symbol) })
	return states
}

func TestEmpty(t *testing.T) {
	_, repo := newRepo(t)
	if got := bindings(t, repo); len(got) != 0 {
		t.Errorf("Bindings on an empty database = %v, want none", got)
	}
	if got := symbols(t, repo); len(got) != 0 {
		t.Errorf("Symbols on an empty database = %v, want none", got)
	}
}

func TestBindings(t *testing.T) {
	db, repo := newRepo(t)

	fresh := repository.BindingState{RuleID: "r1", Symbol: "EVAL:A", Seen: true}
	other := repository.BindingState{RuleID: "r1", Symbol: "EUR/USD", Active: true, Seen: true, Fires: 3}
	second := repository.BindingState{RuleID: "r2", Symbol: "EVAL:A", Active: true, Seen: true, Fires: 1}
	update(t, db, func(ctx context.Context, tx *sql.Tx) error {
		for _, s := range []repository.BindingState{fresh, other, second} {
			if err := repo.SaveBinding(ctx, tx, s); err != nil {
				return err
			}
		}
		return nil
	})
	if got, want := bindings(t, repo), []repository.BindingState{other, fresh, second}; !slices.Equal(got, want) {
		t.Fatalf("after insert: %+v, want %+v", got, want)
	}

	// Saving the same rule and symbol again replaces the row.
	fired := repository.BindingState{RuleID: "r1", Symbol: "EVAL:A", Active: true, Seen: true, Fires: 1}
	update(t, db, func(ctx context.Context, tx *sql.Tx) error { return repo.SaveBinding(ctx, tx, fired) })
	if got, want := bindings(t, repo), []repository.BindingState{other, fired, second}; !slices.Equal(got, want) {
		t.Fatalf("after replace: %+v, want %+v", got, want)
	}

	// Deleting a rule's state takes all of its symbols and nothing else.
	update(t, db, func(ctx context.Context, tx *sql.Tx) error { return repo.DeleteBindings(ctx, tx, "r1") })
	if got, want := bindings(t, repo), []repository.BindingState{second}; !slices.Equal(got, want) {
		t.Fatalf("after delete: %+v, want %+v", got, want)
	}

	// A rule without state is deleted without complaint.
	update(t, db, func(ctx context.Context, tx *sql.Tx) error { return repo.DeleteBindings(ctx, tx, "r_none") })
}

func TestSymbols(t *testing.T) {
	db, repo := newRepo(t)

	// A price and a time that only survive if nothing is rounded on the way.
	at := time.Date(2026, 12, 12, 15, 0, 0, 480_123_456, time.UTC)
	a := repository.SymbolState{Symbol: "EVAL:A", LastTime: at, LastPrice: math.Nextafter(1.0852, 2)}
	b := repository.SymbolState{Symbol: "EVAL:B", LastTime: at.Add(time.Nanosecond), LastPrice: -0.5}
	update(t, db, func(ctx context.Context, tx *sql.Tx) error {
		if err := repo.SaveSymbol(ctx, tx, a); err != nil {
			return err
		}
		return repo.SaveSymbol(ctx, tx, b)
	})
	if got, want := symbols(t, repo), []repository.SymbolState{a, b}; !slices.Equal(got, want) {
		t.Fatalf("after insert: %+v, want %+v", got, want)
	}

	later := repository.SymbolState{Symbol: "EVAL:A", LastTime: at.Add(time.Second), LastPrice: 1.09}
	update(t, db, func(ctx context.Context, tx *sql.Tx) error { return repo.SaveSymbol(ctx, tx, later) })
	if got, want := symbols(t, repo), []repository.SymbolState{later, b}; !slices.Equal(got, want) {
		t.Fatalf("after replace: %+v, want %+v", got, want)
	}
}

// State written in a transaction that fails is not there afterwards.
func TestWritesFollowTheTransaction(t *testing.T) {
	db, repo := newRepo(t)
	ctx := context.Background()
	failed := db.Update(ctx, func(tx *sql.Tx) error {
		if err := repo.SaveBinding(ctx, tx, repository.BindingState{RuleID: "r1", Symbol: "EVAL:A", Seen: true}); err != nil {
			return err
		}
		if err := repo.SaveSymbol(ctx, tx, repository.SymbolState{Symbol: "EVAL:A", LastTime: time.Unix(1, 0)}); err != nil {
			return err
		}
		return context.Canceled
	})
	if failed == nil {
		t.Fatal("Update returned nil, want the callback's error")
	}
	if got := bindings(t, repo); len(got) != 0 {
		t.Errorf("Bindings after rollback = %v, want none", got)
	}
	if got := symbols(t, repo); len(got) != 0 {
		t.Errorf("Symbols after rollback = %v, want none", got)
	}
}
