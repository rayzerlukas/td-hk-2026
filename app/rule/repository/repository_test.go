package repository_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/repository"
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

// insert stores rules in one transaction, the way the engine commits a batch.
func insert(t *testing.T, db *storage.DB, repo *repository.Repository, rules ...rule.Rule) {
	t.Helper()
	ctx := context.Background()
	err := db.Update(ctx, func(tx *sql.Tx) error {
		for _, rl := range rules {
			if err := repo.Insert(ctx, tx, rl); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func del(t *testing.T, db *storage.DB, repo *repository.Repository, userID, ruleID string) bool {
	t.Helper()
	ctx := context.Background()
	var found bool
	err := db.Update(ctx, func(tx *sql.Tx) error {
		var err error
		found, err = repo.Delete(ctx, tx, userID, ruleID)
		return err
	})
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	return found
}

func ids(rules []rule.Rule) []string {
	out := make([]string, len(rules))
	for i, rl := range rules {
		out[i] = rl.ID
	}
	return out
}

func sameRule(t *testing.T, got, want rule.Rule) {
	t.Helper()
	if got.ID != want.ID || got.UserID != want.UserID || got.Name != want.Name {
		t.Errorf("rule = %+v, want %+v", got, want)
	}
	// Order is part of the rule: it is how the trader wrote it and how GET shows it.
	if !slices.Equal(got.Symbols, want.Symbols) {
		t.Errorf("symbols = %q, want %q", got.Symbols, want.Symbols)
	}
	if !bytes.Equal(got.Condition, want.Condition) {
		t.Errorf("condition = %s, want byte-identical %s", got.Condition, want.Condition)
	}
	if !got.CreatedAt.Equal(want.CreatedAt) || got.CreatedAt.Location() != time.UTC {
		t.Errorf("created_at = %v, want %v in UTC", got.CreatedAt, want.CreatedAt)
	}
}

var created = time.Date(2026, 12, 12, 15, 30, 0, 123456789, time.UTC)

func TestRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		rule rule.Rule
	}{
		{
			name: "symbols unsorted",
			rule: rule.Rule{
				ID:        "r_0123456789abcdef",
				UserID:    "alice",
				Name:      "breakout",
				Symbols:   []string{"MSFT", "AAPL", "EUR/USD"},
				Condition: raw(`{"all":[{"left":{"field":"price"},"op":">","right":{"value":1.50}}]}`),
				CreatedAt: created,
			},
		},
		{
			// Number spellings, key order and escapes that a decode and re-encode
			// would change; the stored bytes must come back untouched.
			name: "condition kept byte for byte",
			rule: rule.Rule{
				ID:        "r_fedcba9876543210",
				UserID:    "alice",
				Name:      "",
				Symbols:   []string{"BTC/USD"},
				Condition: raw(`{"op":"<","right":{"value":1e3},"left":{"field":"close","note":"café \"x\""}}`),
				CreatedAt: created,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, repo := newRepo(t)
			ctx := context.Background()
			insert(t, db, repo, tt.rule)

			got, ok, err := repo.Get(ctx, tt.rule.UserID, tt.rule.ID)
			if err != nil || !ok {
				t.Fatalf("Get = %v, %v, want found", ok, err)
			}
			sameRule(t, got, tt.rule)

			list, err := repo.List(ctx, tt.rule.UserID)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(list) != 1 {
				t.Fatalf("List = %d rules, want 1", len(list))
			}
			sameRule(t, list[0], tt.rule)

			all, err := repo.All(ctx)
			if err != nil {
				t.Fatalf("All: %v", err)
			}
			if len(all) != 1 {
				t.Fatalf("All = %d rules, want 1", len(all))
			}
			sameRule(t, all[0], tt.rule)

			if !del(t, db, repo, tt.rule.UserID, tt.rule.ID) {
				t.Fatal("Delete found = false, want true")
			}
			if _, ok, err := repo.Get(ctx, tt.rule.UserID, tt.rule.ID); err != nil || ok {
				t.Errorf("Get after delete = %v, %v, want not found", ok, err)
			}
			if list, err := repo.List(ctx, tt.rule.UserID); err != nil || len(list) != 0 {
				t.Errorf("List after delete = %v, %v, want empty", list, err)
			}
			if del(t, db, repo, tt.rule.UserID, tt.rule.ID) {
				t.Error("second Delete found = true, want false")
			}
		})
	}
}

func raw(s string) []byte { return []byte(s) }

// TestCreationOrder uses one CreatedAt for every rule and ids whose sort order
// is the reverse of creation order, so only seq can produce the right answer.
func TestCreationOrder(t *testing.T) {
	mk := func(id, user string) rule.Rule {
		return rule.Rule{ID: id, UserID: user, Symbols: []string{"AAPL"}, Condition: raw(`{}`), CreatedAt: created}
	}
	tests := []struct {
		name    string
		batches [][]rule.Rule // each batch is one transaction
	}{
		{
			name: "one rule per transaction",
			batches: [][]rule.Rule{
				{mk("r_ffffffffffffffff", "alice")},
				{mk("r_cccccccccccccccc", "bob")},
				{mk("r_aaaaaaaaaaaaaaaa", "alice")},
				{mk("r_0000000000000000", "alice")},
			},
		},
		{
			name: "several rules in one transaction",
			batches: [][]rule.Rule{
				{mk("r_ffffffffffffffff", "alice"), mk("r_cccccccccccccccc", "bob")},
				{mk("r_aaaaaaaaaaaaaaaa", "alice"), mk("r_0000000000000000", "alice")},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, repo := newRepo(t)
			ctx := context.Background()
			for _, b := range tt.batches {
				insert(t, db, repo, b...)
			}

			list, err := repo.List(ctx, "alice")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			wantAlice := []string{"r_ffffffffffffffff", "r_aaaaaaaaaaaaaaaa", "r_0000000000000000"}
			if got := ids(list); !slices.Equal(got, wantAlice) {
				t.Errorf("List order = %v, want %v", got, wantAlice)
			}

			all, err := repo.All(ctx)
			if err != nil {
				t.Fatalf("All: %v", err)
			}
			wantAll := []string{"r_ffffffffffffffff", "r_cccccccccccccccc", "r_aaaaaaaaaaaaaaaa", "r_0000000000000000"}
			if got := ids(all); !slices.Equal(got, wantAll) {
				t.Errorf("All order = %v, want %v", got, wantAll)
			}
		})
	}
}

// A deleted rule's place in the creation order is never handed out again, so
// a rule created later always sorts after every rule that existed before it.
func TestSeqIsNotReused(t *testing.T) {
	db, repo := newRepo(t)
	seq := func(id string) int64 {
		t.Helper()
		var n int64
		if err := db.Reader().QueryRow(`SELECT seq FROM rules WHERE rule_id = ?`, id).Scan(&n); err != nil {
			t.Fatalf("read seq of %s: %v", id, err)
		}
		return n
	}
	mk := func(id string) rule.Rule {
		return rule.Rule{ID: id, UserID: "alice", Symbols: []string{"AAPL"}, Condition: raw(`{}`), CreatedAt: created}
	}

	insert(t, db, repo, mk("r_1"), mk("r_2"))
	newest := seq("r_2")
	if !del(t, db, repo, "alice", "r_2") {
		t.Fatal("Delete found = false, want true")
	}
	insert(t, db, repo, mk("r_0"))
	if got := seq("r_0"); got <= newest {
		t.Errorf("seq of the rule created after the delete = %d, want more than the deleted rule's %d", got, newest)
	}

	list, err := repo.List(context.Background(), "alice")
	if err != nil {
		t.Fatalf("List error: %v", err)
	}
	if got, want := ids(list), []string{"r_1", "r_0"}; !slices.Equal(got, want) {
		t.Errorf("List = %v, want %v", got, want)
	}
}

func TestUserIsolation(t *testing.T) {
	const ruleID = "r_0123456789abcdef"
	owned := rule.Rule{ID: ruleID, UserID: "alice", Symbols: []string{"AAPL"}, Condition: raw(`{}`), CreatedAt: created}

	tests := []struct {
		name string
		// check runs as bob against alice's rule and reports what bob could see or do.
		check func(t *testing.T, db *storage.DB, repo *repository.Repository)
	}{
		{
			name: "Get",
			check: func(t *testing.T, _ *storage.DB, repo *repository.Repository) {
				if _, ok, err := repo.Get(context.Background(), "bob", ruleID); err != nil || ok {
					t.Errorf("Get as bob = %v, %v, want not found", ok, err)
				}
			},
		},
		{
			name: "List",
			check: func(t *testing.T, _ *storage.DB, repo *repository.Repository) {
				list, err := repo.List(context.Background(), "bob")
				if err != nil || len(list) != 0 {
					t.Errorf("List as bob = %v, %v, want empty", list, err)
				}
			},
		},
		{
			name: "Delete",
			check: func(t *testing.T, db *storage.DB, repo *repository.Repository) {
				if del(t, db, repo, "bob", ruleID) {
					t.Error("Delete as bob found = true, want false")
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, repo := newRepo(t)
			insert(t, db, repo, owned)

			tt.check(t, db, repo)

			// Whatever bob did, alice's rule is still there and unchanged.
			got, ok, err := repo.Get(context.Background(), "alice", ruleID)
			if err != nil || !ok {
				t.Fatalf("Get as alice = %v, %v, want found", ok, err)
			}
			sameRule(t, got, owned)
		})
	}
}

func TestEmptyResultsAreNotNil(t *testing.T) {
	tests := []struct {
		name  string
		query func(repo *repository.Repository) ([]rule.Rule, error)
	}{
		{"List unknown user", func(repo *repository.Repository) ([]rule.Rule, error) {
			return repo.List(context.Background(), "nobody")
		}},
		{"All on empty database", func(repo *repository.Repository) ([]rule.Rule, error) {
			return repo.All(context.Background())
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, repo := newRepo(t)
			got, err := tt.query(repo)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			// A nil slice would reach the wire as null instead of [].
			if got == nil || len(got) != 0 {
				t.Errorf("result = %#v, want a non-nil empty slice", got)
			}
		})
	}
}

func TestRolledBackTransactionLeavesNothing(t *testing.T) {
	const ruleID = "r_0123456789abcdef"
	kept := rule.Rule{ID: ruleID, UserID: "alice", Symbols: []string{"AAPL"}, Condition: raw(`{}`), CreatedAt: created}
	errAbort := errors.New("batch aborted")

	tests := []struct {
		name     string
		existing []rule.Rule
		op       func(ctx context.Context, repo *repository.Repository, tx *sql.Tx) error
		wantIDs  []string
	}{
		{
			name: "insert",
			op: func(ctx context.Context, repo *repository.Repository, tx *sql.Tx) error {
				return repo.Insert(ctx, tx, kept)
			},
			wantIDs: []string{},
		},
		{
			name:     "delete",
			existing: []rule.Rule{kept},
			op: func(ctx context.Context, repo *repository.Repository, tx *sql.Tx) error {
				found, err := repo.Delete(ctx, tx, "alice", ruleID)
				if err == nil && !found {
					return errors.New("rule to delete not found")
				}
				return err
			},
			wantIDs: []string{ruleID},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, repo := newRepo(t)
			ctx := context.Background()
			insert(t, db, repo, tt.existing...)

			err := db.Update(ctx, func(tx *sql.Tx) error {
				if err := tt.op(ctx, repo, tx); err != nil {
					return err
				}
				return errAbort
			})
			if !errors.Is(err, errAbort) {
				t.Fatalf("Update = %v, want %v", err, errAbort)
			}

			all, err := repo.All(ctx)
			if err != nil {
				t.Fatalf("All: %v", err)
			}
			if got := ids(all); !slices.Equal(got, tt.wantIDs) {
				t.Errorf("rules after rollback = %v, want %v", got, tt.wantIDs)
			}
		})
	}
}
