package service

import (
	"context"
	"database/sql"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// directStore writes each rule change in a transaction of its own.
type directStore struct {
	db   *storage.DB
	repo *repository.Repository
}

// NewDirectStore returns a Store that commits every rule change by itself,
// for a process in which nothing else has to change in the same transaction.
func NewDirectStore(db *storage.DB, repo *repository.Repository) Store {
	return &directStore{db: db, repo: repo}
}

// Create stores the rule. The parsed condition is not needed: the stored
// JSON is all there is to keep.
func (s *directStore) Create(ctx context.Context, r rule.Rule, _ *condition.Condition) error {
	return s.db.Update(ctx, func(tx *sql.Tx) error {
		return s.repo.Insert(ctx, tx, r)
	})
}

// Delete removes the rule if it belongs to userID.
func (s *directStore) Delete(ctx context.Context, userID, ruleID string) (found bool, err error) {
	err = s.db.Update(ctx, func(tx *sql.Tx) error {
		var err error
		found, err = s.repo.Delete(ctx, tx, userID, ruleID)
		return err
	})
	return found, err
}
