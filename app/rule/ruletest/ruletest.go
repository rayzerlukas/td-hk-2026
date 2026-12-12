// Package ruletest holds an in-memory rule store for the tests of the rules
// service and API. Production code does not import it: there, rules are
// written only by the engine, the one writer of the engine database.
package ruletest

import (
	"context"
	"slices"
	"sync"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
)

// Store keeps rules in memory, in creation order. It is both the service's
// Store and its Reader, and like the real ones it scopes every rule to its user.
type Store struct {
	mu    sync.Mutex
	rules []rule.Rule
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{}
}

// Create appends the rule.
func (s *Store) Create(_ context.Context, r rule.Rule, _ *condition.Condition) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = append(s.rules, r)
	return nil
}

// Delete removes the rule if it belongs to userID.
func (s *Store) Delete(_ context.Context, userID, ruleID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.index(userID, ruleID)
	if i < 0 {
		return false, nil
	}
	s.rules = slices.Delete(s.rules, i, i+1)
	return true, nil
}

// List returns the user's rules, oldest first; never nil.
func (s *Store) List(_ context.Context, userID string) ([]rule.Rule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []rule.Rule{}
	for _, r := range s.rules {
		if r.UserID == userID {
			out = append(out, r)
		}
	}
	return out, nil
}

// Get returns one rule of the user.
func (s *Store) Get(_ context.Context, userID, ruleID string) (rule.Rule, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i := s.index(userID, ruleID); i >= 0 {
		return s.rules[i], true, nil
	}
	return rule.Rule{}, false, nil
}

func (s *Store) index(userID, ruleID string) int {
	return slices.IndexFunc(s.rules, func(r rule.Rule) bool {
		return r.UserID == userID && r.ID == ruleID
	})
}
