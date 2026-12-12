package service

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/rule"
	streamrepo "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
)

// writeSet is everything one group of messages changed that must be stored.
// It is committed in one transaction, so the database always holds a state
// the engine was in between two groups, never one in the middle of a tick.
type writeSet struct {
	// rules holds creations and deletions in the order they happened; a rule
	// can be created and deleted in the same group.
	rules  []ruleChange
	alerts []alert.Alert
	// bindings and symbols hold each changed binding and symbol once, however
	// many ticks changed it; its values are read when the set is written.
	bindings []*binding
	symbols  []*symbolState
	// candles are the candles that persistent symbols closed, and the ones a
	// late price corrected, in the order that happened.
	candles []streamrepo.Candle
}

// ruleChange is a rule creation (created is set) or a deletion.
type ruleChange struct {
	created                *rule.Rule
	deletedUser, deletedID string
}

func (w *writeSet) empty() bool {
	return len(w.rules) == 0 && len(w.alerts) == 0 && len(w.bindings) == 0 && len(w.symbols) == 0 && len(w.candles) == 0
}

// reset empties the set for the next group, keeping its capacity. The
// elements are cleared so that the set does not keep deleted rules, dropped
// symbols and written alerts alive.
func (w *writeSet) reset() {
	for _, b := range w.bindings {
		b.dirty = false
	}
	for _, s := range w.symbols {
		s.dirty = false
	}
	clear(w.rules)
	clear(w.alerts)
	clear(w.bindings)
	clear(w.symbols)
	clear(w.candles)
	w.rules, w.alerts, w.bindings, w.symbols = w.rules[:0], w.alerts[:0], w.bindings[:0], w.symbols[:0]
	w.candles = w.candles[:0]
}

// commit stores the write set in one transaction and empties it. A group
// that changed nothing, which is the usual case for a tick, costs no
// transaction. After an error the set is left as it is: memory is then ahead
// of the database and the engine must stop.
func (e *Engine) commit(ctx context.Context) error {
	w := &e.pending
	if w.empty() {
		return nil
	}
	err := e.db.Update(ctx, func(tx *sql.Tx) error {
		for _, change := range w.rules {
			if err := e.writeRuleChange(ctx, tx, change); err != nil {
				return err
			}
		}
		for _, a := range w.alerts {
			if err := e.alerts.Insert(ctx, tx, a); err != nil {
				return err
			}
		}
		for _, b := range w.bindings {
			// The rows of a deleted rule went with the rule above.
			if b.rule.deleted {
				continue
			}
			err := e.state.SaveBinding(ctx, tx, streamrepo.BindingState{
				RuleID: b.rule.rule.ID,
				Symbol: b.symbol.name,
				Active: b.active,
				Seen:   b.seen,
				Fires:  b.fires,
			})
			if err != nil {
				return err
			}
		}
		for _, s := range w.symbols {
			err := e.state.SaveSymbol(ctx, tx, streamrepo.SymbolState{
				Symbol:    s.name,
				LastTime:  s.cur.time,
				LastPrice: s.cur.price,
			})
			if err != nil {
				return err
			}
		}
		for _, c := range w.candles {
			if err := e.state.SaveCandle(ctx, tx, c); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	w.reset()
	return nil
}

func (e *Engine) writeRuleChange(ctx context.Context, tx *sql.Tx, change ruleChange) error {
	if change.created != nil {
		return e.rules.Insert(ctx, tx, *change.created)
	}
	found, err := e.rules.Delete(ctx, tx, change.deletedUser, change.deletedID)
	if err != nil {
		return err
	}
	if !found {
		// The rule table is built from the database and changes only with
		// it. If they disagree, restarting from the database is the way back.
		return fmt.Errorf("rule %s is in the engine but not in the database", change.deletedID)
	}
	return e.state.DeleteBindings(ctx, tx, change.deletedID)
}
