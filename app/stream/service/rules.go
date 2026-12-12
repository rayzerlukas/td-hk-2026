package service

import (
	"context"
	"fmt"
	"slices"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
)

// createRule adds a rule to the engine and to the database.
type createRule struct {
	rule rule.Rule
	cond *condition.Condition
}

func (m createRule) apply(e *Engine) reply {
	if _, exists := e.table[m.rule.ID]; exists {
		// Refused here rather than by the database: a failed insert would
		// fail the whole group and stop the engine.
		return reply{err: fmt.Errorf("rule %s already exists", m.rule.ID)}
	}
	e.addRule(m.rule, m.cond)
	e.pending.rules = append(e.pending.rules, ruleChange{created: &m.rule})
	return reply{}
}

// deleteRule removes a rule from the engine and from the database.
type deleteRule struct {
	userID, ruleID string
}

func (m deleteRule) apply(e *Engine) reply {
	en, ok := e.table[m.ruleID]
	if !ok || en.rule.UserID != m.userID {
		return reply{}
	}
	// The bindings leave memory now, not at the commit: a tick later in the
	// same group must not find them.
	for _, b := range en.bindings {
		s := b.symbol
		at := slices.Index(s.bindings, b)
		s.bindings = slices.Delete(s.bindings, at, at+1)
		if len(s.bindings) == 0 && !s.persistent {
			delete(e.symbols, s.name)
			e.liveStale = true
		}
	}
	en.deleted = true
	delete(e.table, m.ruleID)
	e.pending.rules = append(e.pending.rules, ruleChange{deletedUser: m.userID, deletedID: m.ruleID})
	return reply{found: true}
}

// addRule puts a rule into the rule table and, if it is a stream rule, binds
// it to each of its symbols with a clean state. A nil cond is a stored rule
// that no longer parses. Daily rules are stored and deleted through the
// engine, because it is the only writer, but they are never evaluated here.
func (e *Engine) addRule(r rule.Rule, cond *condition.Condition) *entry {
	en := &entry{rule: r, cond: cond}
	e.table[r.ID] = en
	if cond == nil || cond.Kind() != condition.Stream {
		return en
	}
	en.needs = seriesNeeded(cond)
	en.bindings = make([]*binding, 0, len(r.Symbols))
	for _, name := range r.Symbols {
		s := e.symbols[name]
		if s == nil {
			s = e.addSymbol(name)
			e.liveStale = e.liveStale || !s.persistent
		}
		b := &binding{rule: en, symbol: s}
		s.bindings = append(s.bindings, b)
		en.bindings = append(en.bindings, b)
	}
	return en
}

// addSymbol creates the state of a symbol that has none.
func (e *Engine) addSymbol(name string) *symbolState {
	s := &symbolState{name: name, persistent: persistent(name)}
	e.symbols[name] = s
	return s
}

// Load reads rules, fire state and persisted symbol state from the database and
// builds the in-memory index. Call once, before Run and after OnLiveSymbols.
func (e *Engine) Load(ctx context.Context) error {
	rules, err := e.rules.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	type key struct{ ruleID, symbol string }
	bindings := map[key]*binding{}
	// All returns the rules oldest first, so the bindings of a symbol end up
	// in the same order they had before the restart.
	for _, r := range rules {
		cond, err := condition.Parse(r.Condition)
		if err != nil {
			// One rule that an older build accepted must not keep every
			// other rule from running. It stays in the table so that its
			// owner can still delete it.
			e.log.ErrorContext(ctx, "stored rule does not parse; it will not be evaluated",
				"rule_id", r.ID, "user_id", r.UserID, "error", err)
			cond = nil
		}
		for _, b := range e.addRule(r, cond).bindings {
			bindings[key{r.ID, b.symbol.name}] = b
		}
	}

	states, err := e.state.Bindings(ctx)
	if err != nil {
		return err
	}
	for _, st := range states {
		b, ok := bindings[key{st.RuleID, st.Symbol}]
		if !ok {
			e.log.WarnContext(ctx, "stored fire state belongs to no stream rule; ignored",
				"rule_id", st.RuleID, "symbol", st.Symbol)
			continue
		}
		b.active, b.seen, b.fires = st.Active, st.Seen, st.Fires
	}

	symbols, err := e.state.Symbols(ctx)
	if err != nil {
		return err
	}
	for _, st := range symbols {
		s := e.symbols[st.Symbol]
		if s == nil {
			s = e.addSymbol(st.Symbol)
		}
		// The stored tick is the current one again, so the first tick after
		// the restart has a previous tick and a crossing that spans the
		// restart is seen.
		s.cur, s.hasTick = snapshot{price: st.LastPrice, time: st.LastTime}, true
	}

	e.log.InfoContext(ctx, "engine state loaded", "rules", len(e.table), "symbols", len(e.symbols))
	e.publishLive(true)
	return nil
}
