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
	uses, err := compileStream(m.cond)
	if err != nil {
		return reply{err: fmt.Errorf("rule %s: %w", m.rule.ID, err)}
	}
	e.addRule(m.rule, m.cond, uses)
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
		e.detach(b)
		at := slices.Index(s.bindings, b)
		s.bindings = slices.Delete(s.bindings, at, at+1)
		if len(s.bindings) == 0 && !s.persistent {
			delete(e.symbols, s.name)
			e.liveStale = true
		}
	}
	e.unbindNews(en)
	en.deleted = true
	delete(e.table, m.ruleID)
	e.pending.rules = append(e.pending.rules, ruleChange{deletedUser: m.userID, deletedID: m.ruleID})
	return reply{found: true}
}

// compileStream resolves the indicators of a stream rule. A rule of another
// kind, and a stored rule that no longer parses (a nil cond), has none.
func compileStream(cond *condition.Condition) ([]use, error) {
	if cond == nil || cond.Kind() != condition.Stream {
		return nil, nil
	}
	return compile(cond)
}

// addRule puts a rule into the rule table and, if it is a stream rule, binds
// it to each of its symbols with a clean state. A nil cond is a stored rule
// that no longer parses. Daily rules are stored and deleted through the
// engine, because it is the only writer, but they are never evaluated here.
// A news rule is bound to its symbols' news and to no ticks. uses is
// compileStream of cond.
func (e *Engine) addRule(r rule.Rule, cond *condition.Condition, uses []use) *entry {
	en := &entry{rule: r, cond: cond, uses: uses}
	e.table[r.ID] = en
	if cond != nil && cond.Kind() == condition.News {
		e.bindNews(en)
	}
	if cond == nil || cond.Kind() != condition.Stream {
		return en
	}
	en.bindings = make([]*binding, 0, len(r.Symbols))
	for _, name := range r.Symbols {
		s := e.symbols[name]
		if s == nil {
			s = e.addSymbol(name)
			e.liveStale = e.liveStale || !s.persistent
		}
		b := &binding{rule: en, symbol: s}
		e.attach(b)
		s.bindings = append(s.bindings, b)
		en.bindings = append(en.bindings, b)
	}
	return en
}

// addSymbol creates the state of a symbol that has none. A persistent symbol
// builds candles on every interval from its first tick, whether or not a
// rule reads them yet: its history cannot be fetched when one does.
func (e *Engine) addSymbol(name string) *symbolState {
	s := &symbolState{name: name, persistent: persistent(name)}
	e.symbols[name] = s
	if s.persistent {
		for _, interval := range e.intervals {
			e.addSeries(s, interval)
		}
	}
	return s
}

// Load reads rules, fire state and persisted symbol state from the database and
// builds the in-memory index. Call once, before Run and after OnLiveSymbols
// and OnNewsSymbols.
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
		uses, err := compileStream(cond)
		if err != nil {
			e.log.ErrorContext(ctx, "stored rule uses an indicator this build cannot compute; it will not be evaluated",
				"rule_id", r.ID, "user_id", r.UserID, "error", err)
			cond = nil
		}
		for _, b := range e.addRule(r, cond, uses).bindings {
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
		// A stored symbol's ticks carry one time, which is their candle
		// time too.
		s.minute = st.LastTime
		if err := e.restore(ctx, s); err != nil {
			return err
		}
	}

	e.log.InfoContext(ctx, "engine state loaded",
		"rules", len(e.table), "symbols", len(e.symbols), "series", e.seriesTotal.Load())
	e.publishLive(true)
	e.publishNews(true)
	e.publishWarmups()
	return nil
}

// restore rebuilds the candle series of a stored symbol as they were when
// its last tick was committed: the candle being built follows from that
// tick, the closed candles are in the database, and the indicators are the
// closed candles replayed.
func (e *Engine) restore(ctx context.Context, s *symbolState) error {
	for _, sr := range s.series {
		sr.builder.Resume(s.cur.time, s.cur.price)
		candles, err := e.state.Candles(ctx, s.name, sr.interval.Name, sr.capacity)
		if err != nil {
			return err
		}
		sr.candles = make([]closed, len(candles))
		for i, c := range candles {
			start := c.Start.UnixNano()
			sr.candles[i] = closed{start: start, close: c.Close, minute: start}
		}
		sr.replayAll(0)
	}
	return nil
}
