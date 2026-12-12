package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// OnNewsSymbols registers fn to be called with the sorted set of symbols
// that have news rules: once after Load, and after every commit that changed
// the set. These are the symbols whose news has to be asked for. An EVAL:
// symbol is never among them: it exists only in /eval/ticks, so the market
// has no news of it and asking would only spend credits. Register before
// Load. fn is called on the engine goroutine and must not block; the slice
// is its own to keep.
func (e *Engine) OnNewsSymbols(fn func(symbols []string)) {
	e.onNews = fn
}

// publishNews hands the symbols that have news rules to the registered
// function if the set differs from the one it was given last. initial forces
// the call: after Load the function is told the set even when it is empty.
func (e *Engine) publishNews(initial bool) {
	if e.onNews == nil || (!initial && !e.newsStale) {
		return
	}
	e.newsStale = false
	symbols := []string{}
	for name := range e.news {
		if !persistent(name) {
			symbols = append(symbols, name)
		}
	}
	slices.Sort(symbols)
	// A group can take a symbol away and bring it back.
	if !initial && slices.Equal(symbols, e.newsSymbols) {
		return
	}
	e.newsSymbols = symbols
	e.onNews(slices.Clone(symbols))
}

// bindNews makes a news rule receive the news of each of its symbols.
func (e *Engine) bindNews(en *entry) {
	en.newsSeen = make(map[string]map[string]struct{}, len(en.rule.Symbols))
	for _, name := range en.rule.Symbols {
		if slices.Contains(e.news[name], en) {
			continue
		}
		e.news[name] = append(e.news[name], en)
		e.newsStale = true
	}
}

// unbindNews takes a rule out of the news of its symbols; a rule of another
// kind is in none.
func (e *Engine) unbindNews(en *entry) {
	for _, name := range en.rule.Symbols {
		rules := e.news[name]
		at := slices.Index(rules, en)
		if at < 0 {
			continue
		}
		if len(rules) == 1 {
			delete(e.news, name)
		} else {
			e.news[name] = slices.Delete(rules, at, at+1)
		}
		e.newsStale = true
	}
}

// newsBatch is the latest news of one symbol.
type newsBatch struct {
	symbol string
	items  []stream.NewsItem
}

func (m newsBatch) apply(e *Engine) reply {
	for _, en := range e.news[m.symbol] {
		seen := en.newsSeen[m.symbol]
		// Only the items of this delivery are remembered: the source sends
		// its latest items every time, so one that is no longer among them
		// does not come back, and the set stays as small as a delivery.
		latest := make(map[string]struct{}, len(m.items))
		for _, item := range m.items {
			// Fresh news is news the rule has not existed for yet. Without
			// this a new rule would alert on everything already published.
			if !item.Time.After(en.rule.CreatedAt) {
				continue
			}
			latest[item.ID] = struct{}{}
			if _, done := seen[item.ID]; done {
				continue
			}
			e.pending.alerts = append(e.pending.alerts, alert.Alert{
				ID:          newsAlertID(en.rule.ID, m.symbol, item.ID),
				UserID:      en.rule.UserID,
				RuleID:      en.rule.ID,
				Symbol:      m.symbol,
				TriggeredAt: item.Time,
				DetectedAt:  e.now(),
				Values:      map[string]float64{},
			})
			// The alert has no place for the title, so the log is where an
			// operator sees which item it was.
			e.log.Info("news rule alerts on an item",
				"rule_id", en.rule.ID, "symbol", m.symbol, "item_id", item.ID, "title", item.Title)
		}
		en.newsSeen[m.symbol] = latest
	}
	return reply{}
}

// newsAlertID derives the ID of a news alert from what identifies it: the
// rule, the symbol and the item. The same item always gets the same ID, so an
// item that is delivered again, also after a restart, cannot create a second
// alert. The "news" part keeps it apart from the ID of a tick firing.
func newsAlertID(ruleID, symbol, itemID string) string {
	sum := sha256.Sum256([]byte(ruleID + "\x00" + symbol + "\x00news\x00" + itemID))
	return "a_" + hex.EncodeToString(sum[:])[:alertIDHexLen]
}

// News tells the engine the latest news items of symbol and returns once the
// alerts of its news rules are committed. Every news rule on the symbol
// alerts once for each item published after the rule was created; an item
// the rule has alerted on already changes nothing.
//
// The engine reads items until it has answered, so the caller must not
// change the slice afterwards.
func (e *Engine) News(ctx context.Context, symbol string, items []stream.NewsItem) error {
	_, err := e.send(ctx, newsBatch{symbol: symbol, items: items})
	return err
}
