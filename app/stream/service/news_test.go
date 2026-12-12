package service

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

const newsRule = `{"news": {}}`

// item is a news item published at(ms); rules in these tests are created at
// base, so a positive ms is fresh.
func item(id string, ms int) stream.NewsItem {
	return stream.NewsItem{ID: id, Time: at(ms), Title: "title of " + id}
}

// news delivers items for symbol, which must be accepted.
func (h *harness) news(symbol string, items ...stream.NewsItem) {
	h.t.Helper()
	if err := h.engine.News(context.Background(), symbol, items); err != nil {
		h.t.Fatalf("News %s: %v", symbol, err)
	}
}

func TestNewsFiresOncePerItemAndRule(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "n1", []string{"AAPL", "MSFT"}, newsRule)
	h.rule("u2", "n2", []string{"AAPL"}, newsRule)
	// Rules of other kinds on the same symbol get no news.
	h.rule("u1", "price", []string{"AAPL"}, price("gt", 100))
	h.rule("u1", "daily", []string{"AAPL"}, rsiDaily)

	h.news("AAPL", item("pr-1", 1000))
	h.wantFired(
		fired{"n1", "AAPL", 1000},
		fired{"n2", "AAPL", 1000},
	)
	rows := h.alertRows()
	for _, a := range rows {
		if a.Values != "{}" {
			t.Errorf("alert %s: values = %s, want {}", a.ID, a.Values)
		}
		if !strings.HasPrefix(a.ID, "a_") || len(a.ID) != 2+alertIDHexLen {
			t.Errorf("alert ID %q, want a_ and %d hex characters", a.ID, alertIDHexLen)
		}
	}
	if rows[0].User != "u1" || rows[1].User != "u2" {
		t.Errorf("alert owners = %s, %s; want u1, u2", rows[0].User, rows[1].User)
	}
	if rows[0].ID == rows[1].ID {
		t.Errorf("two rules share the alert ID %s", rows[0].ID)
	}

	// The same item again, alone and among newer ones, in one delivery twice.
	h.news("AAPL", item("pr-1", 1000))
	h.news("AAPL", item("pr-1", 1000), item("pr-2", 2000), item("pr-2", 2000))
	h.wantFired(
		fired{"n1", "AAPL", 1000},
		fired{"n2", "AAPL", 1000},
		fired{"n1", "AAPL", 2000},
		fired{"n2", "AAPL", 2000},
	)

	// The same item id on another symbol is another item; a symbol without
	// news rules takes news without effect.
	h.news("MSFT", item("pr-1", 3000))
	h.news("TSLA", item("pr-9", 3000))
	h.news("AAPL")
	h.wantFired(
		fired{"n1", "AAPL", 1000},
		fired{"n2", "AAPL", 1000},
		fired{"n1", "AAPL", 2000},
		fired{"n2", "AAPL", 2000},
		fired{"n1", "MSFT", 3000},
	)
}

func TestNewsOlderThanTheRuleDoesNotFire(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "n1", []string{"AAPL"}, newsRule)
	// Published before the rule existed, and at the very moment it was created.
	h.news("AAPL", item("old", -60000), item("same", 0))
	h.wantFired()
	h.news("AAPL", item("old", -60000), item("same", 0), item("new", 1))
	h.wantFired(fired{"n1", "AAPL", 1})
}

func TestNewsSurvivesRestart(t *testing.T) {
	for _, tt := range []struct {
		name  string
		again func(*harness) *harness
	}{
		{"orderly restart", (*harness).restart},
		{"kill -9", (*harness).crash},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.rule("u1", "n1", []string{"AAPL"}, newsRule)
			h.news("AAPL", item("pr-1", 1000))
			h.wantFired(fired{"n1", "AAPL", 1000})
			before := h.alertRows()

			// The engine has forgotten which items it handled; the alert ID
			// has not.
			h = tt.again(h)
			h.news("AAPL", item("pr-1", 1000))
			h.news("AAPL", item("pr-1", 1000), item("pr-2", 2000))
			h.wantFired(fired{"n1", "AAPL", 1000}, fired{"n1", "AAPL", 2000})
			if after := h.alertRows(); after[0] != before[0] {
				t.Errorf("the first alert changed over the restart: %+v, was %+v", after[0], before[0])
			}
		})
	}
}

func TestNewsStopsWhenTheRuleIsDeleted(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "n1", []string{"AAPL"}, newsRule)
	h.rule("u1", "n2", []string{"AAPL"}, newsRule)
	h.news("AAPL", item("pr-1", 1000))
	if h.delete("u2", "n1") {
		t.Fatal("another user deleted the rule")
	}
	if !h.delete("u1", "n1") {
		t.Fatal("n1 not found")
	}
	h.news("AAPL", item("pr-1", 1000), item("pr-2", 2000))
	h.wantFired(
		fired{"n1", "AAPL", 1000},
		fired{"n2", "AAPL", 1000},
		fired{"n2", "AAPL", 2000},
	)
	// Also after a restart the deleted rule stays gone.
	h = h.restart()
	h.news("AAPL", item("pr-3", 3000))
	if got := h.alertCount(); got != 4 {
		t.Errorf("%d alerts, want 4", got)
	}
}

func TestNewsRuleIsNotEvaluatedOnTicks(t *testing.T) {
	live := &liveCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, live.register)
	live.next()
	h.start()

	h.rule("u1", "n-eval", []string{"EVAL:NEWS"}, newsRule)
	h.rule("u1", "n-live", []string{"AAPL"}, newsRule)
	live.want(t, "news rules: they need no ticks")

	h.feed(tk("EVAL:NEWS", 1, 0), tk("EVAL:NEWS", 1000, 1), tk("EVAL:NEWS", 1, 2))
	if _, err := h.engine.Submit(context.Background(), []stream.Tick{tk("AAPL", 1, 0), tk("AAPL", 1000, 1)}); err != nil {
		t.Fatalf("Submit live ticks: %v", err)
	}
	h.wantFired()
	for _, line := range h.state() {
		if strings.HasPrefix(line, "rule ") {
			t.Errorf("a news rule has fire state: %s", line)
		}
	}
}

func TestNewsSymbolsFollowRuleChanges(t *testing.T) {
	calls := &liveCalls{}
	register := func(e *Engine) { e.OnNewsSymbols(calls.record) }
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, register)
	if got := calls.next(); len(got) != 1 || got[0] == nil || len(got[0]) != 0 {
		t.Fatalf("calls after Load of an empty database = %#v, want one with an empty, non-nil set", got)
	}
	h.start()

	h.rule("u1", "price", []string{"TSLA"}, price("gt", 100))
	h.rule("u1", "daily", []string{"NVDA"}, rsiDaily)
	calls.want(t, "rules of other kinds")

	h.rule("u1", "n1", []string{"MSFT", "AAPL"}, newsRule)
	calls.want(t, "first news rule", []string{"AAPL", "MSFT"})

	h.rule("u2", "n2", []string{"AAPL"}, newsRule)
	calls.want(t, "second news rule on a symbol that has one")

	h.rule("u1", "n3", []string{"EVAL:ONE", "BTC/USD"}, newsRule)
	calls.want(t, "news rule on an EVAL: and a market symbol", []string{"AAPL", "BTC/USD", "MSFT"})

	h.news("AAPL", item("pr-1", 1000))
	calls.want(t, "news that fires")

	if !h.delete("u1", "n1") {
		t.Fatal("n1 not found")
	}
	calls.want(t, "deleting one of two rules on AAPL and the only one on MSFT", []string{"AAPL", "BTC/USD"})

	if !h.delete("u1", "price") {
		t.Fatal("price not found")
	}
	calls.want(t, "deleting a rule of another kind")

	// After a restart the stored news rules are reported by Load.
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if err := h.db.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}
	openHarness(t, h.dir, h.clock, slog.DiscardHandler, register)
	calls.want(t, "Load after a restart", []string{"AAPL", "BTC/USD"})
}

func TestNewsAlertIDIsStableAndDistinct(t *testing.T) {
	id := newsAlertID("r_1", "AAPL", "pr-1")
	if again := newsAlertID("r_1", "AAPL", "pr-1"); again != id {
		t.Errorf("the same item got %s and %s", id, again)
	}
	for name, other := range map[string]string{
		"another rule":   newsAlertID("r_2", "AAPL", "pr-1"),
		"another symbol": newsAlertID("r_1", "MSFT", "pr-1"),
		"another item":   newsAlertID("r_1", "AAPL", "pr-2"),
		"a tick firing":  alertID("r_1", "AAPL", 1),
	} {
		if other == id {
			t.Errorf("%s shares the alert ID %s", name, id)
		}
	}
}
