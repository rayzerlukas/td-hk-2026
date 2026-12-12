package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// TestOneRuleOneSymbol feeds a price series to one rule and states the ticks
// at which it must fire. Every case runs on an EVAL: symbol and on a live
// symbol, as one batch and tick by tick: none of that may change the alerts.
func TestOneRuleOneSymbol(t *testing.T) {
	tests := []struct {
		name   string
		cond   string
		prices []float64
		want   []int // indexes of the ticks that fire
	}{
		// Levels: fire when the condition becomes true, again only after false.
		{"gt fires once on the first tick and never again while true", price("gt", 0), []float64{1, 2, 3, 0.5, 7}, []int{0}},
		{"gt fires, clears, fires again", price("gt", 100), []float64{101, 102, 99, 98, 101, 105}, []int{0, 4}},
		{"gt is strict", price("gt", 100), []float64{100, 100, 100.0001}, []int{2}},
		{"gte includes the level", price("gte", 100), []float64{99, 100, 100, 99, 100}, []int{1, 4}},
		{"lt never true never fires", price("lt", 0), []float64{1, 2, 3}, nil},
		{"lt fires each time the price comes back under", price("lt", 100), []float64{100, 99, 100, 99, 98}, []int{1, 3}},
		{"lte includes the level", price("lte", 100), []float64{101, 100, 101}, []int{1}},
		{"constant on the left", `{"left":{"value":100},"op":"lt","right":{"price":{}}}`, []float64{99, 101, 102}, []int{1}},
		{"constants only, always true, fires once", `{"left":{"value":2},"op":"gt","right":{"value":1}}`, []float64{5, 6}, []int{0}},

		// crosses_above: previous <= level and current > level.
		{"crosses_above cannot fire on the first tick", price("crosses_above", 100), []float64{101, 102, 103}, nil},
		{"crosses_above fires at the crossing tick", price("crosses_above", 100), []float64{99, 98, 101, 102}, []int{2}},
		{"crosses_above from equality: 99 100 101", price("crosses_above", 100), []float64{99, 100, 101}, []int{2}},
		{"crosses_above from equality: 100 101", price("crosses_above", 100), []float64{100, 101}, []int{1}},
		{"crosses_above after a dip to the level: 101 100 101", price("crosses_above", 100), []float64{101, 100, 101}, []int{2}},
		{"crosses_above to the level is no crossing", price("crosses_above", 100), []float64{99, 100, 100, 99}, nil},
		{"crosses_above fires once per crossing", price("crosses_above", 100), []float64{99, 101, 102, 99, 101, 99, 101}, []int{1, 4, 6}},

		// crosses_below: previous >= level and current < level.
		{"crosses_below cannot fire on the first tick", price("crosses_below", 100), []float64{99, 98, 97}, nil},
		{"crosses_below fires at the crossing tick", price("crosses_below", 100), []float64{101, 102, 99, 98}, []int{2}},
		{"crosses_below from equality: 101 100 99", price("crosses_below", 100), []float64{101, 100, 99}, []int{2}},
		{"crosses_below from equality: 100 99", price("crosses_below", 100), []float64{100, 99}, []int{1}},
		{"crosses_below after a rise to the level: 99 100 99", price("crosses_below", 100), []float64{99, 100, 99}, []int{2}},
		{"crosses_below to the level is no crossing", price("crosses_below", 100), []float64{101, 100, 100, 101}, nil},
		{"crosses_below fires once per crossing", price("crosses_below", 100), []float64{101, 99, 98, 101, 99, 101, 99}, []int{1, 4, 6}},
		{"constant crosses below the price", `{"left":{"value":100},"op":"crosses_below","right":{"price":{}}}`, []float64{99, 101, 102}, []int{1}},

		// Combinations: the rule fires on the combined result, not per part.
		{"any stays true while one part or another holds",
			anyOf(price("gt", 100), price("lt", 50)), []float64{75, 101, 40, 75, 45}, []int{1, 4}},
		{"all needs every part",
			all(price("gt", 100), price("lt", 110)), []float64{105, 115, 105, 99, 100.5}, []int{0, 2, 4}},
		{"all of a crossing and a level",
			all(price("crosses_above", 100), price("lt", 105)), []float64{99, 106, 99, 103, 104, 99, 104.5}, []int{3, 6}},
		{"any of an all and a crossing",
			anyOf(all(price("gt", 100), price("lt", 110)), price("crosses_below", 50)), []float64{105, 120, 60, 40, 30, 105}, []int{0, 3, 5}},
		{"all of two anys with crossings",
			all(anyOf(price("lt", 10), price("gt", 20)), anyOf(price("crosses_above", 15), price("crosses_below", 15))),
			[]float64{12, 25, 12, 5, 30}, []int{1, 4}},
		{"three levels deep",
			anyOf(all(price("gt", 100), anyOf(price("lt", 102), price("gt", 108))), all(price("lt", 90), price("gte", 80))),
			[]float64{101, 105, 109, 85, 79, 101.5}, []int{0, 2, 5}},
		{"any of two crossings in opposite directions",
			anyOf(price("crosses_above", 100), price("crosses_below", 100)), []float64{99, 101, 99, 99, 101}, []int{1, 4}},
	}

	modes := []struct {
		symbol  string
		batched bool
	}{
		{"EVAL:BATCH", true},
		{"EVAL:SINGLE", false},
		{"LIVE/BATCH", true},
		{"LIVE/SINGLE", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			var want []fired
			for _, m := range modes {
				ruleID := "r-" + m.symbol
				h.rule("u1", ruleID, []string{m.symbol}, tt.cond)
				ticks := make([]stream.Tick, len(tt.prices))
				for i, p := range tt.prices {
					ticks[i] = tk(m.symbol, p, i*100)
				}
				if m.batched {
					h.feed(ticks...)
				} else {
					for _, tick := range ticks {
						h.feed(tick)
					}
				}
				for _, i := range tt.want {
					want = append(want, fired{ruleID, m.symbol, i * 100})
				}
			}
			h.wantFired(want...)
		})
	}
}

// One rule on three symbols keeps a separate state per symbol.
func TestOneRuleThreeSymbols(t *testing.T) {
	h := newHarness(t)
	symbols := []string{"EVAL:A", "EVAL:B", "BTC/USD"}
	h.rule("u1", "r1", symbols, price("crosses_above", 100))

	h.feed(
		tk("EVAL:A", 99, 0),
		tk("EVAL:B", 101, 0),
		tk("BTC/USD", 100, 0),
		tk("EVAL:A", 101, 100), // A crosses
		tk("EVAL:B", 102, 100), // B was above from its first tick: no crossing
		tk("BTC/USD", 100, 100),
	)
	h.wantFired(fired{"r1", "EVAL:A", 100})

	h.feed(
		tk("BTC/USD", 100.5, 200), // BTC crosses from equality
		tk("EVAL:B", 99, 200),
		tk("EVAL:A", 102, 200), // A stays above: the crossing is over, the rule re-arms
	)
	h.wantFired(fired{"r1", "EVAL:A", 100}, fired{"r1", "BTC/USD", 200})

	h.feed(
		tk("EVAL:B", 100.1, 300), // B crosses now
		tk("EVAL:A", 99, 300),
		tk("EVAL:A", 100.5, 400), // A crosses a second time
		tk("BTC/USD", 101, 300),  // BTC stays above
	)
	h.wantFired(
		fired{"r1", "EVAL:A", 100},
		fired{"r1", "BTC/USD", 200},
		fired{"r1", "EVAL:B", 300},
		fired{"r1", "EVAL:A", 400},
	)
}

// Two users with the same rule each get exactly their own alert.
func TestTwoUsersSameRule(t *testing.T) {
	h := newHarness(t)
	h.rule("alice", "r-alice", []string{"EVAL:A"}, price("gt", 100))
	h.rule("bob", "r-bob", []string{"EVAL:A"}, price("gt", 100))
	h.feed(tk("EVAL:A", 99, 0), tk("EVAL:A", 101, 100), tk("EVAL:A", 102, 200))

	ids := map[string]string{}
	for user, ruleID := range map[string]string{"alice": "r-alice", "bob": "r-bob"} {
		alerts, err := h.alerts.List(context.Background(), user, time.Time{})
		if err != nil {
			t.Fatalf("List %s: %v", user, err)
		}
		if len(alerts) != 1 {
			t.Fatalf("%s has %d alerts, want 1: %+v", user, len(alerts), alerts)
		}
		a := alerts[0]
		if a.UserID != user || a.RuleID != ruleID || a.Symbol != "EVAL:A" || !a.TriggeredAt.Equal(at(100)) {
			t.Errorf("%s got alert %+v, want rule %s on EVAL:A at +100ms", user, a, ruleID)
		}
		ids[user] = a.ID
	}
	if ids["alice"] == ids["bob"] {
		t.Errorf("both users' alerts have the ID %s", ids["alice"])
	}
	if got, err := h.alerts.List(context.Background(), "carol", time.Time{}); err != nil || len(got) != 0 {
		t.Errorf("a user without rules has alerts %v (error %v), want none", got, err)
	}
}

// A rule created after its symbol already has ticks and other rules starts
// without a previous tick: its first tick can fire a level but not a crossing.
func TestRuleCreatedLater(t *testing.T) {
	for _, symbol := range []string{"EVAL:A", "EUR/USD"} {
		t.Run(symbol, func(t *testing.T) {
			h := newHarness(t)
			h.rule("u1", "old", []string{symbol}, price("gt", 0))
			h.feed(tk(symbol, 99, 0), tk(symbol, 98, 100))
			h.wantFired(fired{"old", symbol, 0})

			h.rule("u1", "cross", []string{symbol}, price("crosses_above", 100))
			h.rule("u1", "level", []string{symbol}, price("gt", 100))
			// The symbol's previous tick is 98, but neither new rule watched it.
			h.feed(tk(symbol, 101, 200))
			h.wantFired(fired{"old", symbol, 0}, fired{"level", symbol, 200})

			// From its second tick on the crossing rule has a previous tick.
			h.feed(tk(symbol, 99, 300), tk(symbol, 101, 400))
			h.wantFired(
				fired{"old", symbol, 0},
				fired{"level", symbol, 200},
				fired{"cross", symbol, 400},
				fired{"level", symbol, 400},
			)
		})
	}
}

func TestDelete(t *testing.T) {
	h := newHarness(t)
	symbols := []string{"EVAL:A", "EUR/USD"}
	h.rule("u1", "doomed", symbols, price("gt", 100))
	h.rule("u1", "kept", symbols, price("gt", 100))
	h.feed(tk("EVAL:A", 101, 0), tk("EUR/USD", 99, 0))
	want := []fired{{"doomed", "EVAL:A", 0}, {"kept", "EVAL:A", 0}}
	h.wantFired(want...)
	before := h.state()

	// Another user's delete finds nothing and changes nothing.
	if h.delete("u2", "doomed") {
		t.Error("another user's Delete returned found = true")
	}
	if h.delete("u1", "r-unknown") {
		t.Error("Delete of an unknown rule returned found = true")
	}
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"doomed", "kept"}) {
		t.Errorf("rules after refused deletes = %v, want both", got)
	}
	if got := h.state(); !slices.Equal(got, before) {
		t.Errorf("state after refused deletes:\n got %v\nwant %v", got, before)
	}
	// The rule another user could not delete still works.
	h.feed(tk("EUR/USD", 101, 100))
	want = append(want, fired{"doomed", "EUR/USD", 100}, fired{"kept", "EUR/USD", 100})
	h.wantFired(want...)

	if !h.delete("u1", "doomed") {
		t.Fatal("Delete returned found = false for the owner")
	}
	if h.delete("u1", "doomed") {
		t.Error("a second Delete returned found = true")
	}
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"kept"}) {
		t.Errorf("rules after delete = %v, want [kept]", got)
	}
	wantState := []string{
		"rule kept on EUR/USD: active=true seen=true fires=1",
		"rule kept on EVAL:A: active=true seen=true fires=1",
		"symbol EVAL:A: last 101 at +0s",
	}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Errorf("state after delete:\n got %v\nwant %v", got, wantState)
	}

	// Clear and set the condition again: only the kept rule fires. The
	// deleted rule's alerts are still there.
	h.feed(tk("EVAL:A", 99, 200), tk("EVAL:A", 101, 300), tk("EUR/USD", 99, 200), tk("EUR/USD", 101, 300))
	want = append(want, fired{"kept", "EVAL:A", 300}, fired{"kept", "EUR/USD", 300})
	h.wantFired(want...)

	// The same holds after a restart: the deleted rule does not come back.
	h = h.restart()
	h.feed(tk("EVAL:A", 99, 400), tk("EVAL:A", 101, 500))
	want = append(want, fired{"kept", "EVAL:A", 500})
	h.wantFired(want...)
}

// A stream rule with an intraday indicator has an input that is not ready,
// so it is not evaluated at all: it never fires and no state is written for
// it, alone or next to a part that is true.
func TestIndicatorRuleIsNotEvaluated(t *testing.T) {
	for _, symbol := range []string{"EVAL:A", "EUR/USD"} {
		t.Run(symbol, func(t *testing.T) {
			h := newHarness(t)
			h.rule("u1", "rsi", []string{symbol}, rsiBelow40)
			h.rule("u1", "rsi-or-price", []string{symbol}, anyOf(rsiBelow40, price("gt", 0)))
			h.rule("u1", "price", []string{symbol}, price("gt", 0))
			h.feed(tk(symbol, 1, 0), tk(symbol, 2, 100), tk(symbol, 3, 200))
			h.wantFired(fired{"price", symbol, 0})

			wantState := []string{"rule price on " + symbol + ": active=true seen=true fires=1"}
			if persistent(symbol) {
				wantState = append(wantState, "symbol "+symbol+": last 3 at +200ms")
			}
			if got := h.state(); !slices.Equal(got, wantState) {
				t.Errorf("state:\n got %v\nwant %v", got, wantState)
			}

			// Still so after a restart and more ticks.
			h = h.restart()
			h.feed(tk(symbol, 4, 300), tk(symbol, 5, 400))
			h.wantFired(fired{"price", symbol, 0})
			if err := h.stop(); err != nil {
				t.Fatalf("Run returned %v", err)
			}
			for _, id := range []string{"rsi", "rsi-or-price"} {
				for _, b := range h.engine.table[id].bindings {
					if b.active || b.seen || b.fires != 0 {
						t.Errorf("binding of %s: active=%t seen=%t fires=%d, want untouched", id, b.active, b.seen, b.fires)
					}
				}
			}
		})
	}
}

// A batch with one out-of-order tick is refused as a whole, and the engine
// goes on exactly as if the batch had never been sent.
func TestBatchIsAllOrNothing(t *testing.T) {
	setup := func(t *testing.T) *harness {
		h := newHarness(t)
		h.rule("u1", "cross", []string{"EVAL:A", "EVAL:B"}, price("crosses_above", 100))
		h.rule("u1", "level", []string{"EVAL:A", "EVAL:NEW"}, price("gt", 100))
		h.feed(tk("EVAL:A", 99, 0), tk("EVAL:B", 99, 0))
		return h
	}
	corrected := []stream.Tick{
		tk("EVAL:A", 101, 100),  // fires both rules on A
		tk("EVAL:NEW", 101, 50), // the first tick of a symbol
		tk("EVAL:A", 99, 200),
		tk("EVAL:B", 101, 100),
		tk("EVAL:A", 102, 300),
	}

	h := setup(t)
	bad := slices.Clone(corrected)
	bad[2] = tk("EVAL:A", 99, 99) // before the first tick of this batch for EVAL:A
	accepted, err := h.engine.Submit(context.Background(), bad)
	var tickErr *stream.TickError
	if !errors.As(err, &tickErr) {
		t.Fatalf("Submit error = %v (%T), want *stream.TickError", err, err)
	}
	if tickErr.Index != 2 {
		t.Errorf("TickError.Index = %d, want 2", tickErr.Index)
	}
	if want := "EVAL:A timestamp 2026-12-12T15:00:00.099Z is before the previous tick"; tickErr.Message != want {
		t.Errorf("TickError.Message = %q, want %q", tickErr.Message, want)
	}
	if accepted != 0 {
		t.Errorf("accepted = %d, want 0", accepted)
	}
	h.wantFired()

	// A tick before the symbol's last accepted tick is refused too, also as
	// the only fault of a batch whose other ticks are for a new symbol.
	_, err = h.engine.Submit(context.Background(), []stream.Tick{tk("EVAL:NEW", 101, 0), tk("EVAL:B", 101, -1)})
	if !errors.As(err, &tickErr) || tickErr.Index != 1 ||
		tickErr.Message != "EVAL:B timestamp 2026-12-12T14:59:59.999Z is before the previous tick" {
		t.Fatalf("Submit error = %v, want ticks[1] for EVAL:B", err)
	}
	// And one out of order within a symbol that this batch introduces.
	_, err = h.engine.Submit(context.Background(), []stream.Tick{tk("EVAL:NEW", 101, 10), tk("EVAL:NEW", 101, 9)})
	if !errors.As(err, &tickErr) || tickErr.Index != 1 ||
		tickErr.Message != "EVAL:NEW timestamp 2026-12-12T15:00:00.009Z is before the previous tick" {
		t.Fatalf("Submit error = %v, want ticks[1] for EVAL:NEW", err)
	}
	h.wantFired()

	control := setup(t)
	if got, want := h.state(), control.state(); !slices.Equal(got, want) {
		t.Fatalf("state after refused batches:\n got %v\nwant %v", got, want)
	}

	h.feed(corrected...)
	control.feed(corrected...)
	want := []fired{
		{"cross", "EVAL:A", 100},
		{"level", "EVAL:A", 100},
		{"level", "EVAL:NEW", 50},
		{"cross", "EVAL:B", 100},
		{"cross", "EVAL:A", 300},
		{"level", "EVAL:A", 300},
	}
	control.wantFired(want...)
	if got, want := h.alertRows(), control.alertRows(); !slices.Equal(got, want) {
		t.Errorf("alerts differ from the control engine:\n got %v\nwant %v", got, want)
	}
	if got, want := h.state(), control.state(); !slices.Equal(got, want) {
		t.Errorf("state differs from the control engine:\n got %v\nwant %v", got, want)
	}
}

// Order is per symbol: equal timestamps are fine, and so is any order
// between different symbols.
func TestTimestampOrder(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EVAL:A", "EVAL:B"}, price("gt", 100))
	h.feed(
		tk("EVAL:A", 99, 500),
		tk("EVAL:B", 99, 100), // earlier than the tick before it, but another symbol
		tk("EVAL:A", 101, 500),
		tk("EVAL:A", 99, 500),
		tk("EVAL:A", 102, 500),
		tk("EVAL:B", 101, 100),
		tk("EVAL:B", 99, 50000),
		tk("EVAL:A", 99, 600),
	)
	// Equal to the last accepted tick, across batches.
	h.feed(tk("EVAL:A", 103, 600), tk("EVAL:B", 103, 50000))
	h.wantFired(
		fired{"r1", "EVAL:A", 500},
		fired{"r1", "EVAL:A", 500},
		fired{"r1", "EVAL:B", 100},
		fired{"r1", "EVAL:A", 600},
		fired{"r1", "EVAL:B", 50000},
	)
	// Two firings at the same tick time are still two alerts.
	rows := h.alertRows()
	if rows[0].ID == rows[1].ID {
		t.Errorf("two firings share the alert ID %s", rows[0].ID)
	}
}

// When Submit has returned, the alerts of the batch can be read.
func TestAlertsReadableAfterSubmit(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EVAL:A"}, all(price("crosses_above", 1.085), price("lt", 2)))
	started := h.clock.now()
	for i := range 50 {
		// Each round crosses once, at the second tick.
		h.feed(tk("EVAL:A", 1.0849, i*1000+120), tk("EVAL:A", 1.0852, i*1000+480))
		alerts, err := h.alerts.List(context.Background(), "u1", time.Time{})
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(alerts) != i+1 {
			t.Fatalf("after batch %d: %d alerts, want %d", i, len(alerts), i+1)
		}
	}

	alerts, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	first := alerts[0]
	want := alert.Alert{
		ID:          alertID("r1", "EVAL:A", 1),
		UserID:      "u1",
		RuleID:      "r1",
		Symbol:      "EVAL:A",
		TriggeredAt: at(480),
		DetectedAt:  started.Add(time.Millisecond), // the clock's next reading
	}
	if first.ID != want.ID || first.UserID != want.UserID || first.RuleID != want.RuleID || first.Symbol != want.Symbol ||
		!first.TriggeredAt.Equal(want.TriggeredAt) || !first.DetectedAt.Equal(want.DetectedAt) {
		t.Errorf("first alert = %+v, want %+v", first, want)
	}
	if len(first.Values) != 1 || first.Values["price"] != 1.0852 {
		t.Errorf("first alert values = %v, want price 1.0852", first.Values)
	}
	seen := map[string]bool{}
	for _, a := range alerts {
		if seen[a.ID] {
			t.Errorf("alert ID %s appears twice", a.ID)
		}
		seen[a.ID] = true
	}
}

func TestAlertID(t *testing.T) {
	// "a_" and the first 20 hex characters of SHA-256("r_1\x00EVAL:A\x003"),
	// computed outside this code base. A change here would give the firings
	// already stored new IDs, and a replay would duplicate them.
	if got, want := alertID("r_1", "EVAL:A", 3), "a_1b2a7c75ef48a9afc6a4"; got != want {
		t.Errorf("alertID = %s, want %s", got, want)
	}
	distinct := map[string]string{}
	for _, in := range []struct {
		rule, symbol string
		fires        int64
	}{
		{"r_1", "EVAL:A", 1}, {"r_1", "EVAL:A", 2}, {"r_1", "EVAL:B", 1}, {"r_2", "EVAL:A", 1},
		// The separator keeps "r_1" + "1EVAL" apart from "r_11" + "EVAL".
		{"r_11", "EVAL", 1}, {"r_1", "1EVAL", 1}, {"r_1", "EVAL:A\x001", 1}, {"r_1", "EVAL:A", 11},
	} {
		id := alertID(in.rule, in.symbol, in.fires)
		if id != alertID(in.rule, in.symbol, in.fires) {
			t.Errorf("alertID(%q, %q, %d) is not stable", in.rule, in.symbol, in.fires)
		}
		key := in.rule + "|" + in.symbol
		if other, dup := distinct[id]; dup {
			t.Errorf("alertID(%q, %q, %d) = %s collides with %s", in.rule, in.symbol, in.fires, id, other)
		}
		distinct[id] = key
	}
}

// A daily rule goes through the engine to be stored and deleted, but the
// engine never binds or evaluates it.
func TestDailyRule(t *testing.T) {
	const rsiDaily = `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}`
	h := newHarness(t)
	h.rule("u1", "daily", []string{"EVAL:A", "AAPL"}, rsiDaily)
	h.rule("u1", "field", []string{"AAPL"}, `{"left":{"field":"statistics.valuations_metrics.trailing_pe"},"op":"lt","right":{"value":15}}`)
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"daily", "field"}) {
		t.Fatalf("stored rules = %v, want [daily field]", got)
	}
	h.feed(tk("EVAL:A", 1, 0), tk("AAPL", 1, 0), tk("EVAL:A", 2, 100))
	h.wantFired()
	if got, want := h.state(), []string{"symbol EVAL:A: last 2 at +100ms"}; !slices.Equal(got, want) {
		t.Errorf("state = %v, want %v", got, want)
	}

	// Loaded from the database it is still not bound.
	h = h.restart()
	h.feed(tk("EVAL:A", 3, 200), tk("AAPL", 3, 200))
	h.wantFired()
	if !h.delete("u1", "daily") {
		t.Error("Delete of the daily rule returned found = false")
	}
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"field"}) {
		t.Errorf("stored rules after delete = %v, want [field]", got)
	}

	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if en := h.engine.table["field"]; en == nil || len(en.bindings) != 0 {
		t.Errorf("daily rule in the table = %+v, want present and unbound", en)
	}
	// AAPL is a live symbol that only daily rules name: it has no stream state.
	if _, ok := h.engine.symbols["AAPL"]; ok {
		t.Error("a live symbol named only by daily rules has stream state")
	}
}

// A live symbol has state only while a stream rule names it, and that state
// is never stored.
func TestLiveSymbolState(t *testing.T) {
	h := newHarness(t)
	// Without a rule the ticks are ignored, in whatever order they come.
	h.feed(tk("EUR/USD", 99, 500), tk("EUR/USD", 98, 100))
	h.rule("u1", "r1", []string{"EUR/USD"}, price("crosses_above", 100))
	// The ignored ticks left nothing behind: this one is neither out of
	// order nor does it have a previous tick to cross from.
	h.feed(tk("EUR/USD", 101, 0))
	h.wantFired()
	h.feed(tk("EUR/USD", 99, 100), tk("EUR/USD", 101, 200))
	h.wantFired(fired{"r1", "EUR/USD", 200})
	if got, want := h.state(), []string{"rule r1 on EUR/USD: active=true seen=true fires=1"}; !slices.Equal(got, want) {
		t.Errorf("state = %v, want %v", got, want)
	}

	// An out-of-order tick is refused for a live symbol like for any other.
	_, err := h.engine.Submit(context.Background(), []stream.Tick{tk("EUR/USD", 101, 199)})
	var tickErr *stream.TickError
	if !errors.As(err, &tickErr) || tickErr.Index != 0 {
		t.Fatalf("Submit error = %v, want *stream.TickError at index 0", err)
	}

	// Deleting the last rule drops the symbol's state with it.
	h.delete("u1", "r1")
	h.feed(tk("EUR/USD", 99, 0))
	h.rule("u1", "r2", []string{"EUR/USD"}, price("crosses_above", 100))
	h.feed(tk("EUR/USD", 101, 10))
	h.wantFired(fired{"r1", "EUR/USD", 200})
	if got, want := h.state(), []string{"rule r2 on EUR/USD: active=false seen=true fires=0"}; !slices.Equal(got, want) {
		t.Errorf("state = %v, want %v", got, want)
	}

	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if n := len(h.engine.symbols); n != 1 {
		t.Errorf("engine has state for %d symbols, want 1", n)
	}
}

// A rule is evaluated for a symbol only while every candle series its
// indicators need is ready there, and its first evaluation after that has no
// previous tick. Nothing builds series yet, so the test marks them ready by
// hand on an engine whose loop is not running.
func TestRuleWaitsForItsSeries(t *testing.T) {
	const rsiHourly = `{"left":{"indicator":{"name":"rsi","interval":"1h"}},"op":"lt","right":{"value":40}}`
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "one", []string{"EVAL:A"}, anyOf(rsiBelow40, price("crosses_above", 100)))
	h.rule0("u1", "two", []string{"EVAL:A"}, anyOf(rsiBelow40, rsiHourly, price("gt", 100)))
	feed := func(ticks ...stream.Tick) {
		t.Helper()
		h.settle(func() {
			if err := h.engine.submit(ticks); err != nil {
				t.Fatal(err)
			}
		})
	}
	wantNeeds := map[string][]string{"one": {"5min"}, "two": {"5min", "1h"}}
	for id, want := range wantNeeds {
		if got := h.engine.table[id].needs; !slices.Equal(got, want) {
			t.Errorf("rule %s needs series %v, want %v", id, got, want)
		}
	}

	feed(tk("EVAL:A", 99, 0), tk("EVAL:A", 101, 100), tk("EVAL:A", 99, 200))
	h.wantFired()

	// With the 5min series ready, rule one is evaluated; rule two still
	// waits for the 1h series. The symbol's previous tick (99) is from before
	// rule one's first evaluation, so this is no crossing for it.
	h.engine.symbols["EVAL:A"].ready = map[string]struct{}{"5min": {}}
	feed(tk("EVAL:A", 101, 300))
	h.wantFired()
	feed(tk("EVAL:A", 99, 400), tk("EVAL:A", 101, 500))
	h.wantFired(fired{"one", "EVAL:A", 500})

	h.engine.symbols["EVAL:A"].ready["1h"] = struct{}{}
	feed(tk("EVAL:A", 102, 600))
	h.wantFired(fired{"one", "EVAL:A", 500}, fired{"two", "EVAL:A", 600})
	wantState := []string{
		"rule one on EVAL:A: active=false seen=true fires=1",
		"rule two on EVAL:A: active=true seen=true fires=1",
		"symbol EVAL:A: last 102 at +600ms",
	}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Errorf("state:\n got %v\nwant %v", got, wantState)
	}
}
