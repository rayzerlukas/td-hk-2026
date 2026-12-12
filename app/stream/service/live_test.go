package service

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// liveCalls records what OnLiveSymbols' function is called with.
type liveCalls struct {
	mu    sync.Mutex
	calls [][]string
}

func (l *liveCalls) record(symbols []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, symbols)
}

// register is a setup for openHarness.
func (l *liveCalls) register(e *Engine) {
	e.OnLiveSymbols(l.record)
}

// next returns the calls since the last time it was asked.
func (l *liveCalls) next() [][]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	calls := l.calls
	l.calls = nil
	return calls
}

// want fails the test unless exactly these calls were made since the last
// check. A call is the set it was given; no arguments means no call.
func (l *liveCalls) want(t *testing.T, when string, want ...[]string) {
	t.Helper()
	got := l.next()
	if !slices.EqualFunc(got, want, func(a, b []string) bool { return slices.Equal(a, b) }) {
		t.Fatalf("%s: live symbol calls = %v, want %v", when, got, want)
	}
}

const rsiDaily = `{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}`

func TestLiveSymbolsFollowRuleChanges(t *testing.T) {
	live := &liveCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, live.register)
	calls := live.next()
	if len(calls) != 1 || calls[0] == nil || len(calls[0]) != 0 {
		t.Fatalf("calls after Load of an empty database = %#v, want one with an empty, non-nil set", calls)
	}
	h.start()

	h.rule("u1", "r1", []string{"BTC/USD", "AAPL"}, price("gt", 100))
	live.want(t, "first rule", []string{"AAPL", "BTC/USD"})

	h.rule("u2", "r2", []string{"BTC/USD"}, price("lt", 50))
	live.want(t, "second rule on a symbol that is already live")

	h.rule("u1", "eval", []string{"EVAL:ONE", "EVAL:TWO"}, price("gt", 100))
	live.want(t, "rule on EVAL: symbols only")

	h.rule("u1", "mixed", []string{"EVAL:ONE", "ETH/USD"}, price("gt", 100))
	live.want(t, "rule on an EVAL: and a live symbol", []string{"AAPL", "BTC/USD", "ETH/USD"})

	h.rule("u1", "daily", []string{"MSFT"}, rsiDaily)
	h.rule("u1", "field", []string{"NVDA"}, `{"left":{"field":"statistics.valuations_metrics.trailing_pe"},"op":"lt","right":{"value":15}}`)
	live.want(t, "daily rules")

	// A stream rule whose indicator is not ready yet still needs its ticks.
	h.rule("u1", "rsi", []string{"TSLA"}, rsiBelow40)
	live.want(t, "stream indicator rule", []string{"AAPL", "BTC/USD", "ETH/USD", "TSLA"})

	h.feed(tk("EVAL:ONE", 101, 0), tk("EVAL:NEW", 5, 0))
	if _, err := h.engine.Submit(context.Background(), []stream.Tick{tk("BTC/USD", 101, 0), tk("UNKNOWN", 1, 0)}); err != nil {
		t.Fatalf("Submit live ticks: %v", err)
	}
	live.want(t, "ticks, also ones that fire and ones for new EVAL: symbols")

	if !h.delete("u2", "r2") {
		t.Fatal("r2 not found")
	}
	live.want(t, "deleting one of two rules on a symbol")

	if !h.delete("u1", "r1") {
		t.Fatal("r1 not found")
	}
	live.want(t, "deleting the last rule on two symbols", []string{"ETH/USD", "TSLA"})

	if !h.delete("u1", "daily") || !h.delete("u1", "eval") {
		t.Fatal("daily or eval rule not found")
	}
	if h.delete("u1", "no-such-rule") {
		t.Fatal("deleted a rule that does not exist")
	}
	live.want(t, "deleting rules without live bindings")

	if !h.delete("u1", "mixed") || !h.delete("u1", "rsi") {
		t.Fatal("mixed or rsi rule not found")
	}
	live.want(t, "deleting the last live rules", []string{"TSLA"}, []string{})
}

func TestLiveSymbolsAfterLoad(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"BTC/USD", "AAPL"}, price("gt", 100))
	h.rule("u1", "r2", []string{"AAPL", "EVAL:ONE"}, price("lt", 50))
	h.rule("u1", "daily", []string{"MSFT"}, rsiDaily)
	h.rule("u1", "gone", []string{"ETH/USD"}, price("gt", 1))
	h.feed(tk("EVAL:ONE", 10, 0), tk("EVAL:TWO", 10, 0))
	if !h.delete("u1", "gone") {
		t.Fatal("rule not found")
	}
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if err := h.db.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}

	live := &liveCalls{}
	next := openHarness(t, h.dir, h.clock, slog.DiscardHandler, live.register)
	// Told by Load itself, before the loop runs and before any change.
	live.want(t, "Load", []string{"AAPL", "BTC/USD"})
	next.start()
	next.rule("u1", "r3", []string{"AAPL"}, price("gt", 1))
	live.want(t, "rule on a symbol that was loaded")
}

// What a group of messages adds and takes away again is no change.
func TestLiveSymbolsWithinOneGroup(t *testing.T) {
	tests := []struct {
		name string
		// keep is whether a rule on AAPL that stays is created first.
		keep bool
		want [][]string
	}{
		{"a symbol comes and goes beside one that stays", true, [][]string{{"AAPL"}}},
		{"a symbol comes and goes", false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			live := &liveCalls{}
			h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, live.register)
			live.next()

			// With the loop not running yet, the messages wait in the queue
			// in the order they were sent and are then handled as one group.
			var senders sync.WaitGroup
			send := func(do func() error) {
				t.Helper()
				queued := len(h.engine.queue)
				senders.Add(1)
				go func() {
					defer senders.Done()
					if err := do(); err != nil {
						t.Errorf("message failed: %v", err)
					}
				}()
				for deadline := time.Now().Add(10 * time.Second); len(h.engine.queue) == queued; {
					if time.Now().After(deadline) {
						t.Fatal("message was not queued")
					}
					time.Sleep(time.Millisecond)
				}
			}
			if tt.keep {
				send(func() error { return h.create("u1", "stays", []string{"AAPL"}, price("gt", 1)) })
			}
			send(func() error { return h.create("u1", "brief", []string{"BTC/USD", "AAPL"}, price("gt", 1)) })
			send(func() error {
				_, err := h.engine.Delete(context.Background(), "u1", "brief")
				return err
			})
			h.start()
			senders.Wait()
			live.want(t, "one group", tt.want...)
		})
	}
}

// Without a registered function the engine works as before.
func TestLiveSymbolsUnregistered(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"AAPL"}, price("gt", 100))
	if !h.delete("u1", "r1") {
		t.Fatal("rule not found")
	}
}
