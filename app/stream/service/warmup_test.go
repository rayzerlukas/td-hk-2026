package service

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
)

// hookCall is one call of the function registered with OnWarmupNeeded.
type hookCall struct {
	symbol, interval string
	bars             int
}

// hookCalls records what the engine asks its warm-up hook for.
type hookCalls struct {
	mu    sync.Mutex
	calls []hookCall
}

func (c *hookCalls) record(symbol, interval string, bars int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, hookCall{symbol, interval, bars})
}

// register is a setup for openHarness.
func (c *hookCalls) register(e *Engine) {
	e.OnWarmupNeeded(c.record)
}

// want fails the test unless exactly these calls were made since the last
// check, in any order: the engine walks its symbols in map order.
func (c *hookCalls) want(t *testing.T, when string, want ...hookCall) {
	t.Helper()
	c.mu.Lock()
	got := c.calls
	c.calls = nil
	c.mu.Unlock()
	order := func(a, b hookCall) int {
		return strings.Compare(a.symbol+" "+a.interval, b.symbol+" "+b.interval)
	}
	slices.SortStableFunc(got, order)
	slices.SortStableFunc(want, order)
	if !slices.Equal(got, want) {
		t.Fatalf("%s: warm-up calls = %v, want %v", when, got, want)
	}
}

// history returns n closed 1min candles, the last of which is minute last
// (minutes count from base and may be negative), with the given closes or,
// without any, those of a random walk.
func history(n, last int, closes ...float64) []candle.Candle {
	if len(closes) == 0 {
		closes = walk(n, uint64(n))
	}
	bars := make([]candle.Candle, n)
	for i := range bars {
		bars[i] = candle.Candle{Start: at(ms(last-n+1+i, 0)), Close: closes[i]}
	}
	return bars
}

func closesOf(bars []candle.Candle) []float64 {
	closes := make([]float64, len(bars))
	for i, b := range bars {
		closes[i] = b.Close
	}
	return closes
}

// warmUp delivers history to a live series of a running engine.
func (h *harness) warmUp(symbol, interval string, bars []candle.Candle, noData bool) {
	h.t.Helper()
	if err := h.engine.Warm(context.Background(), symbol, interval, bars, noData); err != nil {
		h.t.Fatalf("Warm %s %s: %v", symbol, interval, err)
	}
}

// wantSeries fails the test unless the engine has total series of which
// ready are ready.
func (h *harness) wantSeries(when string, total, ready int) {
	h.t.Helper()
	if gotTotal, gotReady := h.engine.SeriesStats(); gotTotal != total || gotReady != ready {
		h.t.Fatalf("%s: %d series, %d ready; want %d, %d", when, gotTotal, gotReady, total, ready)
	}
}

// ring returns the closed candles of a series that count, as "minute:close"
// with the minute counted from base.
func ring(sr *series) []string {
	var out []string
	for _, k := range sr.window() {
		out = append(out, fmt.Sprintf("%d:%v", time.Unix(0, k.start).Sub(base)/time.Minute, k.close))
	}
	return out
}

// A live series is not ready until its history has arrived: its rule is not
// evaluated, so it neither fires nor gets a state row. After that it fires
// on the next tick. A fire bit from before a restart survives the time the
// series is not ready again, and the rule does not fire a second time.
func TestLiveSeriesWaitsForWarmup(t *testing.T) {
	const symbol = "BTC/USD"
	rsi := ind("rsi", "1min")
	calls := &hookCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, calls.register)
	calls.want(t, "Load of an empty database")
	h.start()

	h.rule("u1", "rsi", []string{symbol}, cmp(rsi, "lt", num(101)))
	calls.want(t, "rule on a new live series", hookCall{symbol, "1min", 500})
	h.wantSeries("before the history", 1, 0)

	prices := walk(12, 9)
	h.feed(minuteTicks(symbol, 0, prices[:5])...)
	h.wantFired()
	if got := h.state(); len(got) != 0 {
		t.Fatalf("state before the history arrived = %v, want none", got)
	}

	// 600 candles up to the minute before the first tick; the engine closed
	// minutes 0 to 3 itself. The ring keeps the newest 500 of them all.
	bars := history(600, -1)
	h.warmUp(symbol, "1min", bars, false)
	h.wantSeries("after the history", 1, 1)
	h.wantFired()
	h.feed(tk(symbol, prices[4], ms(4, 30)))
	h.wantFired(fired{"rsi", symbol, ms(4, 30)})
	closes := append(closesOf(bars), prices[:4]...)
	closes = closes[len(closes)-500:]
	want := reference(t, "rsi", nil, closes)
	h.wantValues(0, map[string]float64{label(t, rsi): want[len(want)-1][0]})
	h.feed(minuteTicks(symbol, 5, prices[5:8])...)
	h.wantFired(fired{"rsi", symbol, ms(4, 30)})
	calls.want(t, "ticks and history")

	// After a restart the series waits again. The rule is true all along
	// and its bit is set: nothing may clear it or fire it meanwhile.
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if err := h.db.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}
	h = openHarness(t, h.dir, h.clock, slog.DiscardHandler, calls.register)
	calls.want(t, "Load", hookCall{symbol, "1min", 500})
	h.start()
	h.wantSeries("after the restart", 1, 0)
	h.feed(minuteTicks(symbol, 8, prices[8:10])...)
	wantState := []string{"rule rsi on BTC/USD: active=true seen=true fires=1"}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Fatalf("state while the series is not ready = %v, want %v", got, wantState)
	}
	h.warmUp(symbol, "1min", history(600, 7), false)
	h.feed(minuteTicks(symbol, 10, prices[10:])...)
	h.wantFired(fired{"rsi", symbol, ms(4, 30)})
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Fatalf("state after the history = %v, want %v", got, wantState)
	}
}

// The history is merged under the engine's own candles: the API's candles
// first, then the engine's own that are newer; where both have a candle the
// API's close counts; the candle still being built is the builder's.
func TestWarmMergesHistory(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":4`)
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "sma", []string{symbol}, cmp(sma, "gt", num(1e9)))
	submit := func(ticks ...stream.Tick) {
		t.Helper()
		h.settle(func() {
			if err := h.engine.submit(ticks); err != nil {
				t.Fatal(err)
			}
		})
	}
	// The engine closes minutes 0 to 4 itself and is building minute 5.
	submit(minuteTicks(symbol, 0, []float64{10, 11, 12, 13, 14, 15})...)
	s := h.engine.symbols[symbol]
	sr := s.seriesFor("1min")
	if got, want := ring(sr), []string{"0:10", "1:11", "2:12", "3:13", "4:14"}; !slices.Equal(got, want) {
		t.Fatalf("own candles = %v, want %v", got, want)
	}

	// The API has minutes -3 to 2.
	api := history(6, 2, 1, 2, 3, 100, 101, 102)
	h.settle(func() { warm{symbol: symbol, interval: "1min", bars: api}.apply(h.engine) })
	if got, want := ring(sr), []string{"-3:1", "-2:2", "-1:3", "0:100", "1:101", "2:102", "3:13", "4:14"}; !slices.Equal(got, want) {
		t.Fatalf("merged candles = %v, want %v", got, want)
	}
	if !sr.ready {
		t.Fatal("the series is not ready after its history")
	}
	out := &sr.calcs[0].outs[0]
	if want := (101.0 + 102 + 13 + 14) / 4; !out.has || out.cur != want {
		t.Errorf("sma after the history = %v (exists %t), want %v", out.cur, out.has, want)
	}
	// Setting the values is not an event: nothing has a previous value that
	// differs.
	if v, ok := (*previousView)(s).Value(parsedRef(t, sma)); !ok || v != out.cur {
		t.Errorf("previous value after the history = %v (exists %t), want the current one", v, ok)
	}

	// The candle that was being built closes as the engine's own.
	submit(tk(symbol, 16, ms(6, 0)))
	if got, want := ring(sr)[8:], []string{"5:15"}; !slices.Equal(got, want) {
		t.Fatalf("candles after the next close = %v, want %v", got, want)
	}
	if want := (102.0 + 13 + 14 + 15) / 4; out.cur != want {
		t.Errorf("sma after the next close = %v, want %v", out.cur, want)
	}
	// On that tick the previous value is the one from the history.
	if v, ok := (*previousView)(s).Value(parsedRef(t, sma)); !ok || v != (101.0+102+13+14)/4 {
		t.Errorf("previous value on the closing tick = %v (exists %t), want the value before it", v, ok)
	}
}

// When the API's last closed candle is the one the engine is still building,
// the stream went quiet inside it and the last price seen is not its close.
// The API's candle counts, and the next tick does not close it a second time.
func TestWarmTakesTheOpenCandleFromTheAPI(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":2`)
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "sma", []string{symbol}, cmp(sma, "gt", num(1e9)))
	submit := func(ticks ...stream.Tick) {
		t.Helper()
		h.settle(func() {
			if err := h.engine.submit(ticks); err != nil {
				t.Fatal(err)
			}
		})
	}
	submit(minuteTicks(symbol, 0, []float64{10, 11, 12})...)
	sr := h.engine.symbols[symbol].seriesFor("1min")

	h.settle(func() {
		warm{symbol: symbol, interval: "1min", bars: history(3, 2, 100, 101, 105)}.apply(h.engine)
	})
	want := []string{"0:100", "1:101", "2:105"}
	if got := ring(sr); !slices.Equal(got, want) {
		t.Fatalf("candles after the history = %v, want %v", got, want)
	}
	submit(tk(symbol, 106, ms(3, 0)), tk(symbol, 107, ms(4, 0)))
	want = append(want, "3:106")
	if got := ring(sr); !slices.Equal(got, want) {
		t.Fatalf("candles after the next ticks = %v, want %v", got, want)
	}
}

// An indicator value that is not a number does not exist: its comparisons
// are false and no alert carries it.
func TestNonFiniteIndicatorValueDoesNotExist(t *testing.T) {
	const symbol = "EVAL:ZERO"
	roc := ind("roc", "1min", `"time_period":1`)
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "roc", []string{symbol}, cmp(roc, "gt", num(5)))
	h.settle(func() {
		if err := h.engine.submit(minuteTicks(symbol, 0, []float64{0, 5, 5, 10, 10})); err != nil {
			t.Fatal(err)
		}
	})
	// roc is +Inf on the second candle, 0 on the third and 100 on the fourth.
	h.wantFired(fired{"roc", symbol, ms(4, 0)})
}

// When the API has closed candles after the one the engine is still
// building, no tick came to close it: the stream was down. The API's
// candles take its place, and the builder starts over with the next tick.
func TestWarmAfterAGapInTheStream(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":2`)
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "sma", []string{symbol}, cmp(sma, "gt", num(1e9)))
	submit := func(ticks ...stream.Tick) {
		t.Helper()
		h.settle(func() {
			if err := h.engine.submit(ticks); err != nil {
				t.Fatal(err)
			}
		})
	}
	submit(minuteTicks(symbol, 0, []float64{10, 11, 12})...)
	sr := h.engine.symbols[symbol].seriesFor("1min")

	// The stream was down from minute 2 to minute 6.
	h.settle(func() {
		warm{symbol: symbol, interval: "1min", bars: history(8, 6, 1, 2, 100, 101, 102, 103, 104, 105)}.apply(h.engine)
	})
	want := []string{"-1:1", "0:2", "1:100", "2:101", "3:102", "4:103", "5:104", "6:105"}
	if got := ring(sr); !slices.Equal(got, want) {
		t.Fatalf("candles after the history = %v, want %v", got, want)
	}
	if _, building := sr.builder.Open(); building {
		t.Fatal("the builder still holds the candle from before the gap")
	}

	// A price for minute 6 still arrives. The ring has that candle from the
	// API, so when the builder closes it the candle is corrected, not added
	// a second time.
	submit(tk(symbol, 50, ms(6, 30)), tk(symbol, 60, ms(7, 0)))
	want[7] = "6:50"
	if got := ring(sr); !slices.Equal(got, want) {
		t.Fatalf("candles after a late price for the last API candle = %v, want %v", got, want)
	}
	if out := &sr.calcs[0].outs[0]; out.cur != (104.0+50)/2 {
		t.Errorf("sma = %v, want that of the corrected candle (%v)", out.cur, (104.0+50)/2)
	}
	submit(tk(symbol, 70, ms(8, 0)))
	if got := ring(sr); !slices.Equal(got, append(want, "7:60")) {
		t.Fatalf("candles after the next close = %v, want %v", got, append(want, "7:60"))
	}
}

// History for a series whose rule was deleted meanwhile is dropped. When the
// API has no history, the series is ready with the candles the engine built.
func TestWarmWithoutSeriesAndWithoutData(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":2`)
	calls := &hookCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, calls.register)
	h.start()

	h.rule("u1", "gone", []string{symbol}, cmp(sma, "gt", num(0)))
	h.delete("u1", "gone")
	calls.want(t, "a rule that came and went", hookCall{symbol, "1min", 500}, hookCall{symbol, "1min", 0})
	h.warmUp(symbol, "1min", history(10, -1), false)
	h.warmUp("EVAL:A", "1min", history(10, -1), false)
	h.warmUp(symbol, "13min", nil, true)
	h.wantSeries("after history nobody waits for", 0, 0)

	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(0)))
	h.feed(minuteTicks(symbol, 0, []float64{10, 20, 30})...)
	h.wantFired()
	h.warmUp(symbol, "1min", nil, true)
	h.wantSeries("after the API had nothing", 1, 1)
	h.feed(tk(symbol, 30, ms(2, 30)))
	h.wantFired(fired{"sma", symbol, ms(2, 30)})
	h.wantValues(0, map[string]float64{label(t, sma): 15})
}

// Rewarm makes every live series wait for its history again and asks for it
// once per series. The rules are left exactly as they are, and go on from
// there once the history is back.
func TestRewarm(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":1`)
	calls := &hookCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, calls.register)
	h.start()
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(50)))
	h.rule("u1", "more", []string{symbol, "ETH/USD", "EVAL:A"}, cmp(ind("rsi", "5min"), "lt", num(0)))
	h.rule("u1", "price", []string{symbol}, price("gt", 1000))
	calls.want(t, "rules",
		hookCall{symbol, "1min", 500}, hookCall{symbol, "5min", 500}, hookCall{"ETH/USD", "5min", 500})
	h.warmUp(symbol, "1min", nil, true)
	h.warmUp(symbol, "5min", nil, true)
	h.warmUp("ETH/USD", "5min", nil, true)
	evalSeries := 5
	h.wantSeries("warm", 3+evalSeries, 3+evalSeries)

	h.feed(tk(symbol, 60, ms(0, 0)), tk(symbol, 60, ms(1, 0)))
	h.wantFired(fired{"sma", symbol, ms(1, 0)})

	if err := h.engine.Rewarm(context.Background()); err != nil {
		t.Fatalf("Rewarm: %v", err)
	}
	calls.want(t, "Rewarm",
		hookCall{symbol, "1min", 500}, hookCall{symbol, "5min", 500}, hookCall{"ETH/USD", "5min", 500})
	h.wantSeries("after Rewarm", 3+evalSeries, evalSeries)

	// The stream delivers 10 for minutes 1 and 2, which would clear the
	// rule. It is not evaluated; a rule on the price alone still is.
	h.feed(tk(symbol, 10, ms(1, 30)), tk(symbol, 10, ms(2, 0)), tk(symbol, 2000, ms(3, 0)))
	h.wantFired(fired{"sma", symbol, ms(1, 0)}, fired{"price", symbol, ms(3, 0)})
	wantState := []string{
		"rule more on BTC/USD: active=false seen=true fires=0",
		"rule price on BTC/USD: active=true seen=true fires=1",
		"rule sma on BTC/USD: active=true seen=true fires=1",
	}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Fatalf("state while the series are not ready = %v, want %v", got, wantState)
	}

	// The API says minutes 0 to 2 closed at 60: the rule was true all along.
	h.warmUp(symbol, "1min", history(3, 2, 60, 60, 60), false)
	h.feed(tk(symbol, 70, ms(3, 30)))
	h.wantFired(fired{"sma", symbol, ms(1, 0)}, fired{"price", symbol, ms(3, 0)})

	// And it goes on: false clears it, true fires it again.
	h.feed(tk(symbol, 10, ms(4, 0)), tk(symbol, 80, ms(5, 0)), tk(symbol, 80, ms(6, 0)))
	h.wantFired(fired{"sma", symbol, ms(1, 0)}, fired{"price", symbol, ms(3, 0)}, fired{"sma", symbol, ms(6, 0)})
	h.wantValues(2, map[string]float64{label(t, sma): 80})
	calls.want(t, "ticks and history")
}

// A rule that needs more history than a ready series has makes the series
// wait for a longer one. A rule the ring is long enough for gets its
// indicator from the ring, without another fetch.
func TestLongerRingNeedsNewWarmup(t *testing.T) {
	const symbol = "BTC/USD"
	calls := &hookCalls{}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler, calls.register)
	h.start()

	h.rule("u1", "rsi", []string{symbol}, cmp(ind("rsi", "1min"), "lt", num(101)))
	calls.want(t, "first rule", hookCall{symbol, "1min", 500})
	bars := history(500, -1)
	h.warmUp(symbol, "1min", bars, false)
	h.feed(tk(symbol, 100, ms(0, 0)))
	h.wantFired(fired{"rsi", symbol, ms(0, 0)})

	// An ema of 30 fits the ring: it has a value at once.
	ema := ind("ema", "1min", `"time_period":30`)
	h.rule("u1", "ema", []string{symbol}, cmp(ema, "gt", num(0)))
	calls.want(t, "a rule the ring is long enough for")
	h.wantSeries("ring long enough", 1, 1)
	h.feed(tk(symbol, 100, ms(0, 10)))
	h.wantFired(fired{"rsi", symbol, ms(0, 0)}, fired{"ema", symbol, ms(0, 10)})
	want := reference(t, "ema", map[string]any{"time_period": 30.0}, closesOf(bars))
	h.wantValues(1, map[string]float64{label(t, ema): want[len(want)-1][0]})

	// An sma of 200 wants ten times its warm-up.
	h.rule("u1", "sma", []string{symbol}, cmp(ind("sma", "1min", `"time_period":200`), "gt", num(0)))
	calls.want(t, "a rule that needs a longer ring", hookCall{symbol, "1min", 2000})
	h.wantSeries("waiting for the longer history", 1, 0)
	// While it waits, a rule on a series that is not ready raises nothing
	// new, and no rule on the series is evaluated.
	h.rule("u1", "roc", []string{symbol}, cmp(ind("roc", "1min"), "gt", num(-1e9)))
	calls.want(t, "another rule while waiting")
	h.feed(tk(symbol, 100, ms(0, 20)))
	h.wantFired(fired{"rsi", symbol, ms(0, 0)}, fired{"ema", symbol, ms(0, 10)})

	h.warmUp(symbol, "1min", history(2000, -1), false)
	h.feed(tk(symbol, 100, ms(0, 30)))
	h.wantFired(fired{"rsi", symbol, ms(0, 0)}, fired{"ema", symbol, ms(0, 10)},
		fired{"sma", symbol, ms(0, 30)}, fired{"roc", symbol, ms(0, 30)})

	// The longest warm-up there is still asks for no more than one call returns.
	h.rule("u1", "long", []string{symbol}, cmp(ind("macd", "1min", `"slow_period":800`, `"signal_period":800`), "gt", num(0)))
	calls.want(t, "the longest indicator", hookCall{symbol, "1min", maxRing})

	for _, id := range []string{"rsi", "ema", "sma", "roc", "long"} {
		h.delete("u1", id)
	}
	calls.want(t, "the last rule on the series deleted", hookCall{symbol, "1min", 0})
	h.wantSeries("no rules", 0, 0)
}

// Without a function that warms series up, a live indicator rule waits for
// ever, and the log says so once per series.
func TestNoWarmupSource(t *testing.T) {
	var logged bytes.Buffer
	h := openHarness(t, t.TempDir(), newClock(), slog.NewTextHandler(&logged, nil))
	h.start()
	h.rule("u1", "a", []string{"BTC/USD"}, cmp(ind("rsi", "1min"), "lt", num(101)))
	h.rule("u1", "b", []string{"BTC/USD"}, cmp(ind("sma", "1min", `"time_period":300`), "gt", num(0)))
	h.rule("u1", "c", []string{"BTC/USD", "EVAL:A"}, cmp(ind("rsi", "5min"), "lt", num(101)))
	h.feed(minuteTicks("BTC/USD", 0, walk(20, 1))...)
	h.wantFired()
	h.wantSeries("no source", 2+5, 5)
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	if n := strings.Count(logged.String(), "level=WARN"); n != 2 {
		t.Errorf("%d warnings, want one per live series (2):\n%s", n, logged.String())
	}
	for _, want := range []string{"symbol=BTC/USD interval=1min", "symbol=BTC/USD interval=5min"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("no warning with %q:\n%s", want, logged.String())
		}
	}
}
