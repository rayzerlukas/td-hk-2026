package service

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
	"github.com/rayzerlukas/td-hk-2026/pkg/indicator"
)

// ms is the offset from base, in milliseconds, of second s of minute m. base
// starts an hour, so minute m is also where the 1min candle m starts.
func ms(m, s int) int {
	return (m*60 + s) * 1000
}

// Operands and comparisons as the JSON a trader would post.

const priceOperand = `{"price":{}}`

// ind is an indicator operand; params are JSON members such as `"time_period":3`.
func ind(name, interval string, params ...string) string {
	members := append([]string{fmt.Sprintf(`"name":%q,"interval":%q`, name, interval)}, params...)
	return `{"indicator":{` + strings.Join(members, ",") + `}}`
}

func num(v float64) string {
	return fmt.Sprintf(`{"value":%v}`, v)
}

func cmp(left, op, right string) string {
	return fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, op, right)
}

// parsed returns an operand written as JSON the way a rule holds it.
func parsed(t testing.TB, operand string) condition.Operand {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cmp(operand, "gt", num(0))))
	if err != nil {
		t.Fatalf("operand %s: %v", operand, err)
	}
	return c.Operands()[0]
}

// parsedRef returns what an operand written as JSON reads from a snapshot.
func parsedRef(t testing.TB, operand string) condition.Ref {
	t.Helper()
	ref, ok := parsed(t, operand).Ref()
	if !ok {
		t.Fatalf("operand %s reads nothing", operand)
	}
	return ref
}

// label returns the name an operand has in an alert's values.
func label(t testing.TB, operand string) string {
	t.Helper()
	return parsed(t, operand).Label()
}

// values returns the values of every stored alert, in the order they were written.
func (h *harness) values() []map[string]float64 {
	h.t.Helper()
	rows := h.alertRows()
	out := make([]map[string]float64, len(rows))
	for i, a := range rows {
		if err := json.Unmarshal([]byte(a.Values), &out[i]); err != nil {
			h.t.Fatalf("values of alert %s: %v", a.ID, err)
		}
	}
	return out
}

// wantValues fails the test unless alert number i reports exactly these
// values. They are compared to a relative 1e-12: the expectations are
// written as decimal fractions or computed in another order.
func (h *harness) wantValues(i int, want map[string]float64) {
	h.t.Helper()
	all := h.values()
	if i >= len(all) {
		h.t.Fatalf("there are %d alerts, want values of alert %d", len(all), i)
	}
	got := all[i]
	if len(got) != len(want) {
		h.t.Fatalf("alert %d: values %v, want %v", i, got, want)
	}
	for name, w := range want {
		g, ok := got[name]
		if !ok || math.Abs(g-w) > 1e-12*math.Max(1, math.Abs(w)) {
			h.t.Fatalf("alert %d: values %v, want %v", i, got, want)
		}
	}
}

// reference feeds closes through a fresh calculator of the indicator and
// returns its outputs after each close; nil while there is no value yet.
func reference(t testing.TB, name string, params map[string]any, closes []float64) [][]float64 {
	t.Helper()
	def, ok := indicator.Lookup(name)
	if !ok {
		t.Fatalf("no indicator %s", name)
	}
	resolved, err := def.Resolve(params)
	if err != nil {
		t.Fatalf("parameters of %s: %v", name, err)
	}
	calc := def.New(resolved)
	out := make([][]float64, len(closes))
	for i, c := range closes {
		values := make([]float64, len(def.Outputs))
		if calc.Update(c, values) {
			out[i] = values
		}
	}
	return out
}

// walk returns n prices of a deterministic random walk around 100.
func walk(n int, seed uint64) []float64 {
	prices := make([]float64, n)
	p, state := 100.0, seed*2862933555777941757+3037000493
	for i := range prices {
		state = state*6364136223846793005 + 1442695040888963407
		p += float64(int64(state>>33)%201-100) / 100
		prices[i] = math.Round(p*100) / 100
	}
	return prices
}

// minuteTicks returns one tick per minute, starting at minute from, at
// second 0 of its minute.
func minuteTicks(symbol string, from int, prices []float64) []stream.Tick {
	ticks := make([]stream.Tick, len(prices))
	for i, p := range prices {
		ticks[i] = tk(symbol, p, ms(from+i, 0))
	}
	return ticks
}

// Every interval of the rule language is one candles are built on, so an
// EVAL: symbol has a series for each of them.
func TestStreamIntervalsHaveCandles(t *testing.T) {
	for _, name := range condition.StreamIntervals() {
		if _, ok := candle.Lookup(name); !ok {
			t.Errorf("no candles are built on the stream interval %s", name)
		}
	}
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.settle(func() {
		if err := h.engine.submit([]stream.Tick{tk("EVAL:A", 1, 0)}); err != nil {
			t.Fatal(err)
		}
	})
	var got []string
	for _, sr := range h.engine.symbols["EVAL:A"].series {
		got = append(got, sr.interval.Name)
	}
	if want := condition.StreamIntervals(); !slices.Equal(got, want) {
		t.Errorf("series of an EVAL: symbol after its first tick = %v, want %v", got, want)
	}
}

// An indicator rule fires on the tick that closes the candle which makes it
// true, not earlier, with that tick's time and the indicator in the values.
func TestIndicatorRuleFiresWhenTheCandleCloses(t *testing.T) {
	const symbol = "EVAL:A"
	sma := ind("sma", "1min", `"time_period":3`)
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(10)))

	// Closes 9, 10 and 12: their mean is above 10 only once the third
	// candle has closed, which the first tick of minute 3 does.
	h.feed(tk(symbol, 9, ms(0, 0)), tk(symbol, 9, ms(0, 30)), tk(symbol, 10, ms(1, 0)),
		tk(symbol, 12, ms(2, 0)), tk(symbol, 12, ms(2, 59)))
	h.wantFired()
	h.feed(tk(symbol, 5, ms(3, 5)))
	h.wantFired(fired{"sma", symbol, ms(3, 5)})
	h.wantValues(0, map[string]float64{label(t, sma): 31.0 / 3})

	// The value stays until the next candle closes; then 10, 12 and 5 clear
	// the rule.
	h.feed(tk(symbol, 5, ms(3, 30)), tk(symbol, 6, ms(4, 0)), tk(symbol, 100, ms(4, 30)))
	h.wantFired(fired{"sma", symbol, ms(3, 5)})
	if got, want := h.state()[4], "rule sma on EVAL:A: active=false seen=true fires=1"; got != want {
		t.Errorf("state of the rule = %q, want %q", got, want)
	}
}

// An indicator moves only when a candle closes: the ticks inside a minute do
// not change it, whatever their prices.
func TestIndicatorChangesOnlyOnCandleClose(t *testing.T) {
	const symbol = "EVAL:A"
	sma := ind("sma", "1min", `"time_period":1`)
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(100)))

	h.feed(tk(symbol, 50, ms(0, 0)))
	// Minute 1 trades far above 100, but the last closed candle is still 50.
	h.feed(tk(symbol, 200, ms(1, 0)), tk(symbol, 300, ms(1, 10)), tk(symbol, 250, ms(1, 20)), tk(symbol, 150, ms(1, 59)))
	h.wantFired()
	// The close of minute 1 is its last price, and it counts from the first
	// tick of minute 2, whatever that tick's own price.
	h.feed(tk(symbol, 60, ms(2, 0)))
	h.wantFired(fired{"sma", symbol, ms(2, 0)})
	h.wantValues(0, map[string]float64{label(t, sma): 150})
}

// A crossing of the price and an indicator happens when the price moves
// over an indicator that stays, and when a closing candle moves the
// indicator under a price that stays.
func TestPriceCrossesIndicator(t *testing.T) {
	const symbol = "EVAL:A"
	sma := ind("sma", "1min", `"time_period":3`)
	h := newHarness(t)
	h.rule("u1", "cross", []string{symbol}, cmp(priceOperand, "crosses_above", sma))

	// Closes 20, 10, 10: the average is 13.33 from the first tick of minute
	// 3. On that tick it has no previous value, so nothing can cross.
	h.feed(tk(symbol, 20, ms(0, 0)), tk(symbol, 10, ms(1, 0)), tk(symbol, 10, ms(2, 0)), tk(symbol, 12, ms(3, 0)))
	h.wantFired()
	// The price moves from 12 to 14 over the average, which has not moved.
	h.feed(tk(symbol, 14, ms(3, 10)))
	h.wantFired(fired{"cross", symbol, ms(3, 10)})
	h.wantValues(0, map[string]float64{"price": 14, label(t, sma): 40.0 / 3})

	// Back under it, and then a tick with the same price closes minute 3:
	// the average of 10, 10, 12 is 10.67, now under the price of 12.
	h.feed(tk(symbol, 12, ms(3, 20)))
	h.feed(tk(symbol, 12, ms(4, 0)))
	h.wantFired(fired{"cross", symbol, ms(3, 10)}, fired{"cross", symbol, ms(4, 0)})
	h.wantValues(1, map[string]float64{"price": 12, label(t, sma): 32.0 / 3})

	// It is a crossing only on that tick.
	h.feed(tk(symbol, 12, ms(4, 10)), tk(symbol, 13, ms(4, 20)))
	h.wantFired(fired{"cross", symbol, ms(3, 10)}, fired{"cross", symbol, ms(4, 0)})
}

// A crossing of two indicators is true only on the tick that closes the
// candle in which they crossed.
func TestIndicatorCrossesIndicator(t *testing.T) {
	const symbol = "EVAL:A"
	fast, slow := ind("ema", "1min", `"time_period":3`), ind("ema", "1min", `"time_period":5`)
	h := newHarness(t)
	h.rule("u1", "cross", []string{symbol}, cmp(fast, "crosses_above", slow))

	// Both averages start from the mean of their first closes and then move
	// by 1/2 and 1/3 of the distance to each close:
	//
	//	candle  close  ema(3)     ema(5)
	//	0..4    10     10         10 (from candle 4)
	//	5       7      8.5        9
	//	6       13     10.75      10.3333   fast is above: crossed
	//	7       13     11.875     11.2222
	//	8       4      7.9375     8.8148
	//	9       4      5.96875    7.2099
	//	10      12     8.984375   8.8066    crossed again
	//	11      12     10.4922    9.8711
	closes := []float64{10, 10, 10, 10, 10, 7, 13, 13, 4, 4, 12, 12}
	for m, c := range closes {
		// Two ticks per minute: the second one of the minute after a
		// crossing must find it gone.
		h.feed(tk(symbol, c, ms(m, 0)), tk(symbol, c, ms(m, 30)))
	}
	h.feed(tk(symbol, 12, ms(len(closes), 0)))

	// Candle 6 is closed by the first tick of minute 7, candle 10 by that
	// of minute 11.
	h.wantFired(fired{"cross", symbol, ms(7, 0)}, fired{"cross", symbol, ms(11, 0)})
	h.wantValues(0, map[string]float64{label(t, fast): 10.75, label(t, slow): 13.0/3 + 6})
	h.wantValues(1, map[string]float64{label(t, fast): 8.984375, label(t, slow): 4 + (4.0/3+(4.0/3+(13.0/3+(13.0/3+6)*2/3)*2/3)*2/3)*2/3})

	// The values are those of fresh calculators fed the same closes.
	want := [][]float64{reference(t, "ema", map[string]any{"time_period": 3.0}, closes[:7])[6],
		reference(t, "ema", map[string]any{"time_period": 5.0}, closes[:7])[6]}
	got := h.values()[0]
	if got[label(t, fast)] != want[0][0] || got[label(t, slow)] != want[1][0] {
		t.Errorf("values of the first crossing = %v, want exactly %v and %v", got, want[0][0], want[1][0])
	}
}

// The series of an EVAL: symbol exist on every interval from its first tick.
// A rule that comes later finds its candles there: its indicator has a value
// as soon as enough of them are closed, not that many candles after the rule
// was created. Different intervals are different series.
func TestSeriesOfEveryIntervalFromTheFirstTick(t *testing.T) {
	modes := append([]struct {
		name    string
		restart func(h *harness) *harness
	}{{"no restart", func(h *harness) *harness { return h }}}, restartModes...)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			const symbol = "EVAL:A"
			perMinute, perFive := ind("rsi", "1min", `"time_period":3`), ind("rsi", "5min", `"time_period":3`)
			prices := walk(32, 5)
			h := newHarness(t)
			h.rule("u1", "1min", []string{symbol}, cmp(perMinute, "gt", num(-1)))

			// An rsi of period 3 needs 4 closes: candle 3 is closed by the
			// tick of minute 4.
			h.feed(minuteTicks(symbol, 0, prices[:31])...)
			h.wantFired(fired{"1min", symbol, ms(4, 0)})
			h.wantValues(0, map[string]float64{label(t, perMinute): reference(t, "rsi", map[string]any{"time_period": 3.0}, prices[:4])[3][0]})

			// Thirty minutes in, six 5min candles are closed. The rule on
			// them is new, and fires on its first tick.
			h = mode.restart(h)
			h.rule("u1", "5min", []string{symbol}, cmp(perFive, "gt", num(-1)))
			h.feed(tk(symbol, prices[31], ms(31, 0)))
			h.wantFired(fired{"1min", symbol, ms(4, 0)}, fired{"5min", symbol, ms(31, 0)})
			fiveCloses := []float64{prices[4], prices[9], prices[14], prices[19], prices[24], prices[29]}
			h.wantValues(1, map[string]float64{label(t, perFive): reference(t, "rsi", map[string]any{"time_period": 3.0}, fiveCloses)[5][0]})
		})
	}
}

// On a series that consists of its own ticks only, too few candles means the
// value does not exist: the comparison is false, the rule is evaluated, and
// a rule that had fired is cleared. (A live series that waits for its
// history is different: see TestLiveSeriesWaitsForWarmup.)
func TestTooFewCandlesIsFalse(t *testing.T) {
	const symbol = "EVAL:A"
	sma := ind("sma", "1min", `"time_period":3`)
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(0)))
	h.rule("u1", "either", []string{symbol}, anyOf(cmp(sma, "gt", num(0)), price("gt", 100)))

	h.feed(tk(symbol, 101, ms(0, 0)))
	h.wantFired(fired{"either", symbol, ms(0, 0)})
	h.wantValues(0, map[string]float64{"price": 101})
	h.feed(tk(symbol, 50, ms(0, 10)))
	h.wantFired(fired{"either", symbol, ms(0, 0)})
	wantState := []string{
		"rule either on EVAL:A: active=false seen=true fires=1",
		"rule sma on EVAL:A: active=false seen=true fires=0",
		"symbol EVAL:A: last 50 at +10s",
	}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Errorf("state:\n got %v\nwant %v", got, wantState)
	}

	// With three closed candles the value exists and both fire.
	h.feed(tk(symbol, 50, ms(1, 0)), tk(symbol, 50, ms(2, 0)), tk(symbol, 50, ms(3, 0)))
	h.wantFired(fired{"either", symbol, ms(0, 0)}, fired{"sma", symbol, ms(3, 0)}, fired{"either", symbol, ms(3, 0)})
}

// Operands that mean the same indicator with the same parameters share one
// calculator, whichever of its outputs they read and whichever rule they
// are in. A calculator lives as long as a rule reads it, a live series as
// long as it has a calculator.
func TestCalculatorsAreShared(t *testing.T) {
	macd := ind("macd", "1min")
	signal := ind("macd", "1min", `"output":"macd_signal"`, `"fast_period":12`)
	other := ind("macd", "1min", `"fast_period":5`)
	for _, symbol := range []string{"EVAL:A", "BTC/USD"} {
		t.Run(symbol, func(t *testing.T) {
			h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
			// The series of an EVAL: symbol are all there with its state.
			idle := 0
			if persistent(symbol) {
				idle = len(condition.StreamIntervals())
			}
			shape := func(when string, wantCalcs, wantUsers, wantOutputs int) {
				t.Helper()
				s := h.engine.symbols[symbol]
				sr := s.seriesFor("1min")
				if len(sr.calcs) != wantCalcs || sr.calcs[0].users != wantUsers || len(s.outputs) != wantOutputs {
					t.Fatalf("%s: %d calculators, %d users of the first, %d outputs; want %d, %d, %d",
						when, len(sr.calcs), sr.calcs[0].users, len(s.outputs), wantCalcs, wantUsers, wantOutputs)
				}
			}

			h.rule0("u1", "line", []string{symbol}, cmp(macd, "gt", num(0)))
			shape("one rule", 1, 1, 1)
			h.rule0("u1", "signal", []string{symbol}, cmp(signal, "gt", num(0)))
			shape("a rule on another output, spelling out a default", 1, 2, 2)
			h.rule0("u1", "both", []string{symbol}, cmp(macd, "crosses_above", signal))
			shape("a rule on both outputs", 1, 4, 2)
			h.rule0("u1", "other", []string{symbol}, cmp(other, "gt", num(0)))
			shape("a rule with other parameters", 2, 4, 3)
			if total, _ := h.engine.SeriesStats(); total != max(idle, 1) {
				t.Errorf("%d series, want %d", total, max(idle, 1))
			}

			// The shared outputs are one value: both rules read the same number.
			s := h.engine.symbols[symbol]
			for i, operand := range []string{macd, signal} {
				if s.outputs[parsedRef(t, operand).Key] != &s.seriesFor("1min").calcs[0].outs[i] {
					t.Errorf("output %d of the shared calculator is not what the operand %s reads", i, operand)
				}
			}

			for _, id := range []string{"line", "both"} {
				h.settle(func() { deleteRule{userID: "u1", ruleID: id}.apply(h.engine) })
			}
			// An output stays indexed for as long as its calculator lives.
			shape("two rules deleted", 2, 1, 3)
			h.settle(func() { deleteRule{userID: "u1", ruleID: "signal"}.apply(h.engine) })
			if sr := h.engine.symbols[symbol].seriesFor("1min"); len(sr.calcs) != 1 || sr.calcs[0].id != "macd|fast_period=5|signal_period=9|slow_period=26" {
				t.Fatalf("calculators after the last rule on the first was deleted: %d, want only the other", len(sr.calcs))
			}
			h.settle(func() { deleteRule{userID: "u1", ruleID: "other"}.apply(h.engine) })
			if total, ready := h.engine.SeriesStats(); total != idle || ready != idle {
				t.Errorf("after the last rule: %d series, %d ready; want %d of both", total, ready, idle)
			}
			if s := h.engine.symbols[symbol]; s != nil && (len(s.outputs) != 0 || len(s.seriesFor("1min").calcs) != 0) {
				t.Errorf("after the last rule: %d outputs and %d calculators left", len(s.outputs), len(s.seriesFor("1min").calcs))
			}
		})
	}
}

// Minutes without ticks produce no candles: a tick after a gap closes the
// one candle that was open, and the indicators move one step.
func TestGapClosesOneCandle(t *testing.T) {
	const symbol = "EVAL:A"
	sma := ind("sma", "1min", `"time_period":2`)
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(14)))

	h.feed(tk(symbol, 10, ms(0, 0)), tk(symbol, 20, ms(1, 0)))
	h.wantFired()
	// Nine minutes later. Were the empty minutes candles that repeat the
	// last close, the average would be 20.
	h.feed(tk(symbol, 30, ms(10, 0)))
	h.wantFired(fired{"sma", symbol, ms(10, 0)})
	h.wantValues(0, map[string]float64{label(t, sma): 15})
	wantCandles := []string{
		"candle EVAL:A 1min +0s: close 10",
		"candle EVAL:A 1min +1m0s: close 20",
		"candle EVAL:A 5min +0s: close 20",
	}
	if got := h.state()[:3]; !slices.Equal(got, wantCandles) {
		t.Errorf("stored candles:\n got %v\nwant %v", got, wantCandles)
	}
}

// fixture is pkg/indicator/testdata/btcusd_1min.json: real closes of BTC/USD
// and what the API's own indicator endpoints returned for them.
type fixture struct {
	Closes []struct {
		Datetime string  `json:"datetime"`
		Close    float64 `json:"close"`
	} `json:"closes"`
	Indicators map[string]struct {
		Params map[string]float64            `json:"params"`
		Values map[string]map[string]float64 `json:"values"`
	} `json:"indicators"`
}

// Precision end to end: the API's closes go in as ticks, and the indicator
// values the alerts report are compared with the API's own values for the
// same candle.
func TestIndicatorValuesMatchTheAPI(t *testing.T) {
	raw, err := os.ReadFile("../../../pkg/indicator/testdata/btcusd_1min.json")
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatal(err)
	}

	// One tick per candle, thirty seconds into it, with the candle's close.
	const symbol = "EVAL:BTC"
	ticks := make([]stream.Tick, len(f.Closes))
	for i, c := range f.Closes {
		start, err := time.Parse(time.DateTime, c.Datetime)
		if err != nil {
			t.Fatal(err)
		}
		ticks[i] = stream.Tick{Symbol: symbol, Price: c.Close, Time: start.Add(30 * time.Second)}
	}

	// One rule per output, true as soon as the output has a value.
	type output struct{ indicator, name, operand, label string }
	var outputs []output
	for _, name := range indicator.Names() {
		def, _ := indicator.Lookup(name)
		api, ok := f.Indicators[name]
		if !ok {
			t.Fatalf("the fixture has no values of %s", name)
		}
		var params []string
		for p, v := range api.Params {
			params = append(params, fmt.Sprintf("%q:%v", p, v))
		}
		for _, out := range def.Outputs {
			operand := ind(name, "1min", append(params, fmt.Sprintf(`"output":%q`, out))...)
			outputs = append(outputs, output{name, out, operand, label(t, operand)})
		}
	}
	h := newHarness(t)
	ruleID := func(o output, generation int) string {
		return fmt.Sprintf("%s.%s#%d", o.indicator, o.name, generation)
	}

	// The rules are created just before the tick that closes the candle to
	// check, so that they fire on it: the values in the alerts of the tick
	// that closes candle n are the indicators at candle n.
	fed, worst := 0, 0.0
	for generation, n := range []int{len(ticks) - 250, len(ticks) - 2} {
		for fed <= n {
			end := min(fed+200, n+1)
			h.feed(ticks[fed:end]...)
			fed = end
		}
		for _, o := range outputs {
			h.rule("u1", ruleID(o, generation), []string{symbol}, cmp(o.operand, "gt", num(-1e12)))
		}
		before := len(h.alertRows())
		h.feed(ticks[fed])
		fed++

		rows, values := h.alertRows(), h.values()
		if len(rows)-before != len(outputs) {
			t.Fatalf("candle %d: %d alerts, want one per output (%d)", n, len(rows)-before, len(outputs))
		}
		for i, o := range outputs {
			a := rows[before+i]
			if a.Rule != ruleID(o, generation) || !triggeredAt(a, ticks[n+1].Time) {
				t.Fatalf("candle %d: alert %+v, want rule %s at the tick that closes the candle", n, a.fired, ruleID(o, generation))
			}
			want, ok := f.Indicators[o.indicator].Values[f.Closes[n].Datetime][o.name]
			if !ok {
				t.Fatalf("the fixture has no %s of candle %s", o.label, f.Closes[n].Datetime)
			}
			got := values[before+i][o.label]
			// Near zero (the macd lines) the size of the price is the scale
			// the API's rounding belongs to.
			diff := math.Abs(got-want) / math.Max(math.Abs(want), 1)
			worst = math.Max(worst, diff)
			if diff > 1e-5 {
				t.Errorf("candle %s: %s = %v, the API has %v (off by %.2e)", f.Closes[n].Datetime, o.label, got, want, diff)
			}
		}
		for _, o := range outputs {
			h.delete("u1", ruleID(o, generation))
		}
	}
	t.Logf("%d outputs at two candles: worst difference to the API %.2e", len(outputs), worst)
}

// triggeredAt reports whether the alert was triggered at t. The harness
// states alert times relative to base; the fixture's candles are from
// another day.
func triggeredAt(a alertRow, t time.Time) bool {
	return base.Add(time.Duration(a.At) * time.Millisecond).Equal(t)
}
