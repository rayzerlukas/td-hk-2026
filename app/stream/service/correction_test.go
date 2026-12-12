package service

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// live is a tick as the price stream delivers it: it arrives at at(arrival)
// and belongs to candle minute m.
func live(symbol string, price float64, arrival, m int) stream.Tick {
	return stream.Tick{Symbol: symbol, Price: price, Time: at(arrival), Minute: at(ms(m, 0))}
}

func TestTickCandleTime(t *testing.T) {
	plain := tk("EVAL:A", 1, 1500)
	if got := plain.CandleTime(); !got.Equal(at(1500)) {
		t.Errorf("candle time of a tick without a minute = %v, want its time", got)
	}
	stamped := live("BTC/USD", 1, 61500, 0)
	if got := stamped.CandleTime(); !got.Equal(base) {
		t.Errorf("candle time of a tick with a minute = %v, want the minute", got)
	}
}

// An alert is triggered at the moment of the price, which for a live tick is
// not the minute it is stamped with.
func TestAlertIsTriggeredAtTheMomentOfThePrice(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"BTC/USD"}, price("gt", 100))
	h.feed(live("BTC/USD", 99, 60_250, 1), live("BTC/USD", 101, 90_500, 1))
	h.wantFired(fired{"r1", "BTC/USD", 90_500})
}

// Candles are built by the minute a price belongs to: prices of one minute
// are one candle however long they take to arrive, and the first price of
// the next minute closes it.
func TestCandlesAreBucketedByMinute(t *testing.T) {
	const symbol = "BTC/USD"
	sma := ind("sma", "1min", `"time_period":1`)
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(sma, "gt", num(100)))
	h.warmUp(symbol, "1min", nil, true)

	// Three prices of minute 0, arriving over more than two minutes.
	h.feed(live(symbol, 50, 1_000, 0), live(symbol, 200, 61_000, 0), live(symbol, 150, 125_000, 0))
	h.wantFired()
	h.feed(live(symbol, 60, 126_000, 1))
	h.wantFired(fired{"sma", symbol, 126_000})
	h.wantValues(0, map[string]float64{label(t, sma): 150})
}

// correctionHarness is a live symbol with a 1min and a 5min series, both
// ready, that has seen one price per minute, 10 for minute 0 up to 15 for
// minute 5. Minutes 0 to 4 are closed, and so is the first 5min candle,
// whose close (14) is from minute 4.
type correctionHarness struct {
	*harness
	symbol    string
	one, five *series
}

const (
	smaOne  = `{"indicator":{"name":"sma","interval":"1min","time_period":1}}`
	smaFive = `{"indicator":{"name":"sma","interval":"5min","time_period":1}}`
)

func newCorrectionHarness(t *testing.T, rules map[string]string) *correctionHarness {
	t.Helper()
	const symbol = "BTC/USD"
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	// The series exist whatever the test's own rules read.
	h.rule0("u0", "series", []string{symbol}, anyOf(cmp(smaOne, "gt", num(1e9)), cmp(smaFive, "gt", num(1e9))))
	ids := make([]string, 0, len(rules))
	for id := range rules {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		h.rule0("u1", id, []string{symbol}, rules[id])
	}
	c := &correctionHarness{harness: h, symbol: symbol}
	c.one, c.five = h.engine.symbols[symbol].seriesFor("1min"), h.engine.symbols[symbol].seriesFor("5min")
	h.settle(func() {
		warm{symbol: symbol, interval: "1min", noData: true}.apply(h.engine)
		warm{symbol: symbol, interval: "5min", noData: true}.apply(h.engine)
	})
	for m := range 6 {
		c.submit(live(symbol, float64(10+m), ms(m, 1), m))
	}
	return c
}

// submit applies ticks and commits. It reports whether there was anything
// to commit.
func (c *correctionHarness) submit(ticks ...stream.Tick) (wrote bool) {
	c.t.Helper()
	c.settle(func() {
		if err := c.engine.submit(ticks); err != nil {
			c.t.Fatal(err)
		}
		wrote = !c.engine.pending.empty()
	})
	return wrote
}

// wantRings fails the test unless the two series hold these candles.
func (c *correctionHarness) wantRings(when string, one, five []string) {
	c.t.Helper()
	if got := ring(c.one); !slices.Equal(got, one) {
		c.t.Fatalf("%s: 1min candles = %v, want %v", when, got, one)
	}
	if got := ring(c.five); !slices.Equal(got, five) {
		c.t.Fatalf("%s: 5min candles = %v, want %v", when, got, five)
	}
}

// A price for a minute that is over corrects the closed candles it is the
// last price of: the 1min candle of its minute, and a longer candle only if
// no later minute of that candle has traded.
func TestCorrectionReplacesTheClose(t *testing.T) {
	c := newCorrectionHarness(t, nil)
	s := c.engine.symbols[c.symbol]
	c.wantRings("before", []string{"0:10", "1:11", "2:12", "3:13", "4:14"}, []string{"0:14"})

	// Minute 4 is the last minute of the 5min candle.
	c.submit(live(c.symbol, 99, ms(5, 10), 4))
	c.wantRings("minute 4 corrected", []string{"0:10", "1:11", "2:12", "3:13", "4:99"}, []string{"0:99"})

	// Minutes 2 and 3 are not: minute 4 traded after them.
	c.submit(live(c.symbol, 77, ms(5, 20), 2), live(c.symbol, 55, ms(5, 21), 3))
	c.wantRings("minutes 2 and 3 corrected", []string{"0:10", "1:11", "2:77", "3:55", "4:99"}, []string{"0:99"})

	// A second correction of the same minute counts again.
	c.submit(live(c.symbol, 98, ms(5, 30), 4))
	c.wantRings("minute 4 corrected again", []string{"0:10", "1:11", "2:77", "3:55", "4:98"}, []string{"0:98"})

	// A minute before the first candle, and one that no candle was built
	// for, correct nothing.
	c.submit(live(c.symbol, 17, ms(7, 1), 7))
	c.wantRings("minute 7", []string{"0:10", "1:11", "2:77", "3:55", "4:98", "5:15"}, []string{"0:98"})
	for _, m := range []int{-3, 6} {
		if c.submit(live(c.symbol, 1, ms(7, 10), m)) {
			t.Errorf("a correction for minute %d, which has no candle, left something to commit", m)
		}
	}
	c.wantRings("after corrections without a candle", []string{"0:10", "1:11", "2:77", "3:55", "4:98", "5:15"}, []string{"0:98"})

	// Minute 5 is in the 5min candle that is still being built, whose last
	// price is from minute 7: only the 1min candle changes.
	c.submit(live(c.symbol, 66, ms(7, 20), 5))
	c.wantRings("minute 5 corrected", []string{"0:10", "1:11", "2:77", "3:55", "4:98", "5:66"}, []string{"0:98"})
	if open, _ := c.five.builder.Open(); open.Close != 17 {
		t.Errorf("the 5min candle being built has close %v, want the last price 17", open.Close)
	}

	// None of it was a price.
	if s.cur.price != 17 || s.prev.price != 15 || !s.cur.time.Equal(at(ms(7, 1))) || !s.minute.Equal(at(ms(7, 0))) {
		t.Errorf("price %v after %v at %v in minute %v; want 17 after 15 at the tick of minute 7",
			s.cur.price, s.prev.price, s.cur.time, s.minute)
	}
}

// A correction moves the indicators and not the price. The rules that read
// the corrected candles are evaluated on it, with the indicators' values
// from before the correction as the previous ones, and fire once.
func TestCorrectionEvaluatesIndicatorRules(t *testing.T) {
	ema, rsi := ind("ema", "1min", `"time_period":3`), ind("rsi", "1min", `"time_period":2`)
	c := newCorrectionHarness(t, map[string]string{
		"one":   cmp(smaOne, "gt", num(50)),
		"five":  cmp(smaFive, "gt", num(50)),
		"cross": cmp(smaOne, "crosses_above", num(50)),
		"high":  price("gt", 50),
		// The price crossed 14.5 on the tick of minute 5, when the average
		// was 14. A correction that lifts the average is not that tick.
		"stale": all(price("crosses_above", 14.5), cmp(smaOne, "gt", num(50))),
		"ema":   cmp(ema, "gt", num(1e9)),
		"rsi":   cmp(rsi, "gt", num(1e9)),
	})
	s := c.engine.symbols[c.symbol]
	c.wantFired()

	// The close of minute 4 goes from 14 to 99. The rules were created in
	// the order of their names.
	c.submit(live(c.symbol, 99, ms(5, 10), 4))
	first := []fired{{"cross", c.symbol, ms(5, 10)}, {"five", c.symbol, ms(5, 10)}, {"one", c.symbol, ms(5, 10)}}
	c.wantFired(first...)
	c.wantValues(0, map[string]float64{label(t, smaOne): 99})
	c.wantValues(1, map[string]float64{label(t, smaFive): 99})
	if s.cur.price != 15 || s.prev.price != 14 {
		t.Errorf("price %v after %v, want the ticks' 15 after 14", s.cur.price, s.prev.price)
	}

	// The indicators are what fresh calculators make of the corrected closes.
	closes := []float64{10, 11, 12, 13, 99}
	for operand, want := range map[string]float64{
		ema: reference(t, "ema", map[string]any{"time_period": 3.0}, closes)[4][0],
		rsi: reference(t, "rsi", map[string]any{"time_period": 2.0}, closes)[4][0],
	} {
		if got, ok := (*currentView)(s).Value(parsedRef(t, operand)); !ok || got != want {
			t.Errorf("%s after the correction = %v (exists %t), want %v", label(t, operand), got, ok, want)
		}
	}

	// The same correction again changes nothing, so nothing is evaluated.
	if c.submit(live(c.symbol, 99, ms(5, 11), 4)) {
		t.Error("a correction that changed no candle left something to commit")
	}
	// Still above 50: no second alert; the crossing is over.
	c.submit(live(c.symbol, 98, ms(5, 12), 4))
	c.wantFired(first...)
	// Under 50 clears the rules, and above it again is a new firing.
	c.submit(live(c.symbol, 5, ms(5, 13), 4))
	c.wantFired(first...)
	c.submit(live(c.symbol, 97, ms(5, 14), 4))
	second := []fired{{"cross", c.symbol, ms(5, 14)}, {"five", c.symbol, ms(5, 14)}, {"one", c.symbol, ms(5, 14)}}
	c.wantFired(append(slices.Clone(first), second...)...)

	// A rule on the price alone is not evaluated on a correction: one that
	// is new stays new, and fires on the next price.
	c.rule0("u1", "new", []string{c.symbol}, price("gt", 0))
	c.submit(live(c.symbol, 96, ms(5, 15), 4))
	if b := c.engine.table["new"].bindings[0]; b.seen || b.active {
		t.Errorf("a new price rule after a correction: seen=%t active=%t, want untouched", b.seen, b.active)
	}
	c.submit(live(c.symbol, 16, ms(6, 1), 6))
	c.wantFired(append(append(slices.Clone(first), second...), fired{"new", c.symbol, ms(6, 1)})...)
}

// A candle that has left the ring cannot be corrected.
func TestCorrectionOutsideTheRing(t *testing.T) {
	c := newCorrectionHarness(t, nil)
	// Minutes 6 to 502: with minute 0 to 501 closed, the ring of 500 begins
	// at minute 2.
	ticks := make([]stream.Tick, 0, 500)
	for m := 6; m <= 502; m++ {
		ticks = append(ticks, live(c.symbol, 100, ms(m, 1), m))
	}
	c.submit(ticks...)
	if got := ring(c.one); len(got) != minRing || got[0] != "2:12" {
		t.Fatalf("the ring holds %d candles from %s, want %d from 2:12", len(got), got[0], minRing)
	}

	c.submit(live(c.symbol, 77, ms(502, 10), 1))
	if got := c.one.candles[1].close; got != 11 {
		t.Errorf("the candle of minute 1, outside the ring, has close %v, want it left at 11", got)
	}
	c.submit(live(c.symbol, 77, ms(502, 11), 2))
	if got := ring(c.one)[0]; got != "2:77" {
		t.Errorf("the oldest candle of the ring = %s, want it corrected to 2:77", got)
	}
}

// A corrected candle of a persistent symbol replaces the stored one, and the
// symbol's stored tick stays the last price.
func TestCorrectionIsStored(t *testing.T) {
	const symbol = "EVAL:A"
	h := newHarness(t)
	h.feed(minuteTicks(symbol, 0, []float64{10, 11, 12, 13, 14, 15})...)
	h.feed(stream.Tick{Symbol: symbol, Price: 99, Time: at(ms(5, 10)), Minute: at(ms(4, 0))})
	want := []string{
		"candle EVAL:A 1min +0s: close 10",
		"candle EVAL:A 1min +1m0s: close 11",
		"candle EVAL:A 1min +2m0s: close 12",
		"candle EVAL:A 1min +3m0s: close 13",
		"candle EVAL:A 1min +4m0s: close 99",
		"candle EVAL:A 5min +0s: close 99",
		"symbol EVAL:A: last 15 at +5m0s",
	}
	if got := h.state(); !slices.Equal(got, want) {
		t.Fatalf("state after the correction:\n got %v\nwant %v", got, want)
	}

	// After a restart the corrected close is what the indicators are built from.
	h = h.restart()
	h.rule("u1", "sma", []string{symbol}, cmp(smaOne, "gt", num(50)))
	h.feed(tk(symbol, 15, ms(5, 30)))
	h.wantFired(fired{"sma", symbol, ms(5, 30)})
	h.wantValues(0, map[string]float64{label(t, smaOne): 99})
}
