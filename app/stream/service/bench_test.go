package service

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// benchEngine returns an engine without a running loop. The benchmarks call
// the loop's own tick path directly, so they measure the engine and not the
// hop through the queue.
func benchEngine(b *testing.B) *harness {
	b.Helper()
	return openHarness(b, b.TempDir(), newClock(), slog.DiscardHandler)
}

// settle runs fn and commits what it changed, so that the measured ticks
// start from a state in which nothing is waiting to be written.
func (h *harness) settle(fn func()) {
	h.t.Helper()
	fn()
	if err := h.engine.commit(context.Background()); err != nil {
		h.t.Fatalf("commit: %v", err)
	}
}

// benchConditions is a mix of what traders write: levels, crossings and
// combinations. With prices between 100 and 101 some of them are true and
// stay true, the others stay false: no tick changes any rule's state.
var benchConditions = []string{
	price("gt", 50),
	price("lt", 50),
	price("crosses_above", 200),
	price("crosses_below", 50),
	all(price("gt", 50), price("lt", 200)),
	anyOf(price("lt", 50), price("gt", 200)),
	all(price("crosses_above", 150), price("lt", 300)),
	anyOf(all(price("gt", 50), price("lt", 60)), price("gte", 100)),
}

// BenchmarkTick is one tick on a live symbol that 1,000 rules watch, none of
// which changes state: the steady state of a busy symbol.
func BenchmarkTick(b *testing.B) {
	const symbol = "EUR/USD"
	h := benchEngine(b)
	h.settle(func() {
		for i := range 1000 {
			h.rule0(fmt.Sprintf("u%d", i%100), fmt.Sprintf("r%04d", i), []string{symbol}, benchConditions[i%len(benchConditions)])
		}
		// Two ticks: every rule has been evaluated and has a previous tick.
		if err := h.engine.submit([]stream.Tick{tk(symbol, 100.5, 0), tk(symbol, 100.6, 1)}); err != nil {
			b.Fatal(err)
		}
	})

	ticks := make([]stream.Tick, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		ticks[0] = stream.Tick{Symbol: symbol, Price: 100 + float64(i%100)/100, Time: at(2 + i)}
		if err := h.engine.submit(ticks); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if !h.engine.pending.empty() {
		b.Fatalf("the ticks changed state: %d alerts, %d bindings to write",
			len(h.engine.pending.alerts), len(h.engine.pending.bindings))
	}
}

// BenchmarkTickManySymbols is the whole market: 2,000 live symbols with 5
// rules each, ticking in turn. A tick must cost the same as on an engine
// that knows a single symbol.
func BenchmarkTickManySymbols(b *testing.B) {
	const symbols, rulesPerSymbol = 2000, 5
	h := benchEngine(b)
	names := make([]string, symbols)
	h.settle(func() {
		warm := make([]stream.Tick, 0, 2*symbols)
		for s := range names {
			names[s] = fmt.Sprintf("SYM%04d/USD", s)
			for r := range rulesPerSymbol {
				n := s*rulesPerSymbol + r
				h.rule0(fmt.Sprintf("u%d", n%300), fmt.Sprintf("r%05d", n), []string{names[s]}, benchConditions[n%len(benchConditions)])
			}
			warm = append(warm, tk(names[s], 100.5, 0), tk(names[s], 100.6, 1))
		}
		if err := h.engine.submit(warm); err != nil {
			b.Fatal(err)
		}
	})

	ticks := make([]stream.Tick, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		ticks[0] = stream.Tick{Symbol: names[i%symbols], Price: 100 + float64(i%100)/100, Time: at(2 + i)}
		if err := h.engine.submit(ticks); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if !h.engine.pending.empty() {
		b.Fatalf("the ticks changed state: %d alerts, %d bindings to write",
			len(h.engine.pending.alerts), len(h.engine.pending.bindings))
	}
}

// BenchmarkTickIndicators is one tick on a live symbol that 1,000 rules
// watch, each of which reads the rsi of the 1min series, alone or next to
// the price. The tick closes no candle and changes no rule's state.
func BenchmarkTickIndicators(b *testing.B) {
	const symbol = "EUR/USD"
	rsi := ind("rsi", "1min")
	conditions := []string{
		cmp(rsi, "lt", num(101)),
		cmp(rsi, "gt", num(101)),
		cmp(rsi, "crosses_above", num(101)),
		all(cmp(rsi, "lt", num(101)), price("gt", 50)),
		anyOf(cmp(rsi, "gt", num(101)), price("lt", 50)),
		cmp(priceOperand, "gt", rsi),
	}
	h := benchEngine(b)
	h.settle(func() {
		for i := range 1000 {
			h.rule0(fmt.Sprintf("u%d", i%100), fmt.Sprintf("r%04d", i), []string{symbol}, conditions[i%len(conditions)])
		}
		warm{symbol: symbol, interval: "1min", bars: history(600, -1)}.apply(h.engine)
		// Two ticks: every rule has been evaluated and has a previous tick.
		if err := h.engine.submit([]stream.Tick{tk(symbol, 100.5, 0), tk(symbol, 100.6, 1)}); err != nil {
			b.Fatal(err)
		}
	})
	if n := h.alertCount(); n < 500 {
		b.Fatalf("%d rules fired while setting up, want the 500 that are true: the rsi has no value", n)
	}

	ticks := make([]stream.Tick, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		// All within the minute of the ticks before: an equal time is in order.
		ticks[0] = stream.Tick{Symbol: symbol, Price: 100 + float64(i%100)/100, Time: at(2)}
		if err := h.engine.submit(ticks); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if !h.engine.pending.empty() {
		b.Fatalf("the ticks changed state: %d alerts, %d bindings to write",
			len(h.engine.pending.alerts), len(h.engine.pending.bindings))
	}
}

// BenchmarkCandleClose is a tick that closes a 1min candle on a live symbol
// whose series feeds 50 indicators: every one of them moves a step, and the
// 50 rules that read them are evaluated.
func BenchmarkCandleClose(b *testing.B) {
	const symbol = "EUR/USD"
	h := benchEngine(b)
	h.settle(func() {
		names := []string{"sma", "ema", "rsi", "roc", "bbands"}
		for i := range 50 {
			operand := ind(names[i%len(names)], "1min", fmt.Sprintf(`"time_period":%d`, 5+i))
			if i%10 == 9 {
				operand = ind("macd", "1min", fmt.Sprintf(`"slow_period":%d`, 20+i))
			}
			// Never true, whatever the candles: closing them changes values only.
			h.rule0("u1", fmt.Sprintf("r%02d", i), []string{symbol}, cmp(operand, "gt", num(1e12)))
		}
		warm{symbol: symbol, interval: "1min", bars: history(600, -1)}.apply(h.engine)
		if err := h.engine.submit([]stream.Tick{tk(symbol, 100.5, 0), tk(symbol, 100.6, 1)}); err != nil {
			b.Fatal(err)
		}
	})
	if n := len(h.engine.symbols[symbol].seriesFor("1min").calcs); n != 50 {
		b.Fatalf("the series has %d indicators, want 50", n)
	}

	ticks := make([]stream.Tick, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		ticks[0] = stream.Tick{Symbol: symbol, Price: 100 + float64(i%100)/100, Time: at(ms(i+1, 0))}
		if err := h.engine.submit(ticks); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if !h.engine.pending.empty() {
		b.Fatalf("the ticks changed state: %d alerts, %d bindings to write",
			len(h.engine.pending.alerts), len(h.engine.pending.bindings))
	}
}
