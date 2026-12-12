package service

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// restartModes are the two ways an engine comes back: after an orderly
// shutdown, and after a kill -9, for which the old engine and its database
// handle are abandoned without stopping or closing anything.
var restartModes = []struct {
	name    string
	restart func(h *harness) *harness
}{
	{"orderly restart", (*harness).restart},
	{"kill -9", (*harness).crash},
}

// A rule that has fired does not fire again after a restart while its
// condition stays true, and fires again once it has been false.
func TestFiredRuleSurvivesRestart(t *testing.T) {
	for _, mode := range restartModes {
		for _, symbol := range []string{"EVAL:A", "EUR/USD"} {
			t.Run(mode.name+" "+symbol, func(t *testing.T) {
				h := newHarness(t)
				h.rule("u1", "r1", []string{symbol}, price("gt", 100))
				h.feed(tk(symbol, 99, 0), tk(symbol, 101, 100))
				h.wantFired(fired{"r1", symbol, 100})

				h = mode.restart(h)
				if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"r1"}) {
					t.Fatalf("rules after restart = %v, want [r1]", got)
				}
				h.feed(tk(symbol, 102, 200), tk(symbol, 103, 300))
				h.wantFired(fired{"r1", symbol, 100})

				// A second restart in a row changes nothing either.
				h = mode.restart(h)
				h.feed(tk(symbol, 104, 400))
				h.wantFired(fired{"r1", symbol, 100})

				h.feed(tk(symbol, 99, 500), tk(symbol, 101, 600), tk(symbol, 102, 700))
				h.wantFired(fired{"r1", symbol, 100}, fired{"r1", symbol, 600})

				// The second firing has its own ID, derived from the stored counter.
				rows := h.alertRows()
				if rows[0].ID != alertID("r1", symbol, 1) || rows[1].ID != alertID("r1", symbol, 2) {
					t.Errorf("alert IDs = %s, %s, want those of firings 1 and 2", rows[0].ID, rows[1].ID)
				}

				// A cleared bit survives as well: false before the restart,
				// true after it is a new firing.
				h.feed(tk(symbol, 99, 800))
				h = mode.restart(h)
				h.feed(tk(symbol, 101, 900))
				h.wantFired(fired{"r1", symbol, 100}, fired{"r1", symbol, 600}, fired{"r1", symbol, 900})
			})
		}
	}
}

// The last tick of an EVAL: symbol is stored, so a crossing whose two ticks
// lie on either side of a restart is seen, once.
func TestCrossingSpansRestart(t *testing.T) {
	for _, mode := range restartModes {
		t.Run(mode.name, func(t *testing.T) {
			h := newHarness(t)
			h.rule("u1", "up", []string{"EVAL:A"}, price("crosses_above", 100))
			h.rule("u1", "down", []string{"EVAL:A"}, price("crosses_below", 100))
			h.feed(tk("EVAL:A", 98, 0), tk("EVAL:A", 99, 100))
			h.wantFired()

			h = mode.restart(h)
			h.feed(tk("EVAL:A", 101, 200))
			h.wantFired(fired{"up", "EVAL:A", 200})

			h = mode.restart(h)
			h.feed(tk("EVAL:A", 102, 300))
			h.wantFired(fired{"up", "EVAL:A", 200})

			h = mode.restart(h)
			h.feed(tk("EVAL:A", 99, 400))
			h.wantFired(fired{"up", "EVAL:A", 200}, fired{"down", "EVAL:A", 400})

			// The stored tick also keeps the order check alive across a restart.
			h = mode.restart(h)
			if _, err := h.engine.Submit(t.Context(), []stream.Tick{tk("EVAL:A", 101, 399)}); err == nil {
				t.Error("a tick before the last one of the previous run was accepted")
			}
			h.feed(tk("EVAL:A", 101, 400))
			h.wantFired(fired{"up", "EVAL:A", 200}, fired{"down", "EVAL:A", 400}, fired{"up", "EVAL:A", 400})
		})
	}
}

// A rule that had not been evaluated before the restart is still new after
// it: the symbol's stored tick is from before the rule's first evaluation,
// so the rule's first tick cannot fire a crossing.
func TestUnevaluatedRuleStaysNewAcrossRestart(t *testing.T) {
	for _, mode := range restartModes {
		t.Run(mode.name, func(t *testing.T) {
			h := newHarness(t)
			h.feed(tk("EVAL:A", 99, 0))
			h.rule("u1", "up", []string{"EVAL:A"}, price("crosses_above", 100))

			h = mode.restart(h)
			h.feed(tk("EVAL:A", 101, 100))
			h.wantFired()
			h.feed(tk("EVAL:A", 99, 200), tk("EVAL:A", 101, 300))
			h.wantFired(fired{"up", "EVAL:A", 300})
		})
	}
}

// step is one thing a script does to an engine.
type step struct {
	create *scriptRule
	delete *scriptRule
	ticks  []stream.Tick
}

type scriptRule struct {
	user, id string
	symbols  []string
	cond     string
}

// cut is a restart inside a script: before step, or, when ticks is not 0,
// after the first ticks ticks of that step's batch.
type cut struct {
	step, ticks int
	crash       bool
}

var scriptOps = []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"}

// randomCondition builds a level, a crossing or a nested all/any. Prices and
// levels come from one small grid, so equality and crossings are common.
func randomCondition(rng *rand.Rand, depth int) string {
	if depth == 0 || rng.IntN(2) == 0 {
		return price(scriptOps[rng.IntN(len(scriptOps))], float64(99+rng.IntN(3)))
	}
	children := make([]string, 2+rng.IntN(2))
	for i := range children {
		children[i] = randomCondition(rng, depth-1)
	}
	if rng.IntN(2) == 0 {
		return all(children...)
	}
	return anyOf(children...)
}

// randomScript builds a script of rule creations, deletions and tick batches
// over three EVAL: symbols. name goes into its rule IDs and symbols, so that
// scripts played on one database do not meet.
func randomScript(rng *rand.Rand, name string) []step {
	symbols := []string{"EVAL:" + name + ":A", "EVAL:" + name + ":B", "EVAL:" + name + ":C"}
	var (
		steps []step
		rules []*scriptRule // the rules that exist
		next  int
		clock = map[string]int{}
	)
	create := func() {
		next++
		on := slices.Clone(symbols)
		rng.Shuffle(len(on), func(i, j int) { on[i], on[j] = on[j], on[i] })
		r := &scriptRule{
			user:    fmt.Sprintf("u%d", rng.IntN(3)),
			id:      fmt.Sprintf("s%s-r%02d", name, next),
			symbols: on[:1+rng.IntN(len(on))],
			cond:    randomCondition(rng, 2),
		}
		rules = append(rules, r)
		steps = append(steps, step{create: r})
	}
	for range 1 + rng.IntN(3) {
		create()
	}
	for range 5 + rng.IntN(6) {
		switch n := rng.IntN(10); {
		case n < 7:
			ticks := make([]stream.Tick, 1+rng.IntN(12))
			for i := range ticks {
				symbol := symbols[rng.IntN(len(symbols))]
				// Sometimes the same timestamp as the tick before.
				clock[symbol] += 100 * rng.IntN(3)
				ticks[i] = tk(symbol, 97+float64(rng.IntN(13))/2, clock[symbol])
			}
			steps = append(steps, step{ticks: ticks})
		case n < 9 || len(rules) == 0:
			create()
		default:
			i := rng.IntN(len(rules))
			steps = append(steps, step{delete: rules[i]})
			rules = slices.Delete(rules, i, i+1)
		}
	}
	return steps
}

// randomCuts picks n restarts, in script order, each between two steps or in
// the middle of a batch. Two that fall on the same place are one.
func randomCuts(rng *rand.Rand, steps []step, n int) []cut {
	var cuts []cut
	for range n {
		c := cut{step: 1 + rng.IntN(len(steps)-1), crash: rng.IntN(2) == 0}
		if n := len(steps[c.step].ticks); n > 1 {
			c.ticks = rng.IntN(n)
		}
		cuts = append(cuts, c)
	}
	slices.SortFunc(cuts, func(a, b cut) int {
		if a.step != b.step {
			return a.step - b.step
		}
		return a.ticks - b.ticks
	})
	return slices.CompactFunc(cuts, func(a, b cut) bool { return a.step == b.step && a.ticks == b.ticks })
}

// play runs the script on h, restarting at every cut. It returns the engine
// that is running at the end and how many alerts existed at the last restart.
func play(h *harness, steps []step, cuts []cut) (running *harness, alertsAtLastCut int) {
	h.t.Helper()
	for i, s := range steps {
		// A cut inside a batch splits it in two submissions with the restart
		// between them.
		done := 0
		for len(cuts) > 0 && cuts[0].step == i {
			c := cuts[0]
			cuts = cuts[1:]
			if c.ticks > done {
				h.feed(s.ticks[done:c.ticks]...)
				done = c.ticks
			}
			alertsAtLastCut = h.alertCount()
			if c.crash {
				h = h.crash()
			} else {
				h = h.restart()
			}
		}
		switch {
		case s.create != nil:
			h.rule(s.create.user, s.create.id, s.create.symbols, s.create.cond)
		case s.delete != nil:
			if !h.delete(s.delete.user, s.delete.id) {
				h.t.Fatalf("step %d: rule %s not found", i, s.delete.id)
			}
		default:
			h.feed(s.ticks[done:]...)
		}
	}
	return h, alertsAtLastCut
}

// TestRestartDifferential plays random scripts twice: on one engine without
// interruption and on another with restarts at random points, also in the
// middle of a batch. A restart must be invisible: the same alerts with the
// same IDs in the same order, and the same stored state.
//
// The scripts of a shard share its two databases, because a commit and an
// open cost far more than the engine's own work; each script has its own
// rules and symbols.
func TestRestartDifferential(t *testing.T) {
	const shards, perShard = 8, 25
	var alerts, afterRestart, midBatch atomic.Int64

	t.Run("shards", func(t *testing.T) {
		for shard := range shards {
			t.Run(fmt.Sprintf("%d", shard), func(t *testing.T) {
				t.Parallel()
				control, subject := newHarness(t), newHarness(t)
				compared := 0 // alerts of earlier scripts, already found equal
				for n := range perShard {
					script := shard*perShard + n
					// A script depends only on its number, not on how the
					// parallel shards are scheduled.
					rng := rand.New(rand.NewPCG(20261212, uint64(script)))
					steps := randomScript(rng, fmt.Sprintf("%03d", script))
					cuts := randomCuts(rng, steps, 1+rng.IntN(2))

					control, _ = play(control, steps, nil)
					var atLastCut int
					subject, atLastCut = play(subject, steps, cuts)

					want, got := control.alertRowsAfter(compared), subject.alertRowsAfter(compared)
					if !slices.Equal(got, want) {
						t.Fatalf("script %d, restarts at %+v: alerts\n got %v\nwant %v", script, cuts, got, want)
					}
					if got, want := subject.state(), control.state(); !slices.Equal(got, want) {
						t.Fatalf("script %d, restarts at %+v: state\n got %v\nwant %v", script, cuts, got, want)
					}

					alerts.Add(int64(len(want)))
					afterRestart.Add(int64(compared + len(want) - atLastCut))
					for _, c := range cuts {
						if c.ticks > 0 {
							midBatch.Add(1)
						}
					}
					compared += len(want)
				}
			})
		}
	})

	// The comparison means something only if the scripts fire often, also
	// after their restarts, and if restarts do fall inside batches.
	scripts := int64(shards * perShard)
	t.Logf("%d scripts: %d alerts, %d of them after the script's last restart, %d restarts inside a batch",
		scripts, alerts.Load(), afterRestart.Load(), midBatch.Load())
	if alerts.Load() < 5*scripts || afterRestart.Load() < scripts || midBatch.Load() < scripts/4 {
		t.Errorf("the scripts exercise too little: %d alerts, %d after a restart, %d restarts inside a batch",
			alerts.Load(), afterRestart.Load(), midBatch.Load())
	}
}

// scriptIntervals are the candle sizes of the indicator scripts: the two
// that close often enough for a few simulated hours to move every indicator.
var scriptIntervals = []string{"1min", "5min"}

// randomIndicatorCondition builds a condition on one of the six stream
// indicators, with short periods and levels near where the values are, so
// that the rules fire and clear many times in a few hours of candles.
func randomIndicatorCondition(rng *rand.Rand) string {
	interval := scriptIntervals[rng.IntN(len(scriptIntervals))]
	period := func(from, to int) string {
		return fmt.Sprintf(`"time_period":%d`, from+rng.IntN(to-from+1))
	}
	side := func(ops ...string) string { return ops[rng.IntN(len(ops))] }
	switch rng.IntN(8) {
	case 0:
		return cmp(ind("rsi", interval, period(2, 6)), side("lt", "gt", "crosses_above", "crosses_below"), num(float64(35+5*rng.IntN(7))))
	case 1:
		return cmp(priceOperand, side("crosses_above", "crosses_below", "gt", "lt"), ind("sma", interval, period(1, 8)))
	case 2:
		return cmp(ind("ema", interval, period(2, 4)), side("crosses_above", "crosses_below", "gt"), ind("ema", interval, period(5, 9)))
	case 3:
		macd := []string{fmt.Sprintf(`"fast_period":%d`, 2+rng.IntN(3)), fmt.Sprintf(`"slow_period":%d`, 5+rng.IntN(4)),
			fmt.Sprintf(`"signal_period":%d`, 2+rng.IntN(3)), fmt.Sprintf(`"output":%q`, side("macd", "macd_signal", "macd_hist"))}
		return cmp(ind("macd", interval, macd...), side("gt", "lt", "crosses_above", "crosses_below"), num(0))
	case 4:
		band := fmt.Sprintf(`"output":%q`, side("upper_band", "middle_band", "lower_band"))
		return cmp(priceOperand, side("gt", "lt", "crosses_above", "crosses_below"), ind("bbands", interval, period(3, 6), `"sd":1`, band))
	case 5:
		return cmp(ind("roc", interval, period(1, 5)), side("gt", "lt"), num(float64(rng.IntN(5)-2)/4))
	case 6:
		return all(randomIndicatorCondition(rng), randomCondition(rng, 1))
	default:
		return anyOf(randomIndicatorCondition(rng), randomIndicatorCondition(rng))
	}
}

// randomIndicatorScript builds a script that runs over a few simulated
// hours on two EVAL: symbols: rules on indicators and on the price come and
// go while the ticks, in batches, close hundreds of candles.
func randomIndicatorScript(rng *rand.Rand, name string) []step {
	symbols := []string{"EVAL:" + name + ":A", "EVAL:" + name + ":B"}
	var (
		steps []step
		rules []*scriptRule
		next  int
		clock = map[string]int{}
		last  = map[string]float64{symbols[0]: 100, symbols[1]: 100}
	)
	create := func() {
		next++
		on := slices.Clone(symbols)
		rng.Shuffle(len(on), func(i, j int) { on[i], on[j] = on[j], on[i] })
		cond := randomIndicatorCondition(rng)
		if rng.IntN(5) == 0 {
			cond = randomCondition(rng, 1)
		}
		r := &scriptRule{
			user:    fmt.Sprintf("u%d", rng.IntN(3)),
			id:      fmt.Sprintf("i%s-r%02d", name, next),
			symbols: on[:1+rng.IntN(len(on))],
			cond:    cond,
		}
		rules = append(rules, r)
		steps = append(steps, step{create: r})
	}
	for range 4 + rng.IntN(3) {
		create()
	}
	for range 24 + rng.IntN(8) {
		switch n := rng.IntN(10); {
		case n < 7:
			ticks := make([]stream.Tick, 4+rng.IntN(16))
			for i := range ticks {
				symbol := symbols[rng.IntN(len(symbols))]
				// From ticks within a second to gaps of several minutes.
				clock[symbol] += []int{0, 400, 5_000, 20_000, 45_000, 70_000, 130_000, 400_000}[rng.IntN(8)]
				// A walk on a grid around the levels of the price rules.
				last[symbol] = min(103, max(97, last[symbol]+float64(rng.IntN(7)-3)/4))
				ticks[i] = tk(symbol, last[symbol], clock[symbol])
			}
			steps = append(steps, step{ticks: ticks})
		case n < 9 || len(rules) == 0:
			create()
		default:
			i := rng.IntN(len(rules))
			steps = append(steps, step{delete: rules[i]})
			rules = slices.Delete(rules, i, i+1)
		}
	}
	return steps
}

// TestRestartDifferentialIndicators is TestRestartDifferential for rules on
// indicators: scripts that close hundreds of candles on two intervals, with
// rules on all six indicators, are played without interruption and with
// restarts at random points. The alerts must be the same down to the values
// they report, and so must the stored state, candles included: the series
// are far shorter than their rings, so the indicators a restart rebuilds
// from the stored candles are exactly the ones the running engine had.
func TestRestartDifferentialIndicators(t *testing.T) {
	const shards, perShard = 4, 5
	var alerts, afterRestart, withIndicator, candles atomic.Int64

	t.Run("shards", func(t *testing.T) {
		for shard := range shards {
			t.Run(fmt.Sprintf("%d", shard), func(t *testing.T) {
				t.Parallel()
				control, subject := newHarness(t), newHarness(t)
				compared := 0
				for n := range perShard {
					script := shard*perShard + n
					rng := rand.New(rand.NewPCG(20261212, 1000+uint64(script)))
					steps := randomIndicatorScript(rng, fmt.Sprintf("%03d", script))
					cuts := randomCuts(rng, steps, 2+rng.IntN(3))

					control, _ = play(control, steps, nil)
					var atLastCut int
					subject, atLastCut = play(subject, steps, cuts)

					want, got := control.alertRowsAfter(compared), subject.alertRowsAfter(compared)
					if !slices.Equal(got, want) {
						for i := range min(len(got), len(want)) {
							if got[i] != want[i] {
								t.Fatalf("script %d, restarts at %+v: alert %d\n got %+v\nwant %+v", script, cuts, i, got[i], want[i])
							}
						}
						t.Fatalf("script %d, restarts at %+v: %d alerts, want %d", script, cuts, len(got), len(want))
					}
					state := control.state()
					if got := subject.state(); !slices.Equal(got, state) {
						t.Fatalf("script %d, restarts at %+v: state\n got %v\nwant %v", script, cuts, got, state)
					}

					alerts.Add(int64(len(want)))
					afterRestart.Add(int64(compared + len(want) - atLastCut))
					for _, a := range want {
						if strings.Contains(a.Values, "min") {
							withIndicator.Add(1)
						}
					}
					compared += len(want)
					if n == perShard-1 {
						for _, line := range state {
							if strings.HasPrefix(line, "candle ") {
								candles.Add(1)
							}
						}
					}
				}
			})
		}
	})

	scripts := int64(shards * perShard)
	t.Logf("%d scripts: %d alerts, %d of them with an indicator value, %d after the script's last restart; %d candles stored",
		scripts, alerts.Load(), withIndicator.Load(), afterRestart.Load(), candles.Load())
	if alerts.Load() < 20*scripts || withIndicator.Load() < 10*scripts || afterRestart.Load() < 3*scripts || candles.Load() < 100*scripts {
		t.Errorf("the scripts exercise too little: %d alerts, %d with an indicator value, %d after a restart, %d candles",
			alerts.Load(), withIndicator.Load(), afterRestart.Load(), candles.Load())
	}
}

// The candles a batch closes are stored in the transaction that stores the
// batch's alerts: after a kill -9 the database has both or neither.
func TestCandlesCommitWithTheirAlerts(t *testing.T) {
	const symbol = "EVAL:A"
	h := newHarness(t)
	h.rule("u1", "sma", []string{symbol}, cmp(smaOne, "gt", num(10.5)))
	h.feed(tk(symbol, 10, ms(0, 0)), tk(symbol, 11, ms(1, 0)))
	// This batch closes minutes 1 and 2 and fires on the first of them.
	h.feed(tk(symbol, 12, ms(2, 0)), tk(symbol, 5, ms(3, 0)))
	committed := []string{
		"candle EVAL:A 1min +0s: close 10",
		"candle EVAL:A 1min +1m0s: close 11",
		"candle EVAL:A 1min +2m0s: close 12",
		"rule sma on EVAL:A: active=true seen=true fires=1",
		"symbol EVAL:A: last 5 at +3m0s",
	}

	h = h.crash()
	h.wantFired(fired{"sma", symbol, ms(2, 0)})
	if got := h.state(); !slices.Equal(got, committed) {
		t.Fatalf("state after the kill:\n got %v\nwant %v", got, committed)
	}

	// The next batch is applied in memory and killed before its commit: it
	// closes three 1min candles and the first 5min one, clears the rule and
	// fires it again.
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	batch := []stream.Tick{tk(symbol, 5, ms(4, 0)), tk(symbol, 20, ms(5, 0)), tk(symbol, 20, ms(6, 0))}
	if err := h.engine.submit(batch); err != nil {
		t.Fatal(err)
	}
	if w := &h.engine.pending; len(w.alerts) != 1 || len(w.candles) != 4 {
		t.Fatalf("the batch left %d alerts and %d candles to commit, want 1 and 4", len(w.alerts), len(w.candles))
	}
	h = h.crash()
	h.wantFired(fired{"sma", symbol, ms(2, 0)})
	if got := h.state(); !slices.Equal(got, committed) {
		t.Fatalf("state after the kill before the commit:\n got %v\nwant %v", got, committed)
	}

	// The batch comes again, as the sender's retry would, and is applied once.
	h.feed(batch...)
	h.wantFired(fired{"sma", symbol, ms(2, 0)}, fired{"sma", symbol, ms(6, 0)})
	h.wantValues(1, map[string]float64{label(t, smaOne): 20})
}
