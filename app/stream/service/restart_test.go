package service

import (
	"fmt"
	"math/rand/v2"
	"slices"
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

// randomCuts picks one or two restarts, in script order, each between two
// steps or in the middle of a batch.
func randomCuts(rng *rand.Rand, steps []step) []cut {
	var cuts []cut
	for range 1 + rng.IntN(2) {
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
					cuts := randomCuts(rng, steps)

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
