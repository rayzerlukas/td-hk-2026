package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
)

// Several goroutines feed their own symbol while others create and delete
// rules on the same symbols. The rules that exist throughout must produce
// exactly the alerts of a quiet, sequential run.
func TestConcurrentSubmitAndRuleChanges(t *testing.T) {
	symbols := []string{"EVAL:A", "EVAL:B", "EVAL:C", "EVAL:D"}
	stable := func(h *harness) {
		h.rule("u1", "cross", symbols, price("crosses_above", 100))
		h.rule("u2", "band", symbols[:2], all(price("gt", 100), price("lt", 102)))
		h.rule("u3", "either", symbols[2:], anyOf(price("crosses_below", 99), price("gte", 102)))
	}
	// One fixed sequence of batches per symbol.
	batches := map[string][][]stream.Tick{}
	for i, symbol := range symbols {
		rng := rand.New(rand.NewPCG(7, uint64(i)))
		ms := 0
		for range 60 {
			batch := make([]stream.Tick, 1+rng.IntN(6))
			for j := range batch {
				ms += 100 * rng.IntN(3)
				batch[j] = tk(symbol, 97+float64(rng.IntN(13))/2, ms)
			}
			batches[symbol] = append(batches[symbol], batch)
		}
	}

	h := newHarness(t)
	stable(h)
	var (
		feeders, churners sync.WaitGroup
		done              = make(chan struct{})
	)
	for _, symbol := range symbols {
		feeders.Add(1)
		go func() {
			defer feeders.Done()
			for _, batch := range batches[symbol] {
				if n, err := h.engine.Submit(context.Background(), batch); err != nil || n != len(batch) {
					t.Errorf("Submit %s: accepted %d of %d, error %v", symbol, n, len(batch), err)
					return
				}
			}
		}()
	}
	for g := range 3 {
		churners.Add(1)
		go func() {
			defer churners.Done()
			rng := rand.New(rand.NewPCG(11, uint64(g)))
			for i := 0; ; i++ {
				select {
				case <-done:
					return
				default:
				}
				id := fmt.Sprintf("churn-%d-%d", g, i)
				on := []string{symbols[rng.IntN(len(symbols))], symbols[rng.IntN(len(symbols))]}
				if on[0] == on[1] {
					on = on[:1]
				}
				if err := h.create("churner", id, on, randomCondition(rng, 1)); err != nil {
					t.Errorf("Create %s: %v", id, err)
					return
				}
				if found, err := h.engine.Delete(context.Background(), "u1", id); err != nil || found {
					t.Errorf("Delete %s by another user: found %t, error %v", id, found, err)
					return
				}
				if found, err := h.engine.Delete(context.Background(), "churner", id); err != nil || !found {
					t.Errorf("Delete %s: found %t, error %v", id, found, err)
					return
				}
			}
		}()
	}
	feeders.Wait()
	close(done)
	churners.Wait()

	control := newHarness(t)
	stable(control)
	for _, symbol := range symbols {
		for _, batch := range batches[symbol] {
			control.feed(batch...)
		}
	}

	// Symbols interleave differently in the two runs; within a symbol the
	// order is fixed.
	perSymbol := func(h *harness) map[string][]alertRow {
		out := map[string][]alertRow{}
		for _, a := range h.alertRows() {
			if !strings.HasPrefix(a.Rule, "churn-") {
				out[a.Symbol] = append(out[a.Symbol], a)
			}
		}
		return out
	}
	got, want := perSymbol(h), perSymbol(control)
	total := 0
	for _, symbol := range symbols {
		if !slices.Equal(got[symbol], want[symbol]) {
			t.Errorf("%s alerts of the stable rules:\n got %v\nwant %v", symbol, got[symbol], want[symbol])
		}
		total += len(want[symbol])
	}
	if total < 50 {
		t.Errorf("the sequences fired only %d alerts; the comparison shows little", total)
	}
	// Every churn rule is deleted, so only the stable rules have state left,
	// and it is the state of the quiet run.
	if got, want := h.state(), control.state(); !slices.Equal(got, want) {
		t.Errorf("state:\n got %v\nwant %v", got, want)
	}
	if got := h.ruleIDs("churner"); len(got) != 0 {
		t.Errorf("churn rules left behind: %v", got)
	}
}

// When the queue is full, Submit waits for room instead of dropping the
// batch, and gives up when its context ends.
func TestSubmitBlocksOnFullQueue(t *testing.T) {
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "r1", []string{"EVAL:A"}, price("gt", 0))
	for range queueSize {
		h.engine.queue <- envelope{msg: tickBatch{tk("EVAL:A", 1, 0)}, reply: make(chan reply, 1)}
	}
	goroutines := runtime.NumGoroutine()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	started := time.Now()
	accepted, err := h.engine.Submit(ctx, []stream.Tick{tk("EVAL:A", 2, 100)})
	if !errors.Is(err, context.DeadlineExceeded) || accepted != 0 {
		t.Fatalf("Submit on a full queue = %d, %v, want 0 and the deadline error", accepted, err)
	}
	if waited := time.Since(started); waited < 30*time.Millisecond {
		t.Errorf("Submit returned after %v, before its deadline", waited)
	}
	if n := len(h.engine.queue); n != queueSize {
		t.Errorf("queue holds %d messages, want %d: the refused batch must not be in it", n, queueSize)
	}
	// Fewer is fine: goroutines of earlier tests may still be ending.
	if n := runtime.NumGoroutine(); n > goroutines {
		t.Errorf("goroutines: %d before Submit, %d after", goroutines, n)
	}

	// A context that has already ended never enqueues.
	if _, err := h.engine.Submit(ctx, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Submit with an ended context = %v, want the deadline error", err)
	}

	// Once the loop runs, the queue drains in order and Submit gets through.
	h.start()
	h.feed(tk("EVAL:A", 3, 200))
	h.wantFired(fired{"r1", "EVAL:A", 0})
}

// A sender that gave up while its batch was queued does not hold up the loop
// when the answer comes.
func TestAbandonedSubmitDoesNotBlockTheLoop(t *testing.T) {
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.rule0("u1", "r1", []string{"EVAL:A"}, price("gt", 0))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if _, err := h.engine.Submit(ctx, []stream.Tick{tk("EVAL:A", 1, 0)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Submit without a running loop = %v, want the deadline error", err)
	}
	if err := h.engine.Create(ctx, rule.Rule{ID: "late"}, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Create with an ended context = %v, want the deadline error", err)
	}

	h.start()
	h.feed(tk("EVAL:A", 2, 100))
	// The abandoned batch was in the queue, so it was applied, in its place.
	h.wantFired(fired{"r1", "EVAL:A", 0})
}

// rule0 puts a rule into an engine whose loop is not running.
func (h *harness) rule0(user, id string, symbols []string, cond string) {
	h.t.Helper()
	r, c := parseRule(h.t, user, id, symbols, cond)
	if rep := (createRule{rule: r, cond: c}).apply(h.engine); rep.err != nil {
		h.t.Fatalf("create %s: %v", id, rep.err)
	}
	if err := h.engine.commit(context.Background()); err != nil {
		h.t.Fatalf("commit: %v", err)
	}
}

// Messages that wait together are handled in order and committed together:
// a rule deleted in the group cannot fire for a later tick of the group, and
// a rule created in it fires for one.
func TestOneGroup(t *testing.T) {
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	r1, c1 := parseRule(t, "u1", "r1", []string{"EVAL:A"}, price("gt", 0))
	r2, c2 := parseRule(t, "u1", "r2", []string{"EVAL:A"}, price("gt", 0))
	r3, c3 := parseRule(t, "u1", "r3", []string{"EVAL:A", "EUR/USD"}, price("gt", 0))
	messages := []message{
		createRule{rule: r1, cond: c1},
		tickBatch{tk("EVAL:A", 1, 0)},                          // r1 fires
		tickBatch{tk("EVAL:A", 2, 50), tk("EVAL:A", 1, 49)},    // refused
		deleteRule{userID: "u1", ruleID: "r1"},                 // with its state still unwritten
		tickBatch{tk("EVAL:A", 2, 100)},                        // nothing to fire
		createRule{rule: r2, cond: c2},                         //
		createRule{rule: r2, cond: c2},                         // refused: the ID is taken
		tickBatch{tk("EVAL:A", 3, 200), tk("EVAL:A", 4, 300)},  // r2 fires
		createRule{rule: r3, cond: c3},                         //
		tickBatch{tk("EUR/USD", 5, 0)},                         // r3 fires on one of its symbols
		deleteRule{userID: "u2", ruleID: "r2"},                 // not the owner
		deleteRule{userID: "u1", ruleID: "r3"},                 // created and deleted in the group
		tickBatch{tk("EUR/USD", 6, 100), tk("EVAL:A", 5, 400)}, // r3 is gone
	}
	envelopes := make([]envelope, len(messages))
	for i, m := range messages {
		envelopes[i] = envelope{msg: m, reply: make(chan reply, 1)}
		h.engine.queue <- envelopes[i]
	}
	h.start()

	type outcome struct {
		accepted int
		found    bool
		failed   bool
	}
	want := []outcome{
		{}, {accepted: 1}, {failed: true}, {found: true}, {accepted: 1}, {}, {failed: true},
		{accepted: 2}, {}, {accepted: 1}, {}, {found: true}, {accepted: 2},
	}
	for i, env := range envelopes {
		r := <-env.reply
		if got := (outcome{r.accepted, r.found, r.err != nil}); got != want[i] {
			t.Errorf("message %d: got %+v (error %v), want %+v", i, got, r.err, want[i])
		}
	}

	h.wantFired(fired{"r1", "EVAL:A", 0}, fired{"r2", "EVAL:A", 200}, fired{"r3", "EUR/USD", 0})
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"r2"}) {
		t.Errorf("stored rules = %v, want [r2]", got)
	}
	wantState := []string{
		"rule r2 on EVAL:A: active=true seen=true fires=1",
		"symbol EVAL:A: last 5 at +400ms",
	}
	if got := h.state(); !slices.Equal(got, wantState) {
		t.Errorf("state:\n got %v\nwant %v", got, wantState)
	}
}

// A tick that changes no rule's state on a live symbol writes nothing.
func TestUnchangedTickDoesNotCommit(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EUR/USD"}, price("gt", 100))
	h.feed(tk("EUR/USD", 101, 0))
	h.wantFired(fired{"r1", "EUR/USD", 0})

	// data_version of a connection changes when another connection commits.
	conn, err := h.db.Reader().Conn(context.Background())
	if err != nil {
		t.Fatalf("reader connection: %v", err)
	}
	defer func() { _ = conn.Close() }()
	version := func() int {
		var v int
		if err := conn.QueryRowContext(context.Background(), "PRAGMA data_version").Scan(&v); err != nil {
			t.Fatalf("data_version: %v", err)
		}
		return v
	}

	before := version()
	for i := range 100 {
		h.feed(tk("EUR/USD", 102+float64(i), 100+i), tk("GBP/USD", 1, i))
	}
	if after := version(); after != before {
		t.Errorf("ticks that changed nothing were committed: data_version %d → %d", before, after)
	}
	h.feed(tk("EUR/USD", 99, 1000))
	if after := version(); after == before {
		t.Error("a tick that cleared the rule was not committed")
	}
}

// A stored rule that no longer parses is skipped with an error in the log;
// the other rules run, and its owner can still delete it.
func TestLoadSkipsRuleThatDoesNotParse(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "good", []string{"EVAL:A"}, price("gt", 0))
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v", err)
	}
	broken := rule.Rule{
		ID: "broken", UserID: "u1", Symbols: []string{"EVAL:A"},
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"no_such_op","right":{"value":1}}`),
		CreatedAt: base,
	}
	err := h.db.Update(context.Background(), func(tx *sql.Tx) error {
		return h.rules.Insert(context.Background(), tx, broken)
	})
	if err != nil {
		t.Fatalf("insert broken rule: %v", err)
	}
	if err := h.db.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}

	var logged bytes.Buffer
	h = openHarness(t, h.dir, h.clock, slog.NewTextHandler(&logged, nil))
	h.start()
	if !strings.Contains(logged.String(), "level=ERROR") || !strings.Contains(logged.String(), "rule_id=broken") {
		t.Errorf("log = %q, want an error naming the rule", logged.String())
	}
	h.feed(tk("EVAL:A", 1, 0))
	h.wantFired(fired{"good", "EVAL:A", 0})

	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"good", "broken"}) {
		t.Fatalf("stored rules = %v, want [good broken]", got)
	}
	if !h.delete("u1", "broken") {
		t.Error("Delete of the broken rule returned found = false")
	}
	if got := h.ruleIDs("u1"); !slices.Equal(got, []string{"good"}) {
		t.Errorf("stored rules after delete = %v, want [good]", got)
	}
}

// A rule ID can exist once.
func TestCreateRefusesDuplicateID(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EVAL:A"}, price("gt", 0))
	if err := h.create("u2", "r1", []string{"EVAL:A"}, price("gt", 0)); err == nil {
		t.Fatal("Create with a taken rule ID returned nil")
	}
	// The refusal did not disturb the engine.
	h.feed(tk("EVAL:A", 1, 0))
	h.wantFired(fired{"r1", "EVAL:A", 0})
}

// After the loop has ended every call fails with ErrStopped instead of
// waiting forever.
func TestStoppedEngine(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EVAL:A"}, price("gt", 0))
	if err := h.stop(); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if _, err := h.engine.Submit(context.Background(), []stream.Tick{tk("EVAL:A", 1, 0)}); !errors.Is(err, ErrStopped) {
		t.Errorf("Submit after stop = %v, want ErrStopped", err)
	}
	if err := h.create("u1", "r2", []string{"EVAL:A"}, price("gt", 0)); !errors.Is(err, ErrStopped) {
		t.Errorf("Create after stop = %v, want ErrStopped", err)
	}
	if _, err := h.engine.Delete(context.Background(), "u1", "r1"); !errors.Is(err, ErrStopped) {
		t.Errorf("Delete after stop = %v, want ErrStopped", err)
	}
	h.wantFired()
}

// When a commit fails the waiting caller gets the error and the loop ends
// with it: memory is ahead of the database and must not be used any more.
func TestCommitFailureStopsTheEngine(t *testing.T) {
	h := newHarness(t)
	h.rule("u1", "r1", []string{"EVAL:A"}, price("gt", 0))
	if err := h.db.Close(); err != nil {
		t.Fatalf("close storage: %v", err)
	}

	_, err := h.engine.Submit(context.Background(), []stream.Tick{tk("EVAL:A", 1, 0)})
	if err == nil || errors.Is(err, ErrStopped) {
		t.Fatalf("Submit with a failing commit = %v, want the commit error", err)
	}
	if runErr := h.stop(); runErr == nil || runErr.Error() != err.Error() {
		t.Errorf("Run returned %v, want the commit error %v", runErr, err)
	}
	if _, err := h.engine.Submit(context.Background(), []stream.Tick{tk("EVAL:A", 2, 100)}); !errors.Is(err, ErrStopped) {
		t.Errorf("Submit after the failure = %v, want ErrStopped", err)
	}
}
