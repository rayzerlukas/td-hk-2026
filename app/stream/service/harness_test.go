package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	alertrepo "github.com/rayzerlukas/td-hk-2026/app/alert/repository"
	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	rulerepo "github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
	streamrepo "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// base is the time of tick 0 in every test; at(ms) is ms milliseconds later.
var base = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func at(ms int) time.Time {
	return base.Add(time.Duration(ms) * time.Millisecond)
}

// tk is a tick for symbol at at(ms).
func tk(symbol string, price float64, ms int) stream.Tick {
	return stream.Tick{Symbol: symbol, Price: price, Time: at(ms)}
}

// Conditions as the JSON a trader would post.

func price(op string, level float64) string {
	return fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":%v}}`, op, level)
}

func all(conditions ...string) string {
	return `{"all":[` + strings.Join(conditions, ",") + `]}`
}

func anyOf(conditions ...string) string {
	return `{"any":[` + strings.Join(conditions, ",") + `]}`
}

const rsiBelow40 = `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}`

// clock is a fake wall clock: every reading is one millisecond after the
// last, so detected_at orders alerts the way they were written.
type clock struct {
	mu   sync.Mutex
	last time.Time
}

func newClock() *clock {
	return &clock{last: time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)}
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.last = c.last.Add(time.Millisecond)
	return c.last
}

// harness is an engine on a database in a temporary directory.
type harness struct {
	t      testing.TB
	dir    string
	db     *storage.DB
	engine *Engine
	rules  *rulerepo.Repository
	alerts *alertrepo.Repository
	clock  *clock
	// stop ends the loop and returns what Run returned. It is safe to call
	// more than once and when the loop was never started.
	stop func() error
}

// newHarness returns a loaded engine with its loop running.
func newHarness(t testing.TB) *harness {
	t.Helper()
	h := openHarness(t, t.TempDir(), newClock(), slog.DiscardHandler)
	h.start()
	return h
}

// openHarness opens the database in dir and loads an engine from it, without
// starting the loop. Each setup is applied to the engine before it loads.
func openHarness(t testing.TB, dir string, c *clock, logTo slog.Handler, setup ...func(*Engine)) *harness {
	t.Helper()
	db, err := storage.Open(dir)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	h := &harness{
		t:      t,
		dir:    dir,
		db:     db,
		rules:  rulerepo.New(db),
		alerts: alertrepo.New(db),
		clock:  c,
		stop:   func() error { return nil },
	}
	h.engine = New(db, h.rules, h.alerts, streamrepo.New(db), slog.New(logTo), c.now)
	t.Cleanup(func() {
		_ = h.stop()
		_ = db.Close()
	})
	for _, apply := range setup {
		apply(h.engine)
	}
	if err := h.engine.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return h
}

// start runs the engine loop until stop is called.
func (h *harness) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.engine.Run(ctx) }()
	var (
		once   sync.Once
		runErr error
	)
	h.stop = func() error {
		once.Do(func() {
			cancel()
			runErr = <-done
		})
		return runErr
	}
}

// restart stops the engine, closes the database and returns a new engine on a
// new handle of the same database: an orderly shutdown and start.
func (h *harness) restart() *harness {
	h.t.Helper()
	if err := h.stop(); err != nil {
		h.t.Fatalf("Run returned %v, want nil", err)
	}
	if err := h.db.Close(); err != nil {
		h.t.Fatalf("close storage: %v", err)
	}
	return h.reopen()
}

// crash returns a new engine on a new handle of the same database while the
// old engine and its handle are simply abandoned, as after kill -9: nothing
// is flushed, closed or told to stop.
func (h *harness) crash() *harness {
	h.t.Helper()
	return h.reopen()
}

func (h *harness) reopen() *harness {
	h.t.Helper()
	next := openHarness(h.t, h.dir, h.clock, slog.DiscardHandler)
	next.start()
	return next
}

// rule creates a rule with the given ID from a JSON condition.
func (h *harness) rule(user, id string, symbols []string, cond string) {
	h.t.Helper()
	if err := h.create(user, id, symbols, cond); err != nil {
		h.t.Fatalf("Create %s: %v", id, err)
	}
}

func (h *harness) create(user, id string, symbols []string, cond string) error {
	h.t.Helper()
	r, c := parseRule(h.t, user, id, symbols, cond)
	return h.engine.Create(context.Background(), r, c)
}

func parseRule(t testing.TB, user, id string, symbols []string, cond string) (rule.Rule, *condition.Condition) {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatalf("condition of %s: %v", id, err)
	}
	return rule.Rule{
		ID:        id,
		UserID:    user,
		Name:      id,
		Symbols:   symbols,
		Condition: json.RawMessage(cond),
		CreatedAt: base,
	}, c
}

// delete deletes a rule and reports whether it was found.
func (h *harness) delete(user, id string) bool {
	h.t.Helper()
	found, err := h.engine.Delete(context.Background(), user, id)
	if err != nil {
		h.t.Fatalf("Delete %s: %v", id, err)
	}
	return found
}

// feed submits the ticks as one batch, which must be accepted.
func (h *harness) feed(ticks ...stream.Tick) {
	h.t.Helper()
	accepted, err := h.engine.Submit(context.Background(), ticks)
	if err != nil {
		h.t.Fatalf("Submit: %v", err)
	}
	if accepted != len(ticks) {
		h.t.Fatalf("Submit accepted %d ticks, want %d", accepted, len(ticks))
	}
}

// fired is one alert as the scenarios state it: At is the tick time in
// milliseconds after base.
type fired struct {
	Rule   string
	Symbol string
	At     int
}

// alertRow is a stored alert with what identifies it and the values it
// reports, as the JSON object that is stored.
type alertRow struct {
	fired
	ID     string
	User   string
	Values string
}

// alertRows returns every stored alert in the order they were written.
func (h *harness) alertRows() []alertRow {
	h.t.Helper()
	return h.alertRowsAfter(0)
}

// alertCount returns the number of stored alerts.
func (h *harness) alertCount() int {
	h.t.Helper()
	var n int
	if err := h.db.Reader().QueryRow(`SELECT COUNT(*) FROM alerts`).Scan(&n); err != nil {
		h.t.Fatalf("count alerts: %v", err)
	}
	return n
}

// alertRowsAfter returns the stored alerts but the first skip, in the order
// they were written.
func (h *harness) alertRowsAfter(skip int) []alertRow {
	h.t.Helper()
	rows, err := h.db.Reader().Query(
		`SELECT alert_id, user_id, rule_id, symbol, triggered_at, vals FROM alerts ORDER BY seq LIMIT -1 OFFSET ?`, skip)
	if err != nil {
		h.t.Fatalf("read alerts: %v", err)
	}
	defer func() { _ = rows.Close() }()
	out := []alertRow{}
	for rows.Next() {
		var (
			a           alertRow
			triggeredAt int64
		)
		if err := rows.Scan(&a.ID, &a.User, &a.Rule, &a.Symbol, &triggeredAt, &a.Values); err != nil {
			h.t.Fatalf("read alerts: %v", err)
		}
		since := storage.FromUnixNano(triggeredAt).Sub(base)
		if since%time.Millisecond != 0 {
			h.t.Fatalf("alert %s: triggered_at %v is not a whole millisecond after base", a.ID, since)
		}
		a.At = int(since / time.Millisecond)
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("read alerts: %v", err)
	}
	return out
}

// fired returns every stored alert as (rule, symbol, triggered_at) in the
// order they were written.
func (h *harness) fired() []fired {
	h.t.Helper()
	rows := h.alertRows()
	out := make([]fired, len(rows))
	for i, a := range rows {
		out[i] = a.fired
	}
	return out
}

// wantFired fails the test unless exactly the given alerts are stored, in order.
func (h *harness) wantFired(want ...fired) {
	h.t.Helper()
	if got := h.fired(); !slices.Equal(got, want) {
		h.t.Fatalf("alerts:\n got %v\nwant %v", got, want)
	}
}

// state returns the stored fire state, symbol state and candles, one line
// per row, sorted, so that two databases can be compared.
func (h *harness) state() []string {
	h.t.Helper()
	repo := streamrepo.New(h.db)
	bindings, err := repo.Bindings(context.Background())
	if err != nil {
		h.t.Fatalf("read rule state: %v", err)
	}
	symbols, err := repo.Symbols(context.Background())
	if err != nil {
		h.t.Fatalf("read symbol state: %v", err)
	}
	lines := make([]string, 0, len(bindings)+len(symbols))
	for _, b := range bindings {
		lines = append(lines, fmt.Sprintf("rule %s on %s: active=%t seen=%t fires=%d", b.RuleID, b.Symbol, b.Active, b.Seen, b.Fires))
	}
	for _, s := range symbols {
		lines = append(lines, fmt.Sprintf("symbol %s: last %v at +%v", s.Symbol, s.LastPrice, s.LastTime.Sub(base)))
	}
	rows, err := h.db.Reader().Query(`SELECT symbol, interval, start, close FROM candles`)
	if err != nil {
		h.t.Fatalf("read candles: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			symbol, interval string
			start            int64
			closePrice       float64
		)
		if err := rows.Scan(&symbol, &interval, &start, &closePrice); err != nil {
			h.t.Fatalf("read candles: %v", err)
		}
		lines = append(lines, fmt.Sprintf("candle %s %s +%v: close %v", symbol, interval, storage.FromUnixNano(start).Sub(base), closePrice))
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("read candles: %v", err)
	}
	slices.Sort(lines)
	return lines
}

// ruleIDs returns the IDs of the user's stored rules, oldest first.
func (h *harness) ruleIDs(user string) []string {
	h.t.Helper()
	rules, err := h.rules.List(context.Background(), user)
	if err != nil {
		h.t.Fatalf("list rules: %v", err)
	}
	ids := make([]string, len(rules))
	for i, r := range rules {
		ids[i] = r.ID
	}
	return ids
}
