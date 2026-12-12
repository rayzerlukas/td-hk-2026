package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	"github.com/rayzerlukas/td-hk-2026/app/stream/service"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// streamConfig points a stream at the fake server, with durations short
// enough for tests and heartbeats out of the way.
func streamConfig(srv *tdtest.Server) twelvedata.StreamConfig {
	return twelvedata.StreamConfig{
		URL:            srv.URL(),
		APIKey:         "test-key",
		Logger:         slog.New(slog.DiscardHandler),
		HeartbeatEvery: time.Hour,
		SilenceLimit:   time.Hour,
		SettleDelay:    30 * time.Millisecond,
		MinBackoff:     10 * time.Millisecond,
		MaxBackoff:     40 * time.Millisecond,
	}
}

// eventually waits until cond holds and fails the test if it does not within
// a time that only a hung test reaches.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// runFeed runs the feed until the returned stop is called or the test ends.
func runFeed(t *testing.T, f *Feed) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Feed.Run returned %v, want nil", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// messages returns the text of the client messages on connection conn.
func messages(srv *tdtest.Server, conn int) []string {
	out := []string{}
	for _, m := range srv.Messages() {
		if m.Conn == conn {
			out = append(out, m.Text)
		}
	}
	return out
}

// fakeEngine records the batches it is given and answers each with the next
// error in errs, nil once they are used up. It counts the Rewarm calls.
type fakeEngine struct {
	mu      sync.Mutex
	batches [][]stream.Tick
	errs    []error
	rewarms int
}

func (e *fakeEngine) Rewarm(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rewarms++
	return nil
}

func (e *fakeEngine) rewarmed() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.rewarms
}

func (e *fakeEngine) Submit(_ context.Context, ticks []stream.Tick) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.batches = append(e.batches, ticks)
	if n := len(e.batches); n <= len(e.errs) && e.errs[n-1] != nil {
		return 0, e.errs[n-1]
	}
	return len(ticks), nil
}

func (e *fakeEngine) submitted() [][]stream.Tick {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.batches)
}

// lockedBuffer is a log destination several goroutines can write to.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestFeedSubmitsEachEventAsOneTick(t *testing.T) {
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	engine := &fakeEngine{errs: []error{
		nil,
		&stream.TickError{Index: 0, Message: "BTC/USD timestamp 2023-11-14T22:13:19.000Z is before the previous tick"},
		errors.New("engine is on fire"),
	}}
	logs := &lockedBuffer{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := NewFeed(engine, streamConfig(srv), log)
	f.Stream().SetSymbols([]string{"BTC/USD", "EUR/USD"})
	runFeed(t, f)
	eventually(t, "subscribed", func() bool { return len(f.Stream().Status().Subscribed) == 2 })

	events := []struct {
		symbol string
		price  float64
		unix   int64
	}{
		{"BTC/USD", 42000.5, 1700000000},
		{"BTC/USD", 41999, 1699999999}, // the engine rejects it
		{"EUR/USD", 1.0852, 1700000001},
		{"BTC/USD", 42001.25, 1700000002},
	}
	began := time.Now().UTC().Round(0)
	for _, ev := range events {
		if err := srv.PushPrice(ev.symbol, ev.price, ev.unix); err != nil {
			t.Fatalf("push price: %v", err)
		}
	}
	eventually(t, "every event is submitted", func() bool { return len(engine.submitted()) >= len(events) })

	// The slices are compared only now: a feed that reused one slice for
	// every event would show the last tick four times.
	got := engine.submitted()
	if len(got) != len(events) {
		t.Fatalf("%d Submit calls, want %d", len(got), len(events))
	}
	// The event's timestamp is the tick's candle minute; the tick's time is
	// when the event arrived, which is now and never goes back.
	last := began
	for i, ev := range events {
		if len(got[i]) != 1 {
			t.Fatalf("Submit call %d got %v, want one tick", i, got[i])
		}
		tick := got[i][0]
		want := stream.Tick{Symbol: ev.symbol, Price: ev.price, Time: tick.Time, Minute: time.Unix(ev.unix, 0).UTC()}
		if tick != want {
			t.Errorf("Submit call %d got %v, want %v", i, tick, want)
		}
		if tick.Time.Location() != time.UTC || tick.Minute.Location() != time.UTC {
			t.Errorf("Submit call %d: tick times %v and %v are not both in UTC", i, tick.Time, tick.Minute)
		}
		if tick.Time.Before(last) || tick.Time.After(time.Now()) {
			t.Errorf("Submit call %d: tick time %v, want its arrival, between %v and now", i, tick.Time, last)
		}
		last = tick.Time
	}
	if n := engine.rewarmed(); n != 1 {
		t.Errorf("Rewarm was called %d times, want once for the one connection", n)
	}

	// The rejected tick is dropped quietly, the unexpected error is not;
	// neither stops the feed.
	out := logs.String()
	if !strings.Contains(out, `level=DEBUG msg="live tick dropped" symbol=BTC/USD`) {
		t.Errorf("the rejected tick is not logged at debug level:\n%s", out)
	}
	if !strings.Contains(out, `level=ERROR msg="live tick not submitted" symbol=EUR/USD error="engine is on fire"`) {
		t.Errorf("the failed tick is not logged at error level:\n%s", out)
	}
	if n := strings.Count(out, "level=ERROR"); n != 1 {
		t.Errorf("%d error lines, want 1:\n%s", n, out)
	}
	if st := f.Stream().Status(); !st.Connected || st.Reconnects != 0 {
		t.Errorf("stream status = %+v, want still on the first connection", st)
	}
}

// countingEngine counts the Submit calls that have returned, so that a test
// can wait for a pushed event to be through the engine.
type countingEngine struct {
	*service.Engine
	mu   sync.Mutex
	done int
	errs []error
}

func (c *countingEngine) Submit(ctx context.Context, ticks []stream.Tick) (int, error) {
	n, err := c.Engine.Submit(ctx, ticks)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.done++
	c.errs = append(c.errs, err)
	return n, err
}

func (c *countingEngine) results() []error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.errs)
}

// stack is a real engine on the database in a directory, fed by a feed from
// the fake server: everything between the WebSocket and the alerts table.
type stack struct {
	t      *testing.T
	engine *countingEngine
	feed   *Feed
	rules  *rulerepo.Repository
	alerts *alertrepo.Repository
	// stop ends the feed, then the engine, and closes the database.
	stop func()
}

func startStack(t *testing.T, dir string, srv *tdtest.Server) *stack {
	t.Helper()
	db, err := storage.Open(dir)
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	log := slog.New(slog.DiscardHandler)
	s := &stack{t: t, rules: rulerepo.New(db), alerts: alertrepo.New(db)}
	s.engine = &countingEngine{Engine: service.New(db, s.rules, s.alerts, streamrepo.New(db), log, time.Now)}
	s.feed = NewFeed(s.engine, streamConfig(srv), log)
	// The wiring of the application: the engine tells the stream what to
	// subscribe, starting with what Load finds in the database.
	s.engine.OnLiveSymbols(s.feed.Stream().SetSymbols)
	if err := s.engine.Load(context.Background()); err != nil {
		t.Fatalf("Load: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	engineDone := make(chan error, 1)
	go func() { engineDone <- s.engine.Run(ctx) }()
	stopFeed := runFeed(t, s.feed)
	var once sync.Once
	s.stop = func() {
		once.Do(func() {
			stopFeed()
			cancel()
			if err := <-engineDone; err != nil {
				t.Errorf("Engine.Run returned %v, want nil", err)
			}
			if err := db.Close(); err != nil {
				t.Errorf("close storage: %v", err)
			}
		})
	}
	t.Cleanup(s.stop)
	return s
}

// createRule creates a stream rule the way the rules service does.
func (s *stack) createRule(user, id string, symbols []string, cond string) {
	s.t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		s.t.Fatalf("condition of %s: %v", id, err)
	}
	r := rule.Rule{ID: id, UserID: user, Symbols: symbols, Condition: json.RawMessage(cond), CreatedAt: time.Now().UTC()}
	if err := s.engine.Create(context.Background(), r, c); err != nil {
		s.t.Fatalf("Create %s: %v", id, err)
	}
}

// push sends a price event and waits until the engine has answered for it.
func (s *stack) push(srv *tdtest.Server, symbol string, price float64, unix int64) error {
	s.t.Helper()
	before := len(s.engine.results())
	if err := srv.PushPrice(symbol, price, unix); err != nil {
		s.t.Fatalf("push price: %v", err)
	}
	eventually(s.t, "the event is through the engine", func() bool { return len(s.engine.results()) > before })
	return s.engine.results()[before]
}

// triggered returns the triggered_at of the user's alerts on symbol, oldest
// first, and fails the test if an alert is for another rule.
func (s *stack) triggered(user, ruleID, symbol string) []time.Time {
	s.t.Helper()
	alerts, err := s.alerts.List(context.Background(), user, time.Time{})
	if err != nil {
		s.t.Fatalf("list alerts: %v", err)
	}
	out := []time.Time{}
	for _, a := range alerts {
		if a.RuleID != ruleID || a.Symbol != symbol {
			s.t.Fatalf("alert %+v, want only alerts of %s on %s", a, ruleID, symbol)
		}
		out = append(out, a.TriggeredAt)
	}
	return out
}

const (
	priceAboveZero = `{"left":{"price":{}},"op":"gt","right":{"value":0}}`
	subscribeBTC   = `{"action":"subscribe","params":{"symbols":"BTC/USD"}}`
	unsubscribeBTC = `{"action":"unsubscribe","params":{"symbols":"BTC/USD"}}`
)

// From a rule to a subscription to an alert and back: the live path end to
// end, with only the Twelve Data server replaced.
func TestFeedFromRuleToAlert(t *testing.T) {
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	s := startStack(t, t.TempDir(), srv)
	eventually(t, "connected", func() bool { return s.feed.Stream().Status().Connected })
	if got := messages(srv, 1); len(got) != 0 {
		t.Fatalf("client messages with no rules = %q, want none", got)
	}

	s.createRule("u1", "r1", []string{"BTC/USD"}, priceAboveZero)
	eventually(t, "the rule's symbol is subscribed", func() bool { return len(messages(srv, 1)) == 1 })
	if got := messages(srv, 1); got[0] != subscribeBTC {
		t.Fatalf("client message after the rule was created = %s, want %s", got[0], subscribeBTC)
	}
	// A second rule on the same symbol changes nothing for the stream.
	s.createRule("u2", "r2", []string{"BTC/USD"}, `{"left":{"price":{}},"op":"lt","right":{"value":0}}`)

	// The event is stamped with a minute of 2023. The alert is triggered
	// when the event arrived.
	minute := time.Unix(1700000000, 0).UTC()
	before := time.Now().Truncate(time.Millisecond)
	if err := s.push(srv, "BTC/USD", 42000.5, minute.Unix()); err != nil {
		t.Fatalf("first tick: %v", err)
	}
	got := s.triggered("u1", "r1", "BTC/USD")
	if len(got) != 1 || got[0].Before(before) || got[0].After(time.Now()) {
		t.Fatalf("alerts triggered at %v, want exactly one at the event's arrival, between %v and now", got, before)
	}

	// The condition stays true: no further alert, whatever arrives. An
	// event for the same minute is another price; one for an older minute
	// is a correction of a closed candle, which is no price at all and no
	// error either; the tick after it is evaluated as usual.
	if err := s.push(srv, "BTC/USD", 42001, minute.Unix()); err != nil {
		t.Errorf("tick of the same minute: %v", err)
	}
	if err := s.push(srv, "BTC/USD", -1, minute.Unix()-60); err != nil {
		t.Errorf("event for an older minute: %v", err)
	}
	if err := s.push(srv, "BTC/USD", 42002, minute.Unix()+60); err != nil {
		t.Errorf("tick after the correction: %v", err)
	}
	// A symbol nobody has a rule on is not the engine's business.
	if err := s.push(srv, "ETH/USD", 2000, minute.Unix()); err != nil {
		t.Errorf("tick for a symbol without rules: %v", err)
	}
	if got := s.triggered("u1", "r1", "BTC/USD"); len(got) != 1 {
		t.Fatalf("alerts triggered at %v, want still the one", got)
	}

	// Only the last rule on the symbol takes the subscription with it.
	if found, err := s.engine.Delete(context.Background(), "u2", "r2"); err != nil || !found {
		t.Fatalf("Delete r2 = %t, %v", found, err)
	}
	if found, err := s.engine.Delete(context.Background(), "u1", "r1"); err != nil || !found {
		t.Fatalf("Delete r1 = %t, %v", found, err)
	}
	eventually(t, "the symbol is unsubscribed", func() bool { return len(messages(srv, 1)) == 2 })
	time.Sleep(100 * time.Millisecond)
	if got, want := messages(srv, 1), []string{subscribeBTC, unsubscribeBTC}; !slices.Equal(got, want) {
		t.Errorf("client messages = %q, want %q", got, want)
	}
	if st := s.feed.Stream().Status(); st.Wanted != 0 || len(st.Subscribed) != 0 || st.Reconnects != 0 {
		t.Errorf("stream status = %+v, want nothing wanted on the first connection", st)
	}
}

// After a restart the stored rule is subscribed again by itself, and the
// alert it already raised is not raised again.
func TestFeedAfterRestart(t *testing.T) {
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	dir := t.TempDir()

	first := startStack(t, dir, srv)
	first.createRule("u1", "r1", []string{"BTC/USD"}, priceAboveZero)
	eventually(t, "the rule's symbol is subscribed", func() bool { return len(messages(srv, 1)) == 1 })
	minute := time.Unix(1700000000, 0).UTC()
	if err := first.push(srv, "BTC/USD", 42000.5, minute.Unix()); err != nil {
		t.Fatalf("first tick: %v", err)
	}
	before := first.triggered("u1", "r1", "BTC/USD")
	if len(before) != 1 {
		t.Fatalf("alerts before the restart triggered at %v, want one", before)
	}
	fired := before[0]
	first.stop()

	// Nothing is called on the new engine: what it subscribes comes from
	// the database alone.
	restarted := time.Now()
	second := startStack(t, dir, srv)
	eventually(t, "the stored rule's symbol is subscribed again", func() bool { return len(messages(srv, 2)) >= 1 })
	t.Logf("subscribed again %v after the restart began", time.Since(restarted))
	if got := messages(srv, 2); !slices.Equal(got, []string{subscribeBTC}) {
		t.Fatalf("client messages after the restart = %q, want the one subscribe %s", got, subscribeBTC)
	}
	stored, err := second.rules.List(context.Background(), "u1")
	if err != nil || len(stored) != 1 || stored[0].ID != "r1" {
		t.Fatalf("rules after the restart = %+v, %v; want r1", stored, err)
	}

	// The condition is still true, so the next ticks raise nothing.
	for i := range 3 {
		if err := second.push(srv, "BTC/USD", 42100+float64(i), minute.Unix()+60*int64(i)); err != nil {
			t.Fatalf("tick %d after the restart: %v", i, err)
		}
	}
	if got := second.triggered("u1", "r1", "BTC/USD"); !slices.Equal(got, []time.Time{fired}) {
		t.Fatalf("alerts after the restart triggered at %v, want still only %v", got, fired)
	}

	// The rule is alive, not just silent: false re-arms it and true fires
	// it once more.
	if err := second.push(srv, "BTC/USD", -1, minute.Unix()+180); err != nil {
		t.Fatalf("tick that clears the rule: %v", err)
	}
	if err := second.push(srv, "BTC/USD", 42200, minute.Unix()+181); err != nil {
		t.Fatalf("tick that fires the rule again: %v", err)
	}
	if got := second.triggered("u1", "r1", "BTC/USD"); len(got) != 2 || !got[0].Equal(fired) || !got[1].After(fired) {
		t.Fatalf("alerts triggered at %v, want the one from before the restart (%v) and a later one", got, fired)
	}
	if got := messages(srv, 2); !slices.Equal(got, []string{subscribeBTC}) {
		t.Errorf("client messages after the restart = %q, want only the one subscribe", got)
	}
}
