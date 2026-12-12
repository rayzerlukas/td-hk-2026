package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

var published = time.Date(2026, 12, 12, 14, 0, 0, 0, time.UTC)

// fakeSource answers PressReleases from a table and records the calls.
type fakeSource struct {
	mu       sync.Mutex
	releases map[string][]twelvedata.PressRelease
	errs     map[string]error
	calls    []string
	// block, when set, makes every call wait for its context to end.
	block bool
}

func (f *fakeSource) PressReleases(ctx context.Context, class twelvedata.Class, symbol string, limit int) ([]twelvedata.PressRelease, error) {
	f.mu.Lock()
	f.calls = append(f.calls, fmt.Sprintf("%s class=%d limit=%d", symbol, class, limit))
	releases, err, block := f.releases[symbol], f.errs[symbol], f.block
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return releases, err
}

// polled returns the symbols asked for since the last time it was called.
func (f *fakeSource) polled(t *testing.T) []string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.calls))
	for i, call := range f.calls {
		var symbol string
		var class, limit int
		if _, err := fmt.Sscanf(call, "%s class=%d limit=%d", &symbol, &class, &limit); err != nil {
			t.Fatalf("call %q: %v", call, err)
		}
		if class != int(twelvedata.Background) || limit != itemsPerPoll {
			t.Errorf("call %q, want class %d and limit %d", call, twelvedata.Background, itemsPerPoll)
		}
		out[i] = symbol
	}
	f.calls = nil
	return out
}

// fakeEngine records the news it is handed.
type fakeEngine struct {
	mu   sync.Mutex
	got  []string
	errs map[string]error
}

func (f *fakeEngine) News(_ context.Context, symbol string, items []stream.NewsItem) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, item := range items {
		f.got = append(f.got, fmt.Sprintf("%s %s %s %q", symbol, item.ID, item.Time.Format(time.RFC3339), item.Title))
	}
	return f.errs[symbol]
}

func (f *fakeEngine) handed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := f.got
	f.got = nil
	return got
}

// fakeTimer is the poller's timer: every pause is reported on waiting, and
// ends when the test sends on fire.
type fakeTimer struct {
	waiting chan time.Duration
	fire    chan time.Time
}

func newFakeTimer() *fakeTimer {
	return &fakeTimer{waiting: make(chan time.Duration), fire: make(chan time.Time)}
}

func (f *fakeTimer) after(d time.Duration) <-chan time.Time {
	f.waiting <- d
	return f.fire
}

// roundEnded waits until the poller pauses after a round.
func (f *fakeTimer) roundEnded(t *testing.T) {
	t.Helper()
	select {
	case d := <-f.waiting:
		if d != pollEvery {
			t.Fatalf("pause = %v, want %v", d, pollEvery)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the round did not end")
	}
}

// run starts the poller and returns a function that stops it and reports
// what Run returned.
func run(t *testing.T, p *Poller) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { p.Run(ctx); done <- nil }()
	stop = func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after its context ended")
			return nil
		}
	}
	t.Cleanup(cancel)
	return stop
}

func TestPollerHandsNewsToTheEngine(t *testing.T) {
	source := &fakeSource{
		releases: map[string][]twelvedata.PressRelease{
			"AAPL": {
				{ID: "pr-1", Time: published, Title: "First"},
				{ID: "pr-2", Time: published.Add(time.Hour), Title: "Second"},
			},
			"EMPTY": {},
		},
		errs: map[string]error{
			"NOPE": twelvedata.ErrNoData,
			"DOWN": errors.New("twelvedata: API error 500"),
		},
	}
	engine := &fakeEngine{errs: map[string]error{}}
	timer := newFakeTimer()
	p := New(source, engine, slog.New(slog.DiscardHandler), timer.after)
	// Before Run, as the engine's Load does.
	p.SetSymbols([]string{"AAPL", "DOWN", "EMPTY", "NOPE"})
	stop := run(t, p)

	aapl := []string{
		`AAPL pr-1 2026-12-12T14:00:00Z "First"`,
		`AAPL pr-2 2026-12-12T15:00:00Z "Second"`,
	}
	timer.roundEnded(t)
	if got, want := source.polled(t), []string{"AAPL", "DOWN", "EMPTY", "NOPE"}; !slices.Equal(got, want) {
		t.Fatalf("first round polled %v, want %v", got, want)
	}
	if got := engine.handed(); !slices.Equal(got, aapl) {
		t.Fatalf("first round handed on %v, want %v", got, aapl)
	}

	// The next round asks again, also for the symbols that failed, and
	// follows the set the engine reports meanwhile.
	p.SetSymbols([]string{"AAPL", "DOWN"})
	timer.fire <- time.Time{}
	timer.roundEnded(t)
	if got, want := source.polled(t), []string{"AAPL", "DOWN"}; !slices.Equal(got, want) {
		t.Fatalf("second round polled %v, want %v", got, want)
	}
	if got := engine.handed(); !slices.Equal(got, aapl) {
		t.Fatalf("second round handed on %v, want %v", got, aapl)
	}

	// An engine that refuses the news of one symbol does not stop the round.
	source.mu.Lock()
	source.releases["DOWN"], source.errs = []twelvedata.PressRelease{{ID: "pr-9", Time: published}}, nil
	source.mu.Unlock()
	engine.mu.Lock()
	engine.errs["AAPL"] = errors.New("stream engine has stopped")
	engine.mu.Unlock()
	timer.fire <- time.Time{}
	timer.roundEnded(t)
	if got, want := engine.handed(), append(slices.Clone(aapl), `DOWN pr-9 2026-12-12T14:00:00Z ""`); !slices.Equal(got, want) {
		t.Fatalf("third round handed on %v, want %v", got, want)
	}

	p.SetSymbols([]string{})
	source.polled(t)
	timer.fire <- time.Time{}
	timer.roundEnded(t)
	if got := source.polled(t); len(got) != 0 {
		t.Fatalf("a round without symbols polled %v", got)
	}

	if err := stop(); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

func TestPollerCoversALargeSetOverSeveralRounds(t *testing.T) {
	symbols := make([]string, 150)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("S%03d", i)
	}
	source := &fakeSource{}
	timer := newFakeTimer()
	p := New(source, &fakeEngine{}, slog.New(slog.DiscardHandler), timer.after)
	p.SetSymbols(symbols)
	stop := run(t, p)

	wantRounds := [][]string{
		symbols[:60],
		symbols[60:120],
		append(slices.Clone(symbols[120:]), symbols[:30]...),
	}
	for i, want := range wantRounds {
		if i > 0 {
			timer.fire <- time.Time{}
		}
		timer.roundEnded(t)
		if got := source.polled(t); !slices.Equal(got, want) {
			t.Fatalf("round %d polled %v, want %v", i+1, got, want)
		}
	}

	// The turn is kept by symbol, not by position: when the set changes the
	// round goes on after the symbol polled last.
	p.SetSymbols([]string{"A", "S029", "S030", "Z"})
	timer.fire <- time.Time{}
	timer.roundEnded(t)
	if got, want := source.polled(t), []string{"S030", "Z", "A", "S029"}; !slices.Equal(got, want) {
		t.Fatalf("round after the set changed polled %v, want %v", got, want)
	}
	if err := stop(); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
}

func TestPollerStopsInTheMiddleOfARound(t *testing.T) {
	source := &fakeSource{block: true}
	engine := &fakeEngine{}
	p := New(source, engine, slog.New(slog.DiscardHandler), newFakeTimer().after)
	p.SetSymbols([]string{"AAPL", "MSFT", "TSLA"})
	stop := run(t, p)

	// Wait until the first call is in flight.
	deadline := time.Now().Add(5 * time.Second)
	for {
		source.mu.Lock()
		calls := len(source.calls)
		source.mu.Unlock()
		if calls > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the poller never asked for news")
		}
		time.Sleep(time.Millisecond)
	}
	if err := stop(); err != nil {
		t.Fatalf("Run returned %v, want nil", err)
	}
	if got, want := source.polled(t), []string{"AAPL"}; !slices.Equal(got, want) {
		t.Errorf("polled %v, want only %v: the round must end with the context", got, want)
	}
	if got := engine.handed(); len(got) != 0 {
		t.Errorf("handed on %v after the context ended", got)
	}
}
