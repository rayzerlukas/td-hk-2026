package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// warmupNow is the fake clock's time when a test begins: half a minute into
// minute 10 of an hour.
var warmupNow = time.Date(2026, 12, 12, 15, 10, 30, 0, time.UTC)

// published is how long after warmupNow the API is taken to have the candle
// that closed last before it, minute 9: 70 seconds after 15:10:00.
const published = 40 * time.Second

// minuteOf is the start of minute m of that hour.
func minuteOf(m int) time.Time {
	return warmupNow.Truncate(time.Hour).Add(time.Duration(m) * time.Minute)
}

// bars are candles that start at the given minutes; a candle's close is its minute.
func bars(minutes ...int) []twelvedata.Bar {
	out := make([]twelvedata.Bar, len(minutes))
	for i, m := range minutes {
		out[i] = twelvedata.Bar{Time: minuteOf(m), Close: float64(m)}
	}
	return out
}

// historyCall is one TimeSeries call the fake client received.
type historyCall struct {
	class            twelvedata.Class
	symbol, interval string
	outputsize       int
}

// historyAnswer is what the fake client answers one call with.
type historyAnswer struct {
	bars []twelvedata.Bar
	err  error
	// gate, when set, holds the answer until it is closed or the call is
	// cancelled.
	gate chan struct{}
}

// fakeHistory is a Twelve Data client that answers its calls with the
// answers queued for it, in order, and an empty series once they are used up.
type fakeHistory struct {
	mu       sync.Mutex
	calls    []historyCall
	answers  []historyAnswer
	inFlight map[seriesKey]int
	// overlap: a series had two calls in flight at once.
	overlap   bool
	cancelled int
}

func (f *fakeHistory) TimeSeries(ctx context.Context, class twelvedata.Class, symbol, interval string, outputsize int) (twelvedata.Candles, error) {
	key := seriesKey{symbol, interval}
	f.mu.Lock()
	f.calls = append(f.calls, historyCall{class, symbol, interval, outputsize})
	var a historyAnswer
	if len(f.answers) > 0 {
		a, f.answers = f.answers[0], f.answers[1:]
	}
	if f.inFlight == nil {
		f.inFlight = map[seriesKey]int{}
	}
	f.inFlight[key]++
	f.overlap = f.overlap || f.inFlight[key] > 1
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight[key]--
		f.mu.Unlock()
	}()

	if a.gate != nil {
		select {
		case <-a.gate:
		case <-ctx.Done():
			f.mu.Lock()
			f.cancelled++
			f.mu.Unlock()
			return twelvedata.Candles{}, ctx.Err()
		}
	}
	return twelvedata.Candles{Bars: a.bars}, a.err
}

func (f *fakeHistory) received() []historyCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// delivery is one Warm call the fake engine received.
type delivery struct {
	symbol, interval string
	starts           []time.Time
	closes           []float64
	noData           bool
}

// fakeWarmer is an engine that records the history it is handed.
type fakeWarmer struct {
	mu         sync.Mutex
	deliveries []delivery
	// gate, when set, holds every Warm call until it is closed.
	gate chan struct{}
	err  error
}

func (f *fakeWarmer) Warm(ctx context.Context, symbol, interval string, history []candle.Candle, noData bool) error {
	d := delivery{symbol: symbol, interval: interval, noData: noData}
	for _, c := range history {
		d.starts = append(d.starts, c.Start)
		d.closes = append(d.closes, c.Close)
	}
	f.mu.Lock()
	f.deliveries = append(f.deliveries, d)
	gate, err := f.gate, f.err
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (f *fakeWarmer) delivered() []delivery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.deliveries)
}

// warmupRig is a warm-up worker between a fake client and a fake engine, on
// a fake clock.
type warmupRig struct {
	t      *testing.T
	client *fakeHistory
	engine *fakeWarmer
	clock  *tdtest.Clock
	worker *Warmup

	mu sync.Mutex
	// waits are the pauses the worker has asked its timer for.
	waits []time.Duration
	// stop ends Run and fails the test unless it returns nil.
	stop func()
}

func newWarmupRig(t *testing.T, answers ...historyAnswer) *warmupRig {
	t.Helper()
	r := &warmupRig{
		t:      t,
		client: &fakeHistory{answers: answers},
		engine: &fakeWarmer{},
		clock:  tdtest.NewClock(warmupNow),
		stop:   func() {},
	}
	after := func(d time.Duration) <-chan time.Time {
		r.mu.Lock()
		r.waits = append(r.waits, d)
		r.mu.Unlock()
		return r.clock.After(d)
	}
	r.worker = NewWarmup(r.client, r.engine, slog.New(slog.DiscardHandler), r.clock.Now, after)
	return r
}

// run starts the worker's Run.
func (r *warmupRig) run() {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.worker.Run(ctx) }()
	var once sync.Once
	r.stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					r.t.Errorf("Warmup.Run returned %v, want nil", err)
				}
			case <-time.After(10 * time.Second):
				r.t.Errorf("Warmup.Run did not return after its context was cancelled")
			}
		})
	}
	r.t.Cleanup(r.stop)
}

func (r *warmupRig) waited() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.waits)
}

// request asks for a series' history and, when the worker then waits for the
// API to have the last closed candle, moves the clock to that moment. It
// returns how many pauses the worker has asked for by then.
func (r *warmupRig) request(symbol, interval string, bars int) (pauses int) {
	r.t.Helper()
	before := len(r.waited())
	r.worker.Request(symbol, interval, bars)
	size, _ := candle.Lookup(interval)
	wait := size.Start(r.clock.Now()).Add(publishDelay).Sub(r.clock.Now())
	if wait <= 0 {
		return before
	}
	eventually(r.t, "the worker waits for the API to have the last candle", func() bool { return len(r.waited()) == before+1 })
	if got := r.waited()[before]; got != wait {
		r.t.Fatalf("the worker waits %v for the API to have the last candle, want %v", got, wait)
	}
	r.clock.Advance(wait)
	return before + 1
}

// idle reports whether the worker has no request left to answer.
func (r *warmupRig) idle() bool {
	r.worker.mu.Lock()
	defer r.worker.mu.Unlock()
	return len(r.worker.jobs) == 0
}

// settled waits until the worker is idle and returns what it did.
func (r *warmupRig) settled() ([]historyCall, []delivery) {
	r.t.Helper()
	eventually(r.t, "the worker has answered every request", r.idle)
	return r.client.received(), r.engine.delivered()
}

// The worker waits until the API has the candle that closed last before the
// request, asks for one candle more than wanted and drops what the clock says
// is still open: the engine gets closed candles only, oldest first.
func TestWarmupDeliversClosedCandles(t *testing.T) {
	tests := []struct {
		name     string
		interval string
		bars     int
		api      []twelvedata.Bar
		wantSize int
		want     []int // the minutes of the candles delivered
	}{
		// Asked at 15:10:30, fetched at 15:11:10: minute 11 is open, and
		// minute 10 ended ten seconds ago.
		{"1min", "1min", 500, bars(8, 9, 10, 11), 501, []int{8, 9, 10}},
		{"5min", "5min", 500, bars(0, 5, 10), 501, []int{0, 5}},
		// The hour's last candle closed at 15:00, long enough ago: fetched
		// at once.
		{"1h", "1h", 600, bars(-120, -60, 0), 601, []int{-120, -60}},
		{"nothing open in the answer", "1min", 2000, bars(3, 4), 2001, []int{3, 4}},
		{"only the open candle", "1min", 500, bars(11), 501, nil},
		{"an empty answer", "1min", 500, nil, 501, nil},
		// The API returns at most 5000 rows in one call.
		{"the longest ring", "1min", 5000, bars(9, 10, 11), 5000, []int{9, 10}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newWarmupRig(t, historyAnswer{bars: tt.api})
			r.run()
			pauses := r.request("BTC/USD", tt.interval, tt.bars)
			calls, deliveries := r.settled()

			if want := []historyCall{{twelvedata.Warmup, "BTC/USD", tt.interval, tt.wantSize}}; !slices.Equal(calls, want) {
				t.Fatalf("calls = %+v, want %+v", calls, want)
			}
			if len(deliveries) != 1 {
				t.Fatalf("%d deliveries, want 1", len(deliveries))
			}
			d := deliveries[0]
			var wantStarts []time.Time
			var wantCloses []float64
			for _, m := range tt.want {
				wantStarts = append(wantStarts, minuteOf(m))
				wantCloses = append(wantCloses, float64(m))
			}
			if d.symbol != "BTC/USD" || d.interval != tt.interval || d.noData ||
				!slices.Equal(d.starts, wantStarts) || !slices.Equal(d.closes, wantCloses) {
				t.Errorf("delivered %+v, want the candles of minutes %v as history", d, tt.want)
			}
			if got := r.waited(); len(got) != pauses {
				t.Errorf("the worker paused %v, want no pause after the fetch", got)
			}
		})
	}
}

// The wait for the API ends where the candle before the request is sure to
// be served: 70 seconds after it closed, whenever in its successor the
// request came. A request that comes later than that is served at once.
func TestWarmupWaitsForThePublishedCandle(t *testing.T) {
	tests := []struct {
		name     string
		interval string
		asked    time.Duration // after 15:10:00
		want     time.Duration
	}{
		{"1min, at the start of the minute", "1min", 0, 70 * time.Second},
		{"1min, at the end of the minute", "1min", 59 * time.Second, 11 * time.Second},
		{"5min, just after its candle closed", "5min", 20 * time.Second, 50 * time.Second},
		{"5min, 70 seconds after its candle closed", "5min", 70 * time.Second, 0},
		{"5min, later", "5min", 4 * time.Minute, 0},
		{"1h", "1h", 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newWarmupRig(t, historyAnswer{bars: bars(9)})
			r.clock.Set(warmupNow.Truncate(time.Minute).Add(tt.asked))
			r.run()
			r.worker.Request("BTC/USD", tt.interval, 500)
			if tt.want > 0 {
				eventually(t, "the worker waits", func() bool { return len(r.waited()) == 1 })
				if got := r.waited()[0]; got != tt.want {
					t.Fatalf("the worker waits %v, want %v", got, tt.want)
				}
				r.clock.Advance(tt.want - time.Millisecond)
				time.Sleep(5 * time.Millisecond)
				if calls := r.client.received(); len(calls) != 0 {
					t.Fatalf("%d calls before the wait was over, want none", len(calls))
				}
				r.clock.Advance(time.Millisecond)
			}
			calls, deliveries := r.settled()
			if len(calls) != 1 || len(deliveries) != 1 {
				t.Errorf("%d calls and %d deliveries, want 1 and 1", len(calls), len(deliveries))
			}
		})
	}
}

// A request that comes while the worker waits for the API moves the wait to
// its own time: the engine's own candles begin anew with it. Nothing is
// fetched for the request it replaces.
func TestWarmupRequestWhileWaitingForTheAPI(t *testing.T) {
	r := newWarmupRig(t, historyAnswer{bars: bars(10, 11, 12)})
	r.run()
	r.worker.Request("BTC/USD", "1min", 500)
	eventually(t, "the worker waits for the API", func() bool { return len(r.waited()) == 1 })

	// 35 seconds later, in minute 11 and before the first wait is over: the
	// API has minute 10 from 15:12:10.
	r.clock.Advance(35 * time.Second)
	r.worker.Request("BTC/USD", "1min", 500)
	eventually(t, "the worker waits anew", func() bool { return len(r.waited()) == 2 })
	if got, want := r.waited(), []time.Duration{published, 65 * time.Second}; !slices.Equal(got, want) {
		t.Fatalf("the worker waited %v, want %v", got, want)
	}
	// The end of the first wait passes without a fetch.
	r.clock.Advance(64 * time.Second)
	time.Sleep(5 * time.Millisecond)
	if calls := r.client.received(); len(calls) != 0 {
		t.Fatalf("%d calls while waiting, want none", len(calls))
	}
	r.clock.Advance(time.Second)
	calls, deliveries := r.settled()
	if len(calls) != 1 || len(deliveries) != 1 || !slices.Equal(deliveries[0].closes, []float64{10, 11}) {
		t.Errorf("%d calls and deliveries %+v, want one call and the candles closed at 15:12:10", len(calls), deliveries)
	}
}

// A request made before Run is served when Run starts.
func TestWarmupRequestBeforeRun(t *testing.T) {
	r := newWarmupRig(t, historyAnswer{bars: bars(9)}, historyAnswer{bars: bars(9)})
	r.worker.Request("BTC/USD", "1h", 500)
	r.worker.Request("ETH/USD", "30min", 500)
	time.Sleep(20 * time.Millisecond)
	if calls := r.client.received(); len(calls) != 0 {
		t.Fatalf("calls before Run = %+v, want none", calls)
	}
	r.run()
	calls, deliveries := r.settled()
	if len(calls) != 2 || len(deliveries) != 2 {
		t.Fatalf("%d calls and %d deliveries after Run, want 2 and 2", len(calls), len(deliveries))
	}
}

// A failed fetch is tried again after 5 seconds, then after twice as long
// each time up to a minute, until it works.
func TestWarmupRetriesWithBackoff(t *testing.T) {
	down := errors.New("connection refused")
	answers := make([]historyAnswer, 7)
	for i := range answers[:6] {
		answers[i].err = down
	}
	answers[6].bars = bars(-128, -69)
	r := newWarmupRig(t, answers...)
	r.run()
	r.request("BTC/USD", "1h", 500)

	wantWaits := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute}
	for i, wait := range wantWaits {
		eventually(t, fmt.Sprintf("failure %d is being waited out", i+1), func() bool { return len(r.waited()) == i+1 })
		if got := r.waited()[i]; got != wait {
			t.Fatalf("pause after failure %d = %v, want %v", i+1, got, wait)
		}
		// Nothing happens before the pause is over.
		r.clock.Advance(wait - time.Millisecond)
		time.Sleep(5 * time.Millisecond)
		if calls := r.client.received(); len(calls) != i+1 {
			t.Fatalf("%d calls before the pause after failure %d was over, want %d", len(calls), i+1, i+1)
		}
		r.clock.Advance(time.Millisecond)
		eventually(t, "the next attempt is made", func() bool { return len(r.client.received()) == i+2 })
	}

	calls, deliveries := r.settled()
	if len(calls) != 7 || len(deliveries) != 1 || deliveries[0].noData || len(deliveries[0].starts) != 2 {
		t.Errorf("%d calls and deliveries %+v, want 7 calls and the history delivered once", len(calls), deliveries)
	}
	if r.client.overlap {
		t.Error("two fetches for the series were in flight at once")
	}
}

// When the API has no such series, or refuses the request, asking again
// does not help: the series is told it has no history.
func TestWarmupWithoutHistory(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"no data", fmt.Errorf("twelvedata: request /time_series: %w", twelvedata.ErrNoData)},
		{"request refused", fmt.Errorf("twelvedata: request /time_series: %w", &twelvedata.APIError{Code: 400, Message: "interval is not supported"})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newWarmupRig(t, historyAnswer{err: tt.err})
			r.run()
			r.worker.Request("NOPE", "1h", 500)
			calls, deliveries := r.settled()
			if len(calls) != 1 || len(deliveries) != 1 {
				t.Fatalf("%d calls and %d deliveries, want 1 and 1", len(calls), len(deliveries))
			}
			if d := deliveries[0]; d.symbol != "NOPE" || !d.noData || len(d.starts) != 0 {
				t.Errorf("delivered %+v, want no history", d)
			}
			if len(r.waited()) != 0 {
				t.Errorf("the worker paused %v, want no retry", r.waited())
			}
		})
	}

	// A failure of the API itself is not that: it is tried again.
	r := newWarmupRig(t, historyAnswer{err: &twelvedata.APIError{Code: 500, Message: "internal error"}}, historyAnswer{bars: bars(-69)})
	r.run()
	r.worker.Request("BTC/USD", "1h", 500)
	eventually(t, "the failure is being waited out", func() bool { return len(r.waited()) == 1 })
	r.clock.Advance(5 * time.Second)
	if _, deliveries := r.settled(); len(deliveries) != 1 || deliveries[0].noData {
		t.Errorf("deliveries after a server error and a retry = %+v, want the history", deliveries)
	}
}

// A series has one fetch in flight at most, however often it asks. A request
// that comes while one is in flight is answered by a fetch that begins after
// it: the one in flight is given up and the engine gets one answer.
func TestWarmupOneFetchPerSeries(t *testing.T) {
	first, second, other := make(chan struct{}), make(chan struct{}), make(chan struct{})
	r := newWarmupRig(t,
		historyAnswer{bars: bars(-61), gate: first},
		historyAnswer{bars: bars(-62), gate: other},
		historyAnswer{bars: bars(-63), gate: second},
		historyAnswer{bars: bars(-64)},
	)
	r.run()
	r.worker.Request("BTC/USD", "1h", 500)
	eventually(t, "the first fetch is in flight", func() bool { return len(r.client.received()) == 1 })
	// Another series is fetched at the same time.
	r.worker.Request("ETH/USD", "1h", 500)
	eventually(t, "the other series' fetch is in flight", func() bool { return len(r.client.received()) == 2 })

	// The series asks again, as after a reconnect, and then for more.
	r.worker.Request("BTC/USD", "1h", 500)
	eventually(t, "a new fetch replaced the first", func() bool { return len(r.client.received()) == 3 })
	r.worker.Request("BTC/USD", "1h", 2000)
	eventually(t, "a longer fetch replaced the second", func() bool { return len(r.client.received()) == 4 })
	close(other)

	calls, deliveries := r.settled()
	wantCalls := []historyCall{
		{twelvedata.Warmup, "BTC/USD", "1h", 501},
		{twelvedata.Warmup, "ETH/USD", "1h", 501},
		{twelvedata.Warmup, "BTC/USD", "1h", 501},
		{twelvedata.Warmup, "BTC/USD", "1h", 2001},
	}
	if !slices.Equal(calls, wantCalls) {
		t.Errorf("calls = %+v, want %+v", calls, wantCalls)
	}
	if r.client.overlap {
		t.Error("two fetches for one series were in flight at once")
	}
	if r.client.cancelled != 2 {
		t.Errorf("%d fetches were given up, want the 2 that were overtaken", r.client.cancelled)
	}
	slices.SortFunc(deliveries, func(a, b delivery) int { return strings.Compare(a.symbol, b.symbol) })
	if len(deliveries) != 2 || deliveries[0].symbol != "BTC/USD" || deliveries[1].symbol != "ETH/USD" || deliveries[0].closes[0] != -64 {
		t.Errorf("deliveries = %+v, want one per series, BTC/USD's from its last fetch", deliveries)
	}
}

// A request that comes while the answer to the one before is on its way to
// the engine gets a fetch of its own.
func TestWarmupRequestDuringDelivery(t *testing.T) {
	r := newWarmupRig(t, historyAnswer{bars: bars(-61)}, historyAnswer{bars: bars(-62)})
	delivering := make(chan struct{})
	r.engine.gate = delivering
	r.run()
	r.worker.Request("BTC/USD", "1h", 500)
	eventually(t, "the first answer is being delivered", func() bool { return len(r.engine.delivered()) == 1 })
	r.worker.Request("BTC/USD", "1h", 500)
	close(delivering)

	calls, deliveries := r.settled()
	if len(calls) != 2 || len(deliveries) != 2 || deliveries[1].closes[0] != -62 {
		t.Errorf("%d calls and deliveries %+v, want a second fetch delivered after the first", len(calls), deliveries)
	}
}

// Once a series is gone, a failing fetch for it is not tried again and one
// in flight is given up; nothing is delivered. A series that comes back
// starts over.
func TestWarmupStopsWhenTheSeriesIsGone(t *testing.T) {
	t.Run("while a failure is waited out", func(t *testing.T) {
		r := newWarmupRig(t, historyAnswer{err: errors.New("connection refused")}, historyAnswer{bars: bars(-69)})
		r.run()
		r.worker.Request("BTC/USD", "1h", 500)
		eventually(t, "the failure is being waited out", func() bool { return len(r.waited()) == 1 })
		r.worker.Request("BTC/USD", "1h", 0)
		r.clock.Advance(time.Hour)
		calls, deliveries := r.settled()
		if len(calls) != 1 || len(deliveries) != 0 {
			t.Errorf("%d calls and %d deliveries, want the one failed call and nothing else", len(calls), len(deliveries))
		}
	})

	t.Run("while a fetch is in flight", func(t *testing.T) {
		gate := make(chan struct{})
		r := newWarmupRig(t, historyAnswer{bars: bars(-69), gate: gate}, historyAnswer{bars: bars(-68)})
		r.run()
		r.worker.Request("BTC/USD", "1h", 500)
		eventually(t, "the fetch is in flight", func() bool { return len(r.client.received()) == 1 })
		r.worker.Request("BTC/USD", "1h", 0)
		calls, deliveries := r.settled()
		if len(calls) != 1 || len(deliveries) != 0 || r.client.cancelled != 1 {
			t.Errorf("%d calls, %d deliveries, %d fetches given up; want 1, 0, 1", len(calls), len(deliveries), r.client.cancelled)
		}

		// Asking for a series nobody fetches is nothing; asking again is a
		// new request.
		r.worker.Request("ETH/USD", "1h", 0)
		r.worker.Request("BTC/USD", "1h", 500)
		calls, deliveries = r.settled()
		if len(calls) != 2 || len(deliveries) != 1 || deliveries[0].closes[0] != -68 {
			t.Errorf("after the series came back: %d calls and deliveries %+v, want a second call, delivered", len(calls), deliveries)
		}
	})

	t.Run("while the API is waited for", func(t *testing.T) {
		r := newWarmupRig(t, historyAnswer{bars: bars(9)})
		r.run()
		r.worker.Request("BTC/USD", "1min", 500)
		eventually(t, "the worker waits for the API", func() bool { return len(r.waited()) == 1 })
		r.worker.Request("BTC/USD", "1min", 0)
		r.clock.Advance(time.Hour)
		calls, deliveries := r.settled()
		if len(calls) != 0 || len(deliveries) != 0 {
			t.Errorf("%d calls and %d deliveries, want none: the series went before anything was fetched", len(calls), len(deliveries))
		}
	})

	t.Run("gone and back while a fetch is in flight", func(t *testing.T) {
		gate := make(chan struct{})
		r := newWarmupRig(t, historyAnswer{bars: bars(-69), gate: gate}, historyAnswer{bars: bars(-68)})
		r.run()
		r.worker.Request("BTC/USD", "1h", 500)
		eventually(t, "the fetch is in flight", func() bool { return len(r.client.received()) == 1 })
		r.worker.Request("BTC/USD", "1h", 0)
		r.worker.Request("BTC/USD", "1h", 600)
		calls, deliveries := r.settled()
		if len(calls) != 2 || calls[1].outputsize != 601 || len(deliveries) != 1 || r.client.overlap {
			t.Errorf("calls %+v and deliveries %+v, want a second call for 601 rows, delivered, never two at once", calls, deliveries)
		}
	})
}

// Stopping the worker ends the fetches in flight and the pauses; Run returns
// nil. An engine that has stopped ends the series' fetching without a retry.
func TestWarmupStops(t *testing.T) {
	gate := make(chan struct{})
	r := newWarmupRig(t, historyAnswer{gate: gate}, historyAnswer{err: errors.New("connection refused")})
	r.run()
	r.worker.Request("BTC/USD", "1h", 500)
	eventually(t, "the fetch is in flight", func() bool { return len(r.client.received()) == 1 })
	r.worker.Request("ETH/USD", "1h", 500)
	eventually(t, "the failure is being waited out", func() bool { return len(r.waited()) == 1 })
	r.stop()
	if !r.idle() || len(r.engine.delivered()) != 0 {
		t.Errorf("after stopping: idle = %t, %d deliveries; want idle and nothing delivered", r.idle(), len(r.engine.delivered()))
	}
	// A request after the end is not served and must not block.
	r.worker.Request("SOL/USD", "1h", 500)

	stopped := newWarmupRig(t, historyAnswer{bars: bars(-69)})
	stopped.engine.err = errors.New("stream engine has stopped")
	stopped.run()
	stopped.worker.Request("BTC/USD", "1h", 500)
	calls, deliveries := stopped.settled()
	if len(calls) != 1 || len(deliveries) != 1 || len(stopped.waited()) != 0 {
		t.Errorf("%d calls, %d deliveries, pauses %v; want one attempt and no retry", len(calls), len(deliveries), stopped.waited())
	}
}
