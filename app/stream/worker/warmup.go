package worker

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

const (
	// maxOutputSize is the most rows the API returns for one series request.
	maxOutputSize = 5000

	// A failed fetch is tried again after warmupMinBackoff, then after twice
	// as long each time, up to warmupMaxBackoff: an API that is down is not
	// asked more than once a minute per series.
	warmupMinBackoff = 5 * time.Second
	warmupMaxBackoff = time.Minute

	// publishDelay is how long after a candle has closed the API is sure to
	// serve it. /time_series returns closed candles only, and a 1min candle
	// of BTC/USD appeared between 20 and 55 seconds after its minute ended
	// (measured on 2026-12-12).
	publishDelay = 70 * time.Second
)

// History is the Twelve Data client as the warm-up worker sees it.
type History interface {
	TimeSeries(ctx context.Context, class twelvedata.Class, symbol, interval string, outputsize int) (twelvedata.Candles, error)
}

// Warmer is the engine as the warm-up worker sees it.
type Warmer interface {
	Warm(ctx context.Context, symbol, interval string, bars []candle.Candle, noData bool) error
}

// seriesKey names the candle series of one symbol on one interval.
type seriesKey struct {
	symbol, interval string
}

// warmupJob is the fetching for one series. It exists from the first request
// until its goroutine has answered the last one.
type warmupJob struct {
	// bars is how many closed candles the series wants; 0 once the series
	// is gone.
	bars int
	// asked counts the requests. Only a fetch that began after the last
	// request answers it: an earlier one may have been too short, or have
	// been made before the candles the request is about had closed.
	asked uint64
	// since is when the last request was made: from then on the engine
	// builds the series' candles itself.
	since time.Time
	// cancel ends the fetch in flight, if there is one.
	cancel context.CancelFunc
}

// Warmup fetches the history of live candle series from /time_series when
// the engine asks for it, once the API has the last candle that closed
// before the request, and hands it back as closed candles. One goroutine
// serves one series, so a series never has two fetches in flight; how many
// requests go out at once is the client's business, and how many per minute
// the credit limiter's.
type Warmup struct {
	client History
	engine Warmer
	log    *slog.Logger
	now    func() time.Time
	after  func(time.Duration) <-chan time.Time

	mu   sync.Mutex
	jobs map[seriesKey]*warmupJob
	// ctx is Run's context, nil before Run. stopped is set when it has
	// ended: from then on no goroutine is started.
	ctx     context.Context
	stopped bool
	serving sync.WaitGroup
}

// NewWarmup returns a warm-up worker between client and engine. now decides
// which of the API's candles is still open; after is the timer between two
// attempts (time.Now and time.After in production).
func NewWarmup(client History, engine Warmer, log *slog.Logger, now func() time.Time, after func(time.Duration) <-chan time.Time) *Warmup {
	return &Warmup{
		client: client,
		engine: engine,
		log:    log,
		now:    now,
		after:  after,
		jobs:   map[seriesKey]*warmupJob{},
	}
}

// Request asks for the history of a series: bars closed candles, or 0 to say
// the series is gone. It is the function for the engine's OnWarmupNeeded: it
// never blocks and may be called before Run, in which case the fetch starts
// with Run. After Run it does nothing.
func (w *Warmup) Request(symbol, interval string, bars int) {
	key := seriesKey{symbol: symbol, interval: interval}
	w.mu.Lock()
	defer w.mu.Unlock()
	job := w.jobs[key]
	switch {
	case w.stopped:
		// Nobody is left to serve it.
	case job != nil:
		job.bars = bars
		job.asked++
		job.since = w.now()
		if job.cancel != nil {
			// The fetch in flight no longer answers the series: it is gone,
			// or it needs a fetch that begins now. Mostly that fetch is
			// still waiting for a credit, which is then never spent.
			job.cancel()
		}
	case bars > 0:
		w.jobs[key] = &warmupJob{bars: bars, asked: 1, since: w.now()}
		if w.ctx != nil {
			w.start(key)
		}
	}
}

// start runs the goroutine of a job. The caller holds w.mu.
func (w *Warmup) start(key seriesKey) {
	w.serving.Add(1)
	go func() {
		defer w.serving.Done()
		w.serve(w.ctx, key)
	}()
}

// Run serves requests until ctx is cancelled, waits for the fetches in
// flight to end and returns nil. Call it once.
func (w *Warmup) Run(ctx context.Context) error {
	w.mu.Lock()
	w.ctx = ctx
	for key := range w.jobs {
		w.start(key)
	}
	w.mu.Unlock()

	<-ctx.Done()
	// Under the lock that starting a goroutine takes, so that none is
	// started once the wait for them has begun.
	w.mu.Lock()
	w.stopped = true
	w.mu.Unlock()
	w.serving.Wait()
	return nil
}

// serve answers the requests for one series until none is open: it fetches,
// tries again after a failure for as long as the series is wanted, and
// fetches once more if the series asked again meanwhile.
func (w *Warmup) serve(ctx context.Context, key seriesKey) {
	backoff := warmupMinBackoff
	for {
		w.mu.Lock()
		job := w.jobs[key]
		if job.bars == 0 || ctx.Err() != nil {
			delete(w.jobs, key)
			w.mu.Unlock()
			return
		}
		bars, asked, since := job.bars, job.asked, job.since
		fetchCtx, cancel := context.WithCancel(ctx)
		job.cancel = cancel
		w.mu.Unlock()

		candles, noData, err := w.fetch(fetchCtx, key, bars, since)
		cancelled := fetchCtx.Err() != nil
		cancel()
		w.mu.Lock()
		job.cancel = nil
		current := job.asked == asked
		w.mu.Unlock()

		switch {
		case cancelled || !current:
			// The series is gone, has asked again or the worker is
			// stopping: the top of the loop knows which.
			backoff = warmupMinBackoff
			continue
		case err != nil:
			w.log.WarnContext(ctx, "warm-up of a candle series failed; trying again",
				"symbol", key.symbol, "interval", key.interval, "retry_in", backoff.String(), "error", err)
			select {
			case <-ctx.Done():
			case <-w.after(backoff):
			}
			backoff = min(2*backoff, warmupMaxBackoff)
			continue
		}

		if err := w.engine.Warm(ctx, key.symbol, key.interval, candles, noData); err != nil {
			if ctx.Err() == nil {
				w.log.ErrorContext(ctx, "history of a candle series not delivered to the engine",
					"symbol", key.symbol, "interval", key.interval, "error", err)
			}
			w.mu.Lock()
			delete(w.jobs, key)
			w.mu.Unlock()
			return
		}
		w.mu.Lock()
		if job.asked == asked {
			delete(w.jobs, key)
			w.mu.Unlock()
			return
		}
		// Asked again while the answer was on its way to the engine.
		w.mu.Unlock()
		backoff = warmupMinBackoff
	}
}

// fetch gets the closed candles of a series that asked at since, oldest
// first. noData says the API will never have them: the symbol or interval is
// unknown to it, or it refuses the request, which asking again would not
// change.
func (w *Warmup) fetch(ctx context.Context, key seriesKey, bars int, since time.Time) (closed []candle.Candle, noData bool, err error) {
	interval, ok := candle.Lookup(key.interval)
	if !ok {
		w.log.ErrorContext(ctx, "warm-up asked for an interval no candle is built on",
			"symbol", key.symbol, "interval", key.interval)
		return nil, true, nil
	}
	// The engine builds the candle that was open at since, and every later
	// one, from its own ticks. The candle that closed just before is the
	// API's to deliver, and the API serves a candle only some time after it
	// has closed. An answer from before that would leave a hole of one
	// candle in the series, and every indicator on it off for hours.
	if wait := interval.Start(since).Add(publishDelay).Sub(w.now()); wait > 0 {
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-w.after(wait):
		}
	}
	// One more than wanted, because the newest candle the API returns is
	// usually still open and is dropped below.
	series, err := w.client.TimeSeries(ctx, twelvedata.Warmup, key.symbol, key.interval, min(bars+1, maxOutputSize))
	var refused *twelvedata.APIError
	switch {
	case errors.Is(err, twelvedata.ErrNoData):
		return nil, true, nil
	// Only an answer about the symbol itself ends the wait for history. A
	// refusal of the key or the plan is retried: a series made ready without
	// its history has no values, which would clear a rule that has fired.
	case errors.As(err, &refused) && (refused.Code == http.StatusBadRequest || refused.Code == http.StatusNotFound):
		w.log.WarnContext(ctx, "the API refuses the history of a candle series; its indicators start from the engine's own candles",
			"symbol", key.symbol, "interval", key.interval, "error", err)
		return nil, true, nil
	case err != nil:
		return nil, false, err
	}

	now := w.now()
	closed = make([]candle.Candle, 0, len(series.Bars))
	for _, bar := range series.Bars {
		// A candle is closed once its interval is over. The API's close of
		// an open candle is only the latest price, which the engine's own
		// builder knows better.
		if bar.Time.Add(interval.Duration).After(now) {
			continue
		}
		closed = append(closed, candle.Candle{Start: bar.Time, Close: bar.Close})
	}
	return closed, false, nil
}
