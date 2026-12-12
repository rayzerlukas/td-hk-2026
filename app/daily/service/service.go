// Package service evaluates rules over closed daily candles: a backtest runs
// the same compiled condition and the same fire and clear logic as the tick
// engine, with one snapshot per candle.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// The window a backtest accepts, in trading days.
const (
	MinDays = 1
	MaxDays = 365
)

// The number of rows asked for in a daily series. Which one is used depends
// only on days, so a series has two cache entries at most.
//
// The API rounds the last decimal of an indicator differently on a long
// series than on a short one (sma 20 of GBP/USD on 2026-11-19 is 1.33082 with
// 400 rows and 1.33083 with 30, 44 or 60), and the reference alerts are built
// from short series. So a backtest of the usual length reads the short series,
// which also keeps the answers small when thousands of instruments are
// fetched, and only a longer window pays for the long one.
const (
	shortSeries = 60
	longSeries  = 400 // MaxDays with its seed candle and today's open one
)

// seriesLength returns the rows to ask for: the window, the seed candle
// before it and today's candle, which is still open.
func seriesLength(days int) int {
	if days+2 <= shortSeries {
		return shortSeries
	}
	return longSeries
}

// companyReports are the endpoints that hold a company's own reports. A fund
// has none. The API answers them for a fund all the same (/earnings for SPY
// has rows), with data that is not the fund's own, while the task says the
// path does not exist for an ETF and the reference alerts are built that
// way. So for an instrument the API calls an ETF these endpoints are not
// asked at all, and their fields do not exist for it. Everything else, such
// as statistics, is the fund's own and is fetched as for a stock.
var companyReports = map[string]bool{
	"earnings":         true,
	"income_statement": true,
	"balance_sheet":    true,
	"cash_flow":        true,
}

// typeETF is the instrument type the API gives a fund in a series' meta.
const typeETF = "ETF"

// symbolWorkers bounds how many symbols of one rule are fetched and
// evaluated at the same time. The credit limiter decides how fast the calls
// really go; this only keeps a rule with thousands of symbols from starting
// thousands of goroutines at once. It is larger than one request's batch of
// symbols, so that the series of a rule with many symbols share requests
// (the API charges one credit per request, however many symbols it carries).
const symbolWorkers = 256

var (
	// ErrNotBacktestable is returned for a rule with an intraday indicator,
	// because daily candles cannot rebuild an intraday series, and for a news
	// rule, because candles hold no news.
	ErrNotBacktestable = errors.New("rule cannot be evaluated on daily candles")
	// ErrDays is returned when days is outside MinDays..MaxDays.
	ErrDays = fmt.Errorf("days must be between %d and %d", MinDays, MaxDays)
)

// MarketData is what a backtest needs from Twelve Data. *twelvedata.Client
// satisfies it through a thin adapter in this package; tests use a fake.
//
// Both series are daily, at most rows long, oldest first, and may end with
// candles that are not closed yet; each comes with the instrument's type.
// twelvedata.ErrNoData means the API has no such data for the symbol, which
// is an answer and not a failure.
type MarketData interface {
	Closes(ctx context.Context, symbol string, rows int) (twelvedata.Candles, error)
	Indicator(ctx context.Context, symbol string, ind *condition.Indicator, rows int) (twelvedata.IndicatorSeries, error)
	Document(ctx context.Context, endpoint, symbol string) (json.RawMessage, error)
}

// Firing is one alert a rule would have raised.
type Firing struct {
	Symbol string
	Date   time.Time          // the candle's date, 00:00 UTC
	Values map[string]float64 // operand values at the firing, by operand label
}

// Service runs backtests on data from Twelve Data.
type Service struct {
	data MarketData
	now  func() time.Time
	log  *slog.Logger
}

// New returns a Service reading from data. now decides which candle is still
// open; it is read on every backtest, so the window follows the calendar for
// as long as the process runs.
func New(data MarketData, now func() time.Time, log *slog.Logger) *Service {
	return &Service{data: data, now: now, log: log}
}

// Backtest returns what the rule would have fired over the last days closed
// daily candles of each of its symbols, ordered by the rule's symbol order and
// then by date. ErrNotBacktestable is returned for a rule with an intraday
// indicator and ErrDays for a window outside MinDays..MaxDays. Any failure to
// read an input fails the whole backtest: a partial result would read as
// "nothing else fired".
func (s *Service) Backtest(ctx context.Context, symbols []string, c *condition.Condition, days int) ([]Firing, error) {
	if days < MinDays || days > MaxDays {
		return nil, ErrDays
	}
	if !c.Backtestable() {
		return nil, ErrNotBacktestable
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := &run{
		ctx:    ctx,
		cancel: cancel,
		data:   s.data,
		cond:   c,
		inputs: inputsOf(c),
		days:   days,
		rows:   seriesLength(days),
		today:  dayOf(s.now()),
	}

	perSymbol := make([][]Firing, len(symbols))
	jobs := make(chan int)
	go func() {
		defer close(jobs)
		for i := range symbols {
			select {
			case jobs <- i:
			case <-ctx.Done():
				return
			}
		}
	}()
	var wg sync.WaitGroup
	for range min(symbolWorkers, len(symbols)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				perSymbol[i] = r.symbol(symbols[i])
			}
		}()
	}
	wg.Wait()

	if r.err != nil {
		return nil, r.err
	}
	// The caller's context ended before every symbol was handed out, and no
	// fetch was there to notice.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	firings := []Firing{}
	for _, fired := range perSymbol {
		firings = append(firings, fired...)
	}
	s.log.DebugContext(ctx, "backtest done", "symbols", len(symbols), "days", days, "firings", len(firings))
	return firings, nil
}

// inputs is what a condition reads from the market, worked out once per
// backtest and shared by all symbols.
type inputs struct {
	indicators []*condition.Indicator // distinct by Ref, in first-appearance order
	fields     []*condition.Field     // distinct by Ref
	endpoints  []string               // the distinct endpoints of fields
}

func inputsOf(c *condition.Condition) inputs {
	var in inputs
	seen := map[string]struct{}{}
	for _, operand := range c.Operands() {
		switch operand := operand.(type) {
		case *condition.Indicator:
			in.indicators = append(in.indicators, operand)
		case *condition.Field:
			in.fields = append(in.fields, operand)
			if _, dup := seen[operand.Endpoint]; !dup {
				seen[operand.Endpoint] = struct{}{}
				in.endpoints = append(in.endpoints, operand.Endpoint)
			}
		}
	}
	return in
}

// run is one backtest in progress.
type run struct {
	ctx    context.Context
	cancel context.CancelFunc
	data   MarketData
	cond   *condition.Condition
	inputs inputs
	days   int
	rows   int       // the series length this backtest asks for first
	today  time.Time // 00:00 UTC of the current day; candles from here on are open

	once sync.Once
	err  error // the first failure; read only after every worker has returned
}

// fail records the first failure and stops every fetch still under way. The
// fetches it interrupts fail too, with a cancellation that says nothing, so
// only the first error is kept.
func (r *run) fail(err error) {
	r.once.Do(func() {
		r.err = err
		r.cancel()
	})
}

// symbol returns the firings of one symbol, or nil if it has no candles or
// the backtest has failed.
func (r *run) symbol(symbol string) []Firing {
	data, ok := r.fetch(symbol)
	if !ok {
		return nil
	}
	return r.evaluate(symbol, data)
}

// fetch reads everything the condition needs for one symbol, the series and
// the documents concurrently. ok is false when the symbol has no candles or
// the backtest has failed.
func (r *run) fetch(symbol string) (data *symbolData, ok bool) {
	var (
		wg         sync.WaitGroup
		noCandles  atomic.Bool
		candles    twelvedata.Candles
		indicators = make([]twelvedata.IndicatorSeries, len(r.inputs.indicators))
		documents  = make([]any, len(r.inputs.endpoints))
	)
	// get runs one fetch. A missing candle series means the symbol has no
	// trading days to report; a missing document only means its fields do
	// not exist for the symbol.
	get := func(what string, series bool, fetch func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if missing := r.missing(symbol, what, fetch()); missing && series {
				noCandles.Store(true)
			}
		}()
	}
	document := func(i int) {
		endpoint := r.inputs.endpoints[i]
		get(endpoint, false, func() error {
			raw, err := r.data.Document(r.ctx, endpoint, symbol)
			if err != nil {
				return err
			}
			documents[i], err = decodeDocument(raw)
			return err
		})
	}

	for i, ind := range r.inputs.indicators {
		get(ind.Label(), true, func() (err error) {
			indicators[i], err = r.indicator(symbol, ind)
			return err
		})
	}
	// An indicator row carries its candle's close, so a rule with an
	// indicator usually needs no call for the closes.
	if len(indicators) == 0 {
		get(closesInput, true, func() (err error) {
			candles, err = r.closes(symbol)
			return err
		})
	}
	for i, endpoint := range r.inputs.endpoints {
		if !companyReports[endpoint] {
			document(i)
		}
	}
	wg.Wait()
	if r.ctx.Err() != nil || noCandles.Load() {
		return nil, false
	}

	if len(indicators) > 0 {
		var enough bool
		if candles, enough = r.candlesOf(indicators); !enough {
			// Two cases pay for this call. A few indicators (ichimoku, vwap)
			// come without their candles. And an indicator starts later than
			// the candles do, by its period: on a young symbol its rows would
			// cut the window short, and a price condition would lose days.
			var err error
			candles, err = r.closes(symbol)
			if r.missing(symbol, closesInput, err) || r.ctx.Err() != nil {
				return nil, false
			}
		}
	}

	// Whether a company report exists depends on what the symbol is, which
	// only a series' answer tells.
	if candles.Type != typeETF {
		for i, endpoint := range r.inputs.endpoints {
			if companyReports[endpoint] {
				document(i)
			}
		}
		wg.Wait()
		if r.ctx.Err() != nil {
			return nil, false
		}
	}

	data = &symbolData{
		indicators: make(map[condition.Ref]map[time.Time]float64, len(indicators)),
		fields:     make(map[condition.Ref]float64, len(r.inputs.fields)),
	}
	for _, bar := range candles.Bars {
		// Today's candle is still being built, and some indicators project
		// rows into the future; neither is a trading day that has happened.
		if day := dayOf(bar.Time); day.Before(r.today) {
			data.axis = append(data.axis, twelvedata.Bar{Time: day, Close: bar.Close})
		}
	}
	for i, ind := range r.inputs.indicators {
		ref, _ := ind.Ref()
		byDay := make(map[time.Time]float64, len(indicators[i].Rows))
		for _, row := range indicators[i].Rows {
			if v, has := row.Values[ind.Output]; has {
				byDay[dayOf(row.Time)] = v
			}
		}
		data.indicators[ref] = byDay
	}
	for _, field := range r.inputs.fields {
		for i, endpoint := range r.inputs.endpoints {
			if endpoint != field.Endpoint {
				continue
			}
			if v, has := resolveField(documents[i], field); has {
				ref, _ := field.Ref()
				data.fields[ref] = v
			}
		}
	}
	return data, true
}

// closesInput names the daily closes in an error, next to the symbol.
const closesInput = "daily closes"

// missing looks at how a fetch ended. It reports true when the API has no
// such data, which is an answer; any other error fails the backtest.
func (r *run) missing(symbol, what string, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, twelvedata.ErrNoData):
		return true
	default:
		r.fail(fmt.Errorf("%s: %s: %w", symbol, what, err))
		return false
	}
}

// closes returns the symbol's daily candles, reaching back far enough for
// the window.
func (r *run) closes(symbol string) (twelvedata.Candles, error) {
	candles, err := r.data.Closes(r.ctx, symbol, r.rows)
	if err == nil && r.tooShort(len(candles.Bars), closedRows(candles.Bars, r.today, func(b twelvedata.Bar) time.Time { return b.Time })) {
		return r.data.Closes(r.ctx, symbol, longSeries)
	}
	return candles, err
}

// indicator returns the indicator's daily series for the symbol, reaching
// back far enough for the window.
func (r *run) indicator(symbol string, ind *condition.Indicator) (twelvedata.IndicatorSeries, error) {
	series, err := r.data.Indicator(r.ctx, symbol, ind, r.rows)
	if err == nil && r.tooShort(len(series.Rows), closedRows(series.Rows, r.today, func(row twelvedata.IndicatorRow) time.Time { return row.Time })) {
		return r.data.Indicator(r.ctx, symbol, ind, longSeries)
	}
	return series, err
}

// tooShort reports whether a short series of total rows, closed of them
// dated before today, has to be read again as a long one. The length is
// chosen for a series that ends today, but an indicator can spend much of it
// on rows it projects into the future (ichimoku: 26 of them), and then the
// rows left do not reach the start of the window. A series that came back
// shorter than asked for is all the history there is; asking for more would
// bring nothing.
func (r *run) tooShort(total, closed int) bool {
	return r.rows < longSeries && total >= r.rows && closed < r.days+1
}

// closedRows counts the rows dated before today.
func closedRows[T any](rows []T, today time.Time, at func(T) time.Time) int {
	n := 0
	for _, row := range rows {
		if dayOf(at(row)).Before(today) {
			n++
		}
	}
	return n
}

// candlesOf returns the candles of the first indicator whose rows carry
// them: the dates of that series are the symbol's trading days. enough is
// false when no indicator has candles, or when those it has do not reach the
// seed of the window although the API had no more rows to give: the candles
// themselves may well go further back than the indicator does.
func (r *run) candlesOf(indicators []twelvedata.IndicatorSeries) (candles twelvedata.Candles, enough bool) {
	for _, series := range indicators {
		candles = twelvedata.Candles{Type: series.Type}
		for _, row := range series.Rows {
			if row.HasClose {
				candles.Bars = append(candles.Bars, twelvedata.Bar{Time: row.Time, Close: row.Close})
			}
		}
		if len(candles.Bars) == 0 {
			continue
		}
		closed := closedRows(candles.Bars, r.today, func(b twelvedata.Bar) time.Time { return b.Time })
		return candles, closed >= r.days+1 || len(series.Rows) >= longSeries
	}
	return candles, false
}

// evaluate walks the symbol's candles in date order and reports the firings
// inside the window. It starts on the candle before the window, the seed,
// which gives the fire bit and the previous side of crossings their state at
// the window's start and is never reported itself: a condition that was
// already true before the window does not fire on its first day.
func (r *run) evaluate(symbol string, data *symbolData) []Firing {
	window := max(0, len(data.axis)-r.days)
	start := max(0, window-1)

	// prev stays a nil interface when no candle precedes the start, which is
	// how Eval recognises a first evaluation.
	var prev condition.Snapshot
	if start > 0 {
		prev = data.at(start - 1)
	}
	var (
		firings []Firing
		active  bool
	)
	for i := start; i < len(data.axis); i++ {
		cur := data.at(i)
		holds := r.cond.Eval(prev, cur)
		if holds && !active && i >= window {
			firings = append(firings, Firing{Symbol: symbol, Date: data.axis[i].Time, Values: r.cond.Values(cur)})
		}
		// False after true re-arms the rule, exactly as on the stream.
		active = holds
		prev = cur
	}
	return firings
}

// symbolData is everything a condition can read for one symbol.
type symbolData struct {
	// axis holds the closed candles, oldest first, dated at 00:00 UTC. Its
	// dates are the symbol's trading days.
	axis []twelvedata.Bar
	// indicators maps an indicator operand to its values by date. A date
	// without an entry has no value.
	indicators map[condition.Ref]map[time.Time]float64
	// fields holds the fields that exist for the symbol. A field is the
	// current value, so it is the same on every candle.
	fields map[condition.Ref]float64
}

// at returns the snapshot of the i-th candle of the axis.
func (d *symbolData) at(i int) *snapshot {
	return &snapshot{data: d, bar: d.axis[i]}
}

// snapshot is one symbol on one closed candle.
type snapshot struct {
	data *symbolData
	bar  twelvedata.Bar
}

// Value implements condition.Snapshot.
func (s *snapshot) Value(ref condition.Ref) (float64, bool) {
	switch ref.Kind {
	case condition.RefPrice:
		return s.bar.Close, true
	case condition.RefIndicator:
		v, ok := s.data.indicators[ref][s.bar.Time]
		return v, ok
	case condition.RefField:
		v, ok := s.data.fields[ref]
		return v, ok
	default:
		return 0, false
	}
}

// dayOf returns 00:00 UTC of the day t falls on. Every date is brought to
// this form before it is compared or used as a map key, so two times on the
// same day are the same day whatever location they were built in.
func dayOf(t time.Time) time.Time {
	return t.UTC().Truncate(24 * time.Hour)
}
