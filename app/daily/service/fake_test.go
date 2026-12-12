package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// fakeData is a MarketData holding fixed series. Like the API it answers a
// series request with the newest rows it has, as many as were asked for.
// Every call is logged, and a call for something the fake was not given fails
// loudly, so that a test cannot pass on data that is not there.
type fakeData struct {
	closes     map[string][]twelvedata.Bar          // by symbol
	indicators map[string][]twelvedata.IndicatorRow // by indicatorCall
	documents  map[string]string                    // by documentCall
	types      map[string]string                    // by symbol: the instrument type every series reports
	errs       map[string]error                     // by call, instead of data

	mu    sync.Mutex
	calls []string
	rows  map[string][]int // by series call: the lengths asked for, in order
}

func newFake() *fakeData {
	return &fakeData{
		closes:     map[string][]twelvedata.Bar{},
		indicators: map[string][]twelvedata.IndicatorRow{},
		documents:  map[string]string{},
		types:      map[string]string{},
		errs:       map[string]error{},
		rows:       map[string][]int{},
	}
}

func closesCall(symbol string) string {
	return "closes " + symbol
}

// indicatorCall names a series the way the API tells them apart: by symbol,
// indicator and parameters. The output is not part of it; every output comes
// in the same response.
func indicatorCall(symbol, name string, params ...string) string {
	return fmt.Sprintf("indicator %s %s(%s)", symbol, name, strings.Join(params, ","))
}

func documentCall(endpoint, symbol string) string {
	return "document " + endpoint + " " + symbol
}

// record logs the call and returns the error planted for it.
func (f *fakeData) record(call string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	return f.errs[call]
}

// recordSeries is record for a series call, which also asks for a length.
func (f *fakeData) recordSeries(call string, rows int) error {
	f.mu.Lock()
	f.rows[call] = append(f.rows[call], rows)
	f.mu.Unlock()
	return f.record(call)
}

// asked returns the lengths the series call was made with, in order.
func (f *fakeData) asked(call string) []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.rows[call])
}

// newest returns the last n rows of a series that is oldest first.
func newest[T any](series []T, n int) []T {
	return series[max(0, len(series)-n):]
}

// log returns the calls made so far, sorted: fetches run concurrently, so
// their order means nothing.
func (f *fakeData) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Sorted(slices.Values(f.calls))
}

func (f *fakeData) Closes(_ context.Context, symbol string, rows int) (twelvedata.Candles, error) {
	call := closesCall(symbol)
	if err := f.recordSeries(call, rows); err != nil {
		return twelvedata.Candles{}, err
	}
	bars, ok := f.closes[symbol]
	if !ok {
		return twelvedata.Candles{}, fmt.Errorf("fake has no data for %q", call)
	}
	return twelvedata.Candles{Bars: newest(bars, rows), Type: f.types[symbol]}, nil
}

func (f *fakeData) Indicator(_ context.Context, symbol string, ind *condition.Indicator, rows int) (twelvedata.IndicatorSeries, error) {
	params := make([]string, len(ind.Params))
	for i, p := range ind.Params {
		params[i] = p.Name + "=" + p.Value
	}
	call := indicatorCall(symbol, ind.Name, params...)
	if err := f.recordSeries(call, rows); err != nil {
		return twelvedata.IndicatorSeries{}, err
	}
	if ind.Interval != condition.DailyInterval {
		return twelvedata.IndicatorSeries{}, fmt.Errorf("fake asked for interval %q in %q", ind.Interval, call)
	}
	series, ok := f.indicators[call]
	if !ok {
		return twelvedata.IndicatorSeries{}, fmt.Errorf("fake has no data for %q", call)
	}
	return twelvedata.IndicatorSeries{Rows: newest(series, rows), Type: f.types[symbol]}, nil
}

// Document answers ErrNoData for a document the fake was not given, as the
// API does for a symbol that has no such fundamentals.
func (f *fakeData) Document(_ context.Context, endpoint, symbol string) (json.RawMessage, error) {
	call := documentCall(endpoint, symbol)
	if err := f.record(call); err != nil {
		return nil, err
	}
	doc, ok := f.documents[call]
	if !ok {
		return nil, twelvedata.ErrNoData
	}
	return json.RawMessage(doc), nil
}

// lastClosed is the newest closed candle at testNow.
const lastClosed = "2026-12-11"

var testNow = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newService returns a Service whose clock stands at testNow.
func newService(data MarketData) *Service {
	return New(data, func() time.Time { return testNow }, discardLog())
}

func date(s string) time.Time {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		panic(err)
	}
	return t
}

// datesEnding returns n consecutive calendar days, the last one being last.
func datesEnding(last string, n int) []time.Time {
	dates := make([]time.Time, n)
	for i := range dates {
		dates[i] = date(last).AddDate(0, 0, i-(n-1))
	}
	return dates
}

// candles returns daily candles with these closes on consecutive calendar
// days, the last one on the day last.
func candles(last string, closes ...float64) []twelvedata.Bar {
	bars := make([]twelvedata.Bar, len(closes))
	for i, day := range datesEnding(last, len(closes)) {
		bars[i] = twelvedata.Bar{Time: day, Close: closes[i]}
	}
	return bars
}

// series returns indicator rows on consecutive calendar days ending on last,
// each with one output and its candle, whose close is 100.
func series(last, output string, values ...float64) []twelvedata.IndicatorRow {
	rows := make([]twelvedata.IndicatorRow, len(values))
	for i, day := range datesEnding(last, len(values)) {
		rows[i] = twelvedata.IndicatorRow{Time: day, Close: 100, HasClose: true, Values: map[string]float64{output: values[i]}}
	}
	return rows
}

// withoutCandles strips the candles off a series, which is how the API sends
// ichimoku and vwap.
func withoutCandles(rows []twelvedata.IndicatorRow) []twelvedata.IndicatorRow {
	out := make([]twelvedata.IndicatorRow, len(rows))
	for i, row := range rows {
		out[i] = twelvedata.IndicatorRow{Time: row.Time, Values: row.Values}
	}
	return out
}

// repeat returns n values that go through pattern again and again.
func repeat(n int, pattern ...float64) []float64 {
	values := make([]float64, n)
	for i := range values {
		values[i] = pattern[i%len(pattern)]
	}
	return values
}

func parse(t *testing.T, cond string) *condition.Condition {
	t.Helper()
	c, err := condition.Parse(json.RawMessage(cond))
	if err != nil {
		t.Fatalf("condition %s: %v", cond, err)
	}
	return c
}

// backtest runs a backtest that must succeed and returns its firings as
// "SYMBOL 2026-12-11" strings, in the order returned.
func backtest(t *testing.T, s *Service, symbols []string, cond string, days int) []string {
	t.Helper()
	firings, err := s.Backtest(context.Background(), symbols, parse(t, cond), days)
	if err != nil {
		t.Fatalf("Backtest error: %v", err)
	}
	if firings == nil {
		t.Error("Backtest returned a nil slice; an empty result must be an empty list")
	}
	return fired(firings)
}

func fired(firings []Firing) []string {
	out := make([]string, len(firings))
	for i, f := range firings {
		out[i] = f.Symbol + " " + f.Date.Format(time.DateOnly)
	}
	return out
}

// Conditions the tests share.
const (
	priceAbove10        = `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`
	priceCrossesAbove10 = `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}`
	rsiBelow30          = `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`
)
