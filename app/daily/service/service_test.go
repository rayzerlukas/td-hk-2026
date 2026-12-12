package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

const (
	priceCrossesEitherWay = `{"any": [` + priceCrossesAbove10 + `, {"left": {"price": {}}, "op": "crosses_below", "right": {"value": 10}}]}`
	rsiCall               = "indicator X rsi(time_period=14)"
)

// The candle before the window sets the starting state and is never
// reported; a series too short to have one starts without a previous candle.
func TestWindowAndSeed(t *testing.T) {
	tests := []struct {
		name   string
		cond   string
		closes []float64 // consecutive days ending on lastClosed
		days   int
		want   []string
	}{
		{"true on the seed and on day 1: no firing", priceAbove10, []float64{11, 12}, 1, []string{}},
		{"false on the seed, true on day 1: fires", priceAbove10, []float64{9, 12}, 1, []string{"X 2026-12-11"}},
		{"crossing between the seed and day 1: fires", priceCrossesAbove10, []float64{9, 12}, 1, []string{"X 2026-12-11"}},
		{"a crossing on the seed itself is not reported", priceCrossesAbove10, []float64{9, 12, 13}, 1, []string{}},
		{"a firing on the seed is not reported, a later one is",
			priceAbove10, []float64{11, 5, 12}, 2, []string{"X 2026-12-11"}},
		// The seed has a candle before it, so the crossing it completes
		// counts for the state: the rule is already true when the window
		// opens and the opposite crossing on day 1 does not fire again.
		{"the seed is evaluated against the candle before it",
			priceCrossesEitherWay, []float64{9, 11, 9}, 1, []string{}},
		{"without the candle before the seed the same day fires",
			priceCrossesEitherWay, []float64{11, 9}, 1, []string{"X 2026-12-11"}},

		{"no seed: a level fires on the first candle", priceAbove10, []float64{11, 12}, 5, []string{"X 2026-12-10"}},
		{"no seed: a level fires on the first candle when days equals the length",
			priceAbove10, []float64{11, 12}, 2, []string{"X 2026-12-10"}},
		{"no seed: a crossing cannot fire on the first candle", priceCrossesAbove10, []float64{11, 12}, 5, []string{}},
		{"no seed: a crossing fires on the second candle", priceCrossesAbove10, []float64{9, 12}, 2, []string{"X 2026-12-11"}},

		{"re-arm: true, false, true fires twice",
			priceAbove10, []float64{5, 11, 5, 11}, 3, []string{"X 2026-12-09", "X 2026-12-11"}},
		{"stays true: one firing", priceAbove10, []float64{5, 11, 12, 13}, 3, []string{"X 2026-12-09"}},
		{"equal is not above", priceAbove10, []float64{5, 10, 10}, 2, []string{}},

		{"days 1 reports only the last candle", priceAbove10, []float64{5, 11, 5, 11, 5, 11}, 1, []string{"X 2026-12-11"}},
		{"days 1 with nothing on the last candle", priceAbove10, []float64{5, 11, 5, 11, 5}, 1, []string{}},
		{"firings before the window are left out",
			priceAbove10, []float64{11, 5, 11, 5, 11, 5, 11}, 3, []string{"X 2026-12-09", "X 2026-12-11"}},
		{"days larger than the series", priceAbove10, []float64{5, 11, 5, 11}, 365, []string{"X 2026-12-09", "X 2026-12-11"}},
		{"a single candle", priceAbove10, []float64{11}, 30, []string{"X 2026-12-11"}},
		{"no candles at all", priceAbove10, nil, 30, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			fake.closes["X"] = candles(lastClosed, tt.closes...)
			got := backtest(t, newService(fake), []string{"X"}, tt.cond, tt.days)
			if !slices.Equal(got, tt.want) {
				t.Errorf("fired %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFiringValues(t *testing.T) {
	const cond = `{"all": [` + rsiBelow30 + `,
		{"left": {"price": {}}, "op": "gt", "right": {"field": "statistics.floor"}}]}`
	fake := newFake()
	fake.indicators[rsiCall] = []twelvedata.IndicatorRow{
		{Time: date("2026-12-10"), Close: 100, HasClose: true, Values: map[string]float64{"rsi": 55}},
		{Time: date("2026-12-11"), Close: 101.5, HasClose: true, Values: map[string]float64{"rsi": 25.5}},
	}
	fake.documents[documentCall("statistics", "X")] = `{"statistics": {"floor": 90}}`

	firings, err := newService(fake).Backtest(context.Background(), []string{"X"}, parse(t, cond), 1)
	if err != nil {
		t.Fatalf("Backtest error: %v", err)
	}
	if len(firings) != 1 {
		t.Fatalf("fired %v, want one firing", fired(firings))
	}
	got := firings[0]
	if got.Symbol != "X" || !got.Date.Equal(date("2026-12-11")) || got.Date.Location() != time.UTC {
		t.Errorf("firing = %s at %v, want X at 2026-12-11 00:00 UTC", got.Symbol, got.Date)
	}
	want := map[string]float64{"price": 101.5, "rsi(1day,time_period=14)": 25.5, "statistics.floor": 90}
	if !maps.Equal(got.Values, want) {
		t.Errorf("values = %v, want %v", got.Values, want)
	}
}

// The API returns today's candle while it is still being built, and some
// indicators (ichimoku) return rows weeks into the future. Neither may move
// the window or take part in the evaluation.
func TestOpenAndFutureRowsAreDropped(t *testing.T) {
	closed := series(lastClosed, "rsi", 50, 20, 50, 20)
	want := []string{"X 2026-12-09", "X 2026-12-11"}

	ahead := []string{"2026-12-12"}
	for _, day := range datesEnding("2027-01-02", 21) {
		ahead = append(ahead, day.Format(time.DateOnly))
	}
	tests := []struct {
		name  string
		extra []string // dates of rows after the last closed candle
	}{
		{"closed candles only", nil},
		{"today's open candle", []string{"2026-12-12"}},
		{"today and three weeks ahead", ahead},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			rows := slices.Clone(closed)
			for i, day := range tt.extra {
				// Alternating, so that an extra row would fire or re-arm.
				rows = append(rows, twelvedata.IndicatorRow{
					Time: date(day), Close: 100, HasClose: true, Values: map[string]float64{"rsi": float64(5 + 90*(i%2))},
				})
			}
			fake.indicators[rsiCall] = rows
			if got := backtest(t, newService(fake), []string{"X"}, rsiBelow30, 3); !slices.Equal(got, want) {
				t.Errorf("fired %v, want %v", got, want)
			}
		})
	}

	t.Run("a candle stamped later on the last closed day still counts", func(t *testing.T) {
		fake := newFake()
		fake.closes["X"] = []twelvedata.Bar{
			{Time: date("2026-12-10"), Close: 5},
			{Time: date("2026-12-11").Add(23 * time.Hour), Close: 11},
			{Time: date("2026-12-12").Add(time.Minute), Close: 5},
		}
		firings, err := newService(fake).Backtest(context.Background(), []string{"X"}, parse(t, priceAbove10), 1)
		if err != nil {
			t.Fatalf("Backtest error: %v", err)
		}
		if len(firings) != 1 || !firings[0].Date.Equal(date("2026-12-11")) {
			t.Errorf("fired %v, want one firing dated 2026-12-11 00:00", firings)
		}
	})
}

// The engine runs for days. A candle that was open becomes a trading day at
// the next UTC midnight, and the window moves with it.
func TestWindowFollowsTheClock(t *testing.T) {
	fake := newFake()
	fake.closes["X"] = candles("2026-12-13", 5, 11, 5, 11, 5) // 12-09 .. 12-13
	now := testNow
	svc := New(fake, func() time.Time { return now }, discardLog())

	steps := []struct {
		now  time.Time
		want []string
	}{
		{testNow, []string{"X 2026-12-10"}},
		{time.Date(2026, 12, 12, 23, 59, 59, 0, time.UTC), []string{"X 2026-12-10"}},
		{time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), []string{"X 2026-12-12"}},
		// The same moment in a zone east of UTC: the day is the UTC day.
		{time.Date(2026, 12, 13, 4, 0, 0, 0, time.FixedZone("GST", 4*3600)), []string{"X 2026-12-12"}},
		{time.Date(2026, 12, 14, 0, 0, 1, 0, time.UTC), []string{"X 2026-12-12"}},
	}
	for _, step := range steps {
		now = step.now
		if got := backtest(t, svc, []string{"X"}, priceAbove10, 2); !slices.Equal(got, step.want) {
			t.Errorf("at %s: fired %v, want %v", step.now.Format(time.RFC3339), got, step.want)
		}
	}
}

func TestSymbols(t *testing.T) {
	noData := fmt.Errorf("symbol not found: %w", twelvedata.ErrNoData)

	t.Run("firings follow the rule's symbol order, then the date", func(t *testing.T) {
		fake := newFake()
		fake.closes["B"] = candles(lastClosed, 5, 11, 5, 11)
		fake.closes["A"] = candles(lastClosed, 5, 5, 11, 11)
		fake.closes["C"] = candles(lastClosed, 5, 5, 5, 5)
		got := backtest(t, newService(fake), []string{"B", "C", "A"}, priceAbove10, 3)
		want := []string{"B 2026-12-09", "B 2026-12-11", "A 2026-12-10"}
		if !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("each symbol has its own trading days", func(t *testing.T) {
		fake := newFake()
		// A trades every day, B's newest candle is two days old.
		fake.closes["A"] = candles(lastClosed, 5, 11, 5, 11)
		fake.closes["B"] = candles("2026-12-09", 5, 11, 5, 11)
		got := backtest(t, newService(fake), []string{"A", "B"}, priceAbove10, 2)
		want := []string{"A 2026-12-11", "B 2026-12-09"}
		if !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("more symbols than workers keep their order", func(t *testing.T) {
		fake := newFake()
		var symbols, want []string
		for i := range 5 * symbolWorkers {
			symbol := fmt.Sprintf("S%02d", i)
			symbols = append(symbols, symbol)
			fake.closes[symbol] = candles(lastClosed, 5, 11)
			want = append(want, symbol+" "+lastClosed)
		}
		if got := backtest(t, newService(fake), symbols, priceAbove10, 30); !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("a symbol without closes yields nothing, the others still report", func(t *testing.T) {
		fake := newFake()
		fake.closes["A"] = candles(lastClosed, 5, 11)
		fake.closes["C"] = candles(lastClosed, 5, 11)
		fake.errs[closesCall("NOPE")] = noData
		got := backtest(t, newService(fake), []string{"A", "NOPE", "C"}, priceAbove10, 30)
		if want := []string{"A 2026-12-11", "C 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("a symbol without the indicator yields nothing, the others still report", func(t *testing.T) {
		fake := newFake()
		fake.indicators["indicator A rsi(time_period=14)"] = series(lastClosed, "rsi", 50, 20)
		fake.errs["indicator NOPE rsi(time_period=14)"] = noData
		got := backtest(t, newService(fake), []string{"NOPE", "A"}, rsiBelow30, 1)
		if want := []string{"A 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("no symbol has data", func(t *testing.T) {
		fake := newFake()
		fake.errs[closesCall("NOPE")] = noData
		if got := backtest(t, newService(fake), []string{"NOPE"}, priceAbove10, 30); len(got) != 0 {
			t.Errorf("fired %v, want nothing", got)
		}
	})
}

// A backtest that could not read one of its inputs must not answer as if
// the rest were the whole result.
func TestFailures(t *testing.T) {
	upstream := errors.New("502 from upstream")
	const twoIndicators = `{"all": [` + rsiBelow30 + `,
		{"left": {"price": {}}, "op": "lt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}]}`
	const withField = `{"all": [` + priceAbove10 + `,
		{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": 0}}]}`

	tests := []struct {
		name    string
		cond    string
		symbols []string
		failing string
	}{
		{"closes of one symbol", priceAbove10, []string{"A", "B", "C"}, closesCall("B")},
		{"closes of the last symbol", priceAbove10, []string{"A", "B", "C"}, closesCall("C")},
		{"an indicator", rsiBelow30, []string{"A", "B"}, "indicator B rsi(time_period=14)"},
		{"the second indicator", twoIndicators, []string{"A", "B"}, "indicator A sma(time_period=20)"},
		{"a fundamentals document", withField, []string{"A", "B"}, documentCall("earnings", "A")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			for _, symbol := range tt.symbols {
				fake.closes[symbol] = candles(lastClosed, 5, 11)
				fake.indicators[indicatorCall(symbol, "rsi", "time_period=14")] = series(lastClosed, "rsi", 50, 20)
				fake.indicators[indicatorCall(symbol, "sma", "time_period=20")] = series(lastClosed, "sma", 200, 200)
				fake.documents[documentCall("earnings", symbol)] = `{"earnings": [{"surprise_prc": 1}]}`
			}
			fake.errs[tt.failing] = upstream

			firings, err := newService(fake).Backtest(context.Background(), tt.symbols, parse(t, tt.cond), 30)
			if !errors.Is(err, upstream) {
				t.Fatalf("Backtest error = %v, want the upstream failure", err)
			}
			if firings != nil {
				t.Errorf("Backtest returned %v next to an error", fired(firings))
			}
		})
	}

	t.Run("a failure wins over a symbol without data", func(t *testing.T) {
		fake := newFake()
		fake.errs[closesCall("NOPE")] = twelvedata.ErrNoData
		fake.errs[closesCall("B")] = upstream
		_, err := newService(fake).Backtest(context.Background(), []string{"NOPE", "B"}, parse(t, priceAbove10), 30)
		if !errors.Is(err, upstream) {
			t.Errorf("Backtest error = %v, want the upstream failure", err)
		}
	})

	t.Run("the error names the symbol and the input", func(t *testing.T) {
		fake := newFake()
		fake.errs["indicator A rsi(time_period=14)"] = upstream
		_, err := newService(fake).Backtest(context.Background(), []string{"A"}, parse(t, rsiBelow30), 30)
		if want := "A: rsi(1day,time_period=14): 502 from upstream"; err == nil || err.Error() != want {
			t.Errorf("Backtest error = %v, want %q", err, want)
		}
	})

	t.Run("a parameter the API rejects reaches the caller as the API's error", func(t *testing.T) {
		fake := newFake()
		fake.indicators["indicator A rsi(time_period=14)"] = series(lastClosed, "rsi", 50, 20)
		fake.errs["indicator B rsi(time_period=14)"] = fmt.Errorf("request /rsi: %w", &twelvedata.APIError{Code: 400, Message: "bad period"})
		_, err := newService(fake).Backtest(context.Background(), []string{"A", "B"}, parse(t, rsiBelow30), 1)
		var apiErr *twelvedata.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != 400 || apiErr.Message != "bad period" {
			t.Errorf("Backtest error = %v, want the *twelvedata.APIError 400", err)
		}
	})

	t.Run("a document that is not JSON", func(t *testing.T) {
		fake := newFake()
		fake.closes["A"] = candles(lastClosed, 5, 11)
		fake.documents[documentCall("earnings", "A")] = `<html>bad gateway</html>`
		if _, err := newService(fake).Backtest(context.Background(), []string{"A"}, parse(t, withField), 30); err == nil {
			t.Error("Backtest returned no error for a document that is not JSON")
		}
	})

	t.Run("the caller's context has ended", func(t *testing.T) {
		fake := newFake()
		fake.closes["A"] = candles(lastClosed, 5, 11)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		firings, err := newService(fake).Backtest(ctx, []string{"A"}, parse(t, priceAbove10), 30)
		if !errors.Is(err, context.Canceled) || firings != nil {
			t.Errorf("Backtest = %v, %v; want context.Canceled and no firings", fired(firings), err)
		}
	})
}

func TestRejectedRequests(t *testing.T) {
	fake := newFake()
	fake.closes["A"] = candles(lastClosed, 5, 11)
	svc := newService(fake)

	for _, days := range []int{-1, 0, 366, 100000} {
		if _, err := svc.Backtest(context.Background(), []string{"A"}, parse(t, priceAbove10), days); !errors.Is(err, ErrDays) {
			t.Errorf("days %d: error = %v, want ErrDays", days, err)
		}
	}
	for _, days := range []int{1, 365} {
		if _, err := svc.Backtest(context.Background(), []string{"A"}, parse(t, priceAbove10), days); err != nil {
			t.Errorf("days %d: error = %v, want none", days, err)
		}
	}

	const intraday = `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`
	if _, err := svc.Backtest(context.Background(), []string{"A"}, parse(t, intraday), 30); !errors.Is(err, ErrNotBacktestable) {
		t.Errorf("intraday rule: error = %v, want ErrNotBacktestable", err)
	}
	if got, want := fake.log(), []string{closesCall("A"), closesCall("A")}; !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v: a rejected request must not fetch", got, want)
	}
}

// Every call costs a credit, so a backtest asks for exactly what the
// condition reads and for nothing twice.
func TestFetchesOnlyWhatTheConditionNeeds(t *testing.T) {
	const (
		sma20  = `{"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}`
		rsi14  = `{"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}`
		price  = `{"price": {}}`
		eps    = `{"field": "earnings.earnings.0.eps_actual"}`
		epsEst = `{"field": "earnings.earnings.0.eps_estimate"}`
		pe     = `{"field": "statistics.valuations_metrics.trailing_pe"}`
	)
	compare := func(left, op, right string) string {
		return `{"left": ` + left + `, "op": "` + op + `", "right": ` + right + `}`
	}
	tests := []struct {
		name string
		cond string
		want []string
	}{
		{"price only: the closes", priceAbove10, []string{"closes X"}},
		{"price twice: the closes once",
			`{"any": [` + priceAbove10 + `, ` + priceCrossesAbove10 + `]}`, []string{"closes X"}},
		{"an indicator: no closes", rsiBelow30, []string{rsiCall}},
		{"price and an indicator: no closes",
			compare(price, "gt", sma20), []string{"indicator X sma(time_period=20)"}},
		{"the same indicator twice: one call",
			`{"any": [` + compare(rsi14, "lt", `{"value": 30}`) + `, ` + compare(rsi14, "gt", `{"value": 70}`) + `]}`,
			[]string{rsiCall}},
		{"the same indicator written another way: one call",
			`{"any": [` + rsiBelow30 + `, ` +
				compare(`{"indicator": {"interval": "1day", "time_period": 14.0, "name": "rsi"}}`, "gt", `{"value": 70}`) + `]}`,
			[]string{rsiCall}},
		{"two indicators: one call each",
			`{"all": [` + rsiBelow30 + `, ` + compare(price, "lt", sma20) + `]}`,
			[]string{rsiCall, "indicator X sma(time_period=20)"}},
		{"a field and the price: the closes and the document",
			`{"all": [` + priceAbove10 + `, ` + compare(eps, "gt", `{"value": 0}`) + `]}`,
			[]string{"closes X", "document earnings X"}},
		{"only fields: the closes give the trading days",
			compare(eps, "gt", epsEst), []string{"closes X", "document earnings X"}},
		{"two fields of one endpoint: one document",
			`{"all": [` + compare(eps, "gt", epsEst) + `, ` + compare(eps, "gt", `{"value": 0}`) + `]}`,
			[]string{"closes X", "document earnings X"}},
		{"fields of two endpoints and an indicator",
			`{"all": [` + compare(eps, "gt", `{"value": 0}`) + `, ` + compare(pe, "lt", `{"value": 50}`) + `, ` + rsiBelow30 + `]}`,
			[]string{"document earnings X", "document statistics X", rsiCall}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			fake.closes["X"] = candles(lastClosed, 5, 11)
			fake.indicators[rsiCall] = series(lastClosed, "rsi", 50, 20)
			fake.indicators["indicator X sma(time_period=20)"] = series(lastClosed, "sma", 200, 200)
			// One day and its seed: both series are long enough for that.
			backtest(t, newService(fake), []string{"X"}, tt.cond, 1)
			if got := fake.log(); !slices.Equal(got, tt.want) {
				t.Errorf("calls = %v, want %v", got, tt.want)
			}
		})
	}
}

// The first indicator's rows are the trading days. Another indicator that
// has no row for one of them has no value on that day.
func TestIndicatorWithoutValueOnADate(t *testing.T) {
	const cond = `{"any": [
		{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "gt", "right": {"value": 1000}},
		{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}, "op": "gt", "right": {"value": 0}}]}`
	const smaCall = "indicator X sma(time_period=20)"

	t.Run("no row for the date", func(t *testing.T) {
		fake := newFake()
		fake.indicators[rsiCall] = series(lastClosed, "rsi", 50, 50, 50, 50) // 12-08 .. 12-11
		sma := series(lastClosed, "sma", 7, 7, 7, 7)
		fake.indicators[smaCall] = slices.Delete(sma, 2, 3) // no 12-10
		// True on the seed and on 12-09, no value on 12-10, true again on 12-11.
		got := backtest(t, newService(fake), []string{"X"}, cond, 3)
		if want := []string{"X 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("a row without the output", func(t *testing.T) {
		fake := newFake()
		fake.indicators[rsiCall] = series(lastClosed, "rsi", 50, 50, 50, 50)
		sma := series(lastClosed, "sma", 7, 7, 7, 7)
		sma[2].Values = map[string]float64{}
		fake.indicators[smaCall] = sma
		got := backtest(t, newService(fake), []string{"X"}, cond, 3)
		if want := []string{"X 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("a date only the second indicator has is not a trading day", func(t *testing.T) {
		fake := newFake()
		fake.indicators[rsiCall] = series("2026-12-10", "rsi", 50, 50, 50)
		fake.indicators[smaCall] = []twelvedata.IndicatorRow{
			{Time: date("2026-12-11"), Close: 100, HasClose: true, Values: map[string]float64{"sma": 7}},
		}
		if got := backtest(t, newService(fake), []string{"X"}, cond, 2); len(got) != 0 {
			t.Errorf("fired %v, want nothing", got)
		}
	})

	t.Run("the price is the close in the indicator's row", func(t *testing.T) {
		const priceAboveSMA = `{"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}`
		fake := newFake()
		fake.indicators[smaCall] = []twelvedata.IndicatorRow{
			{Time: date("2026-12-09"), Close: 9, HasClose: true, Values: map[string]float64{"sma": 10}},
			{Time: date("2026-12-10"), Close: 11, HasClose: true, Values: map[string]float64{"sma": 10}},
			{Time: date("2026-12-11"), Close: 12, HasClose: true, Values: map[string]float64{"sma": 10}},
		}
		got := backtest(t, newService(fake), []string{"X"}, priceAboveSMA, 2)
		if want := []string{"X 2026-12-10"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
}

// An indicator with several lines is one series; the rule's output picks
// the line.
func TestIndicatorOutputs(t *testing.T) {
	macd := func(last string, rows ...[3]float64) []twelvedata.IndicatorRow {
		out := make([]twelvedata.IndicatorRow, len(rows))
		for i, day := range datesEnding(last, len(rows)) {
			out[i] = twelvedata.IndicatorRow{Time: day, Close: 100, HasClose: true, Values: map[string]float64{
				"macd": rows[i][0], "macd_signal": rows[i][1], "macd_hist": rows[i][2],
			}}
		}
		return out
	}
	fake := newFake()
	// The three lines turn positive on three different days.
	fake.indicators["indicator X macd()"] = macd(lastClosed,
		[3]float64{-1, -1, -1},
		[3]float64{2, -1, -1},
		[3]float64{2, 3, -1},
		[3]float64{2, 3, 4},
	)
	fake.indicators["indicator X bbands(time_period=20)"] = []twelvedata.IndicatorRow{
		{Time: date("2026-12-10"), Close: 100, HasClose: true, Values: map[string]float64{"upper_band": -1, "middle_band": 5, "lower_band": 5}},
		{Time: date("2026-12-11"), Close: 100, HasClose: true, Values: map[string]float64{"upper_band": 110, "middle_band": -5, "lower_band": -5}},
	}
	svc := newService(fake)

	positive := func(indicator string) string {
		return `{"left": {"indicator": ` + indicator + `}, "op": "gt", "right": {"value": 0}}`
	}
	tests := []struct {
		name      string
		indicator string
		days      int // all the fake's rows but the first, which is the seed
		want      string
		label     string
		value     float64
	}{
		{"macd without output reads macd", `{"name": "macd", "interval": "1day"}`,
			3, "X 2026-12-09", "macd(1day)", 2},
		{"macd with output macd", `{"name": "macd", "interval": "1day", "output": "macd"}`,
			3, "X 2026-12-09", "macd(1day)", 2},
		{"macd_signal", `{"name": "macd", "interval": "1day", "output": "macd_signal"}`,
			3, "X 2026-12-10", "macd.macd_signal(1day)", 3},
		{"macd_hist", `{"name": "macd", "interval": "1day", "output": "macd_hist"}`,
			3, "X 2026-12-11", "macd.macd_hist(1day)", 4},
		{"bbands without output reads upper_band", `{"name": "bbands", "interval": "1day", "time_period": 20}`,
			1, "X 2026-12-11", "bbands.upper_band(1day,time_period=20)", 110},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			firings, err := svc.Backtest(context.Background(), []string{"X"}, parse(t, positive(tt.indicator)), tt.days)
			if err != nil {
				t.Fatalf("Backtest error: %v", err)
			}
			if got := fired(firings); !slices.Equal(got, []string{tt.want}) {
				t.Fatalf("fired %v, want [%s]", got, tt.want)
			}
			if want := map[string]float64{tt.label: tt.value}; !maps.Equal(firings[0].Values, want) {
				t.Errorf("values = %v, want %v", firings[0].Values, want)
			}
		})
	}

	t.Run("two lines of one indicator in one rule", func(t *testing.T) {
		const cond = `{"left": {"indicator": {"name": "macd", "interval": "1day"}}, "op": "crosses_above",
			"right": {"indicator": {"name": "macd", "interval": "1day", "output": "macd_signal"}}}`
		got := backtest(t, svc, []string{"X"}, cond, 3)
		if want := []string{"X 2026-12-09"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})
}

// ichimoku and vwap come without their candles, and ichimoku with rows
// weeks into the future. Their values still count by date; the trading days
// and closes come from another indicator of the rule, or from the closes.
func TestIndicatorsWithoutCandles(t *testing.T) {
	const (
		kijunAbove0  = `{"left": {"indicator": {"name": "ichimoku", "interval": "1day", "output": "kijun_sen"}}, "op": "gt", "right": {"value": 0}}`
		vwapAbove0   = `{"left": {"indicator": {"name": "vwap", "interval": "1day"}}, "op": "gt", "right": {"value": 0}}`
		smaBelow1000 = `{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}, "op": "lt", "right": {"value": 1000}}`
		priceAbove99 = `{"left": {"price": {}}, "op": "gt", "right": {"value": 99}}`

		ichimokuCall = "indicator X ichimoku()"
		vwapCall     = "indicator X vwap()"
		smaCall      = "indicator X sma(time_period=20)"
	)
	all := func(conds ...string) string {
		return `{"all": [` + strings.Join(conds, ", ") + `]}`
	}
	// Eight closed candles, 12-04 .. 12-11, and today's open one.
	closes := candles("2026-12-12", 5, 11, 12, 5, 11, 5, 5, 11, 5)
	priceAlone := []string{"X 2026-12-05", "X 2026-12-08", "X 2026-12-11"}
	// ichimoku: a value on every closed day, then rows up to 26 days ahead
	// that carry only the spans.
	ichimoku := withoutCandles(series("2026-12-12", "kijun_sen", 1, 1, 1, 1, 1, 1, 1, 1, 1))
	for _, day := range datesEnding("2027-01-07", 26) {
		ichimoku = append(ichimoku, twelvedata.IndicatorRow{Time: day, Values: map[string]float64{"senkou_span_a": 1}})
	}
	newFake := func() *fakeData {
		fake := newFake()
		fake.closes["X"] = closes
		fake.indicators[ichimokuCall] = ichimoku
		fake.indicators[vwapCall] = withoutCandles(series("2026-12-12", "vwap", 7, 7, 7, 7, 7, 7, 7, 7, 7))
		// sma's rows carry candles of their own: the close is 100 on every
		// other day, which the symbol's closes above never reach.
		sma := series("2026-12-12", "sma", 9, 9, 9, 9, 9, 9, 9, 9, 9)
		for i := range sma {
			sma[i].Close = float64(5 + 95*(i%2))
		}
		fake.indicators[smaCall] = sma
		return fake
	}

	tests := []struct {
		name  string
		cond  string
		days  int
		want  []string
		calls []string
	}{
		{"the price rule alone", priceCrossesAbove10, 7, priceAlone, []string{"closes X"}},
		{"ichimoku and the price: the same days, closes fetched once",
			all(kijunAbove0, priceCrossesAbove10), 7, priceAlone, []string{"closes X", ichimokuCall}},
		{"the price first, ichimoku second",
			all(priceCrossesAbove10, kijunAbove0), 7, priceAlone, []string{"closes X", ichimokuCall}},
		{"vwap and the price", all(vwapAbove0, priceCrossesAbove10), 7, priceAlone, []string{"closes X", vwapCall}},
		{"only indicators without candles: closes fetched once",
			all(kijunAbove0, vwapAbove0, priceCrossesAbove10), 7, priceAlone, []string{"closes X", ichimokuCall, vwapCall}},
		{"ichimoku alone: true since before the window", kijunAbove0, 7, []string{}, []string{"closes X", ichimokuCall}},
		{"ichimoku alone, the series starts inside the window",
			kijunAbove0, 30, []string{"X 2026-12-04"}, []string{"closes X", ichimokuCall}},

		// sma's rows have candles, so they are the trading days and the
		// price; the closes are never asked for.
		{"one without candles and one with: the axis is the one with",
			all(kijunAbove0, smaBelow1000, priceAbove99), 7,
			[]string{"X 2026-12-05", "X 2026-12-07", "X 2026-12-09", "X 2026-12-11"}, []string{ichimokuCall, smaCall}},
		{"the one with candles first",
			all(smaBelow1000, priceAbove99, kijunAbove0), 7,
			[]string{"X 2026-12-05", "X 2026-12-07", "X 2026-12-09", "X 2026-12-11"}, []string{ichimokuCall, smaCall}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			if got := backtest(t, newService(fake), []string{"X"}, tt.cond, tt.days); !slices.Equal(got, tt.want) {
				t.Errorf("fired %v, want %v", got, tt.want)
			}
			if got := fake.log(); !slices.Equal(got, tt.calls) {
				t.Errorf("calls = %v, want %v", got, tt.calls)
			}
		})
	}

	t.Run("a value missing on one day keeps the rule shut that day", func(t *testing.T) {
		fake := newFake()
		// No ichimoku row for 12-08, where the price crosses.
		fake.indicators[ichimokuCall] = slices.Delete(slices.Clone(ichimoku), 4, 5)
		got := backtest(t, newService(fake), []string{"X"}, all(kijunAbove0, priceCrossesAbove10), 7)
		if want := []string{"X 2026-12-05", "X 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
	})

	t.Run("the firing carries the close and the indicator's value", func(t *testing.T) {
		firings, err := newService(newFake()).Backtest(context.Background(), []string{"X"}, parse(t, all(kijunAbove0, priceCrossesAbove10)), 1)
		if err != nil || len(firings) != 1 {
			t.Fatalf("Backtest = %v, %v; want one firing", fired(firings), err)
		}
		want := map[string]float64{"price": 11, "ichimoku.kijun_sen(1day)": 1}
		if !maps.Equal(firings[0].Values, want) {
			t.Errorf("values = %v, want %v", firings[0].Values, want)
		}
	})

	t.Run("no closes for the symbol: nothing fires", func(t *testing.T) {
		fake := newFake()
		fake.errs[closesCall("X")] = twelvedata.ErrNoData
		if got := backtest(t, newService(fake), []string{"X"}, all(kijunAbove0, priceCrossesAbove10), 7); len(got) != 0 {
			t.Errorf("fired %v, want nothing", got)
		}
	})

	t.Run("the closes cannot be fetched: the backtest fails", func(t *testing.T) {
		upstream := errors.New("502 from upstream")
		fake := newFake()
		fake.errs[closesCall("X")] = upstream
		_, err := newService(fake).Backtest(context.Background(), []string{"X"}, parse(t, all(kijunAbove0, priceCrossesAbove10)), 7)
		if !errors.Is(err, upstream) || !strings.HasPrefix(err.Error(), "X: daily closes: ") {
			t.Errorf("Backtest error = %v, want the upstream failure naming X and the closes", err)
		}
	})
}

// A backtest of the usual length reads short series, a longer one long
// series, and a short series that does not reach the start of the window is
// read again as a long one.
func TestSeriesLength(t *testing.T) {
	const (
		kijunAbove0  = `{"left": {"indicator": {"name": "ichimoku", "interval": "1day", "output": "kijun_sen"}}, "op": "gt", "right": {"value": 0}}`
		ichimokuCall = "indicator X ichimoku()"
	)
	t.Run("by days", func(t *testing.T) {
		for _, tt := range []struct{ days, want int }{
			{1, 60}, {30, 60}, {58, 60}, {59, 400}, {60, 400}, {365, 400},
		} {
			fake := newFake()
			fake.closes["X"] = candles(lastClosed, repeat(500, 5, 11)...)
			fake.indicators[rsiCall] = series(lastClosed, "rsi", repeat(500, 50, 20)...)
			backtest(t, newService(fake), []string{"X"}, priceAbove10, tt.days)
			backtest(t, newService(fake), []string{"X"}, rsiBelow30, tt.days)
			if got := fake.asked(closesCall("X")); !slices.Equal(got, []int{tt.want}) {
				t.Errorf("days %d: closes asked for with %v rows, want [%d]", tt.days, got, tt.want)
			}
			if got := fake.asked(rsiCall); !slices.Equal(got, []int{tt.want}) {
				t.Errorf("days %d: rsi asked for with %v rows, want [%d]", tt.days, got, tt.want)
			}
		}
	})

	t.Run("a short series is enough when it reaches the seed", func(t *testing.T) {
		fake := newFake()
		// Today's open candle and 59 closed ones: the window of 58 and its seed.
		fake.closes["X"] = candles("2026-12-12", repeat(200, 5, 11)...)
		backtest(t, newService(fake), []string{"X"}, priceAbove10, 58)
		if got := fake.asked(closesCall("X")); !slices.Equal(got, []int{60}) {
			t.Errorf("closes asked for with %v rows, want [60]", got)
		}
	})

	// With 26 of 60 rows in the future and one for today, ichimoku has 33
	// closed rows: enough for 30 days and their seed, not for 40.
	ichimoku := withoutCandles(series("2027-01-07", "kijun_sen", repeat(300, 1)...))
	closes := candles("2026-12-12", repeat(300, 5, 11)...)
	priceAlone := func(days int) []string {
		fake := newFake()
		fake.closes["X"] = closes
		return backtest(t, newService(fake), []string{"X"}, priceCrossesAbove10, days)
	}
	for _, tt := range []struct {
		days         int
		wantIchimoku []int
		wantFirings  int
	}{
		{30, []int{60}, 15},
		{32, []int{60}, 16},
		{33, []int{60, 400}, 16},
		{40, []int{60, 400}, 20},
		{58, []int{60, 400}, 29},
		{100, []int{400}, 50},
	} {
		t.Run(fmt.Sprintf("future rows eat the short series, days %d", tt.days), func(t *testing.T) {
			fake := newFake()
			fake.closes["X"] = closes
			fake.indicators[ichimokuCall] = ichimoku
			got := backtest(t, newService(fake), []string{"X"}, `{"all": [`+kijunAbove0+`, `+priceCrossesAbove10+`]}`, tt.days)
			if want := priceAlone(tt.days); !slices.Equal(got, want) || len(got) != tt.wantFirings {
				t.Errorf("fired %d times: %v\nwant the %d firings of the price rule alone: %v", len(got), got, tt.wantFirings, want)
			}
			if asked := fake.asked(ichimokuCall); !slices.Equal(asked, tt.wantIchimoku) {
				t.Errorf("ichimoku asked for with %v rows, want %v", asked, tt.wantIchimoku)
			}
		})
	}

	t.Run("a series shorter than asked for is all there is", func(t *testing.T) {
		fake := newFake()
		fake.closes["X"] = candles(lastClosed, 5, 11, 5, 11)
		backtest(t, newService(fake), []string{"X"}, priceAbove10, 30)
		if got := fake.asked(closesCall("X")); !slices.Equal(got, []int{60}) {
			t.Errorf("closes asked for with %v rows, want [60]", got)
		}
	})
}

// An indicator starts later than the candles do, by its period. On a young
// symbol, or with a long period, its rows are fewer than the window: the
// trading days then come from the closes, so that a price condition still
// sees every day of the window.
func TestWindowIsNotCutToTheIndicator(t *testing.T) {
	const priceOrRSI = `{"any": [` + priceAbove10 + `, ` + rsiBelow30 + `]}`
	// 60 closed candles; the price is above 10 on every fourth day.
	closes := candles(lastClosed, repeat(60, 5, 5, 5, 11)...)
	fake := newFake()
	fake.closes["X"] = closes
	// The indicator has only the last 12 rows, with the same candles; it is
	// below 30 once, on 12-05, a day the price is not above 10.
	rsi := series(lastClosed, "rsi", 50, 50, 50, 50, 50, 20, 50, 50, 50, 50, 50, 50)
	for i := range rsi {
		rsi[i].Close = closes[len(closes)-len(rsi)+i].Close
	}
	fake.indicators[rsiCall] = rsi

	got := backtest(t, newService(fake), []string{"X"}, priceOrRSI, 30)
	want := []string{
		"X 2026-11-13", "X 2026-11-17", "X 2026-11-21", "X 2026-11-25", "X 2026-11-29", "X 2026-12-03",
		"X 2026-12-05", "X 2026-12-07", "X 2026-12-11",
	}
	if !slices.Equal(got, want) {
		t.Errorf("fired %v\nwant  %v", got, want)
	}
	if got, want := fake.log(), []string{"closes X", rsiCall}; !slices.Equal(got, want) {
		t.Errorf("calls = %v, want %v", got, want)
	}

	t.Run("a window the indicator covers needs no closes", func(t *testing.T) {
		fake := newFake()
		fake.indicators[rsiCall] = rsi
		got := backtest(t, newService(fake), []string{"X"}, priceOrRSI, 11)
		if want := []string{"X 2026-12-03", "X 2026-12-05", "X 2026-12-07", "X 2026-12-11"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
		if got, want := fake.log(), []string{rsiCall}; !slices.Equal(got, want) {
			t.Errorf("calls = %v, want %v", got, want)
		}
	})

	t.Run("the symbol has no closes either", func(t *testing.T) {
		fake := newFake()
		fake.indicators[rsiCall] = rsi
		fake.errs[closesCall("X")] = twelvedata.ErrNoData
		if got := backtest(t, newService(fake), []string{"X"}, priceOrRSI, 30); len(got) != 0 {
			t.Errorf("fired %v, want nothing", got)
		}
	})
}
