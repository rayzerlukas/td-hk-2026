package service

import (
	"context"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// fieldOf returns the field operand written as path.
func fieldOf(t *testing.T, path string) *condition.Field {
	t.Helper()
	c := parse(t, `{"left": {"field": "`+path+`"}, "op": "gt", "right": {"value": 0}}`)
	field, ok := c.Operands()[0].(*condition.Field)
	if !ok {
		t.Fatalf("operand of %q is %T, want *condition.Field", path, c.Operands()[0])
	}
	return field
}

func TestResolveField(t *testing.T) {
	// A response of the real API, saved on 2026-12-12.
	statistics, err := os.ReadFile("testdata/statistics_aapl.json")
	if err != nil {
		t.Fatal(err)
	}
	const earnings = `{"meta": {"symbol": "AAPL"}, "earnings": [
		{"date": "2026-11-02", "eps_estimate": 1.98, "eps_actual": 2.1, "surprise_prc": 6.06},
		{"date": "2026-07-30", "eps_estimate": 1.89, "eps_actual": 2.02, "surprise_prc": 6.88},
		{"date": "2026-04-30", "eps_estimate": null, "eps_actual": "2.01", "surprise_prc": "n/a"}]}`
	const kinds = `{"x": {
		"zero": 0, "negative": -2.5, "exponent": 1.5e3, "big": 4921323288978,
		"text_number": "12.5", "text_negative": "-3", "text_exponent": "1e3", "text_zero": "0",
		"text": "N/A", "percent": "12.5%", "padded": " 12", "empty": "", "nan": "NaN", "infinity": "Infinity",
		"overflow": 1e999, "text_overflow": "1e999",
		"null": null, "yes": true, "no": false, "object": {"a": 1}, "list": [1, 2],
		"by_year": {"2025": 3.5, "0": 7},
		"nested": [[10, 20], [30]]}}`

	tests := []struct {
		name string
		doc  string
		path string
		want float64
		ok   bool
	}{
		{"path from the root", earnings, "earnings.earnings.0.surprise_prc", 6.06, true},
		{"second element of an array", earnings, "earnings.earnings.1.eps_actual", 2.02, true},
		{"a number written as a string", earnings, "earnings.earnings.2.eps_actual", 2.01, true},
		{"null in a report", earnings, "earnings.earnings.2.eps_estimate", 0, false},
		{"text in a report", earnings, "earnings.earnings.2.surprise_prc", 0, false},
		{"index out of range", earnings, "earnings.earnings.3.surprise_prc", 0, false},
		{"index far out of range", earnings, "earnings.earnings.99999999999999999999.surprise_prc", 0, false},
		{"a key where an index is needed", earnings, "earnings.earnings.latest.surprise_prc", 0, false},
		{"a negative index", earnings, "earnings.earnings.-1.surprise_prc", 0, false},
		{"a signed index", earnings, "earnings.earnings.+1.surprise_prc", 0, false},
		{"the path stops at an array", earnings, "earnings.earnings", 0, false},
		{"the path stops at an object", earnings, "earnings.earnings.0", 0, false},
		{"the path goes on past a number", earnings, "earnings.earnings.0.surprise_prc.value", 0, false},
		{"a key that is not there", earnings, "earnings.earnings.0.revenue", 0, false},
		{"text is not a path into the response", earnings, "earnings.meta.symbol", 0, false},

		{"path inside the endpoint's wrapper", string(statistics), "statistics.valuations_metrics.trailing_pe", 38.02116, true},
		{"the wrapper spelled out", string(statistics), "statistics.statistics.valuations_metrics.trailing_pe", 38.02116, true},
		{"a large integer", string(statistics), "statistics.valuations_metrics.market_capitalization", 4921323288978, true},
		{"a date is not a number", string(statistics), "statistics.financials.fiscal_year_ends", 0, false},
		{"no such key in the wrapper", string(statistics), "statistics.valuations_metrics.nope", 0, false},
		{"neither at the root nor in the wrapper", string(statistics), "statistics.nope.trailing_pe", 0, false},
		{"the root is tried first", `{"a": 1, "x": {"a": 2}}`, "x.a", 1, true},
		{"the wrapper is used only when the root lacks the first step", `{"a": {"c": 1}, "x": {"a": {"b": 2}}}`, "x.a.b", 0, false},
		{"another endpoint's wrapper is not looked into", `{"y": {"a": 2}}`, "x.a", 0, false},

		{"zero is a value", kinds, "x.zero", 0, true},
		{"negative", kinds, "x.negative", -2.5, true},
		{"exponent", kinds, "x.exponent", 1500, true},
		{"big integer", kinds, "x.big", 4921323288978, true},
		{"numeric string", kinds, "x.text_number", 12.5, true},
		{"negative numeric string", kinds, "x.text_negative", -3, true},
		{"numeric string with exponent", kinds, "x.text_exponent", 1000, true},
		{"the string 0", kinds, "x.text_zero", 0, true},
		{"non-numeric string", kinds, "x.text", 0, false},
		{"a number followed by text", kinds, "x.percent", 0, false},
		{"a number with a space", kinds, "x.padded", 0, false},
		{"empty string", kinds, "x.empty", 0, false},
		{"the string NaN", kinds, "x.nan", 0, false},
		{"the string Infinity", kinds, "x.infinity", 0, false},
		{"a number too large for a float", kinds, "x.overflow", 0, false},
		{"a string too large for a float", kinds, "x.text_overflow", 0, false},
		{"null", kinds, "x.null", 0, false},
		{"true", kinds, "x.yes", 0, false},
		{"false", kinds, "x.no", 0, false},
		{"object", kinds, "x.object", 0, false},
		{"array", kinds, "x.list", 0, false},
		{"array element", kinds, "x.list.1", 2, true},
		{"numeric key on an object", kinds, "x.by_year.2025", 3.5, true},
		{"the key 0 on an object", kinds, "x.by_year.0", 7, true},
		{"an index on an object that has no such key", kinds, "x.by_year.1", 0, false},
		{"array in an array", kinds, "x.nested.0.1", 20, true},
		{"array in an array, out of range", kinds, "x.nested.1.1", 0, false},

		{"the response is an array", `[{"a": 4}]`, "x.0.a", 4, true},
		{"the response is a number", `5`, "x.a", 0, false},
		{"the response is null", `null`, "x.a", 0, false},
		{"the response is an empty object", `{}`, "x.a", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			doc, err := decodeDocument([]byte(tt.doc))
			if err != nil {
				t.Fatalf("decodeDocument error: %v", err)
			}
			got, ok := resolveField(doc, fieldOf(t, tt.path))
			if got != tt.want || ok != tt.ok {
				t.Errorf("resolveField(%s) = %v, %v; want %v, %v", tt.path, got, ok, tt.want, tt.ok)
			}
		})
	}

	t.Run("no document for the symbol", func(t *testing.T) {
		if got, ok := resolveField(nil, fieldOf(t, "earnings.earnings.0.surprise_prc")); ok {
			t.Errorf("resolveField on a missing document = %v, true; want no value", got)
		}
	})
}

func TestDecodeDocument(t *testing.T) {
	for _, doc := range []string{``, `{"a": 1`, `{"a": 1} {"b": 2}`, `<html></html>`} {
		if _, err := decodeDocument([]byte(doc)); err == nil {
			t.Errorf("decodeDocument(%q) returned no error", doc)
		}
	}
}

// Fields through a whole backtest. A field is the current value: it is the
// same on every candle of the window.
func TestFields(t *testing.T) {
	statistics, err := os.ReadFile("testdata/statistics_aapl.json")
	if err != nil {
		t.Fatal(err)
	}
	const doc = `{"x": {"two": 2, "also_two": "2", "three": 3, "null": null}}`
	field := func(left, op, right string) string {
		return `{"left": {"field": "` + left + `"}, "op": "` + op + `", "right": {"field": "` + right + `"}}`
	}
	priceOr := func(other string) string {
		return `{"any": [` + priceAbove10 + `, ` + other + `]}`
	}
	priceAnd := func(other string) string {
		return `{"all": [` + priceAbove10 + `, ` + other + `]}`
	}
	const (
		peAbove38   = `{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "gt", "right": {"value": 38}}`
		peBelow38   = `{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 38}}`
		surpriseAny = `{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": -1000}}`
		priceAbove2 = `{"left": {"price": {}}, "op": "gt", "right": {"field": "x.two"}}`
	)

	tests := []struct {
		name   string
		symbol string
		cond   string
		closes []float64
		days   int
		want   []string
	}{
		{"a real statistics response gates a price level", "AAPL", priceAnd(peAbove38), []float64{5, 11, 5, 11}, 3,
			[]string{"AAPL 2026-12-09", "AAPL 2026-12-11"}},
		{"and the opposite comparison keeps it shut", "AAPL", priceAnd(peBelow38), []float64{5, 11, 5, 11}, 3, []string{}},

		// The field held before the window too, so there is nothing to fire.
		{"a field alone is true on the seed as well", "AAPL", peAbove38, []float64{5, 11, 5, 11}, 3, []string{}},
		{"a field alone fires on the first candle of a series that starts inside the window",
			"AAPL", peAbove38, []float64{5, 11, 5, 11}, 30, []string{"AAPL 2026-12-08"}},

		{"field greater than field", "X", priceAnd(field("x.three", "gt", "x.two")), []float64{5, 11}, 1, []string{"X 2026-12-11"}},
		{"field less than field", "X", priceAnd(field("x.three", "lt", "x.two")), []float64{5, 11}, 1, []string{}},
		{"a number and a numeric string compare as numbers",
			"X", priceAnd(field("x.two", "gte", "x.also_two")), []float64{5, 11}, 1, []string{"X 2026-12-11"}},
		{"a field never crosses: it is the same on every candle",
			"X", field("x.three", "crosses_above", "x.two"), []float64{5, 11, 5, 11}, 30, []string{}},
		{"the price crosses a field", "X", `{"left": {"price": {}}, "op": "crosses_above", "right": {"field": "x.two"}}`,
			[]float64{1, 3, 1, 3}, 3, []string{"X 2026-12-09", "X 2026-12-11"}},
		{"the price above a field", "X", priceAbove2, []float64{1, 3, 3, 1}, 3, []string{"X 2026-12-09"}},

		// A missing value is not zero: 0 >= 0 would hold.
		{"one side missing", "X", priceOr(field("x.two", "gte", "x.nope")), []float64{5, 5}, 30, []string{}},
		{"both sides missing", "X", priceOr(field("x.nope", "gte", "x.nada")), []float64{5, 5}, 30, []string{}},
		{"both sides null", "X", priceOr(field("x.null", "lte", "x.null")), []float64{5, 5}, 30, []string{}},
		{"the same missing field on both sides", "X", priceOr(field("x.nope", "gte", "x.nope")), []float64{5, 5}, 30, []string{}},
		{"a missing field does not stop the other branch of an any",
			"X", priceOr(field("x.nope", "gte", "x.nada")), []float64{5, 11}, 30, []string{"X 2026-12-11"}},
		{"a missing field keeps an all shut", "X", priceAnd(field("x.nope", "gte", "x.nada")), []float64{5, 11}, 30, []string{}},

		// The API has no earnings for a currency pair.
		{"the endpoint has nothing for the symbol", "EUR/USD", surpriseAny, []float64{5, 11}, 30, []string{}},
		{"nothing for the symbol, any with the price", "EUR/USD", priceOr(surpriseAny), []float64{5, 11}, 30, []string{"EUR/USD 2026-12-11"}},
		{"nothing for the symbol, all with the price", "EUR/USD", priceAnd(surpriseAny), []float64{5, 11}, 30, []string{}},

		// SPY is a fund. The API answers /earnings for it, but a fund has no
		// reports of its own: the path does not exist for it.
		{"a company report of a fund does not exist", "SPY", surpriseAny, []float64{5, 11}, 30, []string{}},
		{"a fund, any with the price", "SPY", priceOr(surpriseAny), []float64{5, 11}, 30, []string{"SPY 2026-12-11"}},
		{"a fund, all with the price", "SPY", priceAnd(surpriseAny), []float64{5, 11}, 30, []string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake()
			fake.closes[tt.symbol] = candles(lastClosed, tt.closes...)
			fake.documents[documentCall("statistics", "AAPL")] = string(statistics)
			fake.documents[documentCall("x", "X")] = doc
			fake.errs[documentCall("earnings", "EUR/USD")] = twelvedata.ErrNoData
			fake.types["SPY"] = "ETF"
			fake.documents[documentCall("earnings", "SPY")] = spyEarnings
			got := backtest(t, newService(fake), []string{tt.symbol}, tt.cond, tt.days)
			if !slices.Equal(got, tt.want) {
				t.Errorf("fired %v, want %v", got, tt.want)
			}
		})
	}

	t.Run("a field exists for one symbol and not for another", func(t *testing.T) {
		const cond = `{"all": [` + priceAbove10 + `,
			{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "lt", "right": {"value": 5}}]}`
		fake := newFake()
		for _, symbol := range []string{"LOW", "HIGH", "ETF"} {
			fake.closes[symbol] = candles(lastClosed, 5, 11)
		}
		fake.documents[documentCall("earnings", "LOW")] = `{"earnings": [{"surprise_prc": 3.6}, {"surprise_prc": 11.79}]}`
		fake.documents[documentCall("earnings", "HIGH")] = `{"earnings": [{"surprise_prc": 6.06}, {"surprise_prc": 1}]}`

		firings, err := newService(fake).Backtest(context.Background(), []string{"HIGH", "ETF", "LOW"}, parse(t, cond), 30)
		if err != nil {
			t.Fatalf("Backtest error: %v", err)
		}
		if got, want := fired(firings), []string{"LOW 2026-12-11"}; !slices.Equal(got, want) {
			t.Fatalf("fired %v, want %v", got, want)
		}
		want := map[string]float64{"price": 11, "earnings.earnings.0.surprise_prc": 3.6}
		if !maps.Equal(firings[0].Values, want) {
			t.Errorf("values = %v, want %v", firings[0].Values, want)
		}
	})
}

// spyEarnings is what the API answered for /earnings?symbol=SPY on
// 2026-12-12, cut to two rows: reports that are not the fund's own.
const spyEarnings = `{"meta": {"symbol": "SPY", "name": "State Street SPDR S&P 500 ETF Trust"}, "earnings": [
	{"date": "2026-07-29", "eps_estimate": 1.19, "eps_actual": 1.35, "difference": 0.16, "surprise_prc": 13.45},
	{"date": "2026-07-20", "eps_estimate": 0.34, "eps_actual": 0.36, "difference": 0.02, "surprise_prc": 5.88}], "status": "ok"}`

// A fund has no company reports. The API returns some for it all the same,
// so the service must not even ask: for an ETF the fields of those endpoints
// do not exist, while everything else is fetched as for a stock.
func TestFundsHaveNoCompanyReports(t *testing.T) {
	const (
		surpriseAbove0   = `{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": 0}}`
		peAbove0         = `{"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "gt", "right": {"value": 0}}`
		priceCrossesDown = `{"left": {"price": {}}, "op": "crosses_below", "right": {"value": 10}}`
	)
	anyOf := func(conds ...string) string { return `{"any": [` + strings.Join(conds, ", ") + `]}` }
	allOf := func(conds ...string) string { return `{"all": [` + strings.Join(conds, ", ") + `]}` }

	// The price crosses below 10 on 12-08 and 12-10; 12-06 is the seed.
	closes := []float64{11, 11, 5, 11, 5, 5}
	crossings := []string{"X 2026-12-08", "X 2026-12-10"}
	newFake := func(instrument string) *fakeData {
		fake := newFake()
		fake.types["X"] = instrument
		fake.closes["X"] = candles(lastClosed, closes...)
		fake.indicators[rsiCall] = series(lastClosed, "rsi", 50, 50, 20, 50, 20, 20)
		fake.documents[documentCall("earnings", "X")] = spyEarnings
		fake.documents[documentCall("statistics", "X")] = `{"statistics": {"valuations_metrics": {"trailing_pe": 27.5}}}`
		for _, endpoint := range []string{"income_statement", "balance_sheet", "cash_flow"} {
			fake.documents[documentCall(endpoint, "X")] = `{"` + endpoint + `": [{"sales": 1}]}`
		}
		return fake
	}

	tests := []struct {
		name       string
		instrument string
		cond       string
		days       int
		want       []string
		calls      []string
	}{
		{"fund: any with a crossing fires on the crossings",
			"ETF", anyOf(surpriseAbove0, priceCrossesDown), 5, crossings, []string{"closes X"}},
		{"fund: all with a crossing never fires",
			"ETF", allOf(surpriseAbove0, priceCrossesDown), 5, []string{}, []string{"closes X"}},
		{"fund: the field alone never fires, the type comes with the closes",
			"ETF", surpriseAbove0, 30, []string{}, []string{"closes X"}},
		{"fund: the type comes with an indicator, without a call for the closes",
			"ETF", anyOf(surpriseAbove0, rsiBelow30), 5, crossings, []string{rsiCall}},
		{"fund: statistics are its own and still resolve",
			"ETF", allOf(peAbove0, priceCrossesDown), 5, crossings, []string{"closes X", "document statistics X"}},
		{"fund: statistics are fetched, the report next to them is not",
			"ETF", allOf(peAbove0, anyOf(surpriseAbove0, priceCrossesDown)), 5, crossings, []string{"closes X", "document statistics X"}},

		// The document says the surprise is positive on every day, so the
		// any is true since before the window and has nothing to fire on.
		{"stock: any with a crossing uses the document",
			"Common Stock", anyOf(surpriseAbove0, priceCrossesDown), 5, []string{}, []string{"closes X", "document earnings X"}},
		{"stock: all with a crossing fires on the crossings",
			"Common Stock", allOf(surpriseAbove0, priceCrossesDown), 5, crossings, []string{"closes X", "document earnings X"}},
		{"stock: the field alone fires where the series starts",
			"Common Stock", surpriseAbove0, 30, []string{"X 2026-12-06"}, []string{"closes X", "document earnings X"}},
		{"stock: the type comes with an indicator",
			"Common Stock", allOf(surpriseAbove0, rsiBelow30), 5, crossings, []string{"document earnings X", rsiCall}},
		{"a series without a type is not a fund",
			"", allOf(surpriseAbove0, priceCrossesDown), 5, crossings, []string{"closes X", "document earnings X"}},
		{"a currency is asked like a stock; the API says what it has",
			"Physical Currency", allOf(surpriseAbove0, priceCrossesDown), 5, crossings, []string{"closes X", "document earnings X"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFake(tt.instrument)
			if got := backtest(t, newService(fake), []string{"X"}, tt.cond, tt.days); !slices.Equal(got, tt.want) {
				t.Errorf("fired %v, want %v", got, tt.want)
			}
			if got := fake.log(); !slices.Equal(got, tt.calls) {
				t.Errorf("calls = %v, want %v", got, tt.calls)
			}
		})
	}

	for endpoint := range companyReports {
		t.Run("fund: "+endpoint+" is not asked", func(t *testing.T) {
			cond := `{"left": {"field": "` + endpoint + `.` + endpoint + `.0.sales"}, "op": "gt", "right": {"value": 0}}`
			if endpoint == "earnings" {
				cond = surpriseAbove0
			}
			fund := newFake("ETF")
			if got := backtest(t, newService(fund), []string{"X"}, allOf(cond, priceCrossesDown), 5); len(got) != 0 {
				t.Errorf("fund: fired %v, want nothing", got)
			}
			if got := fund.log(); !slices.Equal(got, []string{"closes X"}) {
				t.Errorf("fund: calls = %v, want only the closes", got)
			}
			stock := newFake("Common Stock")
			if got := backtest(t, newService(stock), []string{"X"}, allOf(cond, priceCrossesDown), 5); !slices.Equal(got, crossings) {
				t.Errorf("stock: fired %v, want %v", got, crossings)
			}
		})
	}

	t.Run("one rule on a fund and a stock", func(t *testing.T) {
		fake := newFake("ETF")
		fake.types["S"] = "Common Stock"
		fake.closes["S"] = candles(lastClosed, closes...)
		fake.documents[documentCall("earnings", "S")] = spyEarnings
		got := backtest(t, newService(fake), []string{"X", "S"}, allOf(surpriseAbove0, priceCrossesDown), 5)
		if want := []string{"S 2026-12-08", "S 2026-12-10"}; !slices.Equal(got, want) {
			t.Errorf("fired %v, want %v", got, want)
		}
		if got, want := fake.log(), []string{"closes S", "closes X", "document earnings S"}; !slices.Equal(got, want) {
			t.Errorf("calls = %v, want %v", got, want)
		}
	})
}
