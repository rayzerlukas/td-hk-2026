package service

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// publicCandles is testdata/public_candles.json: what the organisers built
// the expected alerts of their public cases from.
type publicCandles struct {
	Candles map[string][]struct {
		Date  string  `json:"date"`
		Close float64 `json:"close"`
		RSI14 float64 `json:"rsi_14"`
		SMA20 float64 `json:"sma_20"`
	} `json:"candles"`
	Earnings map[string]json.RawMessage `json:"earnings"`
}

// publicCase is one case of testdata/public_cases.json.
type publicCase struct {
	ID   string `json:"id"`
	Rule struct {
		Symbols   []string        `json:"symbols"`
		Condition json.RawMessage `json:"condition"`
	} `json:"rule"`
	Days     int `json:"days"`
	Expected []struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	} `json:"expected"`
}

func readJSON(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// publicData serves exactly what public_candles.json holds: the closes, rsi
// with time_period 14, sma with time_period 20, and the earnings of AAPL and
// MSFT. The file has rows before each window; all of them are served, and
// the service has to find the window itself.
func publicData(t *testing.T) *fakeData {
	t.Helper()
	var file publicCandles
	readJSON(t, "testdata/public_candles.json", &file)
	if len(file.Candles) == 0 || len(file.Earnings) == 0 {
		t.Fatal("testdata/public_candles.json has no candles or no earnings")
	}
	fake := newFake()
	for symbol, rows := range file.Candles {
		rsi, sma := indicatorCall(symbol, "rsi", "time_period=14"), indicatorCall(symbol, "sma", "time_period=20")
		for _, row := range rows {
			day := date(row.Date)
			fake.closes[symbol] = append(fake.closes[symbol], twelvedata.Bar{Time: day, Close: row.Close})
			fake.indicators[rsi] = append(fake.indicators[rsi],
				twelvedata.IndicatorRow{Time: day, Close: row.Close, HasClose: true, Values: map[string]float64{"rsi": row.RSI14}})
			fake.indicators[sma] = append(fake.indicators[sma],
				twelvedata.IndicatorRow{Time: day, Close: row.Close, HasClose: true, Values: map[string]float64{"sma": row.SMA20}})
		}
	}
	for symbol, doc := range file.Earnings {
		fake.documents[documentCall("earnings", symbol)] = string(doc)
	}
	// As the live API has it: every series names its instrument's type, and
	// /earnings answers for the fund too, with reports that are not its own.
	fake.types = map[string]string{
		"AAPL": "Common Stock", "MSFT": "Common Stock", "SPY": "ETF",
		"BTC/USD": "Digital Currency", "ETH/USD": "Digital Currency",
		"EUR/USD": "Physical Currency", "GBP/USD": "Physical Currency",
	}
	fake.documents[documentCall("earnings", "SPY")] = spyEarnings
	return fake
}

// withOpenCandle appends today's candle to every series, with values far
// from anything in the file: the API returns the candle that is still being
// built as the newest row.
func withOpenCandle(fake *fakeData) {
	today := date("2026-12-12")
	for symbol, bars := range fake.closes {
		fake.closes[symbol] = append(bars, twelvedata.Bar{Time: today, Close: 1e9})
	}
	for call, rows := range fake.indicators {
		wild := map[string]float64{}
		for output := range rows[0].Values {
			wild[output] = -1e9
		}
		fake.indicators[call] = append(rows, twelvedata.IndicatorRow{Time: today, Close: 1e9, HasClose: true, Values: wild})
	}
}

// The organisers' public daily and fundamentals cases, on the organisers'
// own candles: every case must give exactly the expected alerts.
func TestPublicCases(t *testing.T) {
	var file map[string]json.RawMessage
	readJSON(t, "testdata/public_cases.json", &file)
	var cases []publicCase
	for _, section := range []string{"daily", "fundamentals"} {
		var part []publicCase
		if err := json.Unmarshal(file[section], &part); err != nil {
			t.Fatalf("section %s: %v", section, err)
		}
		cases = append(cases, part...)
	}
	if len(cases) != 16 {
		t.Fatalf("testdata/public_cases.json has %d daily and fundamentals cases, want 16", len(cases))
	}

	variants := []struct {
		name    string
		prepare func(*fakeData)
	}{
		{"closed candles only", func(*fakeData) {}},
		{"with today's open candle", withOpenCandle},
	}
	for _, variant := range variants {
		t.Run(variant.name, func(t *testing.T) {
			fake := publicData(t)
			variant.prepare(fake)
			svc := newService(fake)
			for _, c := range cases {
				t.Run(c.ID, func(t *testing.T) {
					cond := parse(t, string(c.Rule.Condition))
					firings, err := svc.Backtest(context.Background(), c.Rule.Symbols, cond, c.Days)
					if err != nil {
						t.Fatalf("Backtest error: %v", err)
					}
					want := make([]string, len(c.Expected))
					for i, e := range c.Expected {
						want[i] = e.Symbol + " " + e.Date
					}
					// Compared as multisets, like the organisers' script
					// does: a repeat is as wrong as a miss.
					got := fired(firings)
					slices.Sort(got)
					slices.Sort(want)
					if !slices.Equal(got, want) {
						t.Errorf("fired:\n got %v\nwant %v", got, want)
					}
				})
			}
			// F03 holds because a fund has no earnings, not because the
			// API's answer for it happens to give nothing to fire on.
			if slices.Contains(fake.log(), documentCall("earnings", "SPY")) {
				t.Error("the earnings of the fund SPY were asked for")
			}
		})
	}
}
