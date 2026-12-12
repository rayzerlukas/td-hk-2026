package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

// TestLiveSmoke calls the real API through the client, for a check by hand
// against the live service. It spends three credits, so it runs only when
// asked: TWELVEDATA_LIVE_SMOKE=1 TWELVEDATA_API_KEY=... go test -run TestLiveSmoke -v
func TestLiveSmoke(t *testing.T) {
	key := os.Getenv("TWELVEDATA_API_KEY")
	if os.Getenv("TWELVEDATA_LIVE_SMOKE") != "1" || key == "" {
		t.Skip("set TWELVEDATA_LIVE_SMOKE=1 and TWELVEDATA_API_KEY to call the live API")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	limiter := NewLimiter(DefaultLimiterConfig(10))
	client := NewClient(ClientConfig{APIKey: key, Limiter: limiter})

	bars, err := client.TimeSeries(ctx, Interactive, "AAPL", "1day", 5)
	if err != nil {
		t.Fatalf("TimeSeries: %v", err)
	}
	for _, b := range bars.Bars {
		t.Logf("AAPL 1day %s close %v", b.Time.Format(time.DateOnly), b.Close)
	}

	rows, err := client.Indicator(ctx, Interactive, "rsi", "ETH/USD", "1day", []Param{{"time_period", "14"}}, 5)
	if err != nil {
		t.Fatalf("Indicator: %v", err)
	}
	for _, r := range rows.Rows {
		t.Logf("ETH/USD rsi %s %v close %v", r.Time.Format(time.DateOnly), r.Values, r.Close)
	}

	doc, err := client.Document(ctx, Interactive, "earnings", "AAPL")
	if err != nil {
		t.Fatalf("Document: %v", err)
	}
	t.Logf("AAPL earnings: %.300s", doc)
	t.Logf("stats: %+v", client.Stats())

	if len(bars.Bars) != 5 || len(rows.Rows) != 5 {
		t.Errorf("got %d bars and %d rows, want 5 each", len(bars.Bars), len(rows.Rows))
	}
	if bars.Type != "Common Stock" || rows.Type != "Digital Currency" {
		t.Errorf("instrument types %q and %q, want Common Stock and Digital Currency", bars.Type, rows.Type)
	}
}

// TestLiveBatch asks the real API for 120 daily series at once and then for
// 20 indicator series, for a check by hand that several symbols in a request
// cost one credit. It should make 2 + 1 requests and spend 3 credits, so it
// runs only when asked:
// TWELVEDATA_LIVE_BATCH=1 TWELVEDATA_API_KEY=... go test -run TestLiveBatch -v
func TestLiveBatch(t *testing.T) {
	key := os.Getenv("TWELVEDATA_API_KEY")
	if os.Getenv("TWELVEDATA_LIVE_BATCH") != "1" || key == "" {
		t.Skip("set TWELVEDATA_LIVE_BATCH=1 and TWELVEDATA_API_KEY to call the live API")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	limiter := NewLimiter(DefaultLimiterConfig(10))
	client := NewClient(ClientConfig{APIKey: key, Limiter: limiter})

	// The 111 symbols of the saved answer, one of them unknown to the API,
	// and nine more.
	var saved map[string]json.RawMessage
	if err := json.Unmarshal([]byte(readTestdata(t, "batch_big.json")), &saved); err != nil {
		t.Fatalf("testdata: %v", err)
	}
	symbols := []string{"ORCL", "NKE", "PYPL", "SHOP", "F", "GM", "IWM", "SOL/USD", "AUD/USD"}
	for symbol := range saved {
		symbols = append(symbols, symbol)
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		candles = map[string]Candles{}
		missing []string
	)
	started := time.Now()
	for _, symbol := range symbols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := client.TimeSeries(ctx, Interactive, symbol, "1day", 60)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case errors.Is(err, ErrNoData):
				missing = append(missing, symbol)
			case err != nil:
				t.Errorf("TimeSeries(%s): %v", symbol, err)
			default:
				candles[symbol] = got
			}
		}()
	}
	wg.Wait()
	series := client.Stats()
	t.Logf("%d series asked for: %d answered, no data for %v, in %v", len(symbols), len(candles), missing, time.Since(started).Round(time.Millisecond))
	t.Logf("requests %d, of them batches %d carrying %d symbols; credits used this minute %d",
		series.Requests, series.Batches, series.BatchedSymbols, series.Limiter.Used)
	for _, symbol := range []string{"AAPL", "BTC/USD", "SOL/USD"} {
		got := candles[symbol]
		if len(got.Bars) == 0 {
			t.Errorf("%s: no bars", symbol)
			continue
		}
		last := got.Bars[len(got.Bars)-1]
		t.Logf("%s (%s): %d bars, the last %s close %v", symbol, got.Type, len(got.Bars), last.Time.Format(time.DateOnly), last.Close)
	}
	if series.Requests != 2 || len(candles) != len(symbols)-1 || len(missing) != 1 || missing[0] != "NOPE123" {
		t.Errorf("want 2 requests, %d series and no data for NOPE123 only", len(symbols)-1)
	}

	rows := map[string]IndicatorSeries{}
	for _, symbol := range symbols[:20] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := client.Indicator(ctx, Interactive, "rsi", symbol, "1day", []Param{{"time_period", "14"}}, 60)
			if err != nil {
				t.Errorf("Indicator(%s): %v", symbol, err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			rows[symbol] = got
		}()
	}
	wg.Wait()
	all := client.Stats()
	t.Logf("20 indicator series: requests %d, of them batches %d carrying %d symbols; credits used this minute %d",
		all.Requests-series.Requests, all.Batches-series.Batches, all.BatchedSymbols-series.BatchedSymbols, all.Limiter.Used)
	for _, symbol := range symbols[:3] {
		got := rows[symbol]
		if len(got.Rows) == 0 {
			t.Errorf("%s: no rsi rows", symbol)
			continue
		}
		last := got.Rows[len(got.Rows)-1]
		t.Logf("%s (%s) rsi: %d rows, the last %s %v close %v", symbol, got.Type, len(got.Rows), last.Time.Format(time.DateOnly), last.Values, last.Close)
	}
	if all.Requests != 3 || len(rows) != 20 {
		t.Errorf("want 3 requests in all and 20 indicator series, got %d and %d", all.Requests, len(rows))
	}
}
