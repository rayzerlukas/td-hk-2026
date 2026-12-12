package twelvedata

import (
	"context"
	"os"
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
