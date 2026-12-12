package service

import (
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// At 00:00:00 UTC yesterday's candle starts to count as closed. The series
// cached during the day has it as it was while open, so from that same
// moment the cache must not answer: this runs the service on the real
// client and the real cache, with only the API and the clock replaced.
func TestClosedCandleIsNotReadFromYesterdaysCache(t *testing.T) {
	clock := tdtest.NewClock(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC))
	api := tdtest.NewREST(clock.Now)
	t.Cleanup(api.Close)
	cache, err := twelvedata.NewSQLiteCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewSQLiteCache: %v", err)
	}
	t.Cleanup(func() { _ = cache.Close() })
	limits := twelvedata.DefaultLimiterConfig(100)
	limits.Now, limits.After = clock.Now, clock.After
	client := twelvedata.NewClient(twelvedata.ClientConfig{
		BaseURL: api.URL(),
		APIKey:  "k",
		Limiter: twelvedata.NewLimiter(limits),
		Cache:   cache,
		Logger:  discardLog(),
		Now:     clock.Now,
	})
	svc := New(FromClient(client), clock.Now, discardLog())
	const priceAbove95 = `{"left": {"price": {}}, "op": "gt", "right": {"value": 95}}`

	check := func(at time.Time, wantRequests int) {
		t.Helper()
		clock.Set(at)
		if got := backtest(t, svc, []string{"BTC/USD"}, priceAbove95, 30); len(got) != 0 {
			t.Errorf("at %s: fired %v, want nothing: no closed candle is above 95", at.Format(time.RFC3339), got)
		}
		if got := len(api.Requests()); got != wantRequests {
			t.Errorf("at %s: %d requests so far, want %d", at.Format(time.RFC3339), got, wantRequests)
		}
	}

	// Saturday noon: the candle of the 12th is open, at 100 so far.
	api.Set("/time_series", "BTC/USD", tdtest.Answer{Body: `{"meta":{"type":"Digital Currency"},"values":[
		{"datetime":"2026-12-12","close":"100"},{"datetime":"2026-12-11","close":"90"},{"datetime":"2026-12-10","close":"90"}],"status":"ok"}`})
	check(time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC), 1)
	check(time.Date(2026, 12, 12, 23, 59, 59, 0, time.UTC), 1)

	// The 12th closed at 91; the API has the candle of the 13th open.
	api.Set("/time_series", "BTC/USD", tdtest.Answer{Body: `{"meta":{"type":"Digital Currency"},"values":[
		{"datetime":"2026-12-13","close":"91"},{"datetime":"2026-12-12","close":"91"},
		{"datetime":"2026-12-11","close":"90"},{"datetime":"2026-12-10","close":"90"}],"status":"ok"}`})
	check(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), 2)
	check(time.Date(2026, 12, 13, 0, 0, 30, 0, time.UTC), 2)
	check(time.Date(2026, 12, 13, 0, 1, 0, 0, time.UTC), 2)
}
