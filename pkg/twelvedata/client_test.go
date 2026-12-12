package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// clientFixture is a client wired to a fake API, both on one fake clock.
type clientFixture struct {
	clock   *tdtest.Clock
	api     *tdtest.REST
	limiter *Limiter
	client  *Client
	logs    *logBuffer
}

func newClientFixture(t *testing.T, perMinute int, cache Cache) *clientFixture {
	t.Helper()
	clock := tdtest.NewClock(minute0)
	api := tdtest.NewREST(clock.Now)
	t.Cleanup(api.Close)
	cfg := DefaultLimiterConfig(perMinute)
	cfg.Now, cfg.After = clock.Now, clock.After
	limiter := NewLimiter(cfg)
	logs := &logBuffer{}
	client := NewClient(ClientConfig{
		BaseURL: api.URL(),
		APIKey:  testKey,
		Limiter: limiter,
		Cache:   cache,
		Logger:  logs.logger(),
		Now:     clock.Now,
	})
	return &clientFixture{clock: clock, api: api, limiter: limiter, client: client, logs: logs}
}

func (f *clientFixture) requests() int {
	return len(f.api.Requests())
}

// readTestdata returns a real API answer saved in testdata.
func readTestdata(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read testdata: %v", err)
	}
	return string(b)
}

func utc(year int, month time.Month, day, hour, minute int) time.Time {
	return time.Date(year, month, day, hour, minute, 0, 0, time.UTC)
}

func dec(day int) time.Time {
	return utc(2026, time.December, day, 0, 0)
}

func sameBars(a, b []Bar) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Time.Equal(b[i].Time) || a[i].Close != b[i].Close {
			return false
		}
	}
	return true
}

func sameRows(a, b []IndicatorRow) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Time.Equal(b[i].Time) || a[i].Close != b[i].Close || a[i].HasClose != b[i].HasClose || !maps.Equal(a[i].Values, b[i].Values) {
			return false
		}
	}
	return true
}

// lastRequest returns the path and canonical query of the latest request.
func (f *clientFixture) lastRequest(t *testing.T) string {
	t.Helper()
	reqs := f.api.Requests()
	if len(reqs) == 0 {
		t.Fatal("no request reached the API")
	}
	last := reqs[len(reqs)-1]
	return last.Path + "?" + last.Query.Encode()
}

func TestClientParsesTimeSeries(t *testing.T) {
	tests := []struct {
		name             string
		body             string
		symbol, interval string
		outputsize       int
		wantRequest      string
		want             []Bar
		wantType         string
	}{
		{
			name: "daily crypto", body: readTestdata(t, "ts_btc.json"),
			symbol: "BTC/USD", interval: "1day", outputsize: 4,
			wantRequest: "/time_series?interval=1day&outputsize=4&symbol=BTC%2FUSD",
			want:        []Bar{{dec(9), 50433.05}, {dec(10), 46920.25}, {dec(11), 46962.88}, {dec(12), 47538.84}},
			wantType:    "Digital Currency",
		},
		{
			name: "daily stock", body: readTestdata(t, "ts_aapl.json"),
			symbol: "AAPL", interval: "1day", outputsize: 3,
			wantRequest: "/time_series?interval=1day&outputsize=3&symbol=AAPL",
			want:        []Bar{{dec(9), 352.26999}, {dec(10), 341.42999}, {dec(11), 338.64999}},
			wantType:    "Common Stock",
		},
		{
			name:   "a fund",
			body:   `{"meta":{"symbol":"SPY","interval":"1day","type":"ETF"},"values":[{"datetime":"2026-12-11","close":"705.28998"}],"status":"ok"}`,
			symbol: "SPY", interval: "1day", outputsize: 1,
			wantRequest: "/time_series?interval=1day&outputsize=1&symbol=SPY",
			want:        []Bar{{dec(11), 705.28998}},
			wantType:    "ETF",
		},
		{
			name: "intraday asked for in UTC", body: readTestdata(t, "fx_5m_utc.json"),
			symbol: "EUR/USD", interval: "5min", outputsize: 2,
			wantRequest: "/time_series?interval=5min&outputsize=2&symbol=EUR%2FUSD&timezone=UTC",
			want:        []Bar{{utc(2026, 12, 12, 8, 55), 1.07834}, {utc(2026, 12, 12, 9, 0), 1.07833}},
			wantType:    "Physical Currency",
		},
		{
			name: "rows without a usable time or close are skipped",
			body: `{"values":[{"datetime":"2026-12-12","close":"abc"},{"close":"1"},{"datetime":"12/11/2026","close":"2"},` +
				`{"datetime":"2026-12-10","close":null},{"datetime":"2026-12-09","close":"NaN"},{"datetime":"2026-12-08","close":7.5}],"status":"ok"}`,
			symbol: "X", interval: "1day", outputsize: 6,
			wantRequest: "/time_series?interval=1day&outputsize=6&symbol=X",
			want:        []Bar{{dec(8), 7.5}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newClientFixture(t, 100, nil)
			f.api.Set("/time_series", tt.symbol, tdtest.Answer{Body: tt.body})
			got, err := f.client.TimeSeries(context.Background(), Interactive, tt.symbol, tt.interval, tt.outputsize)
			if err != nil {
				t.Fatalf("TimeSeries: %v", err)
			}
			if !sameBars(got.Bars, tt.want) {
				t.Errorf("bars = %v, want %v", got.Bars, tt.want)
			}
			if got.Type != tt.wantType {
				t.Errorf("instrument type = %q, want %q", got.Type, tt.wantType)
			}
			if req := f.lastRequest(t); req != tt.wantRequest {
				t.Errorf("request = %s, want %s", req, tt.wantRequest)
			}
		})
	}
}

func TestClientParsesIndicators(t *testing.T) {
	tests := []struct {
		name                   string
		body                   string
		indicator, symbol, ivl string
		params                 []Param
		outputsize             int
		wantRequest            string
		want                   []IndicatorRow
		wantType               string
	}{
		{
			name: "rsi with candles", body: readTestdata(t, "rsi_eth.json"),
			indicator: "rsi", symbol: "ETH/USD", ivl: "1day", params: []Param{{"time_period", "14"}}, outputsize: 3,
			wantRequest: "/rsi?include_ohlc=true&interval=1day&outputsize=3&symbol=ETH%2FUSD&time_period=14",
			want: []IndicatorRow{
				{dec(10), map[string]float64{"rsi": 33.54407}, 1449.36, true},
				{dec(11), map[string]float64{"rsi": 33.57529}, 1449.66, true},
				{dec(12), map[string]float64{"rsi": 34.90899}, 1461.81, true},
			},
			wantType: "Digital Currency",
		},
		{
			name: "macd has three lines", body: readTestdata(t, "macd_ohlc.json"),
			indicator: "macd", symbol: "EUR/USD", ivl: "1day", outputsize: 2,
			wantRequest: "/macd?include_ohlc=true&interval=1day&outputsize=2&symbol=EUR%2FUSD",
			want: []IndicatorRow{
				{dec(11), map[string]float64{"macd": -0.0061874787, "macd_signal": -0.0061794508, "macd_hist": -0.0000080278274}, 1.07826, true},
				{dec(12), map[string]float64{"macd": -0.0062337638, "macd_signal": -0.0061903134, "macd_hist": -0.000043450372}, 1.07839, true},
			},
			wantType: "Physical Currency",
		},
		{
			name: "intraday bbands", body: readTestdata(t, "bbands_ohlc.json"),
			indicator: "bbands", symbol: "EUR/USD", ivl: "5min", outputsize: 2,
			wantRequest: "/bbands?include_ohlc=true&interval=5min&outputsize=2&symbol=EUR%2FUSD&timezone=UTC",
			want: []IndicatorRow{
				{utc(2026, 12, 12, 11, 20), map[string]float64{"upper_band": 1.078628, "middle_band": 1.078396, "lower_band": 1.078164}, 1.07851, true},
				{utc(2026, 12, 12, 11, 25), map[string]float64{"upper_band": 1.078628, "middle_band": 1.078396, "lower_band": 1.078165}, 1.07839, true},
			},
			wantType: "Physical Currency",
		},
		{
			name: "missing or non-numeric values are absent; future rows are kept",
			body: `{"values":[{"datetime":"2027-01-08","senkou_span_a":"3.5","tenkan_sen":"","close":"1"},` +
				`{"datetime":"2026-12-11","senkou_span_a":null,"tenkan_sen":"2","close":"1.5"}],"status":"ok"}`,
			indicator: "ichimoku", symbol: "X", ivl: "1day", outputsize: 2,
			wantRequest: "/ichimoku?include_ohlc=true&interval=1day&outputsize=2&symbol=X",
			want: []IndicatorRow{
				{dec(11), map[string]float64{"tenkan_sen": 2}, 1.5, true},
				{utc(2027, 1, 8, 0, 0), map[string]float64{"senkou_span_a": 3.5}, 1, true},
			},
		},
		{
			// ichimoku and vwap ignore include_ohlc: this is ichimoku's real
			// shape, cut to four rows.
			name: "rows without a candle are kept; a row without a readable datetime is not",
			body: `{"values":[{"datetime":"2027-01-19","senkou_span_a":"347.95750","senkou_span_b":"343.079987"},` +
				`{"datetime":"2026-12-11","tenkan_sen":"346.42500","kijun_sen":"349.48999","senkou_span_a":"339.91499","senkou_span_b":"331.35500","chikou_span":"338.64999"},` +
				`{"datetime":"soon","kijun_sen":"1"},{"kijun_sen":"2"},` +
				`{"datetime":"2026-12-10","tenkan_sen":"350.15500","kijun_sen":"349.56499","close":"n/a"}],"status":"ok"}`,
			indicator: "ichimoku", symbol: "AAPL", ivl: "1day", outputsize: 4,
			wantRequest: "/ichimoku?include_ohlc=true&interval=1day&outputsize=4&symbol=AAPL",
			want: []IndicatorRow{
				{dec(10), map[string]float64{"tenkan_sen": 350.155, "kijun_sen": 349.56499}, 0, false},
				{dec(11), map[string]float64{"tenkan_sen": 346.425, "kijun_sen": 349.48999, "senkou_span_a": 339.91499, "senkou_span_b": 331.355, "chikou_span": 338.64999}, 0, false},
				{utc(2027, 1, 19, 0, 0), map[string]float64{"senkou_span_a": 347.9575, "senkou_span_b": 343.079987}, 0, false},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newClientFixture(t, 100, nil)
			f.api.Set("/"+tt.indicator, tt.symbol, tdtest.Answer{Body: tt.body})
			got, err := f.client.Indicator(context.Background(), Interactive, tt.indicator, tt.symbol, tt.ivl, tt.params, tt.outputsize)
			if err != nil {
				t.Fatalf("Indicator: %v", err)
			}
			if !sameRows(got.Rows, tt.want) {
				t.Errorf("rows = %v, want %v", got.Rows, tt.want)
			}
			if got.Type != tt.wantType {
				t.Errorf("instrument type = %q, want %q", got.Type, tt.wantType)
			}
			if req := f.lastRequest(t); req != tt.wantRequest {
				t.Errorf("request = %s, want %s", req, tt.wantRequest)
			}
		})
	}
}

func TestClientDocuments(t *testing.T) {
	for _, tt := range []struct{ endpoint, file string }{
		{"earnings", "earn_aapl.json"},
		{"statistics", "stat_aapl.json"},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			f := newClientFixture(t, 100, nil)
			body := readTestdata(t, tt.file)
			f.api.Set("/"+tt.endpoint, "AAPL", tdtest.Answer{Body: body})
			got, err := f.client.Document(context.Background(), Interactive, tt.endpoint, "AAPL")
			if err != nil {
				t.Fatalf("Document: %v", err)
			}
			if string(got) != body {
				t.Errorf("Document returned %s, want the answer unchanged", got)
			}
			if req, want := f.lastRequest(t), "/"+tt.endpoint+"?symbol=AAPL"; req != want {
				t.Errorf("request = %s, want %s", req, want)
			}
		})
	}

	t.Run("numbers keep their JSON form", func(t *testing.T) {
		f := newClientFixture(t, 100, nil)
		f.api.Set("/earnings", "AAPL", tdtest.Answer{Body: readTestdata(t, "earn_aapl.json")})
		got, err := f.client.Document(context.Background(), Interactive, "earnings", "AAPL")
		if err != nil {
			t.Fatalf("Document: %v", err)
		}
		var doc struct {
			Earnings []struct {
				SurprisePrc float64 `json:"surprise_prc"`
			} `json:"earnings"`
		}
		if err := json.Unmarshal(got, &doc); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if len(doc.Earnings) != 2 || doc.Earnings[0].SurprisePrc != 6.06 {
			t.Errorf("earnings = %+v, want surprise_prc 6.06 first", doc.Earnings)
		}
	})
}

func TestClientRefusesNamesOutsideOnePathSegment(t *testing.T) {
	f := newClientFixture(t, 100, nil)
	ctx := context.Background()
	if _, err := f.client.Indicator(ctx, Interactive, "../time_series", "X", "1day", nil, 5); !errors.Is(err, ErrNoData) {
		t.Errorf("Indicator(../time_series) = %v, want ErrNoData", err)
	}
	for _, endpoint := range []string{"", "statistics?symbol=Y", "Statistics", "a/b"} {
		if _, err := f.client.Document(ctx, Interactive, endpoint, "X"); !errors.Is(err, ErrNoData) {
			t.Errorf("Document(%q) = %v, want ErrNoData", endpoint, err)
		}
	}
	if n := f.requests(); n != 0 {
		t.Errorf("%d requests reached the API, want 0", n)
	}
}

func TestClientDropsReservedIndicatorParams(t *testing.T) {
	f := newClientFixture(t, 100, nil)
	f.api.Set("/rsi", "AAPL", tdtest.Answer{Body: readTestdata(t, "rsi_eth.json")})
	params := []Param{
		{"symbol", "EVIL"}, {"Interval", "1min"}, {"apikey", "other"}, {"outputsize", "1"},
		{"timezone", "Asia/Dubai"}, {"format", "CSV"}, {"order", "asc"}, {"start_date", "2020-01-01"},
		{"end_date", "2020-02-01"}, {"date", "today"}, {"dp", "2"}, {"delimiter", ";"}, {"include_ohlc", "false"},
		{"time_period", "14"}, {"series_type", "open"}, {"", "x"},
	}
	if _, err := f.client.Indicator(context.Background(), Interactive, "rsi", "AAPL", "1day", params, 30); err != nil {
		t.Fatalf("Indicator: %v", err)
	}
	want := "/rsi?include_ohlc=true&interval=1day&outputsize=30&series_type=open&symbol=AAPL&time_period=14"
	if req := f.lastRequest(t); req != want {
		t.Errorf("request = %s, want %s", req, want)
	}
}

func TestClientKeepsTheKeySecret(t *testing.T) {
	f := newClientFixture(t, 100, nil)
	ctx := context.Background()
	f.api.Set("/time_series", "AAPL", tdtest.Answer{Body: readTestdata(t, "ts_aapl.json")})
	f.api.Set("/time_series", "BAD", tdtest.Answer{Status: 401,
		Body: `{"code":401,"message":"**apikey** parameter is incorrect or not specified: ` + testKey + `","status":"error"}`})
	f.api.Set("/time_series", "DOWN", tdtest.Answer{Status: 502, Body: "<html>bad gateway for " + testKey + "</html>"})

	var errs []error
	if _, err := f.client.TimeSeries(ctx, Interactive, "AAPL", "1day", 3); err != nil {
		t.Fatalf("TimeSeries(AAPL): %v", err)
	}
	for _, symbol := range []string{"BAD", "DOWN", "MISSING"} {
		_, err := f.client.TimeSeries(ctx, Interactive, symbol, "1day", 3)
		if err == nil {
			t.Fatalf("TimeSeries(%s) succeeded, want an error", symbol)
		}
		errs = append(errs, err)
	}
	var apiErr *APIError
	if !errors.As(errs[0], &apiErr) || apiErr.Code != 401 {
		t.Errorf("401 answer gave %v, want *APIError with code 401", errs[0])
	}

	// A network failure: nothing listens at the address any more.
	gone := tdtest.NewREST(nil)
	gone.Close()
	offline := NewClient(ClientConfig{BaseURL: gone.URL(), APIKey: testKey, Limiter: f.limiter, Logger: f.logs.logger(), Now: f.clock.Now})
	_, err := offline.TimeSeries(ctx, Interactive, "AAPL", "1day", 3)
	if err == nil {
		t.Fatal("TimeSeries against a closed server succeeded")
	}
	errs = append(errs, err)

	for _, r := range f.api.Requests() {
		if r.Auth != "apikey "+testKey {
			t.Errorf("Authorization = %q, want the key in the apikey scheme", r.Auth)
		}
		if strings.Contains(r.URL, testKey) || strings.Contains(strings.ToLower(r.URL), "apikey") {
			t.Errorf("URL %s carries the key", r.URL)
		}
	}
	for _, err := range errs {
		if strings.Contains(err.Error(), testKey) {
			t.Errorf("error carries the key: %v", err)
		}
	}
	if logs := f.logs.String(); strings.Contains(logs, testKey) {
		t.Errorf("logs carry the key:\n%s", logs)
	}
	if !strings.Contains(f.logs.String(), "code=401") {
		t.Errorf("a 401 must be visible in the logs; got:\n%s", f.logs.String())
	}
}

func TestClientCache(t *testing.T) {
	ctx := context.Background()
	newCached := func(t *testing.T) *clientFixture {
		f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
		f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
		f.api.Set("/rsi", "", tdtest.Answer{Body: readTestdata(t, "rsi_eth.json")})
		f.api.Set("/earnings", "", tdtest.Answer{Body: readTestdata(t, "earn_aapl.json")})
		f.api.Set("/time_series", "NOPE", tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_sym.json")})
		return f
	}
	daily := func(f *clientFixture) error {
		_, err := f.client.TimeSeries(ctx, Interactive, "BTC/USD", "1day", 4)
		return err
	}
	expectRequests := func(t *testing.T, f *clientFixture, step string, want int) {
		t.Helper()
		if got := f.requests(); got != want {
			t.Fatalf("%s: %d requests, want %d", step, got, want)
		}
	}

	t.Run("daily series until the next UTC midnight exactly", func(t *testing.T) {
		f := newCached(t)
		f.clock.Set(utc(2026, 12, 12, 23, 59))
		for range 2 {
			if err := daily(f); err != nil {
				t.Fatal(err)
			}
		}
		expectRequests(t, f, "second identical call", 1)
		if s := f.client.Stats(); s.CacheHits != 1 || s.Limiter.Used != 1 {
			t.Errorf("stats = %+v, want one cache hit and one credit", s)
		}
		if _, err := f.client.Indicator(ctx, Interactive, "rsi", "ETH/USD", "1day", nil, 3); err != nil {
			t.Fatal(err)
		}
		f.clock.Set(utc(2026, 12, 13, 0, 0).Add(-time.Millisecond))
		if err := daily(f); err != nil {
			t.Fatal(err)
		}
		if _, err := f.client.Indicator(ctx, Interactive, "rsi", "ETH/USD", "1day", nil, 3); err != nil {
			t.Fatal(err)
		}
		expectRequests(t, f, "just before midnight", 2)
		// From midnight on yesterday's candle counts as closed; the cached
		// copy has it as it was while open, so it must not be served.
		f.clock.Set(utc(2026, 12, 13, 0, 0))
		if err := daily(f); err != nil {
			t.Fatal(err)
		}
		if _, err := f.client.Indicator(ctx, Interactive, "rsi", "ETH/USD", "1day", nil, 3); err != nil {
			t.Fatal(err)
		}
		expectRequests(t, f, "at midnight", 4)
		f.clock.Set(utc(2026, 12, 13, 0, 1))
		if err := daily(f); err != nil {
			t.Fatal(err)
		}
		expectRequests(t, f, "a minute into the day", 4)
	})

	t.Run("documents for 24 hours", func(t *testing.T) {
		f := newCached(t)
		for _, at := range []time.Time{minute0, minute0.Add(24*time.Hour - time.Millisecond), minute0.Add(24 * time.Hour)} {
			f.clock.Set(at)
			if _, err := f.client.Document(ctx, Background, "earnings", "AAPL"); err != nil {
				t.Fatal(err)
			}
		}
		expectRequests(t, f, "three calls over 24 hours", 2)
	})

	t.Run("intraday never", func(t *testing.T) {
		f := newCached(t)
		for range 2 {
			if _, err := f.client.TimeSeries(ctx, Interactive, "EUR/USD", "5min", 2); err != nil {
				t.Fatal(err)
			}
			if _, err := f.client.Indicator(ctx, Interactive, "rsi", "EUR/USD", "1min", nil, 2); err != nil {
				t.Fatal(err)
			}
		}
		expectRequests(t, f, "intraday calls", 4)
	})

	t.Run("no data is cached like data", func(t *testing.T) {
		f := newCached(t)
		for range 2 {
			if _, err := f.client.TimeSeries(ctx, Interactive, "NOPE", "1day", 4); !errors.Is(err, ErrNoData) {
				t.Fatalf("unknown symbol: %v, want ErrNoData", err)
			}
			// No answer is set for this path: the fake answers the plain-text 404.
			if _, err := f.client.Indicator(ctx, Interactive, "nosuch", "AAPL", "1day", nil, 4); !errors.Is(err, ErrNoData) {
				t.Fatalf("unknown indicator: %v, want ErrNoData", err)
			}
		}
		expectRequests(t, f, "two calls each", 2)
		f.clock.Set(utc(2026, 12, 13, 0, 0))
		if _, err := f.client.TimeSeries(ctx, Interactive, "NOPE", "1day", 4); !errors.Is(err, ErrNoData) {
			t.Fatalf("unknown symbol the next day: %v, want ErrNoData", err)
		}
		expectRequests(t, f, "the next day", 3)
	})
}

// TestClientErrorAnswers covers every error answer, with the code in the
// HTTP status and with it only in the body of an HTTP 200.
func TestClientErrorAnswers(t *testing.T) {
	body := func(code int) string {
		return fmt.Sprintf(`{"code":%d,"message":"answer %d","status":"error"}`, code, code)
	}
	tests := []struct {
		name       string
		answer     tdtest.Answer
		wantNoData bool
		wantCode   int // of the *APIError when not no-data
	}{
		{"HTTP 404 unknown symbol", tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_sym.json")}, true, 0},
		{"HTTP 404 plain text", tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_ind.json")}, true, 0},
		{"HTTP 400 rejected parameter", tdtest.Answer{Status: 400, Body: readTestdata(t, "bad_param.json")}, false, 400},
		{"HTTP 401", tdtest.Answer{Status: 401, Body: body(401)}, false, 401},
		{"HTTP 403", tdtest.Answer{Status: 403, Body: body(403)}, false, 403},
		{"HTTP 500", tdtest.Answer{Status: 500, Body: body(500)}, false, 500},
		{"HTTP 503 plain text", tdtest.Answer{Status: 503, Body: "<html>" + strings.Repeat("unavailable ", 100) + "</html>"}, false, 503},
		{"body 404 with HTTP 200", tdtest.Answer{Body: body(404)}, true, 0},
		{"body 400 with HTTP 200", tdtest.Answer{Body: body(400)}, false, 400},
		{"body 401 with HTTP 200", tdtest.Answer{Body: body(401)}, false, 401},
		{"body 403 with HTTP 200", tdtest.Answer{Body: body(403)}, false, 403},
		{"body 500 with HTTP 200", tdtest.Answer{Body: body(500)}, false, 500},
		{"HTTP 200 error without a code", tdtest.Answer{Body: `{"message":"odd","status":"error"}`}, false, 0},
		{"HTTP 200 that is not JSON", tdtest.Answer{Body: "<html>maintenance</html>"}, false, -1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
			f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
			f.api.Queue(tt.answer)

			_, err := f.client.TimeSeries(ctx, Interactive, "BTC/USD", "1day", 4)
			var apiErr *APIError
			switch {
			case tt.wantNoData:
				if !errors.Is(err, ErrNoData) {
					t.Fatalf("err = %v, want ErrNoData", err)
				}
			case tt.wantCode >= 0:
				if !errors.As(err, &apiErr) || apiErr.Code != tt.wantCode {
					t.Fatalf("err = %v, want *APIError %d", err, tt.wantCode)
				}
				if len(apiErr.Message) > maxMessageBytes+3 {
					t.Errorf("message of %d bytes, want it cut", len(apiErr.Message))
				}
			default:
				if err == nil || errors.Is(err, ErrNoData) {
					t.Fatalf("err = %v, want a failure", err)
				}
			}

			// The same call again: a no-data answer comes from the cache, an
			// error is never cached and is asked again.
			_, err = f.client.TimeSeries(ctx, Interactive, "BTC/USD", "1day", 4)
			if tt.wantNoData {
				if !errors.Is(err, ErrNoData) || f.requests() != 1 {
					t.Errorf("second call: err %v after %d requests, want cached ErrNoData", err, f.requests())
				}
				return
			}
			if err != nil || f.requests() != 2 {
				t.Errorf("second call: err %v after %d requests, want a fresh successful request", err, f.requests())
			}
			if s := f.client.Stats(); s.Errors != 1 {
				t.Errorf("Errors = %d, want 1", s.Errors)
			}
		})
	}
}

// A 400 means two different things. On a series the API rejected a parameter:
// the caller is told, with the API's own words, and asked again next time. On
// a document the symbol has no such fundamentals, which is an answer to keep.
func TestClientBadRequest(t *testing.T) {
	ctx := context.Background()
	rejected := tdtest.Answer{Status: 400, Body: readTestdata(t, "bad_param.json")}
	const message = "One or more **period** parameters are set to a smaller value than the minimum allowed boundary(1). Please increase this value."

	wantRejected := func(t *testing.T, err error) {
		t.Helper()
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Code != 400 || apiErr.Message != message {
			t.Fatalf("err = %v, want *APIError 400 with the API's message", err)
		}
		if errors.Is(err, ErrNoData) {
			t.Errorf("err = %v reads as ErrNoData", err)
		}
	}

	t.Run("indicator", func(t *testing.T) {
		f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
		f.api.Set("/rsi", "AAPL", rejected)
		for range 2 {
			_, err := f.client.Indicator(ctx, Interactive, "rsi", "AAPL", "1day", []Param{{"time_period", "-5"}}, 60)
			wantRejected(t, err)
		}
		if f.requests() != 2 {
			t.Errorf("%d requests, want 2: a rejection is not cached", f.requests())
		}
		if s := f.client.Stats(); s.Errors != 2 || s.NoData != 0 {
			t.Errorf("stats = %+v, want 2 errors and no no-data answers", s)
		}
	})

	t.Run("time series", func(t *testing.T) {
		f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
		f.api.Set("/time_series", "AAPL", rejected)
		_, err := f.client.TimeSeries(ctx, Interactive, "AAPL", "1day", 60)
		wantRejected(t, err)
	})

	t.Run("document", func(t *testing.T) {
		f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
		f.api.Set("/earnings", "EUR/USD", tdtest.Answer{Status: 400, Body: `{"code":400,"message":"no earnings for this symbol","status":"error"}`})
		for range 2 {
			if _, err := f.client.Document(ctx, Interactive, "earnings", "EUR/USD"); !errors.Is(err, ErrNoData) {
				t.Fatalf("err = %v, want ErrNoData", err)
			}
		}
		if f.requests() != 1 {
			t.Errorf("%d requests, want 1: the answer is cached", f.requests())
		}
		if s := f.client.Stats(); s.Errors != 0 || s.NoData != 1 {
			t.Errorf("stats = %+v, want 1 no-data answer and no errors", s)
		}
	})
}

// Once the API has said 429, the calls that hold a credit and wait for a
// connection must not be sent after it: each would be refused and, on the
// real API, counted. Only the calls already on the wire reach the API.
func TestClientSendsNothingIntoAnExhaustedMinute(t *testing.T) {
	const calls = 60
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newClientFixture(t, 100, nil)
	gate := make(chan struct{})
	f.api.Set("/time_series", "", tdtest.Answer{Status: 429, Body: tdtest.Exhausted429, Gate: gate})

	results := make(chan error, calls)
	for i := range calls {
		go func() {
			// Every call asks for a different length, so that no two can
			// share a request and each needs a credit and a connection.
			_, err := f.client.TimeSeries(ctx, Interactive, fmt.Sprintf("S%02d", i), "1day", 60+i)
			results <- err
		}()
	}
	// Every call has its credit, and as many as there are connections are
	// on the wire, held there by the gate.
	eventually(t, "the connections are all in use", func() bool { return f.requests() == defaultMaxInFlight })
	eventually(t, "every call has a credit", func() bool { return f.limiter.Stats().Used == calls })
	close(gate)

	eventually(t, "every call waits for the next minute", func() bool { return totalWaiting(f.limiter) == calls })
	if got := f.requests(); got != defaultMaxInFlight {
		t.Errorf("%d requests reached the API, want only the %d that were in flight at the first 429", got, defaultMaxInFlight)
	}
	if s := f.client.Stats(); s.RateLimited != defaultMaxInFlight {
		t.Errorf("RateLimited = %d, want %d", s.RateLimited, defaultMaxInFlight)
	}

	cancel()
	for range calls {
		if err := <-results; !errors.Is(err, context.Canceled) {
			t.Errorf("a call ended with %v, want context.Canceled", err)
		}
	}
}

// An answer that was paid for is cached even when nobody waits for it any
// more: the next caller must not pay again.
func TestClientCachesAnAnswerNobodyWaitsFor(t *testing.T) {
	f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	expires := minute0.Add(time.Hour)
	f.client.store(gone, "/time_series?symbol=X", []byte(`{"values":[]}`), 200, expires)

	body, status, ok, err := f.client.cache.Get(context.Background(), "/time_series?symbol=X", minute0)
	if err != nil || !ok || status != 200 || string(body) != `{"values":[]}` {
		t.Errorf("cache.Get = (%q, %d, %v, %v), want the stored answer", body, status, ok, err)
	}
	if logs := f.logs.String(); strings.Contains(logs, "cache write failed") {
		t.Errorf("the cache write failed:\n%s", logs)
	}
}

// TestClientWaitsOutA429 checks that a 429 stops all requests until one
// second into the next minute, then the call succeeds without having been
// retried in between.
func TestClientWaitsOutA429(t *testing.T) {
	for _, tt := range []struct {
		name   string
		answer tdtest.Answer
	}{
		{"HTTP status", tdtest.Answer{Status: 429, Body: tdtest.Exhausted429}},
		{"body code with HTTP 200", tdtest.Answer{Body: tdtest.Exhausted429}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f := newClientFixture(t, 10, nil)
			f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
			hit := minute0.Add(10 * time.Second)
			resume := minute0.Add(time.Minute + time.Second)
			f.clock.Set(hit)
			f.api.Queue(tt.answer)

			results := make(chan error, 2)
			call := func(symbol string, class Class) {
				_, err := f.client.TimeSeries(ctx, class, symbol, "1day", 4)
				results <- err
			}
			go call("A", Interactive)
			eventually(t, "the refused call waits for a credit", func() bool {
				return f.requests() == 1 && totalWaiting(f.limiter) == 1
			})
			if s := f.limiter.Stats(); !s.PausedUntil.Equal(resume) {
				t.Fatalf("PausedUntil = %v, want %v", s.PausedUntil, resume)
			}
			go call("B", Background)
			eventually(t, "another call waits too", func() bool { return totalWaiting(f.limiter) == 2 })

			for _, at := range []time.Time{minute0.Add(time.Minute), resume.Add(-time.Millisecond)} {
				f.setClock(at)
				settle()
				if n := f.requests(); n != 1 {
					t.Fatalf("at %v: %d requests, want none after the 429", at.Format(time.TimeOnly), n)
				}
			}
			f.setClock(resume)
			for range 2 {
				if err := <-results; err != nil {
					t.Errorf("call after the pause: %v", err)
				}
			}
			reqs := f.api.Requests()
			if len(reqs) != 3 {
				t.Fatalf("%d requests, want 3", len(reqs))
			}
			for _, r := range reqs[1:] {
				if r.At.Before(resume) {
					t.Errorf("request at %v, inside the pause", r.At)
				}
			}
			if s := f.client.Stats(); s.RateLimited != 1 {
				t.Errorf("RateLimited = %d, want 1", s.RateLimited)
			}
		})
	}
}

func TestClientMergesIdenticalCalls(t *testing.T) {
	f := newClientFixture(t, 100, nil)
	gate := make(chan struct{})
	released := false
	t.Cleanup(func() {
		if !released {
			close(gate)
		}
	})
	f.api.Set("/time_series", "BTC/USD", tdtest.Answer{Body: readTestdata(t, "ts_btc.json"), Gate: gate})

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, err := f.client.TimeSeries(firstCtx, Interactive, "BTC/USD", "1day", 4)
		firstErr <- err
	}()
	eventually(t, "the first call reaches the API", func() bool { return f.requests() == 1 })

	const others = 49
	results := make(chan error, others)
	for range others {
		go func() {
			bars, err := f.client.TimeSeries(context.Background(), Interactive, "BTC/USD", "1day", 4)
			if err == nil && len(bars.Bars) != 4 {
				err = fmt.Errorf("got %d bars, want 4", len(bars.Bars))
			}
			results <- err
		}()
	}
	eventually(t, "every other call joins it", func() bool { return f.client.Stats().Merged == others })

	// The caller that started the request leaves; the request goes on.
	cancelFirst()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled caller got %v, want context.Canceled", err)
	}
	close(gate)
	released = true
	for range others {
		if err := <-results; err != nil {
			t.Errorf("merged caller: %v", err)
		}
	}
	if n := f.requests(); n != 1 {
		t.Errorf("%d requests for 50 identical calls, want 1", n)
	}
}

func TestClientMergedCallTakesTheHighestClass(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f := newClientFixture(t, 2, nil)
	f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
	for _, symbol := range []string{"A", "B"} {
		if _, err := f.client.TimeSeries(ctx, Interactive, symbol, "1day", 4); err != nil {
			t.Fatal(err)
		}
	}

	results := make(chan error, 2)
	call := func(class Class) {
		_, err := f.client.TimeSeries(ctx, class, "C", "1day", 4)
		results <- err
	}
	go call(Background)
	eventually(t, "the prefetch waits", func() bool { return f.limiter.Stats().Waiting[Background] == 1 })
	go call(Interactive)
	eventually(t, "the wait moves to the user's class", func() bool {
		w := f.limiter.Stats().Waiting
		return w[Interactive] == 1 && w[Background] == 0
	})
	f.setClock(f.clock.Now().Add(time.Minute))
	for range 2 {
		if err := <-results; err != nil {
			t.Errorf("call: %v", err)
		}
	}
	if n := f.requests(); n != 3 {
		t.Errorf("%d requests, want 3", n)
	}
}

// TestClientLoadStaysWithinBudget asks for 3,000 distinct symbols at once.
// They fit into 30 requests of 100 symbols: with 600 credits a minute all of
// them go out in the first minute in which credits are granted, and with 10
// credits a minute they take three, none of which may see more than 10.
func TestClientLoadStaysWithinBudget(t *testing.T) {
	const (
		symbols  = 3000
		requests = symbols / maxBatchSymbols
	)
	for _, tt := range []struct {
		perMinute   int
		wantMinutes int
	}{
		{perMinute: 600, wantMinutes: 1},
		{perMinute: 10, wantMinutes: 3},
	} {
		t.Run(fmt.Sprintf("%d credits a minute", tt.perMinute), func(t *testing.T) {
			f := newClientFixture(t, tt.perMinute, nil)
			f.api.Set("/time_series", "", tdtest.Answer{Body: readTestdata(t, "ts_btc.json")})
			release := f.holdCredits()

			var done, failed atomic.Int64
			for i := range symbols {
				go func() {
					if _, err := f.client.TimeSeries(context.Background(), Class(i%numClasses), fmt.Sprintf("S%04d", i), "1day", 4); err != nil {
						failed.Add(1)
					}
					done.Add(1)
				}()
			}
			eventually(t, "every call has joined a batch", func() bool {
				return f.inFlight() == symbols && totalWaiting(f.limiter) == requests
			})
			release()

			// Every batch is full, so the calls still open are a hundred for
			// each batch that waits for a credit.
			quiet := func() bool {
				return int(done.Load())+maxBatchSymbols*totalWaiting(f.limiter) == symbols
			}
			for minutes := 1; ; minutes++ {
				eventually(t, "every call is answered or waiting for a credit", quiet)
				if done.Load() == symbols {
					break
				}
				if minutes == tt.wantMinutes {
					t.Fatalf("%d calls still open after %d fake minutes", symbols-done.Load(), minutes)
				}
				f.clock.Advance(time.Minute)
			}

			if n := failed.Load(); n != 0 {
				t.Errorf("%d calls failed", n)
			}
			if n := f.requests(); n != requests {
				t.Errorf("%d requests, want %d", n, requests)
			}
			perMinute := f.api.PerMinute()
			if len(perMinute) != tt.wantMinutes {
				t.Errorf("requests in %d fake minutes, want %d", len(perMinute), tt.wantMinutes)
			}
			for minute, n := range perMinute {
				if n > tt.perMinute {
					t.Errorf("minute %v saw %d requests, budget %d", minute.Format(time.TimeOnly), n, tt.perMinute)
				}
			}
			if s := f.client.Stats(); s.Batches != requests || s.BatchedSymbols != symbols {
				t.Errorf("stats = %+v, want %d batches carrying %d symbols", s, requests, symbols)
			}
		})
	}
}
