package controller

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// fakeStream is a stream in a fixed state.
type fakeStream twelvedata.StreamStatus

func (f fakeStream) Status() twelvedata.StreamStatus {
	return twelvedata.StreamStatus(f)
}

// fakeCredits is a REST client with fixed counters.
type fakeCredits twelvedata.ClientStats

func (f fakeCredits) Stats() twelvedata.ClientStats {
	return twelvedata.ClientStats(f)
}

// fakeSeries is an engine with a fixed number of candle series.
type fakeSeries struct{ total, ready int }

func (f fakeSeries) SeriesStats() (total, ready int) {
	return f.total, f.ready
}

func get(t *testing.T, ctl *Controller, path string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	ctl.Register(r)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

// The status body is pinned byte for byte: key names, key order, the time
// format, null for a time that never was, [] for an empty list and null for
// the credits of an engine without a Twelve Data key.
func TestStatus(t *testing.T) {
	tests := []struct {
		name string
		ctl  *Controller
		want string
	}{
		{
			name: "stream switched off",
			ctl:  New(nil, "TWELVEDATA_API_KEY is not set", nil, fakeSeries{}),
			want: `{"stream":{"enabled":false,"disabled_reason":"TWELVEDATA_API_KEY is not set",` +
				`"connected":false,"connected_since":null,"reconnects":0,"last_event":null,"wanted":0,` +
				`"subscribed":[],"refused":[],"client_messages":0,"last_error":"","last_notice":"","last_notice_at":null},` +
				`"credits":null,"series":{"total":0,"ready":0,"warming":0}}`,
		},
		{
			name: "stream switched off, REST client idle",
			ctl: New(nil, "STREAM_ENABLED is false", fakeCredits{Limiter: twelvedata.LimiterStats{
				PerMinute: 590,
				Waiting:   map[twelvedata.Class]int{twelvedata.Interactive: 0, twelvedata.Warmup: 0, twelvedata.Background: 0},
			}}, fakeSeries{total: 5, ready: 5}),
			want: `{"stream":{"enabled":false,"disabled_reason":"STREAM_ENABLED is false",` +
				`"connected":false,"connected_since":null,"reconnects":0,"last_event":null,"wanted":0,` +
				`"subscribed":[],"refused":[],"client_messages":0,"last_error":"","last_notice":"","last_notice_at":null},` +
				`"credits":{"per_minute":590,"used_this_minute":0,"waiting":{"background":0,"interactive":0,"warmup":0},` +
				`"paused_until":null,"requests":0,"batches":0,"batched_symbols":0,"cache_hits":0,"rate_limited":0},` +
				`"series":{"total":5,"ready":5,"warming":0}}`,
		},
		{
			name: "enabled and not connected yet",
			ctl:  New(fakeStream{Wanted: 2, LastError: "dial: connection refused"}, "", fakeCredits{}, fakeSeries{total: 3}),
			want: `{"stream":{"enabled":true,"disabled_reason":"",` +
				`"connected":false,"connected_since":null,"reconnects":0,"last_event":null,"wanted":2,` +
				`"subscribed":[],"refused":[],"client_messages":0,"last_error":"dial: connection refused","last_notice":"","last_notice_at":null},` +
				`"credits":{"per_minute":0,"used_this_minute":0,"waiting":{},"paused_until":null,"requests":0,"batches":0,"batched_symbols":0,"cache_hits":0,"rate_limited":0},` +
				`"series":{"total":3,"ready":0,"warming":3}}`,
		},
		{
			name: "connected",
			ctl: New(fakeStream{
				Connected:      true,
				ConnectedSince: time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC),
				Reconnects:     3,
				// Not in UTC and with microseconds: sent in UTC, six digits.
				LastEvent:      time.Date(2026, 12, 12, 15, 0, 5, 250_001_000, time.FixedZone("GST", 4*3600)),
				Wanted:         3,
				Subscribed:     []string{"AAPL", "BTC/USD"},
				Refused:        []string{"NOPE"},
				ClientMessages: 17,
				LastError:      "connection lost after 12m0s and 73 client messages: read: EOF",
				LastNotice:     `unknown event: {"event":"x"}`,
				LastNoticeAt:   time.Date(2026, 12, 12, 11, 0, 1, 500_000_000, time.UTC),
			}, "", fakeCredits{
				Requests:       1234,
				Batches:        7,
				BatchedSymbols: 310,
				CacheHits:      5678,
				Merged:         9,
				RateLimited:    2,
				Limiter: twelvedata.LimiterStats{
					PerMinute:   590,
					Used:        590,
					Waiting:     map[twelvedata.Class]int{twelvedata.Interactive: 12, twelvedata.Warmup: 3, twelvedata.Background: 40},
					PausedUntil: time.Date(2026, 12, 12, 11, 6, 1, 0, time.UTC),
				},
			}, fakeSeries{total: 12, ready: 9}),
			want: `{"stream":{"enabled":true,"disabled_reason":"",` +
				`"connected":true,"connected_since":"2026-12-12T11:00:00.000Z","reconnects":3,"last_event":"2026-12-12T11:00:05.250001Z","wanted":3,` +
				`"subscribed":["AAPL","BTC/USD"],"refused":["NOPE"],"client_messages":17,` +
				`"last_error":"connection lost after 12m0s and 73 client messages: read: EOF",` +
				`"last_notice":"unknown event: {\"event\":\"x\"}","last_notice_at":"2026-12-12T11:00:01.500Z"},` +
				`"credits":{"per_minute":590,"used_this_minute":590,"waiting":{"background":40,"interactive":12,"warmup":3},` +
				`"paused_until":"2026-12-12T11:06:01.000Z","requests":1234,"batches":7,"batched_symbols":310,"cache_hits":5678,"rate_limited":2},` +
				`"series":{"total":12,"ready":9,"warming":3}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := get(t, tt.ctl, "/status")
			if w.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", w.Code)
			}
			if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Errorf("Content-Type = %q, want JSON", ct)
			}
			if got := strings.TrimSpace(w.Body.String()); got != tt.want {
				t.Errorf("body:\n got %s\nwant %s", got, tt.want)
			}
		})
	}
}

func TestHealth(t *testing.T) {
	w := get(t, New(nil, "off", nil, fakeSeries{}), "/healthz")
	if got := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || got != `{"status":"ok"}` {
		t.Errorf("GET /healthz = %d %s, want 200 {\"status\":\"ok\"}", w.Code, got)
	}
}
