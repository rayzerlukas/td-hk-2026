package controller

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
)

// fakeLister returns its alerts for every user and remembers what it was asked.
type fakeLister struct {
	alerts []alert.Alert
	err    error

	calls  int
	userID string
	since  time.Time
}

func (f *fakeLister) List(_ context.Context, userID string, since time.Time) ([]alert.Alert, error) {
	f.calls++
	f.userID, f.since = userID, since
	return f.alerts, f.err
}

func newRouter(alerts Lister, logTo io.Writer) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	New(alerts, slog.New(slog.NewTextHandler(logTo, nil))).Register(r)
	return r
}

func get(api http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func wantBody(t *testing.T, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status {
		t.Errorf("status = %d, want %d", w.Code, status)
	}
	// Error bodies end in a newline, which is not part of the JSON.
	if got := strings.TrimSpace(w.Body.String()); got != body {
		t.Errorf("body = %s\nwant   %s", got, body)
	}
}

func TestListBody(t *testing.T) {
	lister := &fakeLister{alerts: []alert.Alert{
		{
			ID: "a_1", UserID: "trader", RuleID: "r_1", Symbol: "EVAL:A",
			TriggeredAt: time.Date(2026, 12, 12, 15, 0, 0, 480_000_000, time.UTC),
			DetectedAt:  time.Date(2026, 12, 12, 15, 4, 10, 12_000_000, time.UTC),
			Values:      map[string]float64{"price": 1.0852},
		},
		{
			// Microseconds survive; a time in another zone is shown in UTC.
			ID: "a_2", UserID: "trader", RuleID: "r_2", Symbol: "BTC/USD",
			TriggeredAt: time.Date(2026, 12, 12, 15, 0, 1, 123_456_000, time.UTC),
			DetectedAt:  time.Date(2026, 12, 12, 19, 0, 2, 0, time.FixedZone("GST", 4*3600)),
			Values:      map[string]float64{"sma(close,20)": 101.5, "price": 102},
		},
	}}
	w := get(newRouter(lister, io.Discard), "/users/trader/alerts")
	wantBody(t, w, http.StatusOK, `{"alerts":[`+
		`{"alert_id":"a_1","rule_id":"r_1","symbol":"EVAL:A","triggered_at":"2026-12-12T15:00:00.480Z","detected_at":"2026-12-12T15:04:10.012Z","values":{"price":1.0852}},`+
		`{"alert_id":"a_2","rule_id":"r_2","symbol":"BTC/USD","triggered_at":"2026-12-12T15:00:01.123456Z","detected_at":"2026-12-12T15:00:02.000Z","values":{"price":102,"sma(close,20)":101.5}}`+
		`]}`)
	if got := w.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if lister.userID != "trader" {
		t.Errorf("listed alerts of user %q, want trader", lister.userID)
	}
}

func TestListEmpty(t *testing.T) {
	tests := []struct {
		name   string
		alerts []alert.Alert
	}{
		{"nil", nil},
		{"empty", []alert.Alert{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := get(newRouter(&fakeLister{alerts: tt.alerts}, io.Discard), "/users/nobody/alerts")
			wantBody(t, w, http.StatusOK, `{"alerts":[]}`)
		})
	}
}

func TestValuesAlwaysObject(t *testing.T) {
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	for _, values := range []map[string]float64{nil, {}} {
		lister := &fakeLister{alerts: []alert.Alert{{ID: "a_1", RuleID: "r_1", Symbol: "EVAL:A", TriggeredAt: at, DetectedAt: at, Values: values}}}
		w := get(newRouter(lister, io.Discard), "/users/trader/alerts")
		wantBody(t, w, http.StatusOK,
			`{"alerts":[{"alert_id":"a_1","rule_id":"r_1","symbol":"EVAL:A","triggered_at":"2026-12-12T15:00:00.000Z","detected_at":"2026-12-12T15:00:00.000Z","values":{}}]}`)
	}
}

func TestSince(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  time.Time
	}{
		{"absent", "", time.Time{}},
		{"empty", "?since=", time.Time{}},
		{"seconds", "?since=2026-12-12T15:00:00Z", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
		{"milliseconds", "?since=2026-12-12T10:00:00.123Z", time.Date(2026, 12, 12, 10, 0, 0, 123_000_000, time.UTC)},
		// What the graders send: Python's isoformat with microseconds, URL-encoded.
		{"microseconds", "?since=2026-12-12T10%3A00%3A00.123456Z", time.Date(2026, 12, 12, 10, 0, 0, 123_456_000, time.UTC)},
		{"+00:00 offset", "?since=2026-12-12T10%3A00%3A00.123456%2B00%3A00", time.Date(2026, 12, 12, 10, 0, 0, 123_456_000, time.UTC)},
		{"other offset", "?since=2026-12-12T14%3A00%3A00%2B04%3A00", time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)},
		// Lenient forms of a query string typed by hand.
		{"unencoded + of +00:00", "?since=2026-12-12T15:00:00+00:00", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
		{"unencoded + of +04:00, with a fraction", "?since=2026-12-12T19:00:00.123456+04:00", time.Date(2026, 12, 12, 15, 0, 0, 123_456_000, time.UTC)},
		{"encoded space for +", "?since=2026-12-12T15:00:00%2000:00", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
		{"no zone", "?since=2026-12-12T15:00:00", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
		{"no zone, with a fraction", "?since=2026-12-12T15:00:00.123456", time.Date(2026, 12, 12, 15, 0, 0, 123_456_000, time.UTC)},
		{"date only", "?since=2026-12-12", time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lister := &fakeLister{}
			w := get(newRouter(lister, io.Discard), "/users/trader/alerts"+tt.query)
			wantBody(t, w, http.StatusOK, `{"alerts":[]}`)
			if !lister.since.Equal(tt.want) {
				t.Errorf("since = %v, want %v", lister.since, tt.want)
			}
		})
	}
}

func TestSinceInvalid(t *testing.T) {
	tests := []struct {
		name  string
		query string
		shown string
	}{
		{"garbage", "?since=yesterday", `yesterday`},
		{"unix seconds", "?since=1765551600", `1765551600`},
		{"no month", "?since=2026-12", `2026-12`},
		{"month out of range", "?since=2026-13-12", `2026-13-12`},
		{"no seconds", "?since=2026-12-12T15:00Z", `2026-12-12T15:00Z`},
		{"space instead of T", "?since=2026-12-12%2015:00:00Z", `2026-12-12 15:00:00Z`},
		// A space is read as "+" only where an offset's sign stands.
		{"space before a bad offset", "?since=2026-12-12T15:00:00%2000-00", `2026-12-12T15:00:00 00-00`},
		{"trailing space", "?since=2026-12-12T15:00:00Z%20", `2026-12-12T15:00:00Z `},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lister := &fakeLister{}
			w := get(newRouter(lister, io.Discard), "/users/trader/alerts"+tt.query)
			wantBody(t, w, http.StatusBadRequest,
				`{"error":"since: \"`+tt.shown+`\" is not an RFC 3339 time, e.g. 2026-12-12T15:00:00Z"}`)
			if lister.calls != 0 {
				t.Errorf("lister called %d times, want never", lister.calls)
			}
		})
	}
}

func TestListError(t *testing.T) {
	var logs strings.Builder
	w := get(newRouter(&fakeLister{err: errors.New("database is locked")}, &logs), "/users/trader/alerts")
	wantBody(t, w, http.StatusInternalServerError, `{"error":"internal error"}`)
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "database is locked") {
		t.Errorf("log = %s, want an error naming the cause", logs.String())
	}
}
