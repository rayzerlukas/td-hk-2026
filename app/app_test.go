package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/rayzerlukas/td-hk-2026/config"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// newApp returns a running App on the database in dir, without a live price
// stream. Port 0 lets the system pick a free port; the tests talk to the
// handler directly. The App is stopped and closed when the test ends.
func newApp(t *testing.T, dir string) *App {
	t.Helper()
	a, err := New(config.Config{DataDir: dir}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	runApp(t, a)
	return a
}

// runApp runs the App until the returned stop is called or the test ends,
// then closes it. Run must return nil.
func runApp(t *testing.T, a *App) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("Run error: %v", err)
			}
			if err := a.Close(); err != nil {
				t.Errorf("Close error: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestHandler(t *testing.T) {
	r := newApp(t, t.TempDir()).Handler()

	tests := []struct {
		name     string
		method   string
		path     string
		want     int
		wantBody string
	}{
		{"health", http.MethodGet, "/healthz", http.StatusOK, `{"status":"ok"}`},
		{"unknown path is a JSON 404", http.MethodGet, "/nope", http.StatusNotFound, `{"error":"no such endpoint: GET /nope"}`},
		{"wrong method is a JSON 405", http.MethodPost, "/healthz", http.StatusMethodNotAllowed, `{"error":"method POST is not allowed on /healthz"}`},
		{"rules are served", http.MethodGet, "/users/u1/rules", http.StatusOK, `{"rules":[]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(tt.method, tt.path, nil))
			if w.Code != tt.want {
				t.Fatalf("status = %d, want %d", w.Code, tt.want)
			}
			if got := strings.TrimSpace(w.Body.String()); got != tt.wantBody {
				t.Errorf("body = %s, want %s", got, tt.wantBody)
			}
		})
	}
}

// An id with an encoded slash is one path segment: it must reach the handler
// as the id "a/b" and must not be mistaken for user "a".
func TestIDsWithEncodedSlash(t *testing.T) {
	a := newApp(t, t.TempDir())
	do := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		a.Handler().ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}

	created := do(http.MethodPost, "/users/a%2Fb/rules",
		`{"name": "slash", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`)
	if created.Code != http.StatusCreated {
		t.Fatalf("POST /users/a%%2Fb/rules: status = %d, body = %s, want 201", created.Code, created.Body)
	}
	var body struct {
		RuleID string `json:"rule_id"`
	}
	if err := json.Unmarshal(created.Body.Bytes(), &body); err != nil || body.RuleID == "" {
		t.Fatalf("POST body = %s, want a rule_id", created.Body)
	}
	rule := `{"rule_id":"` + body.RuleID + `","name":"slash","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`

	tests := []struct {
		name     string
		method   string
		path     string
		want     int
		wantBody string
	}{
		{"the user lists the rule", http.MethodGet, "/users/a%2Fb/rules", http.StatusOK, `{"rules":[` + rule + `]}`},
		{"the user gets the rule", http.MethodGet, "/users/a%2Fb/rules/" + body.RuleID, http.StatusOK, rule},
		{"user a sees nothing", http.MethodGet, "/users/a/rules", http.StatusOK, `{"rules":[]}`},
		{"user b sees nothing", http.MethodGet, "/users/b/rules", http.StatusOK, `{"rules":[]}`},
		{"the handler receives the unescaped user id", http.MethodGet, "/users/a%2Fb/rules/r_x", http.StatusNotFound,
			`{"error":"rule \"r_x\" not found for user \"a/b\""}`},
		{"a rule id with an encoded slash routes too", http.MethodDelete, "/users/a%2Fb/rules/r%2Fx", http.StatusNotFound,
			`{"error":"rule \"r/x\" not found for user \"a/b\""}`},
		{"other escapes are unescaped as before", http.MethodGet, "/users/a%20b/rules/r_x", http.StatusNotFound,
			`{"error":"rule \"r_x\" not found for user \"a b\""}`},
		{"the user deletes the rule", http.MethodDelete, "/users/a%2Fb/rules/" + body.RuleID, http.StatusNoContent, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := do(tt.method, tt.path, "")
			if w.Code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", w.Code, tt.want, w.Body)
			}
			if got := strings.TrimSpace(w.Body.String()); got != tt.wantBody {
				t.Errorf("body = %s, want %s", got, tt.wantBody)
			}
		})
	}
}

// call sends one request to the application and returns the status and the
// body without the trailing newline.
func call(a *App, method, path, body string, header ...string) (int, string) {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	a.Handler().ServeHTTP(w, req)
	return w.Code, strings.TrimSpace(w.Body.String())
}

// TestStreamAlertOncePerFiring goes through the API the way the graders do:
// a rule on an EVAL: symbol, ticks through /eval/ticks, alerts through GET.
// In the middle the process is "killed": the first App is left as it is and
// a second one starts on the same directory.
func TestStreamAlertOncePerFiring(t *testing.T) {
	dir := t.TempDir()
	a := newApp(t, dir)

	post := func(a *App, ticks string) {
		t.Helper()
		status, body := call(a, http.MethodPost, "/eval/ticks", `{"ticks": [`+ticks+`]}`)
		if status != http.StatusOK {
			t.Fatalf("POST /eval/ticks: status = %d, body = %s, want 200", status, body)
		}
	}
	// triggered returns the triggered_at of the user's alerts, oldest first.
	triggered := func(a *App) []string {
		t.Helper()
		status, body := call(a, http.MethodGet, "/users/u1/alerts", "")
		if status != http.StatusOK {
			t.Fatalf("GET alerts: status = %d, body = %s, want 200", status, body)
		}
		var got struct {
			Alerts []struct {
				AlertID     string `json:"alert_id"`
				Symbol      string `json:"symbol"`
				TriggeredAt string `json:"triggered_at"`
			} `json:"alerts"`
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatalf("GET alerts: body = %s: %v", body, err)
		}
		out := make([]string, len(got.Alerts))
		ids := map[string]bool{}
		for i, al := range got.Alerts {
			if al.Symbol != "EVAL:A" || al.AlertID == "" || ids[al.AlertID] {
				t.Errorf("alert %d = %+v, want EVAL:A with an ID of its own", i, al)
			}
			ids[al.AlertID] = true
			out[i] = al.TriggeredAt
		}
		return out
	}
	want := func(a *App, times ...string) {
		t.Helper()
		got := triggered(a)
		if len(got) != len(times) {
			t.Fatalf("alerts triggered at %v, want %v", got, times)
		}
		for i := range times {
			if got[i] != times[i] {
				t.Fatalf("alerts triggered at %v, want %v", got, times)
			}
		}
	}

	status, body := call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["EVAL:A"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}}`)
	if status != http.StatusCreated {
		t.Fatalf("POST rule: status = %d, body = %s, want 201", status, body)
	}

	post(a,
		`{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
		 {"symbol": "EVAL:A", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}`)
	want(a, "2026-12-12T15:00:00.480Z")

	// An out-of-order batch is a 400 that names the tick, and applies nothing.
	status, body = call(a, http.MethodPost, "/eval/ticks",
		`{"ticks": [{"symbol": "EVAL:A", "price": 1.08, "timestamp": "2026-12-12T15:00:00.500Z"},
		            {"symbol": "EVAL:A", "price": 1.09, "timestamp": "2026-12-12T15:00:00.100Z"}]}`)
	if wantBody := `{"error":"ticks[1]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}`; status != http.StatusBadRequest || body != wantBody {
		t.Errorf("out-of-order batch: status = %d, body = %s, want 400 %s", status, body, wantBody)
	}

	// kill -9: nothing of the first App is stopped or closed before the
	// second one opens the same database.
	b := newApp(t, dir)
	post(b, `{"symbol": "EVAL:A", "price": 1.0860, "timestamp": "2026-12-12T15:00:01.000Z"}`)
	want(b, "2026-12-12T15:00:00.480Z")

	// Below and above again is a new crossing, reported once.
	post(b,
		`{"symbol": "EVAL:A", "price": 1.0840, "timestamp": "2026-12-12T15:00:02.000Z"},
		 {"symbol": "EVAL:A", "price": 1.0851, "timestamp": "2026-12-12T15:00:03.000Z"},
		 {"symbol": "EVAL:A", "price": 1.0853, "timestamp": "2026-12-12T15:00:04.000Z"}`)
	want(b, "2026-12-12T15:00:00.480Z", "2026-12-12T15:00:03.000Z")

	// Deleting the rule through the API stops it; its alerts stay.
	status, body = call(b, http.MethodGet, "/users/u1/rules", "")
	var listed struct {
		Rules []struct {
			RuleID string `json:"rule_id"`
		} `json:"rules"`
	}
	if err := json.Unmarshal([]byte(body), &listed); err != nil || status != http.StatusOK || len(listed.Rules) != 1 {
		t.Fatalf("GET rules after restart: status = %d, body = %s, want the one rule", status, body)
	}
	if status, body := call(b, http.MethodDelete, "/users/u1/rules/"+listed.Rules[0].RuleID, ""); status != http.StatusNoContent {
		t.Fatalf("DELETE rule: status = %d, body = %s, want 204", status, body)
	}
	post(b,
		`{"symbol": "EVAL:A", "price": 1.0840, "timestamp": "2026-12-12T15:00:05.000Z"},
		 {"symbol": "EVAL:A", "price": 1.0851, "timestamp": "2026-12-12T15:00:06.000Z"}`)
	want(b, "2026-12-12T15:00:00.480Z", "2026-12-12T15:00:03.000Z")
}

// When the engine cannot commit, Run stops serving and returns the engine's
// error, so that the process exits and starts again from the database.
func TestRunReturnsEngineFailure(t *testing.T) {
	a, err := New(config.Config{DataDir: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Run(context.Background()) }()

	// Every commit fails from here on.
	if err := a.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
	status, body := call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["EVAL:A"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`)
	if status != http.StatusInternalServerError {
		t.Errorf("POST rule on a failing engine: status = %d, body = %s, want 500", status, body)
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "engine stopped") {
			t.Errorf("Run returned %v, want the engine's error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the engine failed")
	}
}

// logBuffer is a log destination that can be read while the App writes to it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// streamStatus is the "stream" object of GET /status as the tests read it.
type streamStatus struct {
	Enabled        bool     `json:"enabled"`
	DisabledReason string   `json:"disabled_reason"`
	Connected      bool     `json:"connected"`
	Reconnects     int      `json:"reconnects"`
	LastEvent      *string  `json:"last_event"`
	Wanted         int      `json:"wanted"`
	Subscribed     []string `json:"subscribed"`
	LastError      string   `json:"last_error"`
}

func getStatus(t *testing.T, a *App) streamStatus {
	t.Helper()
	status, body := call(a, http.MethodGet, "/status", "")
	if status != http.StatusOK {
		t.Fatalf("GET /status: status = %d, body = %s, want 200", status, body)
	}
	var got struct {
		Stream streamStatus `json:"stream"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("GET /status: body = %s: %v", body, err)
	}
	return got.Stream
}

// eventually waits until cond holds and fails the test if it does not within
// a time that only a hung test reaches.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestLiveStream runs the application as it is deployed, with only the
// Twelve Data server replaced: a rule posted through the API is subscribed
// on the WebSocket, a price event from there becomes an alert in the API.
func TestLiveStream(t *testing.T) {
	const key = "live-key-do-not-print"
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	// The stream cannot come up at first. The API must not care.
	srv.Refuse(http.StatusServiceUnavailable)

	logs := &logBuffer{}
	cfg := config.Config{DataDir: t.TempDir(), StreamEnabled: true, TwelveDataAPIKey: key}
	// This test makes no REST call; the address is one nothing listens on, so
	// that a call made by mistake fails instead of reaching the real API.
	a, err := newWithTwelveData(cfg, slog.New(slog.NewTextHandler(logs, nil)), srv.URL(), "http://127.0.0.1:1", time.After)
	if err != nil {
		t.Fatalf("newWithTwelveData error: %v", err)
	}
	stop := runApp(t, a)

	eventually(t, "the first handshake was refused", func() bool { return getStatus(t, a).LastError != "" })
	if st := getStatus(t, a); !st.Enabled || st.DisabledReason != "" || st.Connected || !strings.Contains(st.LastError, "HTTP 503") {
		t.Fatalf("status while the stream is refused = %+v, want enabled, not connected, HTTP 503 as the error", st)
	}
	status, body := call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["BTC/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 0}}}`)
	if status != http.StatusCreated {
		t.Fatalf("POST rule while the stream is down: status = %d, body = %s, want 201", status, body)
	}

	srv.Refuse(0)
	eventually(t, "the rule's symbol is subscribed", func() bool {
		st := getStatus(t, a)
		return st.Connected && len(st.Subscribed) == 1 && st.Subscribed[0] == "BTC/USD"
	})
	if got := srv.Messages(); len(got) != 1 || got[0].Text != `{"action":"subscribe","params":{"symbols":"BTC/USD"}}` {
		t.Fatalf("client messages = %+v, want the one subscribe for BTC/USD", got)
	}

	pushed := time.Now()
	if err := srv.PushPrice("BTC/USD", 42000.5, 1700000000); err != nil {
		t.Fatalf("push price: %v", err)
	}
	var alerts struct {
		Alerts []struct {
			Symbol      string `json:"symbol"`
			TriggeredAt string `json:"triggered_at"`
		} `json:"alerts"`
	}
	eventually(t, "the price event became an alert", func() bool {
		status, body := call(a, http.MethodGet, "/users/u1/alerts", "")
		if status != http.StatusOK {
			t.Fatalf("GET alerts: status = %d, body = %s, want 200", status, body)
		}
		if err := json.Unmarshal([]byte(body), &alerts); err != nil {
			t.Fatalf("GET alerts: body = %s: %v", body, err)
		}
		return len(alerts.Alerts) > 0
	})
	if len(alerts.Alerts) != 1 || alerts.Alerts[0].Symbol != "BTC/USD" {
		t.Fatalf("alerts = %+v, want one for BTC/USD", alerts.Alerts)
	}
	// The alert is triggered when the price arrived, not at the minute the
	// event is stamped with (2023-11-14T22:13:20Z).
	triggered, err := time.Parse(time.RFC3339Nano, alerts.Alerts[0].TriggeredAt)
	if err != nil || triggered.Before(pushed.Truncate(time.Millisecond)) || triggered.After(time.Now()) {
		t.Errorf("triggered_at = %q (%v), want the moment the event arrived, between %v and now",
			alerts.Alerts[0].TriggeredAt, err, pushed)
	}
	if st := getStatus(t, a); st.LastEvent == nil || st.Wanted != 1 || st.Reconnects != 0 {
		t.Errorf("status after the event = %+v, want a last event, 1 wanted, no reconnects", st)
	}

	// Shutting down says goodbye to the stream and never prints the key.
	stop()
	eventually(t, "the server sees the connection end", func() bool { return len(srv.Closes()) == 1 })
	if got := srv.Closes()[0]; got != websocket.StatusNormalClosure {
		t.Errorf("the server saw close status %v, want a normal closure", got)
	}
	if strings.Contains(logs.String(), key) {
		t.Errorf("the log contains the API key:\n%s", logs.String())
	}
}

// seriesStatus reads the "series" object of GET /status.
func seriesStatus(t *testing.T, a *App) (total, ready, warming int) {
	t.Helper()
	status, body := call(a, http.MethodGet, "/status", "")
	if status != http.StatusOK {
		t.Fatalf("GET /status: status = %d, body = %s, want 200", status, body)
	}
	var got struct {
		Series struct {
			Total   int `json:"total"`
			Ready   int `json:"ready"`
			Warming int `json:"warming"`
		} `json:"series"`
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("GET /status: body = %s: %v", body, err)
	}
	return got.Series.Total, got.Series.Ready, got.Series.Warming
}

// TestLiveIndicatorRule runs the application as it is deployed, with both
// Twelve Data servers replaced: a rule on an indicator of a live symbol gets
// its candles from /time_series, is evaluated on the next price event with
// the indicator computed from them, and is warmed again, without firing
// again, when the stream reconnects.
func TestLiveIndicatorRule(t *testing.T) {
	const key = "live-key-do-not-print"
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	rest := tdtest.NewREST(nil)
	t.Cleanup(rest.Close)
	// Newest first, as the API sends them, and long closed.
	rest.Set("/time_series", "BTC/USD", tdtest.Answer{Body: `{"meta":{"symbol":"BTC/USD","interval":"1min"},"values":[
		{"datetime":"2024-03-07 10:04:00","open":"1","high":"1","low":"1","close":"104"},
		{"datetime":"2024-03-07 10:03:00","open":"1","high":"1","low":"1","close":"101"},
		{"datetime":"2024-03-07 10:02:00","open":"1","high":"1","low":"1","close":"103"},
		{"datetime":"2024-03-07 10:01:00","open":"1","high":"1","low":"1","close":"102"},
		{"datetime":"2024-03-07 10:00:00","open":"1","high":"1","low":"1","close":"100"}],"status":"ok"}`})

	cfg := config.Config{DataDir: t.TempDir(), StreamEnabled: true, TwelveDataAPIKey: key, CreditsPerMinute: 590}
	// The warm-up waits until the API is sure to have the last closed
	// candle, which here it always has: the wait is over at once.
	noWait := func(time.Duration) <-chan time.Time {
		done := make(chan time.Time, 1)
		done <- time.Now()
		return done
	}
	a, err := newWithTwelveData(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), srv.URL(), rest.URL(), noWait)
	if err != nil {
		t.Fatalf("newWithTwelveData error: %v", err)
	}
	runApp(t, a)
	eventually(t, "the stream is connected", func() bool { return getStatus(t, a).Connected })

	status, body := call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["BTC/USD"], "condition": {"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 3}}, "op": "gt", "right": {"value": 0}}}`)
	if status != http.StatusCreated {
		t.Fatalf("POST rule: status = %d, body = %s, want 201", status, body)
	}
	eventually(t, "the rule's series has its history", func() bool {
		total, ready, warming := seriesStatus(t, a)
		return total == 1 && ready == 1 && warming == 0
	})
	requests := rest.Requests()
	if len(requests) != 1 || requests[0].Path != "/time_series" || requests[0].Query.Get("symbol") != "BTC/USD" ||
		requests[0].Query.Get("interval") != "1min" || requests[0].Query.Get("outputsize") != "501" || requests[0].Query.Get("timezone") != "UTC" {
		t.Fatalf("requests to the API = %+v, want one for 501 1min candles of BTC/USD in UTC", requests)
	}

	alerts := func() string {
		t.Helper()
		status, body := call(a, http.MethodGet, "/users/u1/alerts", "")
		if status != http.StatusOK {
			t.Fatalf("GET alerts: status = %d, body = %s, want 200", status, body)
		}
		return body
	}
	eventually(t, "the symbol is subscribed", func() bool { return len(getStatus(t, a).Subscribed) == 1 })
	if err := srv.PushPrice("BTC/USD", 42000.5, time.Now().Truncate(time.Minute).Unix()); err != nil {
		t.Fatalf("push price: %v", err)
	}
	eventually(t, "the price event became an alert", func() bool { return strings.Contains(alerts(), `"alert_id"`) })
	// The mean of the last three closes the API has: 103, 101 and 104.
	first := alerts()
	if !strings.Contains(first, `"values":{"sma(1min,time_period=3)":102.66666666666667}`) || strings.Count(first, `"alert_id"`) != 1 {
		t.Fatalf("alerts = %s, want one with the sma of the API's candles", first)
	}

	// A new connection: the series waits for its history again, gets it,
	// and the rule, still true, does not fire a second time.
	srv.Drop()
	eventually(t, "the series was warmed again", func() bool {
		_, ready, _ := seriesStatus(t, a)
		return len(rest.Requests()) == 2 && ready == 1 && getStatus(t, a).Reconnects == 1
	})
	eventually(t, "the symbol is subscribed again", func() bool { return len(getStatus(t, a).Subscribed) == 1 })
	before := getStatus(t, a).LastEvent
	if err := srv.PushPrice("BTC/USD", 42001, time.Now().Truncate(time.Minute).Unix()); err != nil {
		t.Fatalf("push price: %v", err)
	}
	eventually(t, "the second price event is through", func() bool {
		last := getStatus(t, a).LastEvent
		return last != nil && (before == nil || *last != *before)
	})
	// The event is handled once the status shows it; give the engine the
	// moment it needs to commit an alert, if it wrongly had one.
	time.Sleep(50 * time.Millisecond)
	if got := alerts(); got != first {
		t.Errorf("alerts after the reconnect = %s, want still only %s", got, first)
	}
}

// Without a key, or when switched off, the stream does not run; the log says
// so once and the status endpoint says why.
func TestStreamOff(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.Config
		want string
	}{
		{"switched off", config.Config{StreamEnabled: false, TwelveDataAPIKey: "k"}, "STREAM_ENABLED is false"},
		{"no key", config.Config{StreamEnabled: true}, "TWELVEDATA_API_KEY is not set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &logBuffer{}
			tt.cfg.DataDir = t.TempDir()
			a, err := New(tt.cfg, slog.New(slog.NewTextHandler(logs, nil)))
			if err != nil {
				t.Fatalf("New error: %v", err)
			}
			runApp(t, a)

			st := getStatus(t, a)
			if st.Enabled || st.DisabledReason != tt.want || st.Connected || st.Subscribed == nil {
				t.Errorf("status = %+v, want the stream off because %q", st, tt.want)
			}
			line := `level=INFO msg="live price stream is off" reason="` + tt.want + `"`
			if n := strings.Count(logs.String(), line); n != 1 {
				t.Errorf("%d log lines %s, want 1:\n%s", n, line, logs.String())
			}
			// Rules on live symbols are still accepted; they just get no ticks.
			status, body := call(a, http.MethodPost, "/users/u1/rules",
				`{"symbols": ["BTC/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 0}}}`)
			if status != http.StatusCreated {
				t.Errorf("POST rule: status = %d, body = %s, want 201", status, body)
			}
		})
	}
}

// TestBacktest runs the application as it is deployed, with only the Twelve
// Data REST API replaced: a rule posted through the API is backtested on the
// candles the API serves, a second backtest is answered from the cache, and
// the status endpoint accounts for the credit.
func TestBacktest(t *testing.T) {
	const key = "rest-key-do-not-print"
	rest := tdtest.NewREST(nil)
	t.Cleanup(rest.Close)
	// Newest first, as the API sends them, and old enough to be closed
	// whenever the test runs.
	rest.Set("/time_series", "AAPL", tdtest.Answer{Body: `{"meta":{"symbol":"AAPL","interval":"1day"},"values":[
		{"datetime":"2024-03-07","open":"1","high":"1","low":"1","close":"356.5","volume":"1"},
		{"datetime":"2024-03-06","open":"1","high":"1","low":"1","close":"354","volume":"1"},
		{"datetime":"2024-03-05","open":"1","high":"1","low":"1","close":"355.63","volume":"1"},
		{"datetime":"2024-03-04","open":"1","high":"1","low":"1","close":"350","volume":"1"},
		{"datetime":"2024-03-01","open":"1","high":"1","low":"1","close":"360","volume":"1"}],"status":"ok"}`})
	rest.Set("/time_series", "NOPE", tdtest.Answer{Status: http.StatusNotFound,
		Body: `{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}`})
	rest.Set("/time_series", "DOWN", tdtest.Answer{Status: http.StatusInternalServerError,
		Body: `{"code":500,"message":"Internal server error, key ` + key + `","status":"error"}`})

	logs := &logBuffer{}
	cfg := config.Config{DataDir: t.TempDir(), TwelveDataAPIKey: key, CreditsPerMinute: 590}
	a, err := newWithTwelveData(cfg, slog.New(slog.NewTextHandler(logs, nil)), "", rest.URL(), time.After)
	if err != nil {
		t.Fatalf("newWithTwelveData error: %v", err)
	}
	runApp(t, a)

	create := func(symbols string) string {
		t.Helper()
		status, body := call(a, http.MethodPost, "/users/u1/rules",
			`{"symbols": `+symbols+`, "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 355}}}`)
		var created struct {
			RuleID string `json:"rule_id"`
		}
		if err := json.Unmarshal([]byte(body), &created); err != nil || status != http.StatusCreated {
			t.Fatalf("POST rule: status = %d, body = %s, want 201", status, body)
		}
		return created.RuleID
	}
	credits := func() (requests, cacheHits int) {
		t.Helper()
		status, body := call(a, http.MethodGet, "/status", "")
		var got struct {
			Credits *struct {
				PerMinute int `json:"per_minute"`
				Requests  int `json:"requests"`
				CacheHits int `json:"cache_hits"`
			} `json:"credits"`
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil || status != http.StatusOK || got.Credits == nil {
			t.Fatalf("GET /status: status = %d, body = %s, want credits", status, body)
		}
		if got.Credits.PerMinute != 590 {
			t.Errorf("GET /status: per_minute = %d, want 590", got.Credits.PerMinute)
		}
		return got.Credits.Requests, got.Credits.CacheHits
	}

	// The symbol the API does not know yields nothing; AAPL still reports.
	id := create(`["NOPE", "AAPL"]`)
	const want = `{"alerts":[` +
		`{"symbol":"AAPL","triggered_at":"2024-03-05","values":{"price":355.63}},` +
		`{"symbol":"AAPL","triggered_at":"2024-03-07","values":{"price":356.5}}]}`
	if status, body := call(a, http.MethodGet, "/users/u1/rules/"+id+"/backtest?days=3", ""); status != http.StatusOK || body != want {
		t.Fatalf("backtest: status = %d, body = %s, want 200 %s", status, body, want)
	}
	// The rule's two symbols are asked for at the same moment and differ in
	// nothing else, so they share one request unless the scheduler kept them
	// apart for longer than a batch lingers.
	first, _ := credits()
	if first < 1 || first > 2 || len(rest.Requests()) != first {
		t.Errorf("after the first backtest: %d requests counted, %d received, want 1 (2 at most) and as many", first, len(rest.Requests()))
	}
	for _, r := range rest.Requests() {
		if r.Auth != "apikey "+key || strings.Contains(r.URL, key) {
			t.Errorf("request %s with Authorization %q: the key belongs in the header only", r.URL, r.Auth)
		}
		if r.Query.Get("interval") != "1day" || r.Query.Get("outputsize") != "60" {
			t.Errorf("request %s: want interval 1day and outputsize 60", r.URL)
		}
	}

	// Another window of the same rule, and the rule itself, read the same
	// series: no further credit is spent, also not for the unknown symbol.
	const wantOne = `{"alerts":[{"symbol":"AAPL","triggered_at":"2024-03-07","values":{"price":356.5}}]}`
	if status, body := call(a, http.MethodGet, "/users/u1/rules/"+id+"/backtest?days=1", ""); status != http.StatusOK || body != wantOne {
		t.Errorf("backtest with days=1: status = %d, body = %s, want 200 %s", status, body, wantOne)
	}
	if status, body := call(a, http.MethodGet, "/users/u1/rules/"+id+"/backtest", ""); status != http.StatusOK || body != want {
		t.Errorf("backtest without days: status = %d, body = %s, want 200 %s", status, body, want)
	}
	if requests, hits := credits(); requests != first || hits != 4 || len(rest.Requests()) != first {
		t.Errorf("after three backtests: %d requests counted, %d cache hits, %d received; want %d, 4 and %d",
			requests, hits, len(rest.Requests()), first, first)
	}

	// A failing symbol fails the whole backtest; the answer names the symbol
	// and the cause, and neither it nor the log gives the key away.
	down := create(`["AAPL", "DOWN"]`)
	status, body := call(a, http.MethodGet, "/users/u1/rules/"+down+"/backtest?days=3", "")
	if status != http.StatusBadGateway || !strings.HasPrefix(body, `{"error":"twelve data: DOWN: daily closes: `) || !strings.Contains(body, "API error 500") {
		t.Errorf("backtest with a failing symbol: status = %d, body = %s, want 502 naming DOWN and the API error", status, body)
	}
	if strings.Contains(body, key) || strings.Contains(logs.String(), key) {
		t.Errorf("the API key leaked:\nbody %s\nlog %s", body, logs.String())
	}

	// A parameter the API rejects is the rule's mistake: a 400 with the
	// API's reason, asked again the next time because the rule may have
	// been right and the API wrong.
	rest.Set("/rsi", "AAPL", tdtest.Answer{Status: http.StatusBadRequest,
		Body: `{"code":400,"message":"One or more **period** parameters are set to a smaller value than the minimum allowed boundary(1).","status":"error"}`})
	status, body = call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": -5}}, "op": "lt", "right": {"value": 30}}}`)
	var created struct {
		RuleID string `json:"rule_id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || status != http.StatusCreated {
		t.Fatalf("POST rule with a parameter only the API can judge: status = %d, body = %s, want 201", status, body)
	}
	before := len(rest.Requests())
	const wantRejected = `{"error":"twelve data rejected the request: One or more **period** parameters are set to a smaller value than the minimum allowed boundary(1)."}`
	for range 2 {
		if status, body := call(a, http.MethodGet, "/users/u1/rules/"+created.RuleID+"/backtest", ""); status != http.StatusBadRequest || body != wantRejected {
			t.Errorf("backtest with a rejected parameter: status = %d, body = %s, want 400 %s", status, body, wantRejected)
		}
	}
	if got := len(rest.Requests()) - before; got != 2 {
		t.Errorf("%d requests for two backtests with a rejected parameter, want 2: a rejection is not cached", got)
	}
}

// Without a key there is no REST client: the backtest says so, the status
// endpoint has no credits, and everything else works.
func TestBacktestWithoutKey(t *testing.T) {
	a := newApp(t, t.TempDir())
	status, body := call(a, http.MethodPost, "/users/u1/rules",
		`{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`)
	var created struct {
		RuleID string `json:"rule_id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || status != http.StatusCreated {
		t.Fatalf("POST rule: status = %d, body = %s, want 201", status, body)
	}
	status, body = call(a, http.MethodGet, "/users/u1/rules/"+created.RuleID+"/backtest?days=30", "")
	if want := `{"error":"TWELVEDATA_API_KEY is not configured"}`; status != http.StatusServiceUnavailable || body != want {
		t.Errorf("backtest without a key: status = %d, body = %s, want 503 %s", status, body, want)
	}
	if status, body := call(a, http.MethodGet, "/status", ""); status != http.StatusOK || !strings.Contains(body, `,"credits":null,`) {
		t.Errorf("GET /status without a key: status = %d, body = %s, want credits null", status, body)
	}
}

// The cache only saves credits. A cache.db that cannot be opened must not
// keep the engine from starting: it is replaced by an empty one, and if it
// cannot be replaced the engine runs without a cache.
func TestDamagedCache(t *testing.T) {
	const series = `{"meta":{"symbol":"AAPL","interval":"1day","type":"Common Stock"},"values":[
		{"datetime":"2024-03-05","close":"356"},{"datetime":"2024-03-04","close":"350"}],"status":"ok"}`
	const want = `{"alerts":[{"symbol":"AAPL","triggered_at":"2024-03-05","values":{"price":356}}]}`

	tests := []struct {
		name string
		// damage makes <dir>/cache.db unusable.
		damage       func(t *testing.T, path string)
		wantLog      string
		wantRequests int // for two backtests of the same rule
	}{
		{
			name: "random bytes: replaced by an empty cache",
			damage: func(t *testing.T, path string) {
				garbage := make([]byte, 8192)
				if _, err := rand.Read(garbage); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, garbage, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			wantLog:      `level=WARN msg="Twelve Data cache cannot be opened; deleting it and starting an empty one"`,
			wantRequests: 1,
		},
		{
			name: "cannot be deleted: no cache",
			damage: func(t *testing.T, path string) {
				// A directory that is not empty can be neither opened as a
				// database nor removed like a file.
				if err := os.MkdirAll(filepath.Join(path, "in the way"), 0o755); err != nil {
					t.Fatal(err)
				}
			},
			wantLog:      `level=ERROR msg="Twelve Data cache cannot be deleted; running without a cache, every call costs a credit"`,
			wantRequests: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rest := tdtest.NewREST(nil)
			t.Cleanup(rest.Close)
			rest.Set("/time_series", "AAPL", tdtest.Answer{Body: series})
			dir := t.TempDir()
			tt.damage(t, filepath.Join(dir, "cache.db"))

			logs := &logBuffer{}
			cfg := config.Config{DataDir: dir, TwelveDataAPIKey: "k", CreditsPerMinute: 590}
			a, err := newWithTwelveData(cfg, slog.New(slog.NewTextHandler(logs, nil)), "", rest.URL(), time.After)
			if err != nil {
				t.Fatalf("newWithTwelveData error: %v", err)
			}
			runApp(t, a)
			if !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("log has no line %s:\n%s", tt.wantLog, logs.String())
			}

			status, body := call(a, http.MethodPost, "/users/u1/rules",
				`{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 355}}}`)
			var created struct {
				RuleID string `json:"rule_id"`
			}
			if err := json.Unmarshal([]byte(body), &created); err != nil || status != http.StatusCreated {
				t.Fatalf("POST rule: status = %d, body = %s, want 201", status, body)
			}
			for range 2 {
				if status, body := call(a, http.MethodGet, "/users/u1/rules/"+created.RuleID+"/backtest?days=1", ""); status != http.StatusOK || body != want {
					t.Errorf("backtest: status = %d, body = %s, want 200 %s", status, body, want)
				}
			}
			if got := len(rest.Requests()); got != tt.wantRequests {
				t.Errorf("%d requests for two backtests, want %d", got, tt.wantRequests)
			}
		})
	}
}

// A news rule that was stored before a restart is polled as soon as the
// engine is up again and alerts once for the item published since, through
// the real client, limiter, poller and engine.
func TestNewsRuleFiresAfterRestart(t *testing.T) {
	rest := tdtest.NewREST(nil)
	t.Cleanup(rest.Close)
	cfg := config.Config{DataDir: t.TempDir(), TwelveDataAPIKey: "news-key", CreditsPerMinute: 590}
	start := func() (*App, func()) {
		t.Helper()
		a, err := newWithTwelveData(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), "", rest.URL(), time.After)
		if err != nil {
			t.Fatalf("newWithTwelveData error: %v", err)
		}
		return a, runApp(t, a)
	}

	a, stop := start()
	status, body := call(a, http.MethodPost, "/users/u1/rules", `{"symbols": ["AAPL"], "condition": {"news": {}}}`)
	var created struct {
		RuleID string `json:"rule_id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil || status != http.StatusCreated {
		t.Fatalf("POST news rule: status = %d, body = %s, want 201", status, body)
	}
	status, body = call(a, http.MethodGet, "/users/u1/rules/"+created.RuleID+"/backtest?days=30", "")
	if status != http.StatusBadRequest || !strings.Contains(body, "a news rule has no history to backtest") {
		t.Errorf("backtest of a news rule: status = %d, body = %s, want 400 saying it has no history", status, body)
	}
	stop()

	// One item from before the rule existed and one from after it.
	published := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	rest.Set("/press_releases", "AAPL", tdtest.Answer{Body: `{"pagination":{"current_page":1,"per_page":2},"press_releases":[
		{"id":"fresh","datetime":"` + published.Format(time.RFC3339) + `","title":"Fresh","body":"<html>never stored</html>"},
		{"id":"old","datetime":"2020-01-02T03:04:05Z","title":"Old","body":"<html>never stored</html>"}]}`})
	a, _ = start()
	alerts := func() string {
		_, body := call(a, http.MethodGet, "/users/u1/alerts", "")
		return body
	}
	eventually(t, "the alert for the fresh item", func() bool {
		return strings.Contains(alerts(), `"alert_id"`)
	})
	got := alerts()
	want := `"rule_id":"` + created.RuleID + `","symbol":"AAPL","triggered_at":"` + published.Format("2006-01-02T15:04:05") + `.000Z"`
	if strings.Count(got, `"alert_id"`) != 1 || !strings.Contains(got, want) || !strings.Contains(got, `"values":{}`) {
		t.Errorf("alerts = %s, want exactly one with %s and empty values", got, want)
	}
	for _, r := range rest.Requests() {
		if r.Path != "/press_releases" || r.Query.Get("symbol") != "AAPL" || r.Query.Get("outputsize") != "10" {
			t.Errorf("unexpected request %s", r.URL)
		}
	}
}
