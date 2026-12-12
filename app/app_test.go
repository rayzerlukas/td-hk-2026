package app

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/config"
)

// evalToken is the bearer token of the test applications.
const evalToken = "test-token"

// newApp returns a running App on the database in dir. Port 0 lets the system
// pick a free port; the tests talk to the handler directly. The App is
// stopped and closed when the test ends.
func newApp(t *testing.T, dir string) *App {
	t.Helper()
	a, err := New(config.Config{DataDir: dir, EvalToken: evalToken}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run error: %v", err)
		}
		if err := a.Close(); err != nil {
			t.Errorf("Close error: %v", err)
		}
	})
	return a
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
		status, body := call(a, http.MethodPost, "/eval/ticks", `{"ticks": [`+ticks+`]}`, "Authorization", "Bearer "+evalToken)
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

	// Without the token nothing is fed.
	if status, _ := call(a, http.MethodPost, "/eval/ticks", `{"ticks": []}`); status != http.StatusUnauthorized {
		t.Errorf("POST /eval/ticks without a token: status = %d, want 401", status)
	}

	post(a,
		`{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
		 {"symbol": "EVAL:A", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}`)
	want(a, "2026-12-12T15:00:00.480Z")

	// An out-of-order batch is a 400 that names the tick, and applies nothing.
	status, body = call(a, http.MethodPost, "/eval/ticks",
		`{"ticks": [{"symbol": "EVAL:A", "price": 1.08, "timestamp": "2026-12-12T15:00:00.500Z"},
		            {"symbol": "EVAL:A", "price": 1.09, "timestamp": "2026-12-12T15:00:00.100Z"}]}`,
		"Authorization", "Bearer "+evalToken)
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
