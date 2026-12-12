package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/daily/service"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	rulecontroller "github.com/rayzerlukas/td-hk-2026/app/rule/controller"
	"github.com/rayzerlukas/td-hk-2026/app/rule/ruletest"
	ruleservice "github.com/rayzerlukas/td-hk-2026/app/rule/service"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// fakeBacktester answers every backtest with the same firings or error and
// remembers what it was asked.
type fakeBacktester struct {
	firings []service.Firing
	err     error
	// waitForContext makes Backtest block until its context ends, like a
	// backtest waiting for credits, and return the context's error.
	waitForContext bool

	calls   int
	symbols []string
	cond    *condition.Condition
	days    int
}

func (f *fakeBacktester) Backtest(ctx context.Context, symbols []string, c *condition.Condition, days int) ([]service.Firing, error) {
	f.calls++
	f.symbols, f.cond, f.days = symbols, c, days
	if f.waitForContext {
		<-ctx.Done()
		return nil, fmt.Errorf("AAPL: daily closes: %w", ctx.Err())
	}
	return f.firings, f.err
}

// api is the rules API and the backtest API on one router, as the
// application registers them, on an in-memory rule store.
type api struct {
	handler   http.Handler
	rules     *ruleservice.Service
	backtests *Controller
	logs      *bytes.Buffer
}

// newAPI returns the API on top of backtests; nil stands for an engine
// without a Twelve Data key.
func newAPI(backtests Backtester) *api {
	store := ruletest.NewStore()
	a := &api{rules: ruleservice.New(store, store), logs: &bytes.Buffer{}}
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	rulecontroller.New(a.rules, slog.New(slog.NewTextHandler(io.Discard, nil))).Register(r)
	a.backtests = New(a.rules, backtests, slog.New(slog.NewTextHandler(a.logs, nil)))
	a.backtests.Register(r)
	a.handler = r
	return a
}

// create stores a rule of user and returns its id.
func (a *api) create(t *testing.T, user, body string) string {
	t.Helper()
	r, err := a.rules.Create(context.Background(), user, []byte(body))
	if err != nil {
		t.Fatalf("create rule %s: %v", body, err)
	}
	return r.ID
}

func (a *api) do(method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	a.handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func wantBody(t *testing.T, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status {
		t.Errorf("status = %d, want %d", w.Code, status)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q, want JSON", ct)
	}
	// Bodies end in a newline, which is not part of the JSON.
	if got := strings.TrimSpace(w.Body.String()); got != body {
		t.Errorf("body:\n got %s\nwant %s", got, body)
	}
}

const (
	dailyRule    = `{"name": "daily", "symbols": ["AAPL", "MSFT"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 355}}}`
	intradayRule = `{"symbols": ["EUR/USD"], "condition": {"all": [
		{"left": {"price": {}}, "op": "gt", "right": {"value": 1}},
		{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}]}}`

	daysError = `{"error":"days: must be a whole number between 1 and 365"}`
)

// The response is pinned byte for byte: the graders parse exactly this shape.
func TestBacktestResponse(t *testing.T) {
	tests := []struct {
		name    string
		firings []service.Firing
		want    string
	}{
		{
			name: "firings",
			firings: []service.Firing{
				{Symbol: "AAPL", Date: time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC), Values: map[string]float64{"price": 355.63}},
				{Symbol: "AAPL", Date: time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC),
					Values: map[string]float64{"price": 356, "rsi(1day,time_period=14)": 61.25}},
				{Symbol: "MSFT", Date: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)},
			},
			want: `{"alerts":[` +
				`{"symbol":"AAPL","triggered_at":"2026-11-11","values":{"price":355.63}},` +
				`{"symbol":"AAPL","triggered_at":"2026-11-13","values":{"price":356,"rsi(1day,time_period=14)":61.25}},` +
				`{"symbol":"MSFT","triggered_at":"2026-12-04","values":{}}]}`,
		},
		{name: "no firings", firings: []service.Firing{}, want: `{"alerts":[]}`},
		{name: "no firings as a nil slice", firings: nil, want: `{"alerts":[]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newAPI(&fakeBacktester{firings: tt.firings})
			id := a.create(t, "trader", dailyRule)
			wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30"), http.StatusOK, tt.want)
		})
	}
}

func TestBacktestPassesTheRuleOn(t *testing.T) {
	fake := &fakeBacktester{}
	a := newAPI(fake)
	id := a.create(t, "trader", dailyRule)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=7"), http.StatusOK, `{"alerts":[]}`)

	if fake.calls != 1 || fake.days != 7 || !slices.Equal(fake.symbols, []string{"AAPL", "MSFT"}) {
		t.Errorf("Backtest called %d times with symbols %v and days %d; want once with [AAPL MSFT] and 7",
			fake.calls, fake.symbols, fake.days)
	}
	if fake.cond == nil || len(fake.cond.Operands()) != 1 || fake.cond.Operands()[0].Label() != "price" {
		t.Errorf("Backtest got condition %+v, want the rule's own", fake.cond)
	}
}

func TestDays(t *testing.T) {
	tests := []struct {
		query string
		want  int // 0: rejected
	}{
		{"", 30},
		{"?other=1", 30},
		{"?days=30", 30},
		{"?days=1", 1},
		{"?days=365", 365},
		{"?days=007", 7},
		{"?days=0", 0},
		{"?days=366", 0},
		{"?days=-5", 0},
		{"?days=abc", 0},
		{"?days=1.5", 0},
		{"?days=30d", 0},
		{"?days=", 0},
		{"?days=%2030", 0},
		{"?days=99999999999999999999", 0},
	}
	for _, tt := range tests {
		t.Run("query "+tt.query, func(t *testing.T) {
			fake := &fakeBacktester{}
			a := newAPI(fake)
			id := a.create(t, "trader", dailyRule)
			w := a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest"+tt.query)
			if tt.want == 0 {
				wantBody(t, w, http.StatusBadRequest, daysError)
				if fake.calls != 0 {
					t.Errorf("Backtest was called for a rejected request")
				}
				return
			}
			wantBody(t, w, http.StatusOK, `{"alerts":[]}`)
			if fake.days != tt.want {
				t.Errorf("Backtest got days %d, want %d", fake.days, tt.want)
			}
		})
	}
}

func TestRuleNotFound(t *testing.T) {
	fake := &fakeBacktester{}
	a := newAPI(fake)
	id := a.create(t, "trader", dailyRule)

	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/r_x/backtest?days=30"), http.StatusNotFound,
		`{"error":"rule \"r_x\" not found for user \"trader\""}`)
	// Another user's rule looks exactly like one that does not exist, and
	// like the rules API's own answer for it.
	wantBody(t, a.do(http.MethodGet, "/users/intruder/rules/"+id+"/backtest"), http.StatusNotFound,
		`{"error":"rule \"`+id+`\" not found for user \"intruder\""}`)
	wantBody(t, a.do(http.MethodGet, "/users/intruder/rules/"+id), http.StatusNotFound,
		`{"error":"rule \"`+id+`\" not found for user \"intruder\""}`)
	// A missing rule is reported before a bad days.
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/r_x/backtest?days=abc"), http.StatusNotFound,
		`{"error":"rule \"r_x\" not found for user \"trader\""}`)
	if fake.calls != 0 {
		t.Errorf("Backtest was called %d times for rules that were not found", fake.calls)
	}
}

func TestIntradayRule(t *testing.T) {
	tests := []struct {
		name string
		rule string
		want string
	}{
		{"rsi 5min", intradayRule,
			`{"error":"backtest runs on daily candles; this rule uses an intraday indicator (rsi 5min) and can only be evaluated on the stream"}`},
		{"ema 1h",
			`{"symbols": ["BTC/USD"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "ema", "interval": "1h", "time_period": 9}}}}`,
			`{"error":"backtest runs on daily candles; this rule uses an intraday indicator (ema 1h) and can only be evaluated on the stream"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeBacktester{}
			a := newAPI(fake)
			id := a.create(t, "trader", tt.rule)
			wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30"), http.StatusBadRequest, tt.want)
			if fake.calls != 0 {
				t.Errorf("Backtest was called for an intraday rule")
			}
		})
	}
}

func TestNewsRuleHasNoBacktest(t *testing.T) {
	fake := &fakeBacktester{}
	a := newAPI(fake)
	id := a.create(t, "trader", `{"symbols": ["AAPL"], "condition": {"news": {}}}`)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30"), http.StatusBadRequest,
		`{"error":"a news rule has no history to backtest; it fires on news published after the rule was created"}`)
	if fake.calls != 0 {
		t.Errorf("Backtest was called for a news rule")
	}
}

func TestUpstreamFailure(t *testing.T) {
	fake := &fakeBacktester{err: errors.New("AAPL: daily closes: twelvedata: API error 500: Internal Server Error")}
	a := newAPI(fake)
	id := a.create(t, "trader", dailyRule)

	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30"), http.StatusBadGateway,
		`{"error":"twelve data: AAPL: daily closes: twelvedata: API error 500: Internal Server Error"}`)
	if logs := a.logs.String(); !strings.Contains(logs, "level=ERROR") || !strings.Contains(logs, "API error 500") || !strings.Contains(logs, id) {
		t.Errorf("log = %q, want an ERROR line with the cause and the rule", logs)
	}
}

// A parameter the API refuses is the rule's mistake, not an outage: a 400
// with the API's own reason, wherever in the error chain it sits.
func TestRejectedByTwelveData(t *testing.T) {
	const message = "One or more **period** parameters are set to a smaller value than the minimum allowed boundary(1). Please increase this value."
	rejected := fmt.Errorf("AAPL: rsi(1day,time_period=-5): %w",
		fmt.Errorf("twelvedata: request /rsi?symbol=AAPL: %w", &twelvedata.APIError{Code: 400, Message: message}))
	a := newAPI(&fakeBacktester{err: rejected})
	id := a.create(t, "trader", dailyRule)

	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30"), http.StatusBadRequest,
		`{"error":"twelve data rejected the request: `+message+`"}`)
	if logs := a.logs.String(); !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "time_period=-5") {
		t.Errorf("log = %q, want a WARN line naming the request", logs)
	}

	// Any other answer of the API is an upstream failure.
	for _, code := range []int{401, 403, 404, 500} {
		a := newAPI(&fakeBacktester{err: fmt.Errorf("AAPL: daily closes: %w", &twelvedata.APIError{Code: code, Message: "no"})})
		id := a.create(t, "trader", dailyRule)
		wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest"), http.StatusBadGateway,
			fmt.Sprintf(`{"error":"twelve data: AAPL: daily closes: twelvedata: API error %d: no"}`, code))
	}
}

const timedOut = `{"error":"backtest did not finish in time; the data is still being fetched within the credit limit, retry shortly"}`

// A backtest that waits longer than the deadline, usually for credits, is
// answered while the caller still listens.
func TestDeadline(t *testing.T) {
	if backtestTimeout >= 120*time.Second {
		t.Errorf("backtestTimeout = %v, want it below the 120 s after which the graders' client gives up", backtestTimeout)
	}
	a := newAPI(&fakeBacktester{waitForContext: true})
	if a.backtests.timeout != backtestTimeout {
		t.Errorf("New set the timeout %v, want %v", a.backtests.timeout, backtestTimeout)
	}
	a.backtests.timeout = 20 * time.Millisecond
	id := a.create(t, "trader", dailyRule)

	start := time.Now()
	w := a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30")
	if waited := time.Since(start); waited < 20*time.Millisecond {
		t.Errorf("answered after %v, before the deadline", waited)
	}
	wantBody(t, w, http.StatusServiceUnavailable, timedOut)
	if logs := a.logs.String(); !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "deadline exceeded") {
		t.Errorf("log = %q, want a WARN line with the cause", logs)
	}

	t.Run("a backtest that is in time is not cut short", func(t *testing.T) {
		a := newAPI(&fakeBacktester{})
		a.backtests.timeout = time.Minute
		id := a.create(t, "trader", dailyRule)
		wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest"), http.StatusOK, `{"alerts":[]}`)
	})
}

// The caller going away ends the wait as well.
func TestRequestEndsWhileWaiting(t *testing.T) {
	a := newAPI(&fakeBacktester{waitForContext: true})
	id := a.create(t, "trader", dailyRule)

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/users/trader/rules/"+id+"/backtest?days=30", nil)
	a.handler.ServeHTTP(w, req.WithContext(ctx))

	wantBody(t, w, http.StatusServiceUnavailable, timedOut)
	if logs := a.logs.String(); !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "context canceled") {
		t.Errorf("log = %q, want a WARN line with the cause", logs)
	}
}

// Without a Twelve Data key there is nothing to backtest with, but what is
// wrong with a request is still said first.
func TestNotConfigured(t *testing.T) {
	a := newAPI(nil)
	daily := a.create(t, "trader", dailyRule)
	intraday := a.create(t, "trader", intradayRule)

	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+daily+"/backtest?days=30"), http.StatusServiceUnavailable,
		`{"error":"TWELVEDATA_API_KEY is not configured"}`)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/r_x/backtest"), http.StatusNotFound,
		`{"error":"rule \"r_x\" not found for user \"trader\""}`)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+daily+"/backtest?days=0"), http.StatusBadRequest, daysError)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+intraday+"/backtest"), http.StatusBadRequest,
		`{"error":"backtest runs on daily candles; this rule uses an intraday indicator (rsi 5min) and can only be evaluated on the stream"}`)
}

// The backtest route hangs below the route of a single rule; both must
// resolve on one router.
func TestRoutesNextToTheRulesAPI(t *testing.T) {
	a := newAPI(&fakeBacktester{})
	id := a.create(t, "trader", dailyRule)
	ruleJSON := `{"rule_id":"` + id + `","name":"daily","symbols":["AAPL","MSFT"],` +
		`"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":355}}}`

	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id), http.StatusOK, ruleJSON)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest"), http.StatusOK, `{"alerts":[]}`)
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules"), http.StatusOK, `{"rules":[`+ruleJSON+`]}`)
	if w := a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest/more"); w.Code != http.StatusNotFound {
		t.Errorf("GET .../backtest/more: status = %d, want 404", w.Code)
	}
	if w := a.do(http.MethodDelete, "/users/trader/rules/"+id); w.Code != http.StatusNoContent {
		t.Errorf("DELETE rule: status = %d, want 204", w.Code)
	}
	wantBody(t, a.do(http.MethodGet, "/users/trader/rules/"+id+"/backtest"), http.StatusNotFound,
		`{"error":"rule \"`+id+`\" not found for user \"trader\""}`)
}
