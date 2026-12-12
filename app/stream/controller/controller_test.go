package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
)

const token = "s3cret-eval-token"

// fakeEngine records what it was given and answers with accepted or err.
type fakeEngine struct {
	calls int
	got   []stream.Tick
	ctx   context.Context
	err   error
}

func (f *fakeEngine) Submit(ctx context.Context, ticks []stream.Tick) (int, error) {
	f.calls++
	f.got = ticks
	f.ctx = ctx
	if f.err != nil {
		return 0, f.err
	}
	return len(ticks), nil
}

func newRouter(engine Submitter, evalToken string, logTo io.Writer) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	New(engine, evalToken, slog.New(slog.NewTextHandler(logTo, nil))).Register(r)
	return r
}

func post(api http.Handler, auth, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, req)
	return w
}

func wantBody(t *testing.T, w *httptest.ResponseRecorder, status int, body string) {
	t.Helper()
	if w.Code != status {
		t.Errorf("status = %d, want %d", w.Code, status)
	}
	// Error bodies end in a newline, which is not part of the JSON.
	if got := strings.TrimSpace(w.Body.String()); got != body {
		t.Errorf("body = %s, want %s", got, body)
	}
}

const example = `{"ticks": [
  {"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
  {"symbol": "EVAL:A", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}
]}`

func TestUnauthorized(t *testing.T) {
	const want = `{"error":"missing or invalid bearer token; send Authorization: Bearer <token>"}`
	tests := []struct {
		name      string
		evalToken string
		auth      string
		body      string
	}{
		{"no header", token, "", example},
		{"wrong scheme", token, "Basic " + token, example},
		{"scheme only", token, "Bearer", example},
		{"wrong token", token, "Bearer not-the-token", example},
		{"token prefix", token, "Bearer " + token[:5], example},
		{"token with extra space", token, "Bearer  " + token, example},
		{"empty configured token", "", "Bearer ", example},
		{"empty configured token, some token", "", "Bearer anything", example},
		// The body is not read before authentication: invalid JSON still gets 401.
		{"wrong token, invalid body", token, "Bearer nope", `{not json`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := &fakeEngine{}
			w := post(newRouter(engine, tt.evalToken, io.Discard), tt.auth, tt.body)
			wantBody(t, w, http.StatusUnauthorized, want)
			if got := w.Header().Get("WWW-Authenticate"); got != "Bearer" {
				t.Errorf("WWW-Authenticate = %q, want Bearer", got)
			}
			if engine.calls != 0 {
				t.Errorf("engine called %d times", engine.calls)
			}
		})
	}
}

// The body must not even be read without a valid token.
func TestUnauthorizedBodyNotRead(t *testing.T) {
	engine := &fakeEngine{}
	api := newRouter(engine, token, io.Discard)
	body := &readCounter{r: strings.NewReader(example)}
	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", body)
	req.Header.Set("Authorization", "Bearer wrong")
	w := httptest.NewRecorder()
	api.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want 401", w.Code)
	}
	if body.n != 0 {
		t.Errorf("%d bytes of the body were read before authentication", body.n)
	}
}

type readCounter struct {
	r io.Reader
	n int
}

func (rc *readCounter) Read(p []byte) (int, error) {
	n, err := rc.r.Read(p)
	rc.n += n
	return n, err
}

func TestSchemeIsCaseInsensitive(t *testing.T) {
	for _, scheme := range []string{"Bearer", "bearer", "BEARER"} {
		t.Run(scheme, func(t *testing.T) {
			engine := &fakeEngine{}
			w := post(newRouter(engine, token, io.Discard), scheme+" "+token, example)
			wantBody(t, w, http.StatusOK, `{"accepted":2}`)
		})
	}
}

func TestAcceptsExample(t *testing.T) {
	engine := &fakeEngine{}
	w := post(newRouter(engine, token, io.Discard), "Bearer "+token, example)
	wantBody(t, w, http.StatusOK, `{"accepted":2}`)
	want := []stream.Tick{
		{Symbol: "EVAL:A", Price: 1.0849, Time: time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)},
		{Symbol: "EVAL:A", Price: 1.0852, Time: time.Date(2026, 12, 12, 15, 0, 0, 480_000_000, time.UTC)},
	}
	if engine.calls != 1 {
		t.Fatalf("engine called %d times, want once", engine.calls)
	}
	sameTicks(t, engine.got, want)
}

func sameTicks(t *testing.T, got, want []stream.Tick) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("engine got %d ticks, want %d", len(got), len(want))
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.Symbol != w.Symbol || g.Price != w.Price || !g.Time.Equal(w.Time) || g.Time.Location() != time.UTC {
			t.Errorf("tick %d = %+v, want %+v in UTC", i, g, w)
		}
	}
}

// Values arrive exactly as sent: symbols untouched, every time zone and
// precision converted to the same instant, extra fields ignored.
func TestTickValues(t *testing.T) {
	const body = `{"source": "grader", "ticks": [
	  { "symbol" : "EVAL:eur/usd " , "price" : -0.5e-3 , "timestamp" : "2026-12-12T19:00:00.123456789+04:00", "volume": 3 },
	  {"symbol": "EVAL:é", "price": 12345678901234567890, "timestamp": "2026-12-12T15:00:01Z"},
	  {"symbol": "EVAL:B", "price": 0, "timestamp": "2026-12-12T15:00:01.000001Z"}
	]}`
	engine := &fakeEngine{}
	w := post(newRouter(engine, token, io.Discard), "Bearer "+token, body)
	wantBody(t, w, http.StatusOK, `{"accepted":3}`)
	sameTicks(t, engine.got, []stream.Tick{
		{Symbol: "EVAL:eur/usd ", Price: -0.0005, Time: time.Date(2026, 12, 12, 15, 0, 0, 123_456_789, time.UTC)},
		{Symbol: "EVAL:é", Price: 12345678901234567890, Time: time.Date(2026, 12, 12, 15, 0, 1, 0, time.UTC)},
		{Symbol: "EVAL:B", Price: 0, Time: time.Date(2026, 12, 12, 15, 0, 1, 1_000, time.UTC)},
	})
}

func TestEmptyBatch(t *testing.T) {
	for _, body := range []string{`{"ticks": []}`, `{"ticks":[ ]}`} {
		engine := &fakeEngine{}
		w := post(newRouter(engine, token, io.Discard), "Bearer "+token, body)
		wantBody(t, w, http.StatusOK, `{"accepted":0}`)
		if engine.calls != 0 {
			t.Errorf("%s: engine called %d times, want never", body, engine.calls)
		}
	}
}

func TestBadBody(t *testing.T) {
	const ticksMsg = `{"error":"ticks: must be an array of {symbol, price, timestamp}"}`
	const objectMsg = `{"error":"body: must be a JSON object"}`
	tests := []struct {
		name string
		body string
		want string
	}{
		{"empty", ``, `{"error":"body: not valid JSON: unexpected end of JSON input"}`},
		{"not JSON", `{not json`, `{"error":"body: not valid JSON: invalid character 'n' looking for beginning of object key string"}`},
		{"truncated", `{"ticks": [`, `{"error":"body: not valid JSON: unexpected end of JSON input"}`},
		{"trailing garbage", `{"ticks": []} x`, `{"error":"body: not valid JSON: invalid character 'x' after top-level value"}`},
		{"array", `[]`, objectMsg},
		{"string", `"ticks"`, objectMsg},
		{"number", `3`, objectMsg},
		{"null", `null`, objectMsg},
		{"ticks missing", `{}`, ticksMsg},
		{"ticks null", `{"ticks": null}`, ticksMsg},
		{"ticks object", `{"ticks": {"symbol": "EVAL:A"}}`, ticksMsg},
		{"ticks string", `{"ticks": "[]"}`, ticksMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := &fakeEngine{}
			w := post(newRouter(engine, token, io.Discard), "Bearer "+token, tt.body)
			wantBody(t, w, http.StatusBadRequest, tt.want)
			if engine.calls != 0 {
				t.Errorf("engine called %d times", engine.calls)
			}
		})
	}
}

// Each bad tick follows a valid one, so the index shows which tick is meant
// and the engine must not see the valid one either.
func TestBadTick(t *testing.T) {
	const valid = `{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}`
	const objectMsg = `ticks[1]: must be an object with symbol, price and timestamp`
	const symbolMsg = `ticks[1].symbol: must be a non-empty string`
	const priceMsg = `ticks[1].price: must be a number`
	timeMsg := func(shown string) string {
		return `ticks[1].timestamp: \"` + shown + `\" is not an RFC 3339 time, e.g. 2026-12-12T15:00:00.120Z`
	}
	tests := []struct {
		name string
		tick string
		want string
	}{
		{"array", `[1]`, objectMsg},
		{"string", `"EVAL:A"`, objectMsg},
		{"number", `1.08`, objectMsg},
		{"null", `null`, objectMsg},

		{"symbol missing", `{"price": 1, "timestamp": "2026-12-12T15:00:01Z"}`, symbolMsg},
		{"symbol null", `{"symbol": null, "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`, symbolMsg},
		{"symbol number", `{"symbol": 7, "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`, symbolMsg},
		{"symbol array", `{"symbol": ["EVAL:A"], "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`, symbolMsg},
		{"symbol empty", `{"symbol": "", "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`, symbolMsg},
		{"symbol not EVAL", `{"symbol": "BTC/USD", "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`,
			`ticks[1].symbol: \"BTC/USD\" is not an EVAL: symbol; this endpoint only accepts symbols starting with \"EVAL:\"`},
		{"symbol lower-case prefix", `{"symbol": "eval:A", "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`,
			`ticks[1].symbol: \"eval:A\" is not an EVAL: symbol; this endpoint only accepts symbols starting with \"EVAL:\"`},
		{"symbol leading space", `{"symbol": " EVAL:A", "price": 1, "timestamp": "2026-12-12T15:00:01Z"}`,
			`ticks[1].symbol: \" EVAL:A\" is not an EVAL: symbol; this endpoint only accepts symbols starting with \"EVAL:\"`},

		{"price missing", `{"symbol": "EVAL:A", "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price null", `{"symbol": "EVAL:A", "price": null, "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price numeric string", `{"symbol": "EVAL:A", "price": "1.08", "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price bool", `{"symbol": "EVAL:A", "price": true, "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price object", `{"symbol": "EVAL:A", "price": {"v": 1}, "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price beyond float64", `{"symbol": "EVAL:A", "price": 1e400, "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},
		{"price beyond float64, negative", `{"symbol": "EVAL:A", "price": -1e400, "timestamp": "2026-12-12T15:00:01Z"}`, priceMsg},

		{"timestamp missing", `{"symbol": "EVAL:A", "price": 1}`, timeMsg(``)},
		{"timestamp null", `{"symbol": "EVAL:A", "price": 1, "timestamp": null}`, timeMsg(`null`)},
		{"timestamp unix", `{"symbol": "EVAL:A", "price": 1, "timestamp": 1765551600}`, timeMsg(`1765551600`)},
		{"timestamp date only", `{"symbol": "EVAL:A", "price": 1, "timestamp": "2026-12-12"}`, timeMsg(`2026-12-12`)},
		{"timestamp without zone", `{"symbol": "EVAL:A", "price": 1, "timestamp": "2026-12-12T15:00:01"}`, timeMsg(`2026-12-12T15:00:01`)},
		{"timestamp garbage", `{"symbol": "EVAL:A", "price": 1, "timestamp": "soon"}`, timeMsg(`soon`)},

		// The first problem in field order wins.
		{"symbol before price", `{"symbol": "", "price": "x"}`, symbolMsg},
		{"price before timestamp", `{"symbol": "EVAL:A", "price": "x", "timestamp": "x"}`, priceMsg},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine := &fakeEngine{}
			body := `{"ticks": [` + valid + `, ` + tt.tick + `, {"symbol": "nope"}]}`
			w := post(newRouter(engine, token, io.Discard), "Bearer "+token, body)
			wantBody(t, w, http.StatusBadRequest, `{"error":"`+tt.want+`"}`)
			if engine.calls != 0 {
				t.Errorf("engine called %d times, want never", engine.calls)
			}
		})
	}
}

func TestEngineErrors(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		status int
		body   string
		logged bool
	}{
		{"tick error", &stream.TickError{Index: 1, Message: "EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"},
			http.StatusBadRequest, `{"error":"ticks[1]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}`, false},
		{"wrapped tick error", fmt.Errorf("apply batch: %w", &stream.TickError{Index: 0, Message: "rejected"}),
			http.StatusBadRequest, `{"error":"ticks[0]: rejected"}`, false},
		{"canceled", context.Canceled, http.StatusServiceUnavailable, `{"error":"engine did not answer in time"}`, false},
		{"deadline", fmt.Errorf("wait: %w", context.DeadlineExceeded), http.StatusServiceUnavailable, `{"error":"engine did not answer in time"}`, false},
		{"other", errors.New("disk full"), http.StatusInternalServerError, `{"error":"internal error"}`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs strings.Builder
			engine := &fakeEngine{err: tt.err}
			w := post(newRouter(engine, token, &logs), "Bearer "+token, example)
			wantBody(t, w, tt.status, tt.body)
			if engine.calls != 1 {
				t.Errorf("engine called %d times, want once", engine.calls)
			}
			if got := strings.Contains(logs.String(), "level=ERROR"); got != tt.logged {
				t.Errorf("logged an error = %v, want %v; log: %s", got, tt.logged, logs.String())
			}
			if tt.logged && !strings.Contains(logs.String(), "disk full") {
				t.Errorf("log does not name the cause: %s", logs.String())
			}
		})
	}
}

// The engine gets the request's context, so it can stop waiting when the
// client has gone.
func TestEngineGetsRequestContext(t *testing.T) {
	type key struct{}
	engine := &fakeEngine{}
	api := newRouter(engine, token, io.Discard)
	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", strings.NewReader(example))
	req = req.WithContext(context.WithValue(req.Context(), key{}, "request"))
	req.Header.Set("Authorization", "Bearer "+token)
	api.ServeHTTP(httptest.NewRecorder(), req)
	if engine.ctx == nil || engine.ctx.Value(key{}) != "request" {
		t.Error("engine did not get the request's context")
	}
}

func TestBodyTooLarge(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(httpx.BodyLimit(int64(len(example) - 1)))
	engine := &fakeEngine{}
	New(engine, token, slog.New(slog.NewTextHandler(io.Discard, nil))).Register(r)
	w := post(r, "Bearer "+token, example)
	wantBody(t, w, http.StatusRequestEntityTooLarge, `{"error":"request body too large"}`)
	if engine.calls != 0 {
		t.Errorf("engine called %d times", engine.calls)
	}
}

// batch returns a body with n valid ticks, one millisecond apart.
func batch(n int) string {
	var b strings.Builder
	b.WriteString(`{"ticks": [`)
	start := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	for i := range n {
		if i > 0 {
			b.WriteString(",\n")
		}
		fmt.Fprintf(&b, `{"symbol": "EVAL:S%d", "price": %d.%04d, "timestamp": "%s"}`,
			i%7, 1+i%3, i%10000, start.Add(time.Duration(i)*time.Millisecond).Format("2006-01-02T15:04:05.000Z"))
	}
	b.WriteString("]}")
	return b.String()
}

func TestLargeBatch(t *testing.T) {
	const n = 20_000
	engine := &fakeEngine{}
	w := post(newRouter(engine, token, io.Discard), "Bearer "+token, batch(n))
	wantBody(t, w, http.StatusOK, fmt.Sprintf(`{"accepted":%d}`, n))
	if len(engine.got) != n {
		t.Fatalf("engine got %d ticks, want %d", len(engine.got), n)
	}
	start := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	last := engine.got[n-1]
	if want := start.Add((n - 1) * time.Millisecond); last.Symbol != "EVAL:S"+fmt.Sprint((n-1)%7) || !last.Time.Equal(want) {
		t.Errorf("last tick = %+v, want time %v", last, want)
	}
}

func BenchmarkDecode(b *testing.B) {
	body := []byte(batch(20_000))
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		if _, msg := decode(body); msg != "" {
			b.Fatal(msg)
		}
	}
}
