package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	"github.com/rayzerlukas/td-hk-2026/app/rule/service"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

func newRouter(svc *service.Service, logTo io.Writer) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	New(svc, slog.New(slog.NewTextHandler(logTo, nil))).Register(r)
	return r
}

// newAPI returns the rules API on a real database in a temporary directory.
func newAPI(t *testing.T) http.Handler {
	t.Helper()
	db, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	repo := repository.New(db)
	return newRouter(service.New(service.NewDirectStore(db, repo), repo), io.Discard)
}

func do(t *testing.T, api http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(method, path, reader))
	return w
}

// create posts a rule and returns its id.
func create(t *testing.T, api http.Handler, user, body string) string {
	t.Helper()
	w := do(t, api, http.MethodPost, "/users/"+user+"/rules", body)
	if w.Code != http.StatusCreated {
		t.Fatalf("POST rules: status = %d, body = %s, want 201", w.Code, w.Body)
	}
	var created struct {
		RuleID string `json:"rule_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil || created.RuleID == "" {
		t.Fatalf("POST rules: body = %s, want a rule_id", w.Body)
	}
	return created.RuleID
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

// The sequence the organisers' public script runs (run_crud).
func TestCRUD(t *testing.T) {
	api := newAPI(t)
	const body = `{"name": "crud", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1e9}}}`

	id := create(t, api, "trader", body)
	if !strings.HasPrefix(id, "r_") || len(id) != 18 {
		t.Errorf("rule_id = %q, want r_ and 16 hex characters", id)
	}

	ruleJSON := `{"rule_id":"` + id + `","name":"crud","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1e9}}}`
	wantBody(t, do(t, api, http.MethodGet, "/users/trader/rules", ""), http.StatusOK, `{"rules":[`+ruleJSON+`]}`)
	wantBody(t, do(t, api, http.MethodGet, "/users/trader/rules/"+id, ""), http.StatusOK, ruleJSON)
	wantBody(t, do(t, api, http.MethodGet, "/users/trader-other/rules", ""), http.StatusOK, `{"rules":[]}`)

	wantBody(t, do(t, api, http.MethodDelete, "/users/trader/rules/"+id, ""), http.StatusNoContent, "")
	wantBody(t, do(t, api, http.MethodGet, "/users/trader/rules", ""), http.StatusOK, `{"rules":[]}`)
	wantBody(t, do(t, api, http.MethodGet, "/users/trader/rules/"+id, ""), http.StatusNotFound,
		`{"error":"rule \"`+id+`\" not found for user \"trader\""}`)
}

func TestListNewUser(t *testing.T) {
	w := do(t, newAPI(t), http.MethodGet, "/users/nobody/rules", "")
	wantBody(t, w, http.StatusOK, `{"rules":[]}`)
	if got := w.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
}

func TestListOldestFirst(t *testing.T) {
	api := newAPI(t)
	var ids []string
	for _, name := range []string{"one", "two", "three"} {
		ids = append(ids, create(t, api, "trader",
			`{"name": "`+name+`", "symbols": ["EUR/USD", "BTC/USD"], "condition": {"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}]}}`))
	}
	create(t, api, "someone-else", `{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`)

	w := do(t, api, http.MethodGet, "/users/trader/rules", "")
	var listed struct {
		Rules []struct {
			RuleID    string          `json:"rule_id"`
			Name      string          `json:"name"`
			Symbols   []string        `json:"symbols"`
			Condition json.RawMessage `json:"condition"`
		} `json:"rules"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &listed); err != nil {
		t.Fatalf("list body %s: %v", w.Body, err)
	}
	if len(listed.Rules) != 3 {
		t.Fatalf("list has %d rules, want 3: %s", len(listed.Rules), w.Body)
	}
	for i, want := range []string{"one", "two", "three"} {
		got := listed.Rules[i]
		if got.RuleID != ids[i] || got.Name != want {
			t.Errorf("rule %d = %s %q, want %s %q", i, got.RuleID, got.Name, ids[i], want)
		}
		if len(got.Symbols) != 2 || got.Symbols[0] != "EUR/USD" || got.Symbols[1] != "BTC/USD" {
			t.Errorf("rule %d symbols = %q", i, got.Symbols)
		}
		// The condition is JSON inside the response, not a string holding JSON.
		if want := `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}}]}`; string(got.Condition) != want {
			t.Errorf("rule %d condition = %s, want %s", i, got.Condition, want)
		}
	}
}

func TestCreateRejected(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{"V06 malformed JSON", `{"name": `, `{"error":"body: not valid JSON: unexpected end of JSON input"}`},
		{"no body", ``, `{"error":"body: not valid JSON: unexpected end of JSON input"}`},
		{"V05 empty symbols", `{"name": "no symbols", "symbols": [], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`,
			`{"error":"symbols: must be a non-empty array of symbol strings, e.g. [\"EUR/USD\"]"}`},
		{"V02 unknown operator", `{"name": "bad op", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "between", "right": {"value": 1}}}`,
			`{"error":"condition.op: unknown operator \"between\"; supported: crosses_above, crosses_below, gt, gte, lt, lte"}`},
		{"V04 missing right side", `{"name": "no right", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt"}}`,
			`{"error":"condition: missing \"right\""}`},
		{"the reason is not HTML-escaped", `{"symbols": ["AAPL"], "condition": {"left": {"field": "statistics"}, "op": "gt", "right": {"value": 1}}}`,
			`{"error":"condition.left.field: \"statistics\" has no path after the endpoint; expected <endpoint>.<path>, e.g. \"statistics.valuations_metrics.trailing_pe\""}`},
		{"invalid UTF-8", "{\"name\": \"caf\xe9\", \"symbols\": [\"EUR/USD\"], \"condition\": {\"left\": {\"price\": {}}, \"op\": \"gt\", \"right\": {\"value\": 1}}}",
			`{"error":"body: not valid UTF-8"}`},
	}
	api := newAPI(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantBody(t, do(t, api, http.MethodPost, "/users/trader/rules", tt.body), http.StatusBadRequest, tt.want)
		})
	}
	// Nothing that was rejected may have been stored.
	wantBody(t, do(t, api, http.MethodGet, "/users/trader/rules", ""), http.StatusOK, `{"rules":[]}`)
}

// A rule body has its own limit, whatever the limit of the server as a whole.
func TestCreateBodyLimit(t *testing.T) {
	// ruleOfSize returns a valid rule whose body is exactly size bytes long.
	ruleOfSize := func(size int) string {
		const head, tail = `{"name": "`, `", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`
		return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
	}
	api := newAPI(t)

	atLimit := do(t, api, http.MethodPost, "/users/trader/rules", ruleOfSize(maxRuleBytes))
	if atLimit.Code != http.StatusCreated {
		t.Fatalf("body of exactly %d bytes: status = %d, body = %s, want 201", maxRuleBytes, atLimit.Code, atLimit.Body)
	}

	wantBody(t, do(t, api, http.MethodPost, "/users/other/rules", ruleOfSize(maxRuleBytes+1)), http.StatusRequestEntityTooLarge,
		`{"error":"request body too large"}`)
	wantBody(t, do(t, api, http.MethodGet, "/users/other/rules", ""), http.StatusOK, `{"rules":[]}`)
}

// A body that cannot be read (the client went away) is the client's problem,
// not an internal error.
func TestCreateBodyUnreadable(t *testing.T) {
	api := newAPI(t)
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/users/trader/rules", iotest.ErrReader(errors.New("connection reset"))))
	wantBody(t, w, http.StatusBadRequest, `{"error":"body: could not be read: connection reset"}`)
}

func TestNotFound(t *testing.T) {
	api := newAPI(t)
	id := create(t, api, "alice", `{"symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`)

	tests := []struct {
		name   string
		method string
		path   string
		want   string
	}{
		{"get unknown rule", http.MethodGet, "/users/alice/rules/r_x", `{"error":"rule \"r_x\" not found for user \"alice\""}`},
		{"delete unknown rule", http.MethodDelete, "/users/alice/rules/r_x", `{"error":"rule \"r_x\" not found for user \"alice\""}`},
		{"get another user's rule", http.MethodGet, "/users/bob/rules/" + id, `{"error":"rule \"` + id + `\" not found for user \"bob\""}`},
		{"delete another user's rule", http.MethodDelete, "/users/bob/rules/" + id, `{"error":"rule \"` + id + `\" not found for user \"bob\""}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantBody(t, do(t, api, tt.method, tt.path, ""), http.StatusNotFound, tt.want)
		})
	}

	// Bob's attempts must have left Alice's rule alone.
	if w := do(t, api, http.MethodGet, "/users/alice/rules/"+id, ""); w.Code != http.StatusOK {
		t.Errorf("alice's rule after bob's delete: status = %d, want 200", w.Code)
	}
	wantBody(t, do(t, api, http.MethodDelete, "/users/alice/rules/"+id, ""), http.StatusNoContent, "")
	wantBody(t, do(t, api, http.MethodDelete, "/users/alice/rules/"+id, ""), http.StatusNotFound,
		`{"error":"rule \"`+id+`\" not found for user \"alice\""}`)
}

// failing is a store and reader whose every call fails.
type failing struct{ err error }

func (f failing) Create(context.Context, rule.Rule, *condition.Condition) error { return f.err }
func (f failing) Delete(context.Context, string, string) (bool, error)          { return false, f.err }
func (f failing) List(context.Context, string) ([]rule.Rule, error)             { return nil, f.err }
func (f failing) Get(context.Context, string, string) (rule.Rule, bool, error) {
	return rule.Rule{}, false, f.err
}

// An unexpected failure is logged in full and tells the client nothing.
func TestInternalError(t *testing.T) {
	broken := failing{err: errors.New("database is on fire")}
	tests := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"create", http.MethodPost, "/users/u/rules", `{"symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`},
		{"list", http.MethodGet, "/users/u/rules", ""},
		{"get", http.MethodGet, "/users/u/rules/r_1", ""},
		{"delete", http.MethodDelete, "/users/u/rules/r_1", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logged bytes.Buffer
			api := newRouter(service.New(broken, broken), &logged)
			wantBody(t, do(t, api, tt.method, tt.path, tt.body), http.StatusInternalServerError, `{"error":"internal error"}`)
			if !strings.Contains(logged.String(), "level=ERROR") || !strings.Contains(logged.String(), "database is on fire") {
				t.Errorf("log = %q, want an error line with the cause", logged.String())
			}
		})
	}
}
