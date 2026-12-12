package app

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/config"
)

func TestHandler(t *testing.T) {
	a, err := New(config.Config{DataDir: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("Close error: %v", err)
		}
	})
	r := a.Handler()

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
	a, err := New(config.Config{DataDir: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("New error: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("Close error: %v", err)
		}
	})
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
