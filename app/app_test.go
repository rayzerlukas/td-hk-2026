package app

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRouter(t *testing.T) {
	r := NewRouter(slog.New(slog.NewTextHandler(io.Discard, nil)))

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
