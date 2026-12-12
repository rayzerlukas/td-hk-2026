package controller_test

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/api"
	"github.com/rayzerlukas/td-hk-2026/app"
	"github.com/rayzerlukas/td-hk-2026/config"
)

// ginParam matches a path parameter the way gin writes it, ":user_id".
var ginParam = regexp.MustCompile(`:([A-Za-z0-9_]+)`)

// The description of the API and the router are compared in both
// directions: an endpoint that is served but not described fails the build,
// and so does a description of an endpoint that does not exist.
func TestOpenAPIDescribesEveryRoute(t *testing.T) {
	a, err := app.New(config.Config{DataDir: t.TempDir()}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("app.New error: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("Close error: %v", err)
		}
	})
	router, ok := a.Handler().(*gin.Engine)
	if !ok {
		t.Fatalf("the app's handler is a %T, want the gin engine whose routes can be listed", a.Handler())
	}
	var served []string
	for _, route := range router.Routes() {
		served = append(served, route.Method+" "+ginParam.ReplaceAllString(route.Path, "{$1}"))
	}
	slices.Sort(served)

	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(api.OpenAPI(), &doc); err != nil {
		t.Fatalf("openapi.json: %v", err)
	}
	methods := []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodHead, http.MethodOptions}
	var described []string
	for path, item := range doc.Paths {
		for key := range item {
			if method := strings.ToUpper(key); slices.Contains(methods, method) {
				described = append(described, method+" "+path)
			}
		}
	}
	slices.Sort(described)

	for _, route := range served {
		if !slices.Contains(described, route) {
			t.Errorf("%s is served but not described in api/openapi.json", route)
		}
	}
	for _, route := range described {
		if !slices.Contains(served, route) {
			t.Errorf("%s is described in api/openapi.json but not served", route)
		}
	}
	if len(served) == 0 {
		t.Error("the router has no routes")
	}
}
