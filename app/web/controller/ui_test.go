package controller

import (
	"net/http"
	"regexp"
	"strings"
	"testing"
)

// assetRefs finds what a file of the page loads: /assets/... in the HTML and
// relative imports in the scripts.
var assetRefs = regexp.MustCompile(`(?:"/assets/|from '\./)([A-Za-z0-9_.-]+)["']`)

func TestPage(t *testing.T) {
	ctl := New(nil, "off", nil, fakeSeries{})
	w := get(t, ctl, "/")
	if w.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Errorf("Content-Type = %q, want text/html", ct)
	}
	if cc := w.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", cc)
	}
	page := w.Body.String()
	if !strings.HasPrefix(page, "<!doctype html>") {
		t.Errorf("the page does not start with a doctype: %.40q", page)
	}
	// The page has to work from the binary alone.
	for _, external := range []string{"http://", "https://", `src="//`, `href="//`} {
		if strings.Contains(page, external) {
			t.Errorf("the page refers to something outside the engine (%q)", external)
		}
	}

	// Everything the page loads, directly or through a script's imports, is
	// served with the type a browser insists on.
	wantType := map[string]string{".css": "text/css", ".js": "text/javascript", ".svg": "image/svg+xml"}
	seen := map[string]bool{}
	queue := assetNames(page)
	if len(queue) == 0 {
		t.Fatal("the page loads no assets")
	}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if seen[name] {
			continue
		}
		seen[name] = true
		w := get(t, ctl, "/assets/"+name)
		if w.Code != http.StatusOK {
			t.Errorf("GET /assets/%s = %d, want 200", name, w.Code)
			continue
		}
		ext := name[strings.LastIndex(name, "."):]
		if ct := w.Header().Get("Content-Type"); wantType[ext] == "" || !strings.HasPrefix(ct, wantType[ext]) {
			t.Errorf("/assets/%s: Content-Type = %q, want %q", name, ct, wantType[ext])
		}
		if cc := w.Header().Get("Cache-Control"); cc != "no-cache" {
			t.Errorf("/assets/%s: Cache-Control = %q, want no-cache", name, cc)
		}
		if ext == ".js" {
			queue = append(queue, assetNames(w.Body.String())...)
		}
	}
	if !seen["app.css"] || !seen["app.js"] {
		t.Errorf("the page loads %v, want app.css and app.js among them", seen)
	}
}

func assetNames(source string) []string {
	var names []string
	for _, match := range assetRefs.FindAllStringSubmatch(source, -1) {
		names = append(names, match[1])
	}
	return names
}

func TestUnknownAsset(t *testing.T) {
	ctl := New(nil, "off", nil, fakeSeries{})
	for _, path := range []string{"/assets/nope.js", "/assets/index.html", "/assets/.."} {
		w := get(t, ctl, path)
		if w.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, w.Code)
			continue
		}
		if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("GET %s: Content-Type = %q, want JSON", path, ct)
		}
		if body := w.Body.String(); !strings.HasPrefix(body, `{"error":"no such endpoint: GET /assets/`) {
			t.Errorf("GET %s: body = %s, want the JSON error of an unknown endpoint", path, body)
		}
	}
}
