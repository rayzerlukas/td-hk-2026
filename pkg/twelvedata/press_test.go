package twelvedata

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// The shape of a real /press_releases answer, bodies shortened.
const pressAnswer = `{"pagination":{"current_page":1,"per_page":3},"press_releases":[
	{"id":"20261203FL11710","datetime":"2026-12-03T14:57:00Z","title":"Newest","body":"<html><body>long</body></html>"},
	{"id":"","datetime":"2026-12-02T10:00:00Z","title":"No id","body":""},
	{"id":"20261201XX00001","datetime":"yesterday","title":"No time","body":""},
	{"id":"20261130NY00002","datetime":"2026-11-30T09:30:00-05:00","title":"Middle","body":"<p>x</p>"},
	{"id":"20261120LA00003","datetime":"2026-11-20T21:05:00Z","title":"Oldest","body":"<p>y</p>"}]}`

func TestClientPressReleases(t *testing.T) {
	ctx := context.Background()
	// With a cache, to show that news does not go through it.
	f := newClientFixture(t, 100, openTestCache(t, t.TempDir()))
	f.api.Set("/press_releases", "AAPL", tdtest.Answer{Body: pressAnswer})

	want := []PressRelease{
		{ID: "20261120LA00003", Time: utc(2026, 11, 20, 21, 5), Title: "Oldest"},
		{ID: "20261130NY00002", Time: utc(2026, 11, 30, 14, 30), Title: "Middle"},
		{ID: "20261203FL11710", Time: utc(2026, 12, 3, 14, 57), Title: "Newest"},
	}
	for call := 1; call <= 2; call++ {
		got, err := f.client.PressReleases(ctx, Background, "AAPL", 10)
		if err != nil {
			t.Fatalf("call %d: %v", call, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("call %d: press releases = %v, want %v", call, got, want)
		}
		if got := f.requests(); got != call {
			t.Fatalf("after call %d the API saw %d requests, want %d: news must not be served from the cache", call, got, call)
		}
	}
	if got, want := f.lastRequest(t), "/press_releases?outputsize=10&symbol=AAPL"; got != want {
		t.Errorf("request = %s, want %s", got, want)
	}
	if s := f.client.Stats(); s.CacheHits != 0 || s.Limiter.Used != 2 {
		t.Errorf("stats = %+v, want no cache hit and two credits", s)
	}
}

func TestClientPressReleasesWithoutData(t *testing.T) {
	ctx := context.Background()
	f := newClientFixture(t, 100, nil)
	f.api.Set("/press_releases", "NOPE", tdtest.Answer{Status: 404, Body: readTestdata(t, "bad_sym.json")})
	f.api.Set("/press_releases", "ODD", tdtest.Answer{Status: 400, Body: readTestdata(t, "bad_param.json")})
	f.api.Set("/press_releases", "EMPTY", tdtest.Answer{Body: `{"press_releases":[]}`})
	f.api.Set("/press_releases", "DOWN", tdtest.Answer{Status: 500, Body: `{"code":500,"message":"down","status":"error"}`})

	if _, err := f.client.PressReleases(ctx, Background, "NOPE", 10); !errors.Is(err, ErrNoData) {
		t.Errorf("NOPE: error = %v, want ErrNoData", err)
	}
	// A query the API refuses is an error to see, not a symbol without news.
	var refused *APIError
	if _, err := f.client.PressReleases(ctx, Background, "ODD", 10); !errors.As(err, &refused) || refused.Code != 400 {
		t.Errorf("ODD: error = %v, want *APIError 400", err)
	}
	if got, err := f.client.PressReleases(ctx, Background, "EMPTY", 10); err != nil || len(got) != 0 {
		t.Errorf("EMPTY: got %v, %v; want no items and no error", got, err)
	}
	var apiErr *APIError
	if _, err := f.client.PressReleases(ctx, Background, "DOWN", 10); !errors.As(err, &apiErr) || apiErr.Code != 500 {
		t.Errorf("DOWN: error = %v, want an APIError with code 500", err)
	}
}
