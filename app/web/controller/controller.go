// Package controller serves the endpoints that are about the engine itself
// rather than about a user's rules: liveness, status, the description of the
// API and of the rule language, and the trader's page.
package controller

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/pkg/rfc3339"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// StreamSource is the live price stream as the status endpoint sees it.
type StreamSource interface {
	Status() twelvedata.StreamStatus
}

// CreditSource is the Twelve Data REST client as the status endpoint sees it.
type CreditSource interface {
	Stats() twelvedata.ClientStats
}

// SeriesSource is the tick engine as the status endpoint sees it.
type SeriesSource interface {
	// SeriesStats returns the number of candle series and how many of them
	// are ready to serve indicator values.
	SeriesStats() (total, ready int)
}

// Controller handles the engine's own endpoints.
type Controller struct {
	stream    StreamSource
	streamOff string
	credits   CreditSource
	series    SeriesSource
}

// New returns the controller. stream is nil when the live price stream is
// switched off; streamOff then says why. credits is nil when no Twelve Data
// key is configured and the engine makes no REST calls.
func New(stream StreamSource, streamOff string, credits CreditSource, series SeriesSource) *Controller {
	return &Controller{stream: stream, streamOff: streamOff, credits: credits, series: series}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/healthz", ctl.health)
	r.GET("/status", ctl.status)
	r.GET("/meta", ctl.meta)
	r.GET("/openapi.json", ctl.openAPI)
	r.GET("/", ctl.index)
	r.GET("/assets/:file", ctl.asset)
}

func (ctl *Controller) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

// streamStatus is the "stream" object of GET /status. The deployed engine is
// the only one that can reach the real stream, and this is the only view of
// it, so it carries what is needed to tell why a stream is not delivering.
type streamStatus struct {
	Enabled        bool     `json:"enabled"`
	DisabledReason string   `json:"disabled_reason"`
	Connected      bool     `json:"connected"`
	ConnectedSince *string  `json:"connected_since"`
	Reconnects     int      `json:"reconnects"`
	LastEvent      *string  `json:"last_event"`
	Wanted         int      `json:"wanted"`
	Subscribed     []string `json:"subscribed"`
	Refused        []string `json:"refused"`
	ClientMessages int      `json:"client_messages"`
	LastError      string   `json:"last_error"`
	LastNotice     string   `json:"last_notice"`
	LastNoticeAt   *string  `json:"last_notice_at"`
}

// creditStatus is the "credits" object of GET /status: how much of the
// minute's REST budget is spent, who is waiting for the rest, and what the
// cache saved.
type creditStatus struct {
	PerMinute      int `json:"per_minute"`
	UsedThisMinute int `json:"used_this_minute"`
	// Waiting counts the requests waiting for a credit, by request class.
	Waiting map[twelvedata.Class]int `json:"waiting"`
	// PausedUntil is set while a 429 keeps the engine from spending credits.
	PausedUntil *string `json:"paused_until"`
	Requests    int64   `json:"requests"`
	// BatchedSymbols counts the symbols that shared a request with others;
	// Batches is the number of requests they went out in, and the difference
	// is the credits that sharing saved.
	Batches        int64 `json:"batches"`
	BatchedSymbols int64 `json:"batched_symbols"`
	CacheHits      int64 `json:"cache_hits"`
	RateLimited    int64 `json:"rate_limited"`
}

// seriesStatus is the "series" object of GET /status: the candle series the
// engine builds, and how many of them still wait for their history. The
// rules on a series that is warming are not evaluated.
type seriesStatus struct {
	Total   int `json:"total"`
	Ready   int `json:"ready"`
	Warming int `json:"warming"`
}

// statusBody is the body of GET /status. It is a struct rather than a map
// so that the keys keep this order.
type statusBody struct {
	Stream streamStatus `json:"stream"`
	// Credits is null when no Twelve Data key is configured.
	Credits *creditStatus `json:"credits"`
	Series  seriesStatus  `json:"series"`
}

func (ctl *Controller) status(c *gin.Context) {
	total, ready := ctl.series.SeriesStats()
	c.JSON(http.StatusOK, statusBody{
		Stream:  ctl.streamStatus(),
		Credits: ctl.creditStatus(),
		Series:  seriesStatus{Total: total, Ready: ready, Warming: total - ready},
	})
}

func (ctl *Controller) creditStatus() *creditStatus {
	if ctl.credits == nil {
		return nil
	}
	st := ctl.credits.Stats()
	waiting := st.Limiter.Waiting
	if waiting == nil {
		// A nil map marshals as null; waiting is always an object.
		waiting = map[twelvedata.Class]int{}
	}
	return &creditStatus{
		PerMinute:      st.Limiter.PerMinute,
		UsedThisMinute: st.Limiter.Used,
		Waiting:        waiting,
		PausedUntil:    timeOrNull(st.Limiter.PausedUntil),
		Requests:       st.Requests,
		Batches:        st.Batches,
		BatchedSymbols: st.BatchedSymbols,
		CacheHits:      st.CacheHits,
		RateLimited:    st.RateLimited,
	}
}

func (ctl *Controller) streamStatus() streamStatus {
	out := streamStatus{
		DisabledReason: ctl.streamOff,
		Subscribed:     []string{},
		Refused:        []string{},
	}
	if ctl.stream != nil {
		st := ctl.stream.Status()
		out = streamStatus{
			Enabled:        true,
			Connected:      st.Connected,
			ConnectedSince: timeOrNull(st.ConnectedSince),
			Reconnects:     st.Reconnects,
			LastEvent:      timeOrNull(st.LastEvent),
			Wanted:         st.Wanted,
			Subscribed:     listOrEmpty(st.Subscribed),
			Refused:        listOrEmpty(st.Refused),
			ClientMessages: st.ClientMessages,
			LastError:      st.LastError,
			LastNotice:     st.LastNotice,
			LastNoticeAt:   timeOrNull(st.LastNoticeAt),
		}
	}
	return out
}

// timeOrNull formats t for the API; the zero time, "never", becomes null.
func timeOrNull(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := rfc3339.Format(t)
	return &s
}

// listOrEmpty keeps a nil slice from being sent as null.
func listOrEmpty(list []string) []string {
	if list == nil {
		return []string{}
	}
	return list
}
