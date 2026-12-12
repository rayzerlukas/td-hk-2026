// Package controller serves the endpoints that are about the engine itself
// rather than about a user's rules: liveness, status and the landing page.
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

// Controller handles the engine's own endpoints.
type Controller struct {
	stream    StreamSource
	streamOff string
}

// New returns the controller. stream is nil when the live price stream is
// switched off; streamOff then says why.
func New(stream StreamSource, streamOff string) *Controller {
	return &Controller{stream: stream, streamOff: streamOff}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/healthz", ctl.health)
	r.GET("/status", ctl.status)
	r.GET("/", ctl.index)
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

func (ctl *Controller) status(c *gin.Context) {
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
	c.JSON(http.StatusOK, gin.H{"stream": out})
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

func (ctl *Controller) index(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"service": "alert engine", "status": "ok"})
}
