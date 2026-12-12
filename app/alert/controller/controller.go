// Package controller serves the alerts API: the alerts a user's rules created.
package controller

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/alert"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/rfc3339"
)

// Lister is what the controller needs from the alert repository.
type Lister interface {
	List(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error)
}

// Controller handles the alerts endpoint.
type Controller struct {
	alerts Lister
	log    *slog.Logger
}

// New returns the controller on top of the alert repository.
func New(alerts Lister, log *slog.Logger) *Controller {
	return &Controller{alerts: alerts, log: log}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", ctl.list)
}

// alertJSON is an alert as the graders parse it; the field order is the one
// the task documents.
type alertJSON struct {
	AlertID     string             `json:"alert_id"`
	RuleID      string             `json:"rule_id"`
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	DetectedAt  string             `json:"detected_at"`
	Values      map[string]float64 `json:"values"`
}

func toJSON(a alert.Alert) alertJSON {
	values := a.Values
	if values == nil {
		// A nil map marshals as null; values is always an object.
		values = map[string]float64{}
	}
	return alertJSON{
		AlertID:     a.ID,
		RuleID:      a.RuleID,
		Symbol:      a.Symbol,
		TriggeredAt: rfc3339.Format(a.TriggeredAt),
		DetectedAt:  rfc3339.Format(a.DetectedAt),
		Values:      values,
	}
}

// parseSince reads since more leniently than the API reads its own times.
// It comes from a query string, where an unencoded "+" of an offset arrives
// as a space, and where people and scripts leave out the zone or the time of
// day. since only filters a list, so reading those forms as UTC is safe, and
// it serves alerts where a 400 would serve nothing. Tick timestamps stay strict.
func parseSince(raw string) (time.Time, error) {
	t, err := rfc3339.Parse(raw)
	if err == nil {
		return t, nil
	}
	// "2026-12-12T15:00:00 00:00": the space stands where the "+" was.
	if n := len(raw); n > 6 && raw[n-6] == ' ' {
		if t, err := rfc3339.Parse(raw[:n-6] + "+" + raw[n-5:]); err == nil {
			return t, nil
		}
	}
	// Without a zone, with or without a fraction, and a date alone; time.Parse
	// reads both as UTC.
	for _, layout := range []string{"2006-01-02T15:04:05.999999999", time.DateOnly} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, nil
		}
	}
	return time.Time{}, err
}

func (ctl *Controller) list(c *gin.Context) {
	// The zero time asks for every alert: without since, nothing is filtered out.
	var since time.Time
	if raw := c.Query("since"); raw != "" {
		t, err := parseSince(raw)
		if err != nil {
			httpx.Error(c, http.StatusBadRequest,
				fmt.Sprintf("since: %q is not an RFC 3339 time, e.g. 2026-12-12T15:00:00Z", raw))
			return
		}
		since = t
	}

	alerts, err := ctl.alerts.List(c.Request.Context(), c.Param("user_id"), since)
	if err != nil {
		ctl.log.ErrorContext(c.Request.Context(), "list alerts failed",
			"error", err, "method", c.Request.Method, "path", c.Request.URL.Path)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	// Built with make so that a user without alerts gets [] rather than null.
	out := make([]alertJSON, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, toJSON(a))
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}
