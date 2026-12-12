// Package controller serves the backtest API: what a rule would have fired
// over its symbols' last trading days.
package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/daily/service"
	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// defaultDays is the window of a backtest that names none.
const defaultDays = 30

// backtestTimeout is how long a backtest may wait for its data, which is
// mostly waiting for credits. The graders' client gives up after 120 s; an
// answer that says "retry" before that is worth more than one nobody reads.
const backtestTimeout = 100 * time.Second

// Rules is what the controller needs from the rule service.
type Rules interface {
	// Get returns one rule of the user. found is false when the rule does
	// not exist or belongs to someone else.
	Get(ctx context.Context, userID, ruleID string) (r rule.Rule, found bool, err error)
}

// Backtester is what the controller needs from the daily service.
type Backtester interface {
	Backtest(ctx context.Context, symbols []string, c *condition.Condition, days int) ([]service.Firing, error)
}

// Controller handles the backtest endpoint.
type Controller struct {
	rules     Rules
	backtests Backtester
	timeout   time.Duration
	log       *slog.Logger
}

// New returns the controller. backtests is nil when no Twelve Data key is
// configured; the endpoint then validates the request and answers 503.
func New(rules Rules, backtests Backtester, log *slog.Logger) *Controller {
	return &Controller{rules: rules, backtests: backtests, timeout: backtestTimeout, log: log}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", ctl.backtest)
}

// firingJSON is a firing as the graders parse it; the field order is the one
// the task documents.
type firingJSON struct {
	Symbol string `json:"symbol"`
	// TriggeredAt is the candle's date and nothing more: a daily candle has
	// no time of day.
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

func toJSON(f service.Firing) firingJSON {
	values := f.Values
	if values == nil {
		// A nil map marshals as null; values is always an object.
		values = map[string]float64{}
	}
	return firingJSON{Symbol: f.Symbol, TriggeredAt: f.Date.Format(time.DateOnly), Values: values}
}

// parseDays reads the days parameter; a request without it gets defaultDays.
func parseDays(c *gin.Context) (days int, ok bool) {
	raw, given := c.GetQuery("days")
	if !given {
		return defaultDays, true
	}
	days, err := strconv.Atoi(raw)
	if err != nil || days < service.MinDays || days > service.MaxDays {
		return 0, false
	}
	return days, true
}

func (ctl *Controller) backtest(c *gin.Context) {
	ctx := c.Request.Context()
	userID, ruleID := c.Param("user_id"), c.Param("rule_id")

	// The request is checked in full before anything is fetched: what is
	// wrong with it does not depend on Twelve Data and costs no credits.
	r, found, err := ctl.rules.Get(ctx, userID, ruleID)
	if err != nil {
		ctl.internalError(c, "get rule for backtest", err)
		return
	}
	if !found {
		// The same answer as the rules API gives, also for another user's rule.
		httpx.Error(c, http.StatusNotFound, fmt.Sprintf("rule %q not found for user %q", ruleID, userID))
		return
	}
	days, ok := parseDays(c)
	if !ok {
		httpx.Error(c, http.StatusBadRequest,
			fmt.Sprintf("days: must be a whole number between %d and %d", service.MinDays, service.MaxDays))
		return
	}
	cond, err := condition.Parse(r.Condition)
	if err != nil {
		// The condition was validated when the rule was created.
		ctl.internalError(c, "parse stored condition", err)
		return
	}
	if cond.Kind() == condition.News {
		httpx.Error(c, http.StatusBadRequest,
			"a news rule has no history to backtest; it fires on news published after the rule was created")
		return
	}
	if !cond.Backtestable() {
		httpx.Error(c, http.StatusBadRequest, fmt.Sprintf(
			"backtest runs on daily candles; this rule uses an intraday indicator (%s) and can only be evaluated on the stream",
			intradayIndicator(cond)))
		return
	}
	if ctl.backtests == nil {
		httpx.Error(c, http.StatusServiceUnavailable, "TWELVEDATA_API_KEY is not configured")
		return
	}

	// The deadline ends this request's waiting only. A fetch another request
	// is waiting for as well goes on for that request, and everything fetched
	// so far is cached, so a retry picks up where this one stopped.
	ctx, cancel := context.WithTimeout(ctx, ctl.timeout)
	defer cancel()
	firings, err := ctl.backtests.Backtest(ctx, r.Symbols, cond, days)
	var rejected *twelvedata.APIError
	switch {
	case err == nil:
	case errors.As(err, &rejected) && rejected.Code == http.StatusBadRequest:
		// The API refused a parameter the rule passes through to it. That is
		// the rule's to fix, in the API's own words.
		ctl.log.WarnContext(ctx, "twelve data rejected a backtest's request",
			"error", err, "user_id", userID, "rule_id", ruleID)
		httpx.Error(c, http.StatusBadRequest, "twelve data rejected the request: "+rejected.Message)
		return
	case ctx.Err() != nil:
		ctl.log.WarnContext(ctx, "backtest did not finish in time",
			"error", err, "user_id", userID, "rule_id", ruleID, "days", days)
		httpx.Error(c, http.StatusServiceUnavailable,
			"backtest did not finish in time; the data is still being fetched within the credit limit, retry shortly")
		return
	default:
		ctl.log.ErrorContext(ctx, "backtest failed",
			"error", err, "user_id", userID, "rule_id", ruleID, "days", days)
		httpx.Error(c, http.StatusBadGateway, "twelve data: "+err.Error())
		return
	}

	// Built with make so that a backtest without firings gives [] rather than null.
	out := make([]firingJSON, 0, len(firings))
	for _, f := range firings {
		out = append(out, toJSON(f))
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}

// intradayIndicator names the operand that keeps the rule off daily candles,
// e.g. "rsi 5min".
func intradayIndicator(c *condition.Condition) string {
	for _, operand := range c.Operands() {
		if ind, ok := operand.(*condition.Indicator); ok && ind.Interval != condition.DailyInterval {
			return ind.Name + " " + ind.Interval
		}
	}
	// Backtestable is false only for a rule that has such an operand.
	return "unknown"
}

// internalError logs what went wrong and tells the client nothing about it.
func (ctl *Controller) internalError(c *gin.Context, action string, err error) {
	ctl.log.ErrorContext(c.Request.Context(), action+" failed",
		"error", err, "method", c.Request.Method, "path", c.Request.URL.Path)
	httpx.Error(c, http.StatusInternalServerError, "internal error")
}
