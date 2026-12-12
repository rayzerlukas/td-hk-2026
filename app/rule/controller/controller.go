// Package controller serves the rules API: create, list, get and delete a
// user's rules.
package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	"github.com/rayzerlukas/td-hk-2026/app/rule/service"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
)

// maxRuleBytes bounds the body of a rule. The global limit exists for eval
// tick batches and is far more than a rule needs; a rule's condition is
// decoded into memory as a whole, so it gets a limit of its own.
const maxRuleBytes = 1 << 20

// Controller handles the rules endpoints.
type Controller struct {
	rules *service.Service
	log   *slog.Logger
}

// New returns the controller on top of the rule service.
func New(rules *service.Service, log *slog.Logger) *Controller {
	return &Controller{rules: rules, log: log}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	rules := r.Group("/users/:user_id/rules")
	rules.POST("", ctl.create)
	rules.GET("", ctl.list)
	rules.GET("/:rule_id", ctl.get)
	rules.DELETE("/:rule_id", ctl.remove)
}

// ruleJSON is a rule as the API shows it. The condition is embedded as the
// JSON that was accepted, not as a string.
type ruleJSON struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

func toJSON(r rule.Rule) ruleJSON {
	return ruleJSON{RuleID: r.ID, Name: r.Name, Symbols: r.Symbols, Condition: r.Condition}
}

func (ctl *Controller) create(c *gin.Context) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxRuleBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.Error(c, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		httpx.Error(c, http.StatusBadRequest, "body: could not be read: "+err.Error())
		return
	}
	created, err := ctl.rules.Create(c.Request.Context(), c.Param("user_id"), body)
	var invalid *condition.Error
	switch {
	case errors.As(err, &invalid):
		httpx.Error(c, http.StatusBadRequest, invalid.Error())
	case err != nil:
		ctl.internalError(c, "create rule", err)
	default:
		c.JSON(http.StatusCreated, gin.H{"rule_id": created.ID})
	}
}

func (ctl *Controller) list(c *gin.Context) {
	rules, err := ctl.rules.List(c.Request.Context(), c.Param("user_id"))
	if err != nil {
		ctl.internalError(c, "list rules", err)
		return
	}
	// Built with make so that a user without rules gets [] rather than null.
	out := make([]ruleJSON, 0, len(rules))
	for _, r := range rules {
		out = append(out, toJSON(r))
	}
	c.JSON(http.StatusOK, gin.H{"rules": out})
}

func (ctl *Controller) get(c *gin.Context) {
	userID, ruleID := c.Param("user_id"), c.Param("rule_id")
	r, found, err := ctl.rules.Get(c.Request.Context(), userID, ruleID)
	switch {
	case err != nil:
		ctl.internalError(c, "get rule", err)
	case !found:
		notFound(c, userID, ruleID)
	default:
		c.JSON(http.StatusOK, toJSON(r))
	}
}

func (ctl *Controller) remove(c *gin.Context) {
	userID, ruleID := c.Param("user_id"), c.Param("rule_id")
	found, err := ctl.rules.Delete(c.Request.Context(), userID, ruleID)
	switch {
	case err != nil:
		ctl.internalError(c, "delete rule", err)
	case !found:
		notFound(c, userID, ruleID)
	default:
		c.Status(http.StatusNoContent)
	}
}

// notFound answers the same for a rule that does not exist and for one that
// belongs to another user, so that rule ids of other users cannot be probed.
func notFound(c *gin.Context, userID, ruleID string) {
	httpx.Error(c, http.StatusNotFound, fmt.Sprintf("rule %q not found for user %q", ruleID, userID))
}

// internalError logs what went wrong and tells the client nothing about it.
func (ctl *Controller) internalError(c *gin.Context, action string, err error) {
	ctl.log.ErrorContext(c.Request.Context(), action+" failed",
		"error", err, "method", c.Request.Method, "path", c.Request.URL.Path)
	httpx.Error(c, http.StatusInternalServerError, "internal error")
}
