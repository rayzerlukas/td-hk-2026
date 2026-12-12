// Package controller serves the endpoints that are about the engine itself
// rather than about a user's rules: liveness and the landing page.
package controller

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Controller handles the engine's own endpoints.
type Controller struct{}

// New returns the controller.
func New() *Controller {
	return &Controller{}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/healthz", ctl.health)
	r.GET("/", ctl.index)
}

func (ctl *Controller) health(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (ctl *Controller) index(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"service": "alert engine", "status": "ok"})
}
