// Package app assembles the domains into one HTTP handler.
package app

import (
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	webcontroller "github.com/rayzerlukas/td-hk-2026/app/web/controller"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
)

// maxBodyBytes bounds every request body; an eval batch of tens of thousands
// of ticks fits comfortably.
const maxBodyBytes = 16 << 20

// NewRouter builds the gin engine with its explicit middleware chain and all
// routes.
func NewRouter(log *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(httpx.RequestLog(log), httpx.Recovery(log), httpx.BodyLimit(maxBodyBytes))
	r.HandleMethodNotAllowed = true
	r.NoRoute(func(c *gin.Context) {
		httpx.Error(c, http.StatusNotFound, "no such endpoint: "+c.Request.Method+" "+c.Request.URL.Path)
	})
	r.NoMethod(func(c *gin.Context) {
		httpx.Error(c, http.StatusMethodNotAllowed, "method "+c.Request.Method+" is not allowed on "+c.Request.URL.Path)
	})

	webcontroller.New().Register(r)
	return r
}
