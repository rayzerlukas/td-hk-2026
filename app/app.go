// Package app assembles the domains into one HTTP handler.
package app

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	rulecontroller "github.com/rayzerlukas/td-hk-2026/app/rule/controller"
	rulerepository "github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	ruleservice "github.com/rayzerlukas/td-hk-2026/app/rule/service"
	webcontroller "github.com/rayzerlukas/td-hk-2026/app/web/controller"
	"github.com/rayzerlukas/td-hk-2026/config"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// maxBodyBytes bounds every request body; an eval batch of tens of thousands
// of ticks fits comfortably.
const maxBodyBytes = 16 << 20

// App is the engine with everything it owns: the database and the HTTP
// handler built on top of it.
type App struct {
	db     *storage.DB
	router *gin.Engine
}

// New opens the storage in cfg.DataDir, creating the directory if needed, and
// wires the domains. The caller must Close the App.
func New(cfg config.Config, log *slog.Logger) (*App, error) {
	db, err := storage.Open(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("open storage in %s: %w", cfg.DataDir, err)
	}

	rules := rulerepository.New(db)
	ruleService := ruleservice.New(ruleservice.NewDirectStore(db, rules), rules)

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(httpx.RequestLog(log), httpx.Recovery(log), httpx.BodyLimit(maxBodyBytes))
	r.HandleMethodNotAllowed = true
	// Routing on the escaped path keeps an id with an encoded slash (a%2Fb) in
	// one segment; handlers still receive it unescaped.
	r.UseRawPath = true
	r.NoRoute(func(c *gin.Context) {
		httpx.Error(c, http.StatusNotFound, "no such endpoint: "+c.Request.Method+" "+c.Request.URL.Path)
	})
	r.NoMethod(func(c *gin.Context) {
		httpx.Error(c, http.StatusMethodNotAllowed, "method "+c.Request.Method+" is not allowed on "+c.Request.URL.Path)
	})

	webcontroller.New().Register(r)
	rulecontroller.New(ruleService, log).Register(r)

	return &App{db: db, router: r}, nil
}

// Handler returns the HTTP handler with its middleware chain and all routes.
func (a *App) Handler() http.Handler {
	return a.router
}

// Close releases the database. It is called after the HTTP server has stopped.
func (a *App) Close() error {
	return a.db.Close()
}
