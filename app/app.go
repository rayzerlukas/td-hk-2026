// Package app assembles the domains into one application: the tick engine
// and the HTTP API in front of it.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	alertcontroller "github.com/rayzerlukas/td-hk-2026/app/alert/controller"
	alertrepository "github.com/rayzerlukas/td-hk-2026/app/alert/repository"
	rulecontroller "github.com/rayzerlukas/td-hk-2026/app/rule/controller"
	rulerepository "github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	ruleservice "github.com/rayzerlukas/td-hk-2026/app/rule/service"
	streamcontroller "github.com/rayzerlukas/td-hk-2026/app/stream/controller"
	streamrepository "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
	streamservice "github.com/rayzerlukas/td-hk-2026/app/stream/service"
	webcontroller "github.com/rayzerlukas/td-hk-2026/app/web/controller"
	"github.com/rayzerlukas/td-hk-2026/config"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

// maxBodyBytes bounds every request body; an eval batch of tens of thousands
// of ticks fits comfortably.
const maxBodyBytes = 16 << 20

// App is the engine with everything it owns: the database, the tick engine
// and the HTTP handler built on top of them.
type App struct {
	addr   string
	log    *slog.Logger
	db     *storage.DB
	engine *streamservice.Engine
	router *gin.Engine
}

// New opens the storage in cfg.DataDir, creating the directory if needed,
// loads the engine's state from it and wires the domains. The caller must
// Close the App.
func New(cfg config.Config, log *slog.Logger) (*App, error) {
	db, err := storage.Open(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("open storage in %s: %w", cfg.DataDir, err)
	}

	rules := rulerepository.New(db)
	alerts := alertrepository.New(db)
	engine := streamservice.New(db, rules, alerts, streamrepository.New(db), log, time.Now)
	if err := engine.Load(context.Background()); err != nil {
		return nil, errors.Join(fmt.Errorf("load engine state: %w", err), db.Close())
	}
	// Rules are written by the engine, the only writer of the database, so
	// that a rule and the engine's index of it change in one transaction.
	ruleService := ruleservice.New(engine, rules)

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
	alertcontroller.New(alerts, log).Register(r)
	streamcontroller.New(engine, cfg.EvalToken, log).Register(r)

	return &App{addr: cfg.Addr(), log: log, db: db, engine: engine, router: r}, nil
}

// Handler returns the HTTP handler with its middleware chain and all routes.
// Requests that change rules or feed ticks are answered only while Run is
// running.
func (a *App) Handler() http.Handler {
	return a.router
}

// Run starts the engine loop and serves HTTP until ctx is cancelled. It then
// lets the requests in flight finish and stops the engine only after the HTTP
// server has stopped, so no request is left waiting for an engine that is
// gone. If the engine loop ends first, because a commit failed, HTTP is
// stopped and the engine's error is returned: the process must exit and start
// again from the database.
func (a *App) Run(ctx context.Context) error {
	// Not derived from ctx: the engine has to outlive the HTTP server.
	engineCtx, stopEngine := context.WithCancel(context.Background())
	defer stopEngine()
	engineDone := make(chan error, 1)
	go func() { engineDone <- a.engine.Run(engineCtx) }()

	httpCtx, stopHTTP := context.WithCancel(ctx)
	defer stopHTTP()
	httpDone := make(chan error, 1)
	go func() { httpDone <- httpx.Serve(httpCtx, a.log, a.addr, a.router) }()

	select {
	case err := <-engineDone:
		stopHTTP()
		if httpErr := <-httpDone; httpErr != nil {
			a.log.Error("http server stopped with an error", "error", httpErr)
		}
		return fmt.Errorf("engine stopped: %w", err)
	case httpErr := <-httpDone:
		stopEngine()
		return errors.Join(httpErr, <-engineDone)
	}
}

// Close releases the database. It is called after Run has returned.
func (a *App) Close() error {
	return a.db.Close()
}
