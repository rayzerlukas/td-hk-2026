// Package app assembles the domains into one application: the tick engine
// and the HTTP API in front of it.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	alertcontroller "github.com/rayzerlukas/td-hk-2026/app/alert/controller"
	alertrepository "github.com/rayzerlukas/td-hk-2026/app/alert/repository"
	dailycontroller "github.com/rayzerlukas/td-hk-2026/app/daily/controller"
	dailyservice "github.com/rayzerlukas/td-hk-2026/app/daily/service"
	newsworker "github.com/rayzerlukas/td-hk-2026/app/news/worker"
	rulecontroller "github.com/rayzerlukas/td-hk-2026/app/rule/controller"
	rulerepository "github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	ruleservice "github.com/rayzerlukas/td-hk-2026/app/rule/service"
	streamcontroller "github.com/rayzerlukas/td-hk-2026/app/stream/controller"
	streamrepository "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
	streamservice "github.com/rayzerlukas/td-hk-2026/app/stream/service"
	streamworker "github.com/rayzerlukas/td-hk-2026/app/stream/worker"
	webcontroller "github.com/rayzerlukas/td-hk-2026/app/web/controller"
	"github.com/rayzerlukas/td-hk-2026/config"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// maxBodyBytes bounds every request body; an eval batch of tens of thousands
// of ticks fits comfortably.
const maxBodyBytes = 16 << 20

// App is the engine with everything it owns: the databases, the tick engine,
// the live price feed, the candle warm-up and the news poller into it, and
// the HTTP handler built on top of them.
type App struct {
	addr string
	log  *slog.Logger
	db   *storage.DB
	// cache is nil when no Twelve Data key is configured.
	cache  *twelvedata.SQLiteCache
	engine *streamservice.Engine
	// feed is nil when the live price stream is switched off.
	feed *streamworker.Feed
	// warmup is nil when no Twelve Data key is configured.
	warmup *streamworker.Warmup
	// news is nil when no Twelve Data key is configured.
	news   *newsworker.Poller
	router *gin.Engine
}

// New opens the storage in cfg.DataDir, creating the directory if needed,
// loads the engine's state from it and wires the domains. The caller must
// Close the App.
func New(cfg config.Config, log *slog.Logger) (*App, error) {
	return newWithTwelveData(cfg, log, twelvedata.DefaultStreamURL, twelvedata.DefaultBaseURL, time.After)
}

// streamOffReason says why the live price stream does not run, or "" if it
// does.
func streamOffReason(cfg config.Config) string {
	switch {
	case !cfg.StreamEnabled:
		return "STREAM_ENABLED is false"
	case cfg.TwelveDataAPIKey == "":
		return "TWELVEDATA_API_KEY is not set"
	default:
		return ""
	}
}

// newWithTwelveData is New with the addresses of the price stream and of the
// REST API, which tests point at fakes, and with the timer the candle warm-up
// waits on, which a test replaces so as not to wait for a real minute to pass.
func newWithTwelveData(cfg config.Config, log *slog.Logger, streamURL, restURL string,
	after func(time.Duration) <-chan time.Time) (*App, error) {
	db, err := storage.Open(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("open storage in %s: %w", cfg.DataDir, err)
	}

	// Without a key backtests and credits stay nil interfaces: that is how
	// the controllers know "not configured", and a nil pointer inside an
	// interface would not be it.
	var (
		cache     *twelvedata.SQLiteCache
		client    *twelvedata.Client
		backtests dailycontroller.Backtester
		credits   webcontroller.CreditSource
	)
	if cfg.TwelveDataAPIKey != "" {
		clientCfg := twelvedata.ClientConfig{
			BaseURL: restURL,
			APIKey:  cfg.TwelveDataAPIKey,
			Limiter: twelvedata.NewLimiter(twelvedata.DefaultLimiterConfig(cfg.CreditsPerMinute)),
			Logger:  log,
		}
		// Set only when there is a cache: a nil pointer in the interface
		// would read as a cache to the client.
		if cache = openCache(cfg.DataDir, log); cache != nil {
			clientCfg.Cache = cache
		}
		client = twelvedata.NewClient(clientCfg)
		backtests = dailyservice.New(dailyservice.FromClient(client), time.Now, log)
		credits = client
	} else {
		log.Info("backtest is off", "reason", "TWELVEDATA_API_KEY is not set")
	}

	rules := rulerepository.New(db)
	alerts := alertrepository.New(db)
	engine := streamservice.New(db, rules, alerts, streamrepository.New(db), log, time.Now)

	// The history of live candle series comes from the REST API. Registered
	// before Load, which asks for the series of the stored rules.
	var warmup *streamworker.Warmup
	if client != nil {
		warmup = streamworker.NewWarmup(client, engine, log, time.Now, after)
		engine.OnWarmupNeeded(warmup.Request)
	} else {
		log.Info("warm-up of live candle series is off; live indicator rules are not evaluated",
			"reason", "TWELVEDATA_API_KEY is not set")
	}

	// News comes from the REST API as well. Registered before Load, so that
	// the symbols of the stored news rules are polled right after a restart.
	// Its rounds are a real minute apart whatever timer the warm-up waits on.
	var news *newsworker.Poller
	if client != nil {
		news = newsworker.New(client, engine, log, time.After)
		engine.OnNewsSymbols(news.SetSymbols)
	} else {
		log.Info("news polling is off; news rules do not fire", "reason", "TWELVEDATA_API_KEY is not set")
	}

	var (
		feed   *streamworker.Feed
		stream webcontroller.StreamSource
	)
	streamOff := streamOffReason(cfg)
	if streamOff == "" {
		feed = streamworker.NewFeed(engine, twelvedata.StreamConfig{
			URL:    streamURL,
			APIKey: cfg.TwelveDataAPIKey,
			Logger: log,
		}, log)
		// Registered before Load, so that the symbols of the stored rules
		// are known to the stream before it connects: after a restart they
		// are subscribed with the first message.
		engine.OnLiveSymbols(feed.Stream().SetSymbols)
		stream = feed.Stream()
	} else {
		log.Info("live price stream is off", "reason", streamOff)
	}

	a := &App{addr: cfg.Addr(), log: log, db: db, cache: cache, engine: engine, feed: feed, warmup: warmup, news: news}
	if err := engine.Load(context.Background()); err != nil {
		return nil, errors.Join(fmt.Errorf("load engine state: %w", err), a.Close())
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

	webcontroller.New(stream, streamOff, credits, engine).Register(r)
	rulecontroller.New(ruleService, log).Register(r)
	dailycontroller.New(ruleService, backtests, log).Register(r)
	alertcontroller.New(alerts, log).Register(r)
	streamcontroller.New(engine, log).Register(r)

	a.router = r
	return a, nil
}

// openCache opens the Twelve Data cache in dir. The cache only saves
// credits, so it must never keep the engine from starting: a cache that
// cannot be opened, such as a file damaged by a full disk, is deleted and
// created afresh, and if that fails too the engine runs without one and nil
// is returned.
func openCache(dir string, log *slog.Logger) *twelvedata.SQLiteCache {
	cache, err := twelvedata.NewSQLiteCache(dir)
	if err == nil {
		return cache
	}
	log.Warn("Twelve Data cache cannot be opened; deleting it and starting an empty one", "dir", dir, "error", err)
	if err := twelvedata.RemoveSQLiteCache(dir); err != nil {
		log.Error("Twelve Data cache cannot be deleted; running without a cache, every call costs a credit", "dir", dir, "error", err)
		return nil
	}
	cache, err = twelvedata.NewSQLiteCache(dir)
	if err != nil {
		log.Error("Twelve Data cache cannot be created; running without a cache, every call costs a credit", "dir", dir, "error", err)
		return nil
	}
	return cache
}

// Handler returns the HTTP handler with its middleware chain and all routes.
// Requests that change rules or feed ticks are answered only while Run is
// running.
func (a *App) Handler() http.Handler {
	return a.router
}

// Run starts the engine loop, serves HTTP and feeds live prices, candle
// history and news until ctx is cancelled. It then lets the requests in
// flight finish and stops the engine only after the HTTP server, the feed,
// the warm-up and the news poller have stopped, so no request, tick, history
// or news is left waiting for an engine that is gone. If the engine loop ends
// first, because a commit failed, the others are stopped and the engine's
// error is returned: the process must exit and start again from the database.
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

	// The feed, the warm-up and the news poller come last and work in the
	// background: the API answers while the stream is still being dialled
	// and history is still being fetched, and the engine they feed is
	// already running.
	feedCtx, stopFeed := context.WithCancel(ctx)
	defer stopFeed()
	feedDone := make(chan struct{})
	go func() {
		defer close(feedDone)
		var workers sync.WaitGroup
		if a.feed != nil {
			workers.Add(1)
			go func() {
				defer workers.Done()
				if err := a.feed.Run(feedCtx); err != nil {
					a.log.Error("live price feed stopped with an error", "error", err)
				}
			}()
		}
		if a.warmup != nil {
			workers.Add(1)
			go func() {
				defer workers.Done()
				if err := a.warmup.Run(feedCtx); err != nil {
					a.log.Error("candle warm-up stopped with an error", "error", err)
				}
			}()
		}
		if a.news != nil {
			workers.Add(1)
			go func() {
				defer workers.Done()
				if err := a.news.Run(feedCtx); err != nil {
					a.log.Error("news polling stopped with an error", "error", err)
				}
			}()
		}
		workers.Wait()
	}()

	select {
	case err := <-engineDone:
		stopHTTP()
		stopFeed()
		if httpErr := <-httpDone; httpErr != nil {
			a.log.Error("http server stopped with an error", "error", httpErr)
		}
		<-feedDone
		return fmt.Errorf("engine stopped: %w", err)
	case httpErr := <-httpDone:
		stopFeed()
		<-feedDone
		stopEngine()
		return errors.Join(httpErr, <-engineDone)
	}
}

// Close releases the databases. It is called after Run has returned.
func (a *App) Close() error {
	err := a.db.Close()
	if a.cache != nil {
		err = errors.Join(err, a.cache.Close())
	}
	return err
}
