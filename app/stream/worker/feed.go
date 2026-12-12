// Package worker holds what runs beside the tick engine and feeds it from the
// market.
package worker

import (
	"context"
	"errors"
	"log/slog"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

// Submitter is the engine as the feed sees it.
type Submitter interface {
	Submit(ctx context.Context, ticks []stream.Tick) (accepted int, err error)
}

// Feed connects the Twelve Data stream to the engine: every price event
// becomes a tick, submitted through the call the eval endpoint uses too.
type Feed struct {
	engine Submitter
	stream *twelvedata.Stream
	log    *slog.Logger
}

// NewFeed returns a feed into engine from a stream built from cfg. The feed
// is the stream's handler, so cfg.Handle is replaced.
func NewFeed(engine Submitter, cfg twelvedata.StreamConfig, log *slog.Logger) *Feed {
	f := &Feed{engine: engine, log: log}
	cfg.Handle = f.handle
	f.stream = twelvedata.NewStream(cfg)
	return f
}

// Stream returns the feed's stream, for setting its symbols and reading its
// status.
func (f *Feed) Stream() *twelvedata.Stream {
	return f.stream
}

// Run keeps the stream connected and feeding until ctx is cancelled; it
// returns nil then.
func (f *Feed) Run(ctx context.Context) error {
	return f.stream.Run(ctx)
}

// handle submits one price event and waits for the engine to have committed
// it. The stream reads its next event only then, so a busy engine slows the
// stream down instead of ticks being dropped or reordered.
func (f *Feed) handle(ctx context.Context, ev twelvedata.PriceEvent) {
	// One tick per call, in a slice of its own: a tick the engine rejects
	// takes no other tick with it, and Submit may keep the slice after it
	// has returned early.
	_, err := f.engine.Submit(ctx, []stream.Tick{{Symbol: ev.Symbol, Price: ev.Price, Time: ev.Time}})
	var late *stream.TickError
	switch {
	case err == nil:
	case errors.As(err, &late):
		// The stream's timestamps are whole seconds from several venues; a
		// tick older than its symbol's last one cannot be evaluated in order.
		f.log.DebugContext(ctx, "live tick dropped", "symbol", ev.Symbol, "reason", late.Message)
	case ctx.Err() != nil:
		// Shutting down: Submit gave up waiting, which is not a failure.
	default:
		f.log.ErrorContext(ctx, "live tick not submitted", "symbol", ev.Symbol, "error", err)
	}
}
