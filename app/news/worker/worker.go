// Package worker asks Twelve Data for the news of the symbols that have news
// rules and hands it to the engine, which decides what is fresh and alerts.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata"
)

const (
	// pollEvery is the pause between two rounds: news is at most about a
	// minute old when its alert is written.
	pollEvery = time.Minute
	// maxPerRound bounds the credits one round costs, one per symbol. A
	// larger set is covered over several rounds.
	maxPerRound = 60
	// itemsPerPoll is how many of a symbol's latest items one poll reads:
	// the most the API gives in one answer (it refuses a larger outputsize),
	// and more than a symbol publishes between two polls.
	itemsPerPoll = 10
)

// Source is the Twelve Data client as the news worker sees it.
type Source interface {
	PressReleases(ctx context.Context, class twelvedata.Class, symbol string, limit int) ([]twelvedata.PressRelease, error)
}

// Engine is the engine as the news worker sees it.
type Engine interface {
	News(ctx context.Context, symbol string, items []stream.NewsItem) error
}

// Poller polls the press releases of the symbols that have news rules. It
// keeps no memory of what it has seen: the engine alerts once per item
// however often it is told about it, so a poll that is repeated, also after
// a restart, is harmless.
type Poller struct {
	source Source
	engine Engine
	log    *slog.Logger
	after  func(time.Duration) <-chan time.Time

	mu      sync.Mutex
	symbols []string // sorted; replaced as a whole, never changed

	// last is the symbol polled last. The next round goes on after it, so
	// that a set larger than a round is covered in turn, also while the set
	// changes. Only Run's goroutine uses it.
	last string
}

// New returns a poller between source and engine. after is the timer between
// two rounds (time.After in production).
func New(source Source, engine Engine, log *slog.Logger, after func(time.Duration) <-chan time.Time) *Poller {
	return &Poller{source: source, engine: engine, log: log, after: after}
}

// SetSymbols replaces the symbols to poll; symbols must be sorted and is
// kept. It is the function for the engine's OnNewsSymbols: it never blocks
// and may be called before Run. The new set is used from the next round on.
func (p *Poller) SetSymbols(symbols []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.symbols = symbols
}

// Run polls a round at once, so that news published while the process was
// down is found right after a restart, and then one every pollEvery after
// the last has ended, until ctx is cancelled. Call it once.
func (p *Poller) Run(ctx context.Context) {
	for {
		p.round(ctx)
		// Checked before the timer is made: a round that ended because ctx
		// did must not start a pause nobody waits out.
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-p.after(pollEvery):
		}
	}
}

// round polls at most maxPerRound symbols, starting after the one the last
// round ended with.
func (p *Poller) round(ctx context.Context) {
	p.mu.Lock()
	symbols := p.symbols
	p.mu.Unlock()
	if len(symbols) == 0 {
		return
	}
	start, found := slices.BinarySearch(symbols, p.last)
	if found {
		start++
	}
	for i := range min(len(symbols), maxPerRound) {
		if ctx.Err() != nil {
			return
		}
		symbol := symbols[(start+i)%len(symbols)]
		p.poll(ctx, symbol)
		p.last = symbol
	}
}

// poll reads the latest news of one symbol and hands it to the engine. A
// symbol whose news cannot be read now is simply asked again in its next
// round: nothing is lost, because the engine takes an item whenever it comes.
func (p *Poller) poll(ctx context.Context, symbol string) {
	releases, err := p.source.PressReleases(ctx, twelvedata.Background, symbol, itemsPerPoll)
	switch {
	case ctx.Err() != nil:
		return
	case errors.Is(err, twelvedata.ErrNoData):
		p.log.DebugContext(ctx, "no news for the symbol", "symbol", symbol)
		return
	case err != nil:
		p.log.WarnContext(ctx, "news cannot be read; trying again next round", "symbol", symbol, "error", err)
		return
	case len(releases) == 0:
		return
	}
	items := make([]stream.NewsItem, len(releases))
	for i, r := range releases {
		items[i] = stream.NewsItem{ID: r.ID, Time: r.Time, Title: r.Title}
	}
	if err := p.engine.News(ctx, symbol, items); err != nil && ctx.Err() == nil {
		p.log.WarnContext(ctx, "the engine did not take the news; trying again next round", "symbol", symbol, "error", err)
	}
}
