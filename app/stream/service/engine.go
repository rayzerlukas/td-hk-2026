// Package service is the tick engine: one goroutine that owns every piece of
// stream state, checks each tick against the rules of its symbol and makes
// the resulting alerts durable together with the state that explains them.
//
// Nothing else touches the state or writes to the engine database. Ticks,
// rule creations and rule deletions are messages on one bounded queue; the
// loop handles the messages that are waiting, commits what they changed in
// one transaction, and only then answers their senders. An alert therefore
// never exists without its fire bit, nor a fire bit without its alert, also
// when the process is killed between two instructions.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	alertrepo "github.com/rayzerlukas/td-hk-2026/app/alert/repository"
	"github.com/rayzerlukas/td-hk-2026/app/rule"
	"github.com/rayzerlukas/td-hk-2026/app/rule/condition"
	rulerepo "github.com/rayzerlukas/td-hk-2026/app/rule/repository"
	"github.com/rayzerlukas/td-hk-2026/app/stream"
	streamrepo "github.com/rayzerlukas/td-hk-2026/app/stream/repository"
	"github.com/rayzerlukas/td-hk-2026/pkg/candle"
	"github.com/rayzerlukas/td-hk-2026/pkg/storage"
)

const (
	// queueSize bounds the messages waiting for the loop. When the queue is
	// full, senders block: the feed slows down instead of losing a tick, which
	// could be a lost crossing.
	queueSize = 4096

	// maxGroup bounds the messages committed in one transaction, so that a
	// steady stream of messages cannot keep the first sender waiting forever.
	maxGroup = 256
)

// ErrStopped is returned to a caller whose message the engine will not
// handle because its loop has ended.
var ErrStopped = errors.New("stream engine has stopped")

// Engine evaluates stream rules on ticks and news rules on news items. Load
// it, start Run in a goroutine, then use Submit, News, Create, Delete, Warm
// and Rewarm from any goroutine.
type Engine struct {
	db     *storage.DB
	rules  *rulerepo.Repository
	alerts *alertrepo.Repository
	state  *streamrepo.Repository
	log    *slog.Logger
	now    func() time.Time

	queue   chan envelope
	stopped chan struct{} // closed when Run returns

	// Everything below belongs to the loop goroutine (to Load before that).
	table   map[string]*entry       // every stored rule, by rule ID
	symbols map[string]*symbolState // the symbols that have state
	pending writeSet                // what the current group changed
	batch   uint64                  // numbers tick batches, for validation

	// onLive is told the live symbols that have bound rules; live is the set
	// it was given last. liveStale says a live symbol has come or gone since,
	// so that a commit which only stores alerts does not walk the symbols.
	onLive    func(symbols []string)
	live      []string
	liveStale bool

	// news holds the news rules of each symbol, in rule creation order. They
	// are bound here and not in symbols: a news rule reads no ticks, so it
	// must not make its symbol live. onNews, newsSymbols and newsStale are to
	// the news symbols what onLive, live and liveStale are to the live ones.
	news        map[string][]*entry
	onNews      func(symbols []string)
	newsSymbols []string
	newsStale   bool

	// intervals are the candle sizes of the rule language, shortest first.
	intervals []candle.Interval
	// onWarmup is asked for the history of live series; warmups are the
	// calls the current group owes it, made once the group is committed.
	onWarmup func(symbol, interval string, bars int)
	warmups  []warmupCall

	// The number of candle series and how many of them are ready. They are
	// written by the loop and read by the status endpoint.
	seriesTotal, seriesReady atomic.Int64
}

// message is one unit of work for the loop. A new kind of input to the engine
// is a new implementation.
type message interface {
	// apply changes the engine's memory, adds what must be stored to the
	// write set and returns the answer for the sender. It runs on the loop
	// goroutine.
	apply(e *Engine) reply
}

// envelope is a message with the way back to its sender.
type envelope struct {
	msg message
	// reply has room for one value, so the loop never waits for a sender that
	// has given up.
	reply chan reply
}

// reply is the answer to a message; each message uses the fields it needs.
type reply struct {
	accepted int
	found    bool
	err      error
}

// New builds an engine. now is the clock used for detected_at (time.Now in production).
func New(db *storage.DB, rules *rulerepo.Repository, alerts *alertrepo.Repository,
	state *streamrepo.Repository, log *slog.Logger, now func() time.Time) *Engine {
	e := &Engine{
		db:      db,
		rules:   rules,
		alerts:  alerts,
		state:   state,
		log:     log,
		now:     now,
		queue:   make(chan envelope, queueSize),
		stopped: make(chan struct{}),
		table:   map[string]*entry{},
		symbols: map[string]*symbolState{},
		news:    map[string][]*entry{},
	}
	for _, name := range condition.StreamIntervals() {
		// An interval of the rule language that no candle can be built on
		// is refused when a rule that uses it is compiled.
		if interval, ok := candle.Lookup(name); ok {
			e.intervals = append(e.intervals, interval)
		}
	}
	return e
}

// Run is the engine loop. It returns nil when ctx is cancelled, and an error when
// a commit fails — the caller must then exit the process, because memory may be
// ahead of the database.
func (e *Engine) Run(ctx context.Context) error {
	defer close(e.stopped)

	group := make([]envelope, 0, maxGroup)
	replies := make([]reply, 0, maxGroup)
	for {
		select {
		case <-ctx.Done():
			return nil
		case first := <-e.queue:
			group = append(group[:0], first)
		}
		// Whatever arrived together is committed together: one transaction
		// costs the same for one message as for many.
	drain:
		for len(group) < maxGroup {
			select {
			case next := <-e.queue:
				group = append(group, next)
			default:
				break drain
			}
		}

		replies = replies[:0]
		for _, env := range group {
			replies = append(replies, env.msg.apply(e))
		}

		// A group that has been applied is committed even if ctx ends
		// meanwhile: its senders are still waiting for the outcome.
		if err := e.commit(context.WithoutCancel(ctx)); err != nil {
			err = fmt.Errorf("commit engine state: %w", err)
			e.log.ErrorContext(ctx, "engine stops: memory is ahead of the database", "error", err)
			for _, env := range group {
				env.reply <- reply{err: err}
			}
			return err
		}
		// Before the replies, so that the stream has been told about a new
		// rule's symbols by the time the rule's creator hears it exists.
		e.publishLive(false)
		e.publishNews(false)
		e.publishWarmups()
		for i, env := range group {
			env.reply <- replies[i]
		}
		// Do not hold on to the senders' ticks and rules until the next group.
		clear(group)
	}
}

// send puts msg on the queue and waits for the loop's answer.
func (e *Engine) send(ctx context.Context, msg message) (reply, error) {
	if err := ctx.Err(); err != nil {
		return reply{}, err
	}
	env := envelope{msg: msg, reply: make(chan reply, 1)}
	select {
	case e.queue <- env:
	case <-ctx.Done():
		return reply{}, ctx.Err()
	case <-e.stopped:
		return reply{}, ErrStopped
	}
	select {
	case r := <-env.reply:
		return r, r.err
	case <-ctx.Done():
		return reply{}, ctx.Err()
	case <-e.stopped:
		// The loop answers its last group before it ends.
		select {
		case r := <-env.reply:
			return r, r.err
		default:
			return reply{}, ErrStopped
		}
	}
}

// Submit feeds ticks through the engine and returns once every tick has been
// checked against its rules and the resulting alerts and state are committed.
// A batch is all or nothing: if any tick is out of order the error is a
// *stream.TickError and no tick of the batch is applied.
//
// The engine reads ticks until it has answered. If Submit returns early with
// the context's error, the batch may still be applied, so the caller must not
// change the slice afterwards.
func (e *Engine) Submit(ctx context.Context, ticks []stream.Tick) (accepted int, err error) {
	r, err := e.send(ctx, tickBatch(ticks))
	return r.accepted, err
}

// Create stores the rule and starts evaluating it. c is r.Condition parsed.
// The rule row and the engine's index change commit in the same transaction;
// together with Delete this implements the rule service's Store.
func (e *Engine) Create(ctx context.Context, r rule.Rule, c *condition.Condition) error {
	_, err := e.send(ctx, createRule{rule: r, cond: c})
	return err
}

// Delete removes the rule if it belongs to userID; found is false when there
// is no such rule for that user. The rule's alerts stay. Once Delete has
// returned, and for every tick handled after it, the rule cannot fire.
func (e *Engine) Delete(ctx context.Context, userID, ruleID string) (found bool, err error) {
	r, err := e.send(ctx, deleteRule{userID: userID, ruleID: ruleID})
	return r.found, err
}
