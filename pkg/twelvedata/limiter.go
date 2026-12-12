package twelvedata

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"
)

// Class says why a request is made; it decides who waits when credits are short.
type Class int

// The classes, highest priority first.
const (
	Interactive Class = iota // a user is waiting for the answer (backtest)
	Warmup                   // stream indicator warm-up
	Background               // prefetch and refresh
)

const numClasses = 3

var classNames = [numClasses]string{"interactive", "warmup", "background"}

// String names the class for logs and the status endpoint.
func (c Class) String() string {
	if c < 0 || c >= numClasses {
		return fmt.Sprintf("class(%d)", int(c))
	}
	return classNames[c]
}

// MarshalText makes a map keyed by Class read as names in JSON, not numbers.
func (c Class) MarshalText() ([]byte, error) {
	return []byte(c.String()), nil
}

// LimiterConfig configures a Limiter.
type LimiterConfig struct {
	PerMinute int // credits granted per clock minute (UTC)
	// Guaranteed is the number of credits per minute a class gets even when a
	// higher class has demand; the sum should not exceed PerMinute.
	Guaranteed map[Class]int
	Now        func() time.Time                       // time.Now in production
	After      func(d time.Duration) <-chan time.Time // time.After in production; tests inject a fake
}

// DefaultLimiterConfig guarantees half of the minute to users, a quarter to
// warm-up and a tenth to background work; the rest goes by priority.
func DefaultLimiterConfig(perMinute int) LimiterConfig {
	return LimiterConfig{
		PerMinute: perMinute,
		Guaranteed: map[Class]int{
			Interactive: perMinute * 50 / 100,
			Warmup:      perMinute * 25 / 100,
			Background:  perMinute * 10 / 100,
		},
		Now:   time.Now,
		After: time.After,
	}
}

// Limiter grants API credits so that no clock minute exceeds the budget the
// key allows. Waiting callers are served by class priority, with a share of
// every minute guaranteed to each class so that none starves.
type Limiter struct {
	perMinute  int
	guaranteed [numClasses]int
	now        func() time.Time
	after      func(time.Duration) <-chan time.Time

	mu          sync.Mutex
	minute      time.Time // start of the minute the counters below belong to
	used        int
	classUsed   [numClasses]int
	pausedUntil time.Time
	queues      [numClasses]*list.List // of *waiter, oldest first
}

// waiter is one blocked Acquire. Its fields are guarded by Limiter.mu.
type waiter struct {
	class   Class
	ready   chan struct{} // closed when the credit is granted
	elem    *list.Element // position in its queue while waiting
	granted bool
	minute  time.Time // the minute the credit was granted in
}

// LimiterStats is a snapshot for the status endpoint.
type LimiterStats struct {
	PerMinute   int
	Used        int           // granted in the current minute, corrected by Observe
	Waiting     map[Class]int // requests waiting per class
	PausedUntil time.Time     // zero unless a 429 paused granting
}

// NewLimiter returns a limiter that has granted nothing yet. Nil Now and
// After default to the real clock.
func NewLimiter(cfg LimiterConfig) *Limiter {
	l := &Limiter{perMinute: cfg.PerMinute, now: cfg.Now, after: cfg.After}
	if l.now == nil {
		l.now = time.Now
	}
	if l.after == nil {
		l.after = time.After
	}
	for c, n := range cfg.Guaranteed {
		if c >= 0 && c < numClasses {
			l.guaranteed[c] = n
		}
	}
	for c := range l.queues {
		l.queues[c] = list.New()
	}
	return l
}

// Acquire blocks until one credit is granted to class, or ctx ends. It
// returns the minute the credit belongs to: the credit is good for a request
// sent in that minute, see Usable.
func (l *Limiter) Acquire(ctx context.Context, class Class) (minute time.Time, err error) {
	if class < 0 || class >= numClasses {
		return time.Time{}, fmt.Errorf("twelvedata: unknown request class %d", int(class))
	}
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	w := &waiter{class: class, ready: make(chan struct{})}
	l.mu.Lock()
	w.elem = l.queues[class].PushBack(w)
	for {
		// Cancellation is checked first, under the lock, so that a credit
		// granted at the same moment goes back to the pool instead of to a
		// caller that will not use it.
		if err := ctx.Err(); err != nil {
			l.leave(w)
			l.mu.Unlock()
			return time.Time{}, err
		}
		now := l.now()
		l.dispatch(now)
		if w.granted {
			l.mu.Unlock()
			return w.minute, nil
		}
		// Nothing frees a credit before the next minute or the end of a
		// pause, except a cancelled grant, and that is handed on directly.
		wait := l.wakeAt().Sub(now)
		l.mu.Unlock()
		select {
		case <-w.ready:
		case <-ctx.Done():
		case <-l.after(wait):
		}
		l.mu.Lock()
	}
}

// Usable reports whether a credit granted in minute may still be spent: its
// minute has not ended, and no 429 has stopped the spending since. A request
// can wait for a connection after its credit was granted; one sent into the
// next minute would spend that minute's budget unseen, and one sent after a
// 429 would be refused for certain.
func (l *Limiter) Usable(minute time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	return now.UTC().Truncate(time.Minute).Equal(minute) && !now.Before(l.pausedUntil)
}

// Observe aligns the limiter with the credit counters of an API response.
// The key may be used by another process too, so the API's count wins when
// it is higher; it never lowers the count, because responses arrive out of
// order and an older one reports less.
func (l *Limiter) Observe(used, left int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	if used > l.used {
		l.used = used
	}
	if left <= 0 {
		l.pause()
	}
}

// Exhausted reports a 429: nothing is granted until the next minute begins.
// The extra second absorbs clock skew between this host and the API.
func (l *Limiter) Exhausted() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll(l.now())
	l.pause()
}

// Stats is a snapshot for the status endpoint.
func (l *Limiter) Stats() LimiterStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.dispatch(now)
	s := LimiterStats{PerMinute: l.perMinute, Used: l.used, Waiting: make(map[Class]int, numClasses)}
	for c, q := range l.queues {
		s.Waiting[Class(c)] = q.Len()
	}
	if now.Before(l.pausedUntil) {
		s.PausedUntil = l.pausedUntil
	}
	return s
}

// pause stops granting until one second into the next minute.
func (l *Limiter) pause() {
	until := l.minute.Add(time.Minute + time.Second)
	if until.After(l.pausedUntil) {
		l.pausedUntil = until
	}
}

// roll starts a new window when now is in a later minute. A clock that steps
// back keeps the current window, so its counts are never forgotten early.
func (l *Limiter) roll(now time.Time) {
	minute := now.UTC().Truncate(time.Minute)
	if minute.After(l.minute) {
		l.minute = minute
		l.used = 0
		l.classUsed = [numClasses]int{}
	}
}

// dispatch grants credits to waiters for as long as the minute has any.
func (l *Limiter) dispatch(now time.Time) {
	l.roll(now)
	if now.Before(l.pausedUntil) {
		return
	}
	for l.used < l.perMinute {
		class, ok := l.next()
		if !ok {
			return
		}
		w := l.queues[class].Remove(l.queues[class].Front()).(*waiter)
		w.elem = nil
		w.granted = true
		w.minute = l.minute
		l.used++
		l.classUsed[class]++
		close(w.ready)
	}
}

// next picks the class that gets the next credit: the highest class with
// waiters that is still below its guaranteed share, else the highest class
// with waiters. Shares are thus held back only for classes that are waiting.
func (l *Limiter) next() (Class, bool) {
	for c, q := range l.queues {
		if q.Len() > 0 && l.classUsed[c] < l.guaranteed[c] {
			return Class(c), true
		}
	}
	for c, q := range l.queues {
		if q.Len() > 0 {
			return Class(c), true
		}
	}
	return 0, false
}

// leave withdraws a cancelled waiter. A credit it was granted but will not
// use is returned and passed on, so cancellation neither loses nor spends one.
func (l *Limiter) leave(w *waiter) {
	if !w.granted {
		l.queues[w.class].Remove(w.elem)
		w.elem = nil
		return
	}
	if w.minute.Equal(l.minute) && l.used > 0 {
		l.used--
		l.classUsed[w.class]--
	}
	l.dispatch(l.now())
}

// wakeAt is the earliest time at which a waiter may be granted without
// being woken by a grant: the next minute, or the end of a pause.
func (l *Limiter) wakeAt() time.Time {
	next := l.minute.Add(time.Minute)
	if l.pausedUntil.After(next) {
		return l.pausedUntil
	}
	return next
}
