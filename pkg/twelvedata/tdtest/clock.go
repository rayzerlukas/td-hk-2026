package tdtest

import (
	"sync"
	"time"
)

// Clock is a fake clock for the credit limiter and the REST client: time
// stands still until the test moves it, and timers fire only then, so a test
// can walk through several minutes in milliseconds.
type Clock struct {
	mu     sync.Mutex
	now    time.Time
	timers []timer
}

type timer struct {
	at time.Time
	ch chan time.Time
}

// NewClock returns a clock that reads t until it is moved.
func NewClock(t time.Time) *Clock {
	return &Clock{now: t}
}

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// After is time.After on this clock: the channel receives once the clock
// has been moved to d after now. A d of zero or less fires at once.
func (c *Clock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Buffered, so that firing never blocks on a receiver that has gone.
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.timers = append(c.timers, timer{at: c.now.Add(d), ch: ch})
	return ch
}

// Waiting returns the number of timers that have not fired yet. A test that
// moves the clock while a goroutine is between reading it and calling After
// leaves that goroutine a whole step behind, so it waits for the timers first.
func (c *Clock) Waiting() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

// Advance moves the clock forward by d and fires every timer that is due.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	t := c.now.Add(d)
	c.mu.Unlock()
	c.Set(t)
}

// Set moves the clock to t and fires every timer that is due. Moving it
// backwards fires nothing.
func (c *Clock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
	pending := c.timers[:0]
	for _, tm := range c.timers {
		if tm.at.After(t) {
			pending = append(pending, tm)
			continue
		}
		tm.ch <- t
	}
	c.timers = pending
}
