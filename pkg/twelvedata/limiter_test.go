package twelvedata

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// minute0 is the start of the first minute of every fake-clock test.
var minute0 = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

func newTestLimiter(perMinute int, guaranteed map[Class]int) (*Limiter, *tdtest.Clock) {
	clock := tdtest.NewClock(minute0)
	l := NewLimiter(LimiterConfig{PerMinute: perMinute, Guaranteed: guaranteed, Now: clock.Now, After: clock.After})
	return l, clock
}

func totalWaiting(l *Limiter) int {
	n := 0
	for _, w := range l.Stats().Waiting {
		n += w
	}
	return n
}

// grantLog runs Acquire calls in goroutines and records who got a credit.
type grantLog struct {
	t       *testing.T
	l       *Limiter
	ctx     context.Context // ends with the test, releasing whoever still waits
	mu      sync.Mutex
	granted []string
	failed  map[string]error
	wg      sync.WaitGroup
}

func newGrantLog(t *testing.T, l *Limiter) *grantLog {
	ctx, cancel := context.WithCancel(context.Background())
	g := &grantLog{t: t, l: l, ctx: ctx, failed: map[string]error{}}
	t.Cleanup(func() {
		cancel()
		g.wg.Wait()
	})
	return g
}

// wait starts an Acquire that is expected to queue, and returns once it has,
// so that the queue order is the order of the calls.
func (g *grantLog) wait(class Class, label string) {
	g.t.Helper()
	g.waitCtx(g.ctx, class, label)
}

// waitCtx is wait with a context derived from g.ctx.
func (g *grantLog) waitCtx(ctx context.Context, class Class, label string) {
	g.t.Helper()
	before := totalWaiting(g.l)
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		_, err := g.l.Acquire(ctx, class)
		g.mu.Lock()
		defer g.mu.Unlock()
		if err != nil {
			g.failed[label] = err
			return
		}
		g.granted = append(g.granted, label)
	}()
	eventually(g.t, label+" is queued", func() bool { return totalWaiting(g.l) == before+1 })
}

func (g *grantLog) grants() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.granted)
}

func (g *grantLog) failure(label string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failed[label]
}

// settle gives woken goroutines time to act, for checks that nothing happened.
func settle() {
	time.Sleep(30 * time.Millisecond)
}

func mustAcquire(t *testing.T, l *Limiter, class Class, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i := range n {
		if _, err := l.Acquire(ctx, class); err != nil {
			t.Fatalf("Acquire %d of %d: %v", i+1, n, err)
		}
	}
}

func TestLimiterGrantsPerMinuteThenWaitsForTheBoundary(t *testing.T) {
	l, clock := newTestLimiter(5, nil)
	mustAcquire(t, l, Interactive, 5)
	if s := l.Stats(); s.Used != 5 {
		t.Fatalf("Used = %d, want 5", s.Used)
	}

	g := newGrantLog(t, l)
	g.wait(Interactive, "sixth")
	clock.Set(minute0.Add(time.Minute - time.Millisecond))
	settle()
	if got := g.grants(); len(got) != 0 {
		t.Fatalf("granted %v before the minute ended", got)
	}

	clock.Set(minute0.Add(time.Minute))
	eventually(t, "the sixth request is granted at the boundary", func() bool { return len(g.grants()) == 1 })
	if s := l.Stats(); s.Used != 1 {
		t.Errorf("Used in the new minute = %d, want 1", s.Used)
	}
}

func TestLimiterOnlyInteractiveDemandGetsTheWholeMinute(t *testing.T) {
	l, clock := newTestLimiter(10, DefaultLimiterConfig(10).Guaranteed)
	mustAcquire(t, l, Interactive, 10)

	g := newGrantLog(t, l)
	for i := range 11 {
		g.wait(Interactive, fmt.Sprintf("i%d", i))
	}
	clock.Advance(time.Minute)
	eventually(t, "ten grants", func() bool { return len(g.grants()) == 10 })
	settle()
	if got := g.grants(); len(got) != 10 {
		t.Errorf("granted %d in one minute, want 10", len(got))
	}
}

func TestLimiterPriorityAndGuaranteedShares(t *testing.T) {
	l, clock := newTestLimiter(10, map[Class]int{Interactive: 5, Warmup: 2, Background: 1})
	mustAcquire(t, l, Interactive, 10)

	g := newGrantLog(t, l)
	// Background and warm-up queue first: arrival order must not beat priority.
	for i := range 3 {
		g.wait(Background, fmt.Sprintf("b%d", i))
	}
	for i := range 4 {
		g.wait(Warmup, fmt.Sprintf("w%d", i))
	}
	for i := range 12 {
		g.wait(Interactive, fmt.Sprintf("i%02d", i))
	}

	clock.Advance(time.Minute)
	eventually(t, "the minute's ten grants", func() bool { return len(g.grants()) == 10 })
	settle()
	got := g.grants()
	slices.Sort(got)
	// Interactive takes its 5, warm-up and background their shares, and the
	// two left over go to the highest class still waiting, oldest first.
	want := []string{"b0", "i00", "i01", "i02", "i03", "i04", "i05", "i06", "w0", "w1"}
	if !slices.Equal(got, want) {
		t.Fatalf("first minute granted %v, want %v", got, want)
	}

	clock.Advance(time.Minute)
	eventually(t, "the rest", func() bool { return len(g.grants()) == 19 })
	if s := l.Stats(); s.Used != 9 {
		t.Errorf("second minute Used = %d, want 9", s.Used)
	}
}

func TestLimiterFIFOWithinAClass(t *testing.T) {
	l, clock := newTestLimiter(1, nil)
	mustAcquire(t, l, Warmup, 1)
	g := newGrantLog(t, l)
	for i := range 4 {
		g.wait(Warmup, fmt.Sprintf("w%d", i))
	}
	for minute := range 4 {
		eventually(t, "every waiter waits for the next minute", func() bool { return clock.Waiting() == 4-minute })
		clock.Advance(time.Minute)
		eventually(t, "one more grant", func() bool { return len(g.grants()) == minute+1 })
	}
	if got, want := g.grants(), []string{"w0", "w1", "w2", "w3"}; !slices.Equal(got, want) {
		t.Errorf("grant order = %v, want %v", got, want)
	}
}

func TestLimiterObserve(t *testing.T) {
	t.Run("raises the count and never lowers it", func(t *testing.T) {
		l, _ := newTestLimiter(10, nil)
		mustAcquire(t, l, Interactive, 2)
		l.Observe(7, 3) // another process spent five
		if s := l.Stats(); s.Used != 7 {
			t.Fatalf("Used after Observe(7) = %d, want 7", s.Used)
		}
		l.Observe(4, 6) // an older response
		if s := l.Stats(); s.Used != 7 {
			t.Fatalf("Used after Observe(4) = %d, want 7", s.Used)
		}
		mustAcquire(t, l, Interactive, 3)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if _, err := l.Acquire(ctx, Interactive); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Acquire over the corrected budget = %v, want to wait", err)
		}
	})

	t.Run("nothing left pauses until the next minute plus one second", func(t *testing.T) {
		l, clock := newTestLimiter(10, nil)
		clock.Set(minute0.Add(20 * time.Second))
		l.Observe(1, 0)
		wantPause(t, l, clock)
	})
}

func TestLimiterExhaustedPausesUntilNextMinutePlusOneSecond(t *testing.T) {
	l, clock := newTestLimiter(10, nil)
	mustAcquire(t, l, Interactive, 1)
	clock.Set(minute0.Add(30 * time.Second))
	l.Exhausted()
	wantPause(t, l, clock)
}

// wantPause checks that l grants nothing until minute0 + 1m1s and then resumes.
func wantPause(t *testing.T, l *Limiter, clock *tdtest.Clock) {
	t.Helper()
	resume := minute0.Add(time.Minute + time.Second)
	if s := l.Stats(); !s.PausedUntil.Equal(resume) {
		t.Fatalf("PausedUntil = %v, want %v", s.PausedUntil, resume)
	}
	g := newGrantLog(t, l)
	g.wait(Interactive, "a")
	g.wait(Background, "b")

	clock.Set(minute0.Add(time.Minute))
	settle()
	if got := g.grants(); len(got) != 0 {
		t.Fatalf("granted %v at the minute boundary, inside the pause", got)
	}
	clock.Set(resume.Add(-time.Millisecond))
	settle()
	if got := g.grants(); len(got) != 0 {
		t.Fatalf("granted %v just before the pause ended", got)
	}
	clock.Set(resume)
	eventually(t, "grants resume", func() bool { return len(g.grants()) == 2 })
	if s := l.Stats(); !s.PausedUntil.IsZero() {
		t.Errorf("PausedUntil after the pause = %v, want zero", s.PausedUntil)
	}
}

func TestLimiterCancelledWaiterTakesNoCredit(t *testing.T) {
	l, clock := newTestLimiter(2, nil)
	mustAcquire(t, l, Interactive, 2)

	g := newGrantLog(t, l)
	ctx, cancel := context.WithCancel(g.ctx)
	g.waitCtx(ctx, Interactive, "cancelled")
	g.wait(Interactive, "kept")
	cancel()
	eventually(t, "the cancelled waiter returns", func() bool { return g.failure("cancelled") != nil })
	if err := g.failure("cancelled"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled waiter got %v, want context.Canceled", err)
	}
	if s := l.Stats(); s.Waiting[Interactive] != 1 {
		t.Errorf("waiting after cancel = %d, want 1", s.Waiting[Interactive])
	}

	clock.Advance(time.Minute)
	eventually(t, "the kept waiter is granted", func() bool { return len(g.grants()) == 1 })
	if s := l.Stats(); s.Used != 1 {
		t.Errorf("Used = %d, want 1: the cancelled waiter must not have spent a credit", s.Used)
	}
	// The minute still has exactly one credit for anyone else.
	mustAcquire(t, l, Background, 1)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if _, err := l.Acquire(ctx2, Interactive); err == nil {
		t.Error("a third credit was granted in a minute of two")
	}
}

func TestLimiterRejectsUnknownClass(t *testing.T) {
	l, _ := newTestLimiter(10, nil)
	if _, err := l.Acquire(context.Background(), Class(7)); err == nil {
		t.Error("Acquire with an unknown class succeeded")
	}
}

// TestLimiterStress runs hundreds of goroutines of every class over many fake
// minutes, cancelling some of them while the clock moves. No minute may grant
// more than PerMinute, the limiter's count must equal the credits callers
// actually received, and every request that was not cancelled is served.
func TestLimiterStress(t *testing.T) {
	const (
		perMinute = 50
		callers   = 600
	)
	l, clock := newTestLimiter(perMinute, DefaultLimiterConfig(perMinute).Guaranteed)
	rng := rand.New(rand.NewPCG(1, 2))

	var (
		mu       sync.Mutex
		byMinute = map[time.Time]int{}
		served   = map[int]bool{}
		finished int
		wg       sync.WaitGroup
	)
	cancels := map[int]context.CancelFunc{}
	for i := range callers {
		ctx, cancel := context.WithCancel(context.Background())
		if i%5 == 0 {
			cancels[i] = cancel
		} else {
			defer cancel()
		}
		class := Class(rng.IntN(numClasses))
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := l.Acquire(ctx, class)
			mu.Lock()
			defer mu.Unlock()
			finished++
			if err == nil {
				// The clock only moves while every live caller is queued,
				// so the minute read here is the minute of the grant.
				byMinute[clock.Now().Truncate(time.Minute)]++
				served[i] = true
			}
		}()
	}

	quiet := func() bool {
		mu.Lock()
		f := finished
		mu.Unlock()
		return f+totalWaiting(l) == callers
	}
	for minute := 0; ; minute++ {
		eventually(t, "every caller is served or queued", quiet)
		mu.Lock()
		got := byMinute[clock.Now().Truncate(time.Minute)]
		done := finished == callers
		mu.Unlock()
		if used := l.Stats().Used; used != got {
			t.Fatalf("minute %d: limiter counts %d, callers received %d", minute, used, got)
		}
		if done {
			break
		}
		if minute > callers/perMinute+5 {
			t.Fatal("callers still waiting long after the budget should have served them")
		}
		// Cancel a few while the minute turns, so cancellation races grants.
		var victims []context.CancelFunc
		for i, cancel := range cancels {
			if rng.IntN(4) == 0 {
				victims = append(victims, cancel)
				delete(cancels, i)
			}
		}
		var turn sync.WaitGroup
		turn.Add(1)
		go func() {
			defer turn.Done()
			for _, cancel := range victims {
				cancel()
			}
		}()
		clock.Advance(time.Minute)
		turn.Wait()
	}
	wg.Wait()

	// Four in five callers are never cancelled; serving them takes this many minutes.
	if minMinutes := callers * 4 / 5 / perMinute; len(byMinute) < minMinutes {
		t.Errorf("grants spread over %d minutes, want at least %d", len(byMinute), minMinutes)
	}
	for m, n := range byMinute {
		if n > perMinute {
			t.Errorf("minute %v granted %d, limit %d", m, n, perMinute)
		}
	}
	for i := range callers {
		if _, cancellable := cancels[i]; i%5 != 0 || cancellable {
			// Never cancelled: must have been served.
			if !served[i] {
				t.Errorf("caller %d was never served", i)
			}
		}
	}
	for _, cancel := range cancels {
		cancel()
	}
}
