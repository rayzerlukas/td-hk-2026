package twelvedata

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/rayzerlukas/td-hk-2026/pkg/twelvedata/tdtest"
)

// testKey stands in for the API key; no log line or error may contain it.
const testKey = "key-7f3a9c-do-not-print"

// recorder is a Handle that keeps what it was given.
type recorder struct {
	mu     sync.Mutex
	events []PriceEvent
}

func (r *recorder) handle(_ context.Context, ev PriceEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

func (r *recorder) all() []PriceEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// withoutArrival returns the events without the time they arrived at, which
// no test can state in advance.
func withoutArrival(events []PriceEvent) []PriceEvent {
	out := slices.Clone(events)
	for i := range out {
		out[i].Received = time.Time{}
	}
	return out
}

// logBuffer collects log output from several goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *logBuffer) logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// newServer returns a fake Twelve Data server that is closed with the test.
func newServer(t *testing.T) *tdtest.Server {
	t.Helper()
	srv := tdtest.NewServer()
	t.Cleanup(srv.Close)
	return srv
}

// testConfig is a configuration with durations short enough for tests.
// Heartbeats and the silence limit are out of the way unless a test sets
// them, so that the messages a test sees are the ones it caused.
func testConfig(srv *tdtest.Server) StreamConfig {
	return StreamConfig{
		URL:            srv.URL(),
		APIKey:         testKey,
		Logger:         slog.New(slog.DiscardHandler),
		HeartbeatEvery: time.Hour,
		SilenceLimit:   time.Hour,
		SettleDelay:    40 * time.Millisecond,
		MinBackoff:     10 * time.Millisecond,
		MaxBackoff:     40 * time.Millisecond,
	}
}

// start runs the stream until the returned stop is called or the test ends,
// and fails the test if Run returns anything but nil. stop returns how long
// Run took to return.
func start(t *testing.T, s *Stream) (stop func() time.Duration) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var (
		once sync.Once
		took time.Duration
	)
	stop = func() time.Duration {
		once.Do(func() {
			began := time.Now()
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run returned %v, want nil", err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("Run did not return within 10s of cancelling its context")
			}
			took = time.Since(began)
		})
		return took
	}
	t.Cleanup(func() { stop() })
	return stop
}

// eventually waits until cond holds and fails the test if it does not within
// a time that only a hung test reaches.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func subscribe(symbols string) string {
	return `{"action":"subscribe","params":{"symbols":"` + symbols + `"}}`
}

func unsubscribe(symbols string) string {
	return `{"action":"unsubscribe","params":{"symbols":"` + symbols + `"}}`
}

const heartbeat = `{"action":"heartbeat"}`

// texts returns the client messages on connection conn (all if conn is 0).
func texts(srv *tdtest.Server, conn int) []string {
	out := []string{}
	for _, m := range srv.Messages() {
		if conn == 0 || m.Conn == conn {
			out = append(out, m.Text)
		}
	}
	return out
}

func wantTexts(t *testing.T, srv *tdtest.Server, conn int, want ...string) {
	t.Helper()
	if got := texts(srv, conn); !slices.Equal(got, want) {
		t.Fatalf("client messages on connection %d:\n got %q\nwant %q", conn, got, want)
	}
}

func push(t *testing.T, srv *tdtest.Server, frame string) {
	t.Helper()
	if err := srv.Push(frame); err != nil {
		t.Fatalf("push %s: %v", frame, err)
	}
}

func pushPrice(t *testing.T, srv *tdtest.Server, symbol string, price float64, unix int64) {
	t.Helper()
	if err := srv.PushPrice(symbol, price, unix); err != nil {
		t.Fatalf("push price: %v", err)
	}
}

func TestStreamConnectsAndSubscribesTheWholeSet(t *testing.T) {
	srv := newServer(t)
	s := NewStream(testConfig(srv))
	// Before Run, unsorted and with a duplicate.
	s.SetSymbols([]string{"EUR/USD", "AAPL", "BTC/USD", "AAPL"})
	if st := s.Status(); st.Connected || st.Wanted != 3 || !st.ConnectedSince.IsZero() {
		t.Fatalf("status before Run = %+v, want not connected and 3 wanted", st)
	}
	began := time.Now()
	start(t, s)

	eventually(t, "the symbols are confirmed", func() bool { return len(s.Status().Subscribed) == 3 })
	wantTexts(t, srv, 0, subscribe("AAPL,BTC/USD,EUR/USD"))

	handshakes := srv.Handshakes()
	if len(handshakes) != 1 || handshakes[0].Key != testKey {
		t.Fatalf("handshakes = %+v, want one with the API key in X-TD-APIKEY", handshakes)
	}
	if strings.Contains(handshakes[0].URL, testKey) || strings.Contains(handshakes[0].URL, "apikey") {
		t.Errorf("handshake URL %q carries the key", handshakes[0].URL)
	}

	st := s.Status()
	if !st.Connected || st.Reconnects != 0 || st.Wanted != 3 || st.ClientMessages != 1 || st.LastError != "" {
		t.Errorf("status = %+v, want connected, no reconnects, 3 wanted, 1 client message, no error", st)
	}
	if st.ConnectedSince.Before(began) || st.ConnectedSince.After(time.Now()) {
		t.Errorf("ConnectedSince = %v, want between %v and now", st.ConnectedSince, began)
	}
	if want := []string{"AAPL", "BTC/USD", "EUR/USD"}; !slices.Equal(st.Subscribed, want) {
		t.Errorf("Subscribed = %v, want %v", st.Subscribed, want)
	}
	if st.Refused == nil || len(st.Refused) != 0 {
		t.Errorf("Refused = %#v, want an empty, non-nil list", st.Refused)
	}
}

func TestStreamDeliversPriceEventsInOrder(t *testing.T) {
	srv := newServer(t)
	rec := &recorder{}
	cfg := testConfig(srv)
	cfg.Handle = rec.handle
	s := NewStream(cfg)
	s.SetSymbols([]string{"AAPL", "XAU/USD"})
	start(t, s)
	eventually(t, "connected", func() bool { return len(s.Status().Subscribed) == 2 })

	frames := []string{
		// The documented price event, extra fields and all.
		`{"event":"price","symbol":"AAPL","currency":"USD","exchange":"NASDAQ","type":"Common Stock","timestamp":1592249566,"price":342.0157,"day_volume":27631112}`,
		// Frames the client has no use for. None of them may end the connection.
		`{"event":"something-new","detail":{"a":1}}`,
		`not json at all`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567`,
		`[1,2,3]`,
		`{"event":"price","timestamp":1592249567,"price":1}`,
		`{"event":"price","symbol":"","timestamp":1592249567,"price":1}`,
		`{"event":"price","symbol":"AAPL","price":1}`,
		`{"event":"price","symbol":"AAPL","timestamp":0,"price":1}`,
		`{"event":"price","symbol":"AAPL","timestamp":-5,"price":1}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567000,"price":1}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567,"price":null}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567,"price":"342.01"}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567,"price":1e999}`,
		`{"event":"price","symbol":"AAPL","timestamp":1592249567,"price":NaN}`,
		`{"event":"heartbeat","status":"ok"}`,
		// The documented bid/ask form, then two ticks in the same second.
		`{"event":"price","symbol":"XAU/USD","currency":"USD","currency_base":"Gold Spot","currency_quote":"US Dollar","type":"Physical Currency","timestamp":1647950462,"price":1925.18,"bid":1925.05,"ask":1925.32}`,
		`{"event":"price","symbol":"AAPL","timestamp":1647950462,"price":0.5}`,
		`{"event":"price","symbol":"AAPL","timestamp":1647950462,"price":-3}`,
	}
	before := time.Now().UTC().Round(0)
	for _, frame := range frames {
		push(t, srv, frame)
	}
	want := []PriceEvent{
		{Symbol: "AAPL", Price: 342.0157, Time: time.Date(2020, 6, 15, 19, 32, 46, 0, time.UTC)},
		{Symbol: "XAU/USD", Price: 1925.18, Time: time.Date(2022, 3, 22, 12, 1, 2, 0, time.UTC)},
		{Symbol: "AAPL", Price: 0.5, Time: time.Date(2022, 3, 22, 12, 1, 2, 0, time.UTC)},
		{Symbol: "AAPL", Price: -3, Time: time.Date(2022, 3, 22, 12, 1, 2, 0, time.UTC)},
	}
	eventually(t, "the last price event is handled", func() bool { return len(rec.all()) >= len(want) })
	got := rec.all()
	if !slices.Equal(withoutArrival(got), want) {
		t.Fatalf("handled events:\n got %v\nwant %v", got, want)
	}
	// Each event carries when it arrived: now, not the minute it is stamped
	// with, and never earlier than the event before it.
	last := before
	for _, ev := range got {
		if ev.Time.Location() != time.UTC || ev.Received.Location() != time.UTC {
			t.Errorf("event times %v and %v are not both in UTC", ev.Time, ev.Received)
		}
		if ev.Received.Before(last) || ev.Received.After(time.Now()) {
			t.Errorf("event received at %v, want between the event before it (%v) and now", ev.Received, last)
		}
		last = ev.Received
	}
	if lastEvent := s.Status().LastEvent; !lastEvent.Equal(last) {
		t.Errorf("status: last event at %v, want the arrival of the last one (%v)", lastEvent, last)
	}

	st := s.Status()
	if !st.Connected || st.Reconnects != 0 || srv.Connections() != 1 {
		t.Errorf("after malformed frames: status = %+v with %d connections, want still the first connection", st, srv.Connections())
	}
	if st.LastEvent.IsZero() || time.Since(st.LastEvent) > time.Minute {
		t.Errorf("LastEvent = %v, want the arrival time of the last price event", st.LastEvent)
	}
	// The last frame the client could not use is the NaN price.
	if !strings.Contains(st.LastNotice, `"price":NaN`) || st.LastNoticeAt.IsZero() {
		t.Errorf("LastNotice = %q at %v, want the frame with the NaN price", st.LastNotice, st.LastNoticeAt)
	}
}

func TestStreamNoticeIsCutAndCarriesNoKey(t *testing.T) {
	srv := newServer(t)
	s := NewStream(testConfig(srv))
	start(t, s)
	// The client sees the handshake finish a moment before the server does.
	eventually(t, "connected", func() bool { return s.Status().Connected && srv.Connections() == 1 })

	push(t, srv, `{"event":"error","message":"key `+testKey+` `+strings.Repeat("x", 4000)+`"}`)
	eventually(t, "the frame is noted", func() bool { return s.Status().LastNotice != "" })
	notice := s.Status().LastNotice
	if strings.Contains(notice, testKey) {
		t.Errorf("LastNotice %q contains the API key", notice)
	}
	if !strings.HasPrefix(notice, "unknown event: ") || len(notice) > 600 {
		t.Errorf("LastNotice (%d bytes) = %q, want the cut frame after \"unknown event: \"", len(notice), notice)
	}
}

func TestStreamSendsHeartbeats(t *testing.T) {
	const every = 40 * time.Millisecond
	srv := newServer(t)
	cfg := testConfig(srv)
	cfg.HeartbeatEvery = every
	s := NewStream(cfg)
	s.SetSymbols([]string{"AAPL"})
	began := time.Now()
	start(t, s)

	const n = 5
	eventually(t, "five heartbeats arrived", func() bool { return len(srv.Messages()) >= 1+n })
	messages := srv.Messages()
	if messages[0].Text != subscribe("AAPL") {
		t.Fatalf("first message = %s, want the subscribe", messages[0].Text)
	}
	for i := 1; i <= n; i++ {
		if messages[i].Text != heartbeat {
			t.Fatalf("message %d = %s, want a heartbeat", i, messages[i].Text)
		}
		// The i-th heartbeat is sent i intervals after the connection, which
		// is after began; arriving can only make it later.
		if after := messages[i].At.Sub(began); after < time.Duration(i)*every {
			t.Errorf("heartbeat %d arrived after %v, want at least %v", i, after, time.Duration(i)*every)
		}
	}
	if after := messages[n].At.Sub(began); after > n*every+2*time.Second {
		t.Errorf("heartbeat %d arrived after %v, want about %v", n, after, n*every)
	}
	eventually(t, "the heartbeats are counted", func() bool { return s.Status().ClientMessages >= 1+n })
	if st := s.Status(); st.LastNotice != "" {
		t.Errorf("LastNotice = %q, want none: heartbeat replies are expected", st.LastNotice)
	}
}

func TestStreamFoldsSymbolChangesIntoOneMessageEach(t *testing.T) {
	srv := newServer(t)
	cfg := testConfig(srv)
	cfg.SettleDelay = 150 * time.Millisecond
	s := NewStream(cfg)
	s.SetSymbols([]string{"A", "B"})
	start(t, s)
	eventually(t, "the first set is confirmed", func() bool { return len(s.Status().Subscribed) == 2 })

	// Five changes within the delay: C and D are added, A and B removed, and
	// E comes and goes.
	s.SetSymbols([]string{"A", "B", "C"})
	s.SetSymbols([]string{"A", "C"})
	s.SetSymbols([]string{"A", "C", "D", "E"})
	s.SetSymbols([]string{"C", "D", "E"})
	s.SetSymbols([]string{"D", "C"})
	changed := time.Now()
	eventually(t, "the changes are sent", func() bool { return len(srv.Messages()) >= 3 })
	if waited := time.Since(changed); waited < cfg.SettleDelay-20*time.Millisecond {
		t.Errorf("changes were sent after %v, want them collected for %v", waited, cfg.SettleDelay)
	}
	eventually(t, "the new set is confirmed", func() bool {
		return slices.Equal(s.Status().Subscribed, []string{"C", "D"})
	})
	want := []string{subscribe("A,B"), subscribe("C,D"), unsubscribe("A,B")}
	wantTexts(t, srv, 0, want...)

	// Added and removed again within the delay: nothing to say.
	s.SetSymbols([]string{"C", "D", "X"})
	s.SetSymbols([]string{"C", "D"})
	// The same set again is no change at all.
	s.SetSymbols([]string{"D", "C"})
	time.Sleep(3 * cfg.SettleDelay)
	wantTexts(t, srv, 0, want...)

	if st := s.Status(); st.ClientMessages != 3 || st.Wanted != 2 {
		t.Errorf("status = %+v, want 3 client messages and 2 wanted", st)
	}
}

func TestStreamSubscribeStatus(t *testing.T) {
	srv := newServer(t)
	srv.Fail("NOPE", "NADA")
	logs := &logBuffer{}
	cfg := testConfig(srv)
	cfg.Logger = logs.logger()
	s := NewStream(cfg)
	s.SetSymbols([]string{"AAPL", "NOPE", "NADA", "BTC/USD"})
	start(t, s)

	statusIs := func(subscribed, refused []string) func() bool {
		return func() bool {
			st := s.Status()
			return slices.Equal(st.Subscribed, subscribed) && slices.Equal(st.Refused, refused)
		}
	}
	eventually(t, "two symbols are confirmed and two refused",
		statusIs([]string{"AAPL", "BTC/USD"}, []string{"NADA", "NOPE"}))

	// The refusal is repeated on every connection but reported once.
	srv.Drop()
	eventually(t, "reconnected", func() bool { return srv.Connections() == 2 })
	eventually(t, "the same answer on the second connection",
		statusIs([]string{"AAPL", "BTC/USD"}, []string{"NADA", "NOPE"}))
	for _, symbol := range []string{"NOPE", "NADA"} {
		if n := strings.Count(logs.String(), "symbol="+symbol); n != 1 {
			t.Errorf("%d warnings for %s, want 1:\n%s", n, symbol, logs.String())
		}
	}
	if !strings.Contains(logs.String(), "level=WARN msg=\"price stream refused a symbol") {
		t.Errorf("the refusal is not logged at warn level:\n%s", logs.String())
	}

	// A later success takes a symbol out of the refused set; elements may be
	// bare strings; "fails": null and a missing list are both no failures.
	push(t, srv, `{"event":"subscribe-status","status":"ok","success":[{"symbol":"NOPE","exchange":"X"}],"fails":null}`)
	eventually(t, "NOPE is confirmed", statusIs([]string{"AAPL", "BTC/USD", "NOPE"}, []string{"NADA"}))
	push(t, srv, `{"event":"subscribe-status","status":"ok","success":["NADA"]}`)
	eventually(t, "NADA is confirmed", statusIs([]string{"AAPL", "BTC/USD", "NADA", "NOPE"}, []string{}))
	push(t, srv, `{"event":"subscribe-status","status":"error","success":[],"fails":["AAPL",{"symbol":"NADA"},{"other":1},7]}`)
	eventually(t, "AAPL and NADA are refused", statusIs([]string{"BTC/USD", "NOPE"}, []string{"AAPL", "NADA"}))
	if st := s.Status(); !strings.HasPrefix(st.LastNotice, "event reports a problem: ") {
		t.Errorf("LastNotice = %q, want the status event that reported an error", st.LastNotice)
	}
	if st := s.Status(); !st.Connected || st.Reconnects != 1 {
		t.Errorf("status = %+v, want still on the second connection", st)
	}
}

func TestStreamHandlesNullFails(t *testing.T) {
	srv := newServer(t)
	srv.NullFails(true)
	s := NewStream(testConfig(srv))
	s.SetSymbols([]string{"AAPL", "BTC/USD"})
	start(t, s)
	eventually(t, "both symbols are confirmed", func() bool { return len(s.Status().Subscribed) == 2 })
	st := s.Status()
	if st.Refused == nil || len(st.Refused) != 0 || st.LastNotice != "" {
		t.Errorf("status = %+v, want nothing refused and nothing noted", st)
	}
}

func TestStreamReconnectsAfterDrop(t *testing.T) {
	srv := newServer(t)
	rec := &recorder{}
	cfg := testConfig(srv)
	cfg.Handle = rec.handle
	s := NewStream(cfg)
	s.SetSymbols([]string{"BTC/USD", "AAPL"})
	start(t, s)
	eventually(t, "connected", func() bool { return len(s.Status().Subscribed) == 2 })
	pushPrice(t, srv, "BTC/USD", 100, 1700000000)
	eventually(t, "the first event is handled", func() bool { return len(rec.all()) == 1 })
	first := s.Status().ConnectedSince

	dropped := time.Now()
	srv.Drop()
	eventually(t, "the full set is subscribed again", func() bool { return len(texts(srv, 2)) >= 1 })
	resubscribed := time.Since(dropped)
	pushPrice(t, srv, "BTC/USD", 101, 1700000001)
	eventually(t, "an event is handled on the new connection", func() bool { return len(rec.all()) == 2 })
	recovered := time.Since(dropped)
	t.Logf("recovery after a dropped connection: resubscribed after %v, next event handled after %v (backoff %v)",
		resubscribed, recovered, cfg.MinBackoff)
	if recovered > 2*time.Second {
		t.Errorf("events flowed again %v after the drop, want under 2s", recovered)
	}

	wantTexts(t, srv, 2, subscribe("AAPL,BTC/USD"))
	eventually(t, "the symbols are confirmed again", func() bool { return len(s.Status().Subscribed) == 2 })
	st := s.Status()
	if !st.Connected || st.Reconnects != 1 || st.ClientMessages != 1 || !st.ConnectedSince.After(first) {
		t.Errorf("status = %+v, want connected anew with 1 reconnect and 1 client message", st)
	}
	if !strings.HasPrefix(st.LastError, "connection lost after ") || !strings.Contains(st.LastError, "1 client messages") {
		t.Errorf("LastError = %q, want why the first connection ended", st.LastError)
	}
	want := []PriceEvent{
		{Symbol: "BTC/USD", Price: 100, Time: time.Unix(1700000000, 0).UTC()},
		{Symbol: "BTC/USD", Price: 101, Time: time.Unix(1700000001, 0).UTC()},
	}
	if got := rec.all(); !slices.Equal(withoutArrival(got), want) {
		t.Errorf("handled events = %v, want %v", got, want)
	}
}

// The arrival time is the wall clock, but it never goes back: a clock that
// is set back must not put a later price before an earlier one.
func TestStreamArrivalTimeNeverGoesBack(t *testing.T) {
	s := NewStream(StreamConfig{})
	first := s.received()
	if first.Location() != time.UTC || time.Since(first) > time.Minute || time.Since(first) < 0 {
		t.Fatalf("arrival time %v, want now, in UTC", first)
	}
	// As if the clock had been an hour ahead when the last frame came.
	ahead := first.Add(time.Hour)
	s.lastReceived = ahead
	for range 3 {
		if got := s.received(); !got.Equal(ahead) {
			t.Fatalf("arrival time after the clock went back = %v, want it held at %v", got, ahead)
		}
	}
}

// OnConnect runs on every connection, the first and each one after a
// reconnect, before anything is subscribed on it: no price event of the
// connection can be handled before it has returned.
func TestStreamOnConnectRunsBeforeSubscribing(t *testing.T) {
	srv := newServer(t)
	rec := &recorder{}
	cfg := testConfig(srv)
	cfg.Handle = rec.handle
	var (
		mu sync.Mutex
		// What the server had been sent, and what had been handled, each
		// time OnConnect ran.
		messages, handled []int
	)
	cfg.OnConnect = func(context.Context) {
		mu.Lock()
		defer mu.Unlock()
		messages = append(messages, len(srv.Messages()))
		handled = append(handled, len(rec.all()))
	}
	s := NewStream(cfg)
	s.SetSymbols([]string{"BTC/USD"})
	start(t, s)
	eventually(t, "subscribed", func() bool { return len(s.Status().Subscribed) == 1 })
	pushPrice(t, srv, "BTC/USD", 100, 1700000000)
	eventually(t, "the first event is handled", func() bool { return len(rec.all()) == 1 })

	srv.Drop()
	eventually(t, "subscribed again", func() bool { return len(texts(srv, 2)) == 1 })
	pushPrice(t, srv, "BTC/USD", 101, 1700000060)
	eventually(t, "an event is handled on the new connection", func() bool { return len(rec.all()) == 2 })

	mu.Lock()
	defer mu.Unlock()
	// One subscribe per connection: none sent when the first OnConnect ran,
	// only the first connection's when the second ran.
	if !slices.Equal(messages, []int{0, 1}) || !slices.Equal(handled, []int{0, 1}) {
		t.Errorf("when OnConnect ran, %v client messages had been sent and %v events handled; want [0 1] and [0 1]",
			messages, handled)
	}
}

func TestStreamReconnectsAfterSilence(t *testing.T) {
	srv := newServer(t)
	rec := &recorder{}
	cfg := testConfig(srv)
	cfg.Handle = rec.handle
	cfg.HeartbeatEvery = 30 * time.Millisecond
	cfg.SilenceLimit = 200 * time.Millisecond
	s := NewStream(cfg)
	s.SetSymbols([]string{"BTC/USD"})
	start(t, s)
	eventually(t, "connected", func() bool { return len(s.Status().Subscribed) == 1 })

	// With no price at all, the heartbeat replies keep the connection.
	time.Sleep(3 * cfg.SilenceLimit)
	if st := s.Status(); !st.Connected || st.Reconnects != 0 || srv.Connections() != 1 {
		t.Fatalf("status after a quiet period = %+v with %d connections, want the first connection kept", st, srv.Connections())
	}

	silenced := time.Now()
	srv.Silence(true)
	eventually(t, "the client reconnects", func() bool { return srv.Connections() >= 2 })
	reconnected := time.Since(silenced)
	srv.Silence(false)
	t.Logf("recovery after the server went silent: reconnected after %v (silence limit %v)", reconnected, cfg.SilenceLimit)
	// The last frame arrived at most one heartbeat before the silence began.
	if reconnected < cfg.SilenceLimit-2*cfg.HeartbeatEvery {
		t.Errorf("reconnected %v after the silence began, want not before the limit of %v", reconnected, cfg.SilenceLimit)
	}
	if reconnected > 2*time.Second {
		t.Errorf("reconnected %v after the silence began, want under 2s", reconnected)
	}

	eventually(t, "events flow again", func() bool {
		_ = srv.PushPrice("BTC/USD", 7, 1700000000)
		return len(rec.all()) > 0
	})
	st := s.Status()
	if st.Reconnects < 1 || !strings.Contains(st.LastError, "no frame from the server for 200ms") {
		t.Errorf("status = %+v, want a reconnect because of the silence", st)
	}
}

func TestStreamRetriesARefusedHandshake(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusBadRequest} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			srv := newServer(t)
			srv.Refuse(status)
			logs := &logBuffer{}
			cfg := testConfig(srv)
			cfg.Logger = logs.logger()
			cfg.MinBackoff = 20 * time.Millisecond
			cfg.MaxBackoff = 80 * time.Millisecond
			s := NewStream(cfg)
			s.SetSymbols([]string{"AAPL"})
			began := time.Now()
			start(t, s)

			const attempts = 6
			eventually(t, "six handshakes were refused", func() bool { return len(srv.Handshakes()) >= attempts })
			// The waits before attempts 2 to 6 are 20, 40, 80, 80 and 80 ms.
			var earliest time.Duration
			for i, wait := range []time.Duration{0, 20, 40, 80, 80, 80} {
				earliest += wait * time.Millisecond
				if after := srv.Handshakes()[i].At.Sub(began); after < earliest {
					t.Errorf("attempt %d came after %v, want not before %v", i+1, after, earliest)
				}
			}
			if after := srv.Handshakes()[attempts-1].At.Sub(began); after > earliest+3*time.Second {
				t.Errorf("attempt %d came after %v, want the backoff capped at %v", attempts, after, cfg.MaxBackoff)
			}

			st := s.Status()
			if st.Connected || st.Reconnects != 0 || !st.ConnectedSince.IsZero() || st.ClientMessages != 0 {
				t.Errorf("status = %+v, want not connected", st)
			}
			if !strings.Contains(st.LastError, fmt.Sprintf("HTTP %d", status)) || !strings.Contains(st.LastError, "is not allowed") {
				t.Errorf("LastError = %q, want the HTTP status and the server's answer", st.LastError)
			}
			if strings.Contains(st.LastError, testKey) {
				t.Errorf("LastError %q contains the API key", st.LastError)
			}

			srv.Refuse(0)
			eventually(t, "connected once the server accepts", func() bool { return len(s.Status().Subscribed) == 1 })
			if st := s.Status(); !st.Connected || st.Reconnects != 0 {
				t.Errorf("status = %+v, want connected for the first time", st)
			}
			wantTexts(t, srv, 0, subscribe("AAPL"))
			if strings.Contains(logs.String(), testKey) {
				t.Errorf("the log contains the API key:\n%s", logs.String())
			}
			if !strings.Contains(logs.String(), "price stream is down") {
				t.Errorf("the refused handshakes are not logged:\n%s", logs.String())
			}
		})
	}
}

func TestStreamSlowHandlerLosesNothing(t *testing.T) {
	const n = 1000
	srv := newServer(t)
	var (
		mu  sync.Mutex
		got []float64
	)
	cfg := testConfig(srv)
	cfg.Handle = func(_ context.Context, ev PriceEvent) {
		if int(ev.Price)%50 == 0 {
			time.Sleep(2 * time.Millisecond)
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, ev.Price)
	}
	s := NewStream(cfg)
	s.SetSymbols([]string{"BTC/USD"})
	start(t, s)
	eventually(t, "connected", func() bool { return len(s.Status().Subscribed) == 1 })

	for i := range n {
		pushPrice(t, srv, "BTC/USD", float64(i), 1700000000+int64(i))
	}
	eventually(t, "every event is handled", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) >= n
	})
	mu.Lock()
	defer mu.Unlock()
	if len(got) != n {
		t.Fatalf("%d events handled, want %d", len(got), n)
	}
	for i, price := range got {
		if price != float64(i) {
			t.Fatalf("event %d has price %v: events were lost or reordered", i, price)
		}
	}
	if srv.Connections() != 1 {
		t.Errorf("%d connections, want the slow handler to keep the first", srv.Connections())
	}
}

// settledGoroutines returns the number of goroutines once it has stopped
// changing, so that what an earlier test is still winding down is not
// counted.
func settledGoroutines() int {
	http.DefaultClient.CloseIdleConnections()
	n := runtime.NumGoroutine()
	for stable := 0; stable < 5; {
		time.Sleep(10 * time.Millisecond)
		if now := runtime.NumGoroutine(); now == n {
			stable++
		} else {
			n, stable = now, 0
		}
	}
	return n
}

// wantNoNewGoroutines fails the test if more goroutines than before are
// still running a few seconds from now.
func wantNoNewGoroutines(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		// A refused handshake leaves an idle HTTP connection behind, which
		// belongs to the HTTP client, not to the stream.
		http.DefaultClient.CloseIdleConnections()
		if runtime.NumGoroutine() <= before {
			return
		}
		if time.Now().After(deadline) {
			stacks := make([]byte, 1<<20)
			stacks = stacks[:runtime.Stack(stacks, true)]
			t.Fatalf("%d goroutines, %d before the stream ran:\n%s", runtime.NumGoroutine(), before, stacks)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStreamStopsWithoutLeavingGoroutines(t *testing.T) {
	tests := []struct {
		name string
		// prepare sets the server up and returns the condition that says
		// the stream is where the test wants to stop it.
		prepare func(srv *tdtest.Server, s *Stream) (what string, reached func() bool)
		// wantClose is the close status the server must have seen, 0 for none.
		wantClose websocket.StatusCode
	}{
		{
			name: "during connect",
			prepare: func(srv *tdtest.Server, _ *Stream) (string, func() bool) {
				srv.Hang(true)
				return "the handshake is hanging", func() bool { return len(srv.Handshakes()) == 1 }
			},
		},
		{
			name: "during read",
			prepare: func(_ *tdtest.Server, s *Stream) (string, func() bool) {
				return "subscribed", func() bool { return len(s.Status().Subscribed) == 1 }
			},
			wantClose: websocket.StatusNormalClosure,
		},
		{
			name: "during read from a silent server",
			prepare: func(srv *tdtest.Server, s *Stream) (string, func() bool) {
				srv.Silence(true)
				return "the subscribe is sent", func() bool { return len(srv.Messages()) == 1 && s.Status().Connected }
			},
			wantClose: websocket.StatusNormalClosure,
		},
		{
			name: "during backoff",
			prepare: func(srv *tdtest.Server, s *Stream) (string, func() bool) {
				srv.Refuse(http.StatusUnauthorized)
				return "the first handshake was refused", func() bool { return s.Status().LastError != "" }
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := newServer(t)
			before := settledGoroutines()

			cfg := testConfig(srv)
			// Long enough that the stream is certainly still waiting when
			// it is stopped.
			cfg.MinBackoff, cfg.MaxBackoff = time.Hour, time.Hour
			s := NewStream(cfg)
			s.SetSymbols([]string{"AAPL"})
			what, reached := tt.prepare(srv, s)
			stop := start(t, s)
			eventually(t, what, reached)

			if took := stop(); took > time.Second {
				t.Errorf("Run returned %v after its context was cancelled, want promptly", took)
			}
			if st := s.Status(); st.Connected || strings.Contains(st.LastError, "connection lost") {
				t.Errorf("status after Run returned = %+v, want not connected and no lost connection", st)
			}
			if tt.wantClose != 0 {
				eventually(t, "the server sees the connection end", func() bool { return len(srv.Closes()) == 1 })
				if got := srv.Closes()[0]; got != tt.wantClose {
					t.Errorf("the server saw close status %v, want %v", got, tt.wantClose)
				}
			}
			wantNoNewGoroutines(t, before)
		})
	}
}

func TestStreamWithoutSymbolsSendsNoSubscribe(t *testing.T) {
	srv := newServer(t)
	cfg := testConfig(srv)
	cfg.HeartbeatEvery = 20 * time.Millisecond
	s := NewStream(cfg)
	start(t, s)

	eventually(t, "two heartbeats arrived", func() bool { return len(srv.Messages()) >= 2 })
	for i, text := range texts(srv, 0) {
		if text != heartbeat {
			t.Fatalf("message %d = %s, want only heartbeats while nothing is wanted", i, text)
		}
	}

	withoutHeartbeats := func() []string {
		return slices.DeleteFunc(texts(srv, 0), func(text string) bool { return text == heartbeat })
	}
	s.SetSymbols([]string{"AAPL"})
	eventually(t, "the first symbol is subscribed", func() bool { return len(withoutHeartbeats()) == 1 })
	s.SetSymbols(nil)
	eventually(t, "the symbol is unsubscribed", func() bool { return len(withoutHeartbeats()) == 2 })
	if got, want := withoutHeartbeats(), []string{subscribe("AAPL"), unsubscribe("AAPL")}; !slices.Equal(got, want) {
		t.Errorf("messages besides heartbeats = %q, want %q", got, want)
	}
	if st := s.Status(); st.Wanted != 0 || len(st.Subscribed) != 0 {
		t.Errorf("status = %+v, want nothing wanted or subscribed", st)
	}
}

func TestSymbolMessages(t *testing.T) {
	tests := []struct {
		name    string
		symbols []string
		limit   int
		want    []string
	}{
		{"no symbols, no message", nil, 10, nil},
		{"one message when it fits", []string{"AAA", "BBB", "CCC"}, 11, []string{"AAA,BBB,CCC"}},
		{"split at the limit", []string{"AAA", "BBB", "CCC"}, 10, []string{"AAA,BBB", "CCC"}},
		{"a symbol over the limit goes alone", []string{"AAA", "DDDDDDDDDDDD", "BBB", "CCC"}, 7,
			[]string{"AAA", "DDDDDDDDDDDD", "BBB,CCC"}},
		{"characters JSON escapes", []string{`A"B`, `C\D`}, 100, []string{`A"B,C\D`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, message := range symbolMessages("subscribe", tt.symbols, tt.limit) {
				var decoded clientMessage
				if err := json.Unmarshal(message, &decoded); err != nil {
					t.Fatalf("message %s is not JSON: %v", message, err)
				}
				if decoded.Action != "subscribe" {
					t.Errorf("action = %q, want subscribe", decoded.Action)
				}
				got = append(got, decoded.Params.Symbols)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("symbol lists = %q, want %q", got, tt.want)
			}
		})
	}
}

// A wanted set too large for one message is split, and the replies, far
// beyond the WebSocket library's default frame limit, are still read.
func TestStreamSubscribesAVeryLargeSet(t *testing.T) {
	// 12,000 symbols of 100 bytes are 1.2 MB, more than one message holds.
	const n = 12_000
	symbols := make([]string, n)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("SYM%07d/%s", i, strings.Repeat("X", 89))
	}
	srv := newServer(t)
	s := NewStream(testConfig(srv))
	s.SetSymbols(symbols)
	start(t, s)

	eventually(t, "every symbol is confirmed", func() bool { return len(s.Status().Subscribed) == n })
	messages := srv.Messages()
	if len(messages) != 2 {
		t.Fatalf("%d client messages, want the set split into 2", len(messages))
	}
	var sent []string
	for i, m := range messages {
		if len(m.Text) > 1<<20 {
			t.Errorf("message %d is %d bytes, want at most 1 MB", i, len(m.Text))
		}
		var decoded clientMessage
		if err := json.Unmarshal([]byte(m.Text), &decoded); err != nil || decoded.Action != "subscribe" {
			t.Fatalf("message %d is not a subscribe message: %v", i, err)
		}
		sent = append(sent, strings.Split(decoded.Params.Symbols, ",")...)
	}
	if !slices.Equal(sent, symbols) {
		t.Errorf("the messages carry %d symbols, want exactly the %d wanted, in order", len(sent), n)
	}
	if st := s.Status(); !st.Connected || st.Reconnects != 0 {
		t.Errorf("status: connected %t, %d reconnects; want the first connection kept", st.Connected, st.Reconnects)
	}
}
