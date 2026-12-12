package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// DefaultStreamURL is the real-time price endpoint of Twelve Data.
const DefaultStreamURL = "wss://ws.twelvedata.com/v1/quotes/price"

const (
	// maxReadBytes bounds one server frame. The reply to a subscribe message
	// lists every symbol with its exchange, country and type, which makes it
	// some ten times as large as the message it answers, and that message
	// can be close to 1 MB.
	maxReadBytes = 32 << 20

	// maxSymbolBytes bounds the symbol list of one client message. The server
	// accepts messages of up to 1 MB; this leaves room for the rest of the
	// message and for JSON escaping.
	maxSymbolBytes = 900 << 10

	// maxTimestamp is the first unix time (in seconds) that is not accepted
	// from a price event: the year 2255. Alerts store times as nanoseconds,
	// which end in 2262, and a timestamp in milliseconds would land far
	// beyond that.
	maxTimestamp = 9_000_000_000

	dialTimeout  = 10 * time.Second
	writeTimeout = 5 * time.Second

	// closeGrace is how long shutdown waits for the server to answer the
	// close frame before the connection is cut.
	closeGrace = time.Second

	// stableAfter is how long a connection must have lasted for the next
	// reconnect to start again at the shortest backoff. A server that accepts
	// and drops us right away is backed off from like one that refuses.
	stableAfter = 10 * time.Second

	// maxNoticeBytes bounds the server frame kept for the status endpoint.
	maxNoticeBytes = 512
)

var heartbeatMessage = []byte(`{"action":"heartbeat"}`)

// PriceEvent is one price tick from the stream.
type PriceEvent struct {
	Symbol string
	Price  float64
	// Time is the event's unix-seconds timestamp, in UTC. The stream stamps
	// a price with the minute it belongs to, not with the moment of the price.
	Time time.Time
	// Received is when the client read the event, in UTC: the moment of the
	// price as far as anyone downstream can know it. It never goes back from
	// one event to the next, also when the system clock is set back.
	Received time.Time
}

// StreamConfig configures a Stream. Zero durations take the defaults in the comments.
type StreamConfig struct {
	URL    string // default DefaultStreamURL
	APIKey string
	Logger *slog.Logger // default slog.Default()
	// Handle receives every price event, in arrival order, on the reader goroutine.
	// The client reads the next frame only after Handle returns: a slow handler is
	// backpressure onto the connection, never a dropped tick.
	Handle func(ctx context.Context, ev PriceEvent)
	// OnConnect, if set, is called each time a connection is up, before the
	// symbols are subscribed on it: when it returns no price event of the new
	// connection has been handled yet, and every event that follows was
	// preceded by it. It runs on the connection's writing goroutine, so it
	// should return quickly.
	OnConnect      func(ctx context.Context)
	HeartbeatEvery time.Duration // 10s
	SilenceLimit   time.Duration // 30s: reconnect when nothing at all arrived for this long
	SettleDelay    time.Duration // 1s: how long subscription changes are collected before one message is sent
	MinBackoff     time.Duration // 500ms
	MaxBackoff     time.Duration // 5s
}

// StreamStatus is a snapshot of a Stream for the status endpoint.
type StreamStatus struct {
	Connected      bool
	ConnectedSince time.Time // zero when not connected
	Reconnects     int       // successful connects after the first
	LastEvent      time.Time // arrival time of the last price event; zero if none
	Wanted         int       // size of the wanted set
	Subscribed     []string  // confirmed by the server on this connection; sorted, never nil
	Refused        []string  // rejected by the server on this connection; sorted, never nil
	ClientMessages int       // messages sent on the current connection, heartbeats included
	// LastError is why the stream was last down, "" if it never was. It stays
	// after a successful reconnect, so that a connection that keeps dropping
	// can be told from one that never dropped.
	LastError string
	// LastNotice is the last server frame the client could not use: one it
	// could not read, a malformed price event, an unknown event or a status
	// other than "ok". It is cut to a few hundred bytes and "" if there was
	// none.
	LastNotice   string
	LastNoticeAt time.Time // arrival time of LastNotice; zero if none
}

// Stream is the client of the Twelve Data price WebSocket: one connection that
// is kept alive, subscribed to a set of symbols that can change at any time.
type Stream struct {
	cfg StreamConfig
	log *slog.Logger

	// changed holds a token while the wanted set may differ from what the
	// connection has been told. One token stands for any number of changes.
	changed chan struct{}

	mu             sync.Mutex
	wanted         map[string]struct{}
	connected      bool
	connectedSince time.Time
	connects       int
	lastEvent      time.Time
	subscribed     map[string]struct{}
	refused        map[string]struct{}
	// warned holds the wanted symbols whose refusal has been logged. It
	// outlives the connection, so that a symbol the server refuses on every
	// reconnect is reported once.
	warned         map[string]struct{}
	clientMessages int
	lastError      string
	lastNotice     string
	lastNoticeAt   time.Time

	// lastReceived is the arrival time given to the last frame. Only the
	// reader of the current connection touches it, and connections do not
	// overlap.
	lastReceived time.Time
}

// NewStream returns a Stream that wants no symbols yet. Nothing is dialled
// before Run.
func NewStream(cfg StreamConfig) *Stream {
	if cfg.URL == "" {
		cfg.URL = DefaultStreamURL
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Handle == nil {
		cfg.Handle = func(context.Context, PriceEvent) {}
	}
	setDefault := func(d *time.Duration, value time.Duration) {
		if *d <= 0 {
			*d = value
		}
	}
	setDefault(&cfg.HeartbeatEvery, 10*time.Second)
	setDefault(&cfg.SilenceLimit, 30*time.Second)
	setDefault(&cfg.SettleDelay, time.Second)
	setDefault(&cfg.MinBackoff, 500*time.Millisecond)
	setDefault(&cfg.MaxBackoff, 5*time.Second)
	return &Stream{
		cfg:        cfg,
		log:        cfg.Logger,
		changed:    make(chan struct{}, 1),
		wanted:     map[string]struct{}{},
		subscribed: map[string]struct{}{},
		refused:    map[string]struct{}{},
		warned:     map[string]struct{}{},
	}
}

// SetSymbols replaces the set of symbols that should be subscribed. It never
// blocks and may be called from any goroutine, before or during Run.
func (s *Stream) SetSymbols(symbols []string) {
	next := make(map[string]struct{}, len(symbols))
	for _, symbol := range symbols {
		if symbol != "" {
			next[symbol] = struct{}{}
		}
	}

	s.mu.Lock()
	same := len(next) == len(s.wanted)
	for symbol := range next {
		if _, ok := s.wanted[symbol]; !ok {
			same = false
			break
		}
	}
	if !same {
		s.wanted = next
		// A symbol that is wanted again later is a new request, and a new
		// refusal of it is worth a new warning.
		maps.DeleteFunc(s.warned, func(symbol string, _ struct{}) bool {
			_, ok := next[symbol]
			return !ok
		})
	}
	s.mu.Unlock()
	if same {
		return
	}

	select {
	case s.changed <- struct{}{}:
	default:
		// A token is already waiting; it covers this change too.
	}
}

// Status returns a snapshot for the status endpoint.
func (s *Stream) Status() StreamStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	reconnects := 0
	if s.connects > 1 {
		reconnects = s.connects - 1
	}
	return StreamStatus{
		Connected:      s.connected,
		ConnectedSince: s.connectedSince,
		Reconnects:     reconnects,
		LastEvent:      s.lastEvent,
		Wanted:         len(s.wanted),
		Subscribed:     sortedKeys(s.subscribed),
		Refused:        sortedKeys(s.refused),
		ClientMessages: s.clientMessages,
		LastError:      s.lastError,
		LastNotice:     s.lastNotice,
		LastNoticeAt:   s.lastNoticeAt,
	}
}

// sortedKeys returns the elements of set in order, as a list that is empty
// rather than nil when there are none.
func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// Run connects and keeps the stream alive until ctx is cancelled; it returns nil then.
// It never returns because of a network error: it reconnects with backoff.
// Call it once.
func (s *Stream) Run(ctx context.Context) error {
	backoff := s.cfg.MinBackoff
	for {
		lasted, err := s.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if lasted > stableAfter {
			backoff = s.cfg.MinBackoff
		}
		s.log.WarnContext(ctx, "price stream is down, reconnecting",
			"error", s.redact(err.Error()), "retry_in", backoff.String())

		wait := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			wait.Stop()
			return nil
		case <-wait.C:
		}
		backoff = min(backoff*2, s.cfg.MaxBackoff)
	}
}

// session is one connection from dial to close. It returns how long the
// connection was up and why it ended. A connection that ended because ctx
// did has no error; that is the only way for a session to end without one.
func (s *Stream) session(ctx context.Context) (lasted time.Duration, err error) {
	conn, err := s.dial(ctx)
	if err != nil {
		s.mu.Lock()
		s.lastError = s.redact(err.Error())
		s.mu.Unlock()
		return 0, err
	}
	sent := s.connectedNow()
	s.log.InfoContext(ctx, "price stream connected", "symbols", len(sent))

	// The reader's context is not derived from ctx: cancelling a read cuts
	// the connection at once, and on shutdown the close frame has to go
	// out first.
	readCtx, stopRead := context.WithCancel(context.Background())
	defer stopRead()
	var readErr error
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		readErr = s.read(ctx, readCtx, conn)
	}()

	err = s.control(ctx, conn, sent, readDone)

	stopping := ctx.Err() != nil
	if stopping {
		// Close waits for the server's close frame, which the reader is
		// still there to receive. A server that does not answer is cut off
		// through the reader's context.
		grace := time.AfterFunc(closeGrace, stopRead)
		_ = conn.Close(websocket.StatusNormalClosure, "")
		grace.Stop()
	} else {
		_ = conn.CloseNow()
	}
	stopRead()
	<-readDone
	switch {
	case stopping:
		// Whatever the reader made of the closing connection is no fault.
		err = nil
	case err == nil:
		err = readErr
	}
	return s.disconnectedNow(err), err
}

// dial opens the connection. The key travels in a header, never in the URL,
// so that it cannot end up in an error text or a proxy's log.
func (s *Stream) dial(ctx context.Context) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, s.cfg.URL, &websocket.DialOptions{
		// Written as a map literal to keep the documented spelling on the
		// wire; Header.Set would turn it into X-Td-Apikey.
		HTTPHeader: http.Header{"X-TD-APIKEY": {s.cfg.APIKey}},
	})
	if err != nil {
		if resp == nil {
			return nil, fmt.Errorf("dial: %w", err)
		}
		// What the server says when it refuses is the only hint to the
		// reason: a wrong key, a plan without WebSocket access.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxNoticeBytes))
		return nil, fmt.Errorf("handshake answered HTTP %d %q: %w", resp.StatusCode, strings.TrimSpace(string(body)), err)
	}
	conn.SetReadLimit(maxReadBytes)
	return conn, nil
}

// connectedNow records the new connection and returns the wanted set, which
// is what the connection is about to be subscribed to.
func (s *Stream) connectedNow() map[string]struct{} {
	// Whatever changed before this moment is part of the set read below.
	select {
	case <-s.changed:
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.connected = true
	s.connectedSince = time.Now()
	s.connects++
	return maps.Clone(s.wanted)
}

// disconnectedNow records the end of the connection and returns how long it
// lasted. Nothing the server confirmed holds on the next connection.
func (s *Stream) disconnectedNow(err error) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	lasted := time.Since(s.connectedSince)
	if err != nil {
		// The age and the message count tell a server-side limit (the
		// documented cap on client messages) from a network fault.
		s.lastError = s.redact(fmt.Sprintf("connection lost after %s and %d client messages: %v",
			lasted.Round(time.Millisecond), s.clientMessages, err))
	}
	s.connected = false
	s.connectedSince = time.Time{}
	s.clientMessages = 0
	clear(s.subscribed)
	clear(s.refused)
	return lasted
}

// control is the writing half of a connection: it subscribes the symbols in
// sent, then sends heartbeats and subscription changes until ctx ends, the
// reader ends (both return nil) or a write fails.
func (s *Stream) control(ctx context.Context, conn *websocket.Conn, sent map[string]struct{}, readDone <-chan struct{}) error {
	// Before the subscription, because the server sends prices as soon as
	// it has one: whoever needs to prepare for the events of a new
	// connection must be done before the first of them can arrive.
	if s.cfg.OnConnect != nil {
		s.cfg.OnConnect(ctx)
	}
	if err := s.send(conn, symbolMessages("subscribe", sortedKeys(sent), maxSymbolBytes)); err != nil {
		return err
	}

	heartbeat := time.NewTicker(s.cfg.HeartbeatEvery)
	defer heartbeat.Stop()
	// settle is nil while no change is waiting to be sent.
	var settle <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-readDone:
			return nil
		case <-heartbeat.C:
			if err := s.send(conn, [][]byte{heartbeatMessage}); err != nil {
				return err
			}
		case <-s.changed:
			// The server accepts a limited number of client messages, so
			// the changes of the next moments go out together. Those that
			// arrive while the delay runs are picked up when it ends.
			if settle == nil {
				settle = time.After(s.cfg.SettleDelay)
			}
		case <-settle:
			settle = nil
			added, removed := s.resync(sent)
			messages := append(symbolMessages("subscribe", added, maxSymbolBytes),
				symbolMessages("unsubscribe", removed, maxSymbolBytes)...)
			if err := s.send(conn, messages); err != nil {
				return err
			}
		}
	}
}

// resync brings sent, the symbols this connection has been subscribed to, up
// to date with the wanted set and returns what that takes, sorted. A symbol
// that was added and removed again since the last call appears in neither.
func (s *Stream) resync(sent map[string]struct{}) (added, removed []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for symbol := range s.wanted {
		if _, ok := sent[symbol]; !ok {
			added = append(added, symbol)
			sent[symbol] = struct{}{}
		}
	}
	for symbol := range sent {
		if _, ok := s.wanted[symbol]; !ok {
			removed = append(removed, symbol)
			delete(sent, symbol)
			// Whatever the server answers to the unsubscribe, the symbol
			// is no longer part of this connection's state.
			delete(s.subscribed, symbol)
			delete(s.refused, symbol)
		}
	}
	slices.Sort(added)
	slices.Sort(removed)
	return added, removed
}

// send writes the messages in order and counts them.
func (s *Stream) send(conn *websocket.Conn, messages [][]byte) error {
	for _, message := range messages {
		// Counted before it is written, so that the status never shows the
		// server's answer to a message that is not counted yet.
		s.mu.Lock()
		s.clientMessages++
		s.mu.Unlock()
		// Bounded by time alone: a write whose context ends cuts the
		// connection, and a shutdown that begins during a write must still
		// get its close frame out.
		writeCtx, cancel := context.WithTimeout(context.Background(), writeTimeout)
		err := conn.Write(writeCtx, websocket.MessageText, message)
		cancel()
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}
	}
	return nil
}

// symbolMessages returns the client messages that apply action ("subscribe"
// or "unsubscribe") to symbols: none for no symbols, otherwise as few as keep
// each symbol list within limit bytes.
func symbolMessages(action string, symbols []string, limit int) [][]byte {
	var messages [][]byte
	for len(symbols) > 0 {
		// A single symbol longer than the limit still goes out, alone.
		n, size := 1, len(symbols[0])
		for n < len(symbols) && size+1+len(symbols[n]) <= limit {
			size += 1 + len(symbols[n])
			n++
		}
		message, err := json.Marshal(clientMessage{
			Action: action,
			Params: clientParams{Symbols: strings.Join(symbols[:n], ",")},
		})
		if err != nil {
			// Two strings always marshal; this is a broken build.
			panic("twelvedata: marshal " + action + " message: " + err.Error())
		}
		messages = append(messages, message)
		symbols = symbols[n:]
	}
	return messages
}

type clientMessage struct {
	Action string       `json:"action"`
	Params clientParams `json:"params"`
}

type clientParams struct {
	Symbols string `json:"symbols"`
}

// read is the reading half of a connection: it handles frames one at a time
// until the connection fails or has been silent for too long. It always
// returns an error. readCtx bounds the reads, ctx is what handlers get.
func (s *Stream) read(ctx, readCtx context.Context, conn *websocket.Conn) error {
	for {
		// The limit runs only while waiting for a frame, so the time a
		// slow handler takes is never mistaken for a silent server.
		waitCtx, cancel := context.WithTimeout(readCtx, s.cfg.SilenceLimit)
		_, data, err := conn.Read(waitCtx)
		silent := errors.Is(waitCtx.Err(), context.DeadlineExceeded)
		cancel()
		if err != nil {
			if silent {
				return fmt.Errorf("no frame from the server for %s", s.cfg.SilenceLimit)
			}
			return fmt.Errorf("read: %w", err)
		}
		// During shutdown the reader stays only to receive the server's
		// close frame; what else arrives is no longer handled.
		if ctx.Err() == nil {
			s.handle(ctx, data, s.received())
		}
	}
}

// received returns the arrival time of the frame that was just read. It is
// the wall clock, because it ends up in alerts, but it never goes back: a
// clock that is set back between two frames must not make the later price
// look like the earlier one.
func (s *Stream) received() time.Time {
	// Round(0) drops the monotonic reading, which has no meaning once the
	// time is stored.
	now := time.Now().UTC().Round(0)
	if now.Before(s.lastReceived) {
		now = s.lastReceived
	}
	s.lastReceived = now
	return now
}

// serverFrame is the union of the server events the client reads.
type serverFrame struct {
	Event     string      `json:"event"`
	Symbol    string      `json:"symbol"`
	Timestamp float64     `json:"timestamp"`
	Price     *float64    `json:"price"`
	Status    string      `json:"status"`
	Success   []symbolRef `json:"success"`
	Fails     []symbolRef `json:"fails"`
}

// symbolRef is an element of a status event's success or fails list. The
// documentation shows objects with a symbol and gives no example of a failed
// one, so a bare string is read as the symbol too.
type symbolRef struct {
	Symbol string
}

// UnmarshalJSON reads {"symbol": "..."} or "...". Anything else is an entry
// without a symbol, not an error: one odd element must not cost the frame.
func (r *symbolRef) UnmarshalJSON(data []byte) error {
	var object struct {
		Symbol string `json:"symbol"`
	}
	if json.Unmarshal(data, &object) == nil {
		r.Symbol = object.Symbol
		return nil
	}
	var symbol string
	if json.Unmarshal(data, &symbol) == nil {
		r.Symbol = symbol
	}
	return nil
}

// handle processes one server frame that arrived at received. A frame the
// client cannot use is noted and skipped; it never ends the connection.
func (s *Stream) handle(ctx context.Context, data []byte, received time.Time) {
	var frame serverFrame
	if err := json.Unmarshal(data, &frame); err != nil {
		// Not JSON, or a field of another type than documented (a price
		// sent as text, a number too large to be one).
		s.notice(ctx, "unreadable frame ("+err.Error()+")", data)
		return
	}
	switch frame.Event {
	case "price":
		if frame.Symbol == "" || frame.Price == nil || frame.Timestamp <= 0 || frame.Timestamp >= maxTimestamp {
			s.notice(ctx, "malformed price event", data)
			return
		}
		seconds := int64(frame.Timestamp)
		nanos := int64((frame.Timestamp - float64(seconds)) * float64(time.Second))
		s.mu.Lock()
		s.lastEvent = received
		s.mu.Unlock()
		s.cfg.Handle(ctx, PriceEvent{
			Symbol:   frame.Symbol,
			Price:    *frame.Price,
			Time:     time.Unix(seconds, nanos).UTC(),
			Received: received,
		})
		return
	case "subscribe-status":
		s.subscribeStatus(ctx, frame)
	case "heartbeat", "unsubscribe-status":
		// Their arrival is all they are needed for: the connection is alive.
	default:
		s.notice(ctx, "unknown event", data)
		return
	}
	if frame.Status != "" && frame.Status != "ok" {
		s.notice(ctx, "event reports a problem", data)
	}
}

// subscribeStatus records which symbols the server confirmed and which it
// refused.
func (s *Stream) subscribeStatus(ctx context.Context, frame serverFrame) {
	var refusedNow []string
	s.mu.Lock()
	for _, ref := range frame.Success {
		if ref.Symbol == "" {
			continue
		}
		s.subscribed[ref.Symbol] = struct{}{}
		delete(s.refused, ref.Symbol)
		delete(s.warned, ref.Symbol)
	}
	for _, ref := range frame.Fails {
		if ref.Symbol == "" {
			continue
		}
		s.refused[ref.Symbol] = struct{}{}
		delete(s.subscribed, ref.Symbol)
		if _, done := s.warned[ref.Symbol]; !done {
			s.warned[ref.Symbol] = struct{}{}
			refusedNow = append(refusedNow, ref.Symbol)
		}
	}
	s.mu.Unlock()
	for _, symbol := range refusedNow {
		s.log.WarnContext(ctx, "price stream refused a symbol; its rules get no live ticks", "symbol", symbol)
	}
}

// notice records a frame the client could not use. The status endpoint is
// the only window onto the deployed stream, so the frame itself is kept.
func (s *Stream) notice(ctx context.Context, what string, data []byte) {
	if len(data) > maxNoticeBytes {
		data = data[:maxNoticeBytes]
	}
	text := s.redact(what + ": " + strings.ToValidUTF8(string(data), ""))
	s.log.DebugContext(ctx, "price stream frame skipped", "frame", text)
	s.mu.Lock()
	s.lastNotice = text
	s.lastNoticeAt = time.Now()
	s.mu.Unlock()
}

// redact removes the API key from a text that came from outside (an error, a
// server frame) before it is logged or shown.
func (s *Stream) redact(text string) string {
	if s.cfg.APIKey == "" {
		return text
	}
	return strings.ReplaceAll(text, s.cfg.APIKey, "[api key]")
}
