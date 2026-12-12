package twelvedata

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultBaseURL is the REST API of Twelve Data.
const DefaultBaseURL = "https://api.twelvedata.com"

const (
	defaultHTTPTimeout = 30 * time.Second
	defaultMaxInFlight = 8

	// maxBodyBytes bounds one answer; a 5000-row series is well under 1 MB.
	maxBodyBytes = 64 << 20
	// maxMessageBytes bounds an error message taken from an answer, which can
	// be a whole HTML page when a proxy answers instead of the API.
	maxMessageBytes = 200

	dailyInterval = "1day"
	// documentTTL is how old fundamentals may be: the task allows one day.
	documentTTL = 24 * time.Hour
)

// ErrNoData means the API has no such data: an unknown symbol or endpoint (a
// 404-style answer), or fundamentals a symbol does not have. Callers treat it
// as "does not exist", not as a failure.
var ErrNoData = errors.New("twelvedata: no data")

// APIError is any other error answer from the API. Code 400 on a series
// means the API rejected a parameter of the request; Message says which.
type APIError struct {
	Code    int
	Message string
}

// Error names the code and the API's message.
func (e *APIError) Error() string {
	return fmt.Sprintf("twelvedata: API error %d: %s", e.Code, e.Message)
}

// errStaleCredit means a credit could no longer be spent when the request
// was ready to be sent: its minute had ended, or a 429 had come in meanwhile.
var errStaleCredit = errors.New("twelvedata: credit expired before the request was sent")

// endpointName is what an indicator or document endpoint may be called, so
// that a name from a rule can only ever select one path segment.
var endpointName = regexp.MustCompile(`^[a-z0-9_]+$`)

// reservedParams are the request's own parameters. A rule's indicator
// parameter with one of these names is dropped, so a rule can never redirect
// or reshape its own request (and with it the cache entry it lands in).
var reservedParams = map[string]bool{
	"symbol": true, "interval": true, "outputsize": true, "include_ohlc": true,
	"timezone": true, "apikey": true, "format": true, "order": true,
	"start_date": true, "end_date": true, "date": true, "dp": true, "delimiter": true,
}

// candleKeys are the row keys of the candle itself, which include_ohlc adds
// next to an indicator's outputs; no indicator output uses these names.
var candleKeys = map[string]bool{
	"datetime": true, "open": true, "high": true, "low": true, "close": true, "volume": true,
}

// ClientConfig configures a Client.
type ClientConfig struct {
	BaseURL string       // default DefaultBaseURL
	APIKey  string       // sent only in the Authorization header
	HTTP    *http.Client // default: 30 s timeout
	Limiter *Limiter     // required: every request spends a credit from it
	Cache   Cache        // may be nil: no caching
	Logger  *slog.Logger // default slog.Default()
	// Now is the clock for cache expiry and for telling which minute a credit
	// belongs to; it must be the limiter's clock. Default time.Now.
	Now         func() time.Time
	MaxInFlight int // concurrent HTTP requests; default 8
}

// Candles is a candle series with what the API says about its instrument.
type Candles struct {
	Bars []Bar // oldest first
	// Type is the instrument type from the answer's meta, e.g. "Common
	// Stock", "ETF", "Digital Currency", "Physical Currency"; "" if absent.
	Type string
}

// IndicatorSeries is an indicator series with what the API says about its
// instrument.
type IndicatorSeries struct {
	Rows []IndicatorRow // oldest first
	Type string         // as Candles.Type
}

// Bar is one candle; only the close is needed by the engine.
type Bar struct {
	Time  time.Time // start of the candle, UTC; for 1day the date at 00:00 UTC
	Close float64
}

// IndicatorRow is one row of an indicator series.
type IndicatorRow struct {
	Time   time.Time
	Values map[string]float64 // by output name, e.g. "rsi", "macd_signal"
	Close  float64            // candle close of the same row (include_ohlc)
	// HasClose is false when the row came without its candle: a few
	// indicators (ichimoku, vwap) ignore include_ohlc, and rows an indicator
	// projects into the future have no candle yet. Close is zero then.
	HasClose bool
}

// Param is one indicator parameter passed through to the API.
type Param struct{ Name, Value string }

// ClientStats is a snapshot for the status endpoint.
type ClientStats struct {
	Requests    int64 // HTTP requests sent; each spent a credit
	CacheHits   int64 // calls answered from the cache
	Merged      int64 // calls that joined an identical request already in flight
	NoData      int64 // "no such data" answers received from the API
	Errors      int64 // calls that failed: network, 5xx, 401/403, rejected parameters, unreadable answers
	RateLimited int64 // 429 answers
	Limiter     LimiterStats
}

// Client is the one way to the Twelve Data REST API: every call is answered
// from the cache when it can be, merged with an identical call in flight, and
// otherwise paid for with a credit from the limiter.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
	limiter *Limiter
	cache   Cache
	log     *slog.Logger
	now     func() time.Time
	slots   chan struct{} // one token per HTTP request in flight

	mu    sync.Mutex
	calls map[string]*call // in flight, by request key

	requests, cacheHits, merged, noData, failed, rateLimited atomic.Int64
}

// call is one request in flight, shared by every caller that asked for it.
// It runs on its own context so that no single caller can cancel it for the
// others; it is cancelled when the last caller has gone.
type call struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed once body and err are set

	// Guarded by Client.mu.
	class        Class              // the highest class of any caller
	reprioritize context.CancelFunc // ends a wait for credit at a lower class
	callers      int

	body []byte
	err  error
}

// request is what a call asks the API for.
type request struct {
	endpoint string // "/time_series"
	params   url.Values
	expires  time.Time // zero: never cached
	// badRequestIsNoData says what a 400-style answer means. For a document
	// it is one of the ways the API says a symbol has no such fundamentals.
	// For a series it is a parameter the API rejects, which whoever wrote
	// the parameter has to be told; reading it as "no data" would turn a
	// mistyped rule into one that silently never fires.
	badRequestIsNoData bool
	// check rejects a success answer that cannot be used, so it is not cached.
	check func(body []byte) error
}

// NewClient returns a client. It panics without a limiter, because a client
// that could spend credits unmetered must not exist.
func NewClient(cfg ClientConfig) *Client {
	if cfg.Limiter == nil {
		panic("twelvedata: ClientConfig.Limiter is required")
	}
	c := &Client{
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		apiKey:  cfg.APIKey,
		http:    cfg.HTTP,
		limiter: cfg.Limiter,
		cache:   cfg.Cache,
		log:     cfg.Logger,
		now:     cfg.Now,
		calls:   map[string]*call{},
	}
	if c.baseURL == "" {
		c.baseURL = DefaultBaseURL
	}
	if c.http == nil {
		c.http = &http.Client{Timeout: defaultHTTPTimeout}
	}
	if c.log == nil {
		c.log = slog.Default()
	}
	if c.now == nil {
		c.now = time.Now
	}
	inFlight := cfg.MaxInFlight
	if inFlight <= 0 {
		inFlight = defaultMaxInFlight
	}
	c.slots = make(chan struct{}, inFlight)
	return c
}

// TimeSeries returns up to outputsize candles of symbol, oldest first.
func (c *Client) TimeSeries(ctx context.Context, class Class, symbol, interval string, outputsize int) (Candles, error) {
	r := request{
		endpoint: "/time_series",
		params:   seriesParams(symbol, interval, outputsize),
		expires:  seriesExpiry(c.now(), interval),
	}
	return fetch(ctx, c, class, r, parseBars)
}

// Indicator returns up to outputsize rows of the indicator, oldest first,
// each with the candle close where the API sends one (see IndicatorRow.HasClose).
func (c *Client) Indicator(ctx context.Context, class Class, name, symbol, interval string, params []Param, outputsize int) (IndicatorSeries, error) {
	if !endpointName.MatchString(name) {
		return IndicatorSeries{}, ErrNoData
	}
	q := seriesParams(symbol, interval, outputsize)
	for _, p := range params {
		if p.Name == "" || reservedParams[strings.ToLower(p.Name)] {
			continue
		}
		q.Set(p.Name, p.Value)
	}
	q.Set("include_ohlc", "true")
	r := request{endpoint: "/" + name, params: q, expires: seriesExpiry(c.now(), interval)}
	return fetch(ctx, c, class, r, parseIndicatorRows)
}

// Document returns the raw JSON of a per-symbol endpoint such as statistics or earnings.
func (c *Client) Document(ctx context.Context, class Class, endpoint, symbol string) (json.RawMessage, error) {
	if !endpointName.MatchString(endpoint) {
		return nil, ErrNoData
	}
	r := request{
		endpoint:           "/" + endpoint,
		params:             url.Values{"symbol": {symbol}},
		expires:            c.now().Add(documentTTL),
		badRequestIsNoData: true,
	}
	return fetch(ctx, c, class, r, parseDocument)
}

// Stats is a snapshot for the status endpoint.
func (c *Client) Stats() ClientStats {
	return ClientStats{
		Requests:    c.requests.Load(),
		CacheHits:   c.cacheHits.Load(),
		Merged:      c.merged.Load(),
		NoData:      c.noData.Load(),
		Errors:      c.failed.Load(),
		RateLimited: c.rateLimited.Load(),
		Limiter:     c.limiter.Stats(),
	}
}

// fetch gets the answer to r and parses it. Every caller parses its own
// copy, so callers merged into one request never share a slice or map.
func fetch[T any](ctx context.Context, c *Client, class Class, r request, parse func([]byte) (T, error)) (T, error) {
	r.check = func(body []byte) error {
		_, err := parse(body)
		return err
	}
	var zero T
	body, err := c.get(ctx, class, r)
	if err != nil {
		return zero, err
	}
	return parse(body)
}

// get answers from the cache or else joins or starts the call for r.
func (c *Client) get(ctx context.Context, class Class, r request) ([]byte, error) {
	if class < 0 || class >= numClasses {
		return nil, fmt.Errorf("twelvedata: unknown request class %d", int(class))
	}
	// url.Values.Encode sorts by name: the same request always has the same key.
	key := r.endpoint + "?" + r.params.Encode()
	if c.cache != nil && !r.expires.IsZero() {
		body, status, ok, err := c.cache.Get(ctx, key, c.now())
		switch {
		case err != nil && ctx.Err() != nil:
			return nil, ctx.Err()
		case err != nil:
			// A broken cache costs credits, not answers.
			c.log.Warn("twelvedata cache read failed; asking the API", "request", key, "err", err)
		case ok && status == http.StatusOK:
			c.cacheHits.Add(1)
			return body, nil
		case ok:
			c.cacheHits.Add(1)
			return nil, ErrNoData
		}
	}
	return c.join(ctx, key, class, r)
}

// join waits for the call in flight for key, starting it if there is none.
func (c *Client) join(ctx context.Context, key string, class Class, r request) ([]byte, error) {
	c.mu.Lock()
	cl, ok := c.calls[key]
	if ok {
		c.merged.Add(1)
		if class < cl.class {
			cl.class = class
			if cl.reprioritize != nil {
				cl.reprioritize()
			}
		}
	} else {
		shared, cancel := context.WithCancel(context.WithoutCancel(ctx))
		cl = &call{ctx: shared, cancel: cancel, class: class, done: make(chan struct{})}
		c.calls[key] = cl
		go c.run(key, r, cl)
	}
	cl.callers++
	c.mu.Unlock()

	select {
	case <-cl.done:
		return cl.body, cl.err
	case <-ctx.Done():
		c.mu.Lock()
		cl.callers--
		if cl.callers == 0 {
			// Nobody is left to use the answer: stop waiting for a credit for
			// it, and let the next caller start afresh.
			cl.cancel()
			if c.calls[key] == cl {
				delete(c.calls, key)
			}
		}
		c.mu.Unlock()
		return nil, ctx.Err()
	}
}

// run performs a shared call and hands its result to every caller.
func (c *Client) run(key string, r request, cl *call) {
	body, err := c.fetchAPI(cl, key, r)
	c.mu.Lock()
	if c.calls[key] == cl {
		delete(c.calls, key)
	}
	c.mu.Unlock()
	cl.body, cl.err = body, err
	close(cl.done)
	cl.cancel()
}

// fetchAPI asks the API until it gets an answer other than 429.
func (c *Client) fetchAPI(cl *call, key string, r request) ([]byte, error) {
	for {
		minute, err := c.acquire(cl)
		if err != nil {
			return nil, err
		}
		status, body, err := c.send(cl.ctx, key, minute)
		if errors.Is(err, errStaleCredit) {
			c.log.Debug("twelvedata credit could not be spent any more; acquiring another", "request", key)
			continue
		}
		if err != nil {
			if cl.ctx.Err() == nil {
				c.failed.Add(1)
				c.log.Warn("twelvedata request failed", "request", key, "err", err)
			}
			return nil, err
		}

		code, message := answerCode(status, body)
		noData := code == http.StatusNotFound || (code == http.StatusBadRequest && r.badRequestIsNoData)
		switch {
		case code == http.StatusOK:
			if err := r.check(body); err != nil {
				c.failed.Add(1)
				err = fmt.Errorf("twelvedata: request %s: unreadable answer: %w", key, err)
				c.log.Warn("twelvedata request failed", "request", key, "err", err)
				return nil, err
			}
			c.store(cl.ctx, key, body, code, r.expires)
			return body, nil
		case code == http.StatusTooManyRequests:
			// Another try in this minute would be refused too: wait for the next.
			c.rateLimited.Add(1)
			c.log.Warn("twelvedata credits used up; waiting for the next minute", "request", key)
		case noData:
			c.noData.Add(1)
			c.log.Debug("twelvedata has no such data", "request", key, "code", code)
			c.store(cl.ctx, key, body, code, r.expires)
			return nil, ErrNoData
		default:
			c.failed.Add(1)
			apiErr := &APIError{Code: code, Message: c.clean(message)}
			c.log.Warn("twelvedata request failed", "request", key, "code", code, "message", apiErr.Message)
			return nil, fmt.Errorf("twelvedata: request %s: %w", key, apiErr)
		}
	}
}

// acquire waits for a credit at the call's class and returns the minute it
// belongs to. A caller of a higher class joining meanwhile moves the wait up
// to its class, so a user's backtest never queues behind its own prefetch.
func (c *Client) acquire(cl *call) (time.Time, error) {
	for {
		c.mu.Lock()
		class := cl.class
		ctx, cancel := context.WithCancel(cl.ctx)
		cl.reprioritize = cancel
		c.mu.Unlock()

		minute, err := c.limiter.Acquire(ctx, class)

		c.mu.Lock()
		cl.reprioritize = nil
		raised := cl.class != class
		c.mu.Unlock()
		cancel()

		if err == nil {
			return minute, nil
		}
		if !raised || cl.ctx.Err() != nil {
			return time.Time{}, err
		}
	}
}

// send makes one HTTP request with a credit granted in minute.
func (c *Client) send(ctx context.Context, key string, minute time.Time) (int, []byte, error) {
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	defer func() { <-c.slots }()
	// The wait for a connection may have outlasted the credit.
	if !c.limiter.Usable(minute) {
		return 0, nil, errStaleCredit
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+key, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("twelvedata: request %s: %w", key, err)
	}
	// The key goes in a header so it never appears in a URL, a log line or an error.
	req.Header.Set("Authorization", "apikey "+c.apiKey)
	c.requests.Add(1)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, requestError(key, err)
	}
	defer func() { _ = resp.Body.Close() }()
	c.observe(resp.Header, minute)
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return 0, nil, requestError(key, err)
	}
	// Said here, while this request still holds its connection: the calls
	// waiting for one must find the limiter stopped when they get it.
	if code, _ := answerCode(resp.StatusCode, body); code == http.StatusTooManyRequests {
		c.limiter.Exhausted()
	}
	return resp.StatusCode, body, nil
}

// observe passes the API's credit counters to the limiter. Counters that
// arrive after their minute has ended describe that minute, not this one.
func (c *Client) observe(h http.Header, minute time.Time) {
	used, err := strconv.Atoi(h.Get("Api-Credits-Used"))
	if err != nil {
		return
	}
	left, err := strconv.Atoi(h.Get("Api-Credits-Left"))
	if err != nil {
		return
	}
	if minuteOf(c.now()).Equal(minute) {
		c.limiter.Observe(used, left)
	}
}

// store caches an answer when the request is cacheable. The answer has been
// paid for, so it is kept even if everyone who asked has gone meanwhile.
func (c *Client) store(ctx context.Context, key string, body []byte, status int, expires time.Time) {
	if c.cache == nil || expires.IsZero() {
		return
	}
	if err := c.cache.Put(context.WithoutCancel(ctx), key, body, status, expires); err != nil {
		c.log.Warn("twelvedata cache write failed", "request", key, "err", err)
	}
}

// clean makes an answer's text fit for an error: without the key, which
// some error pages repeat, and short.
func (c *Client) clean(message string) string {
	if c.apiKey != "" {
		message = strings.ReplaceAll(message, c.apiKey, "[key]")
	}
	message = strings.TrimSpace(message)
	if len(message) > maxMessageBytes {
		message = strings.ToValidUTF8(message[:maxMessageBytes], "") + "..."
	}
	return message
}

// requestError reports a failed exchange. The URL the HTTP client would
// repeat is the key already named, so only the cause is kept.
func requestError(key string, err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		err = urlErr.Err
	}
	return fmt.Errorf("twelvedata: request %s: %w", key, err)
}

// answerCode is the code an answer means. The body's code wins over the
// HTTP status, because the API also reports errors with HTTP 200.
func answerCode(status int, body []byte) (int, string) {
	var e struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(body, &e); err != nil {
		// Plain text, such as the 404 for an unknown endpoint, or a proxy's page.
		return status, string(body)
	}
	if status == http.StatusOK && e.Status != "error" {
		return status, ""
	}
	if e.Code != 0 {
		return e.Code, e.Message
	}
	if status == http.StatusOK {
		// "status": "error" without a code: an error all the same, never data.
		return 0, e.Message
	}
	return status, e.Message
}

// seriesParams are the parameters every series request has. Intraday rows
// are asked for in UTC because the API otherwise uses the exchange's zone.
func seriesParams(symbol, interval string, outputsize int) url.Values {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("interval", interval)
	q.Set("outputsize", strconv.Itoa(outputsize))
	if interval != dailyInterval {
		q.Set("timezone", "UTC")
	}
	return q
}

// seriesExpiry is when a series fetched at now goes stale. Only daily series
// are cached: an intraday series is out of date within its interval. A daily
// series goes stale at the next UTC midnight exactly: from that moment the
// day's candle counts as closed, and the cached copy still has it as it was
// when it was open.
func seriesExpiry(now time.Time, interval string) time.Time {
	if interval != dailyInterval {
		return time.Time{}
	}
	u := now.UTC()
	return time.Date(u.Year(), u.Month(), u.Day()+1, 0, 0, 0, 0, time.UTC)
}

func minuteOf(t time.Time) time.Time {
	return t.UTC().Truncate(time.Minute)
}

// parseRows reads the "values" rows of a series answer and the instrument
// type from its meta.
func parseRows(body []byte) (rows []map[string]json.RawMessage, instrument string, err error) {
	var doc struct {
		Meta struct {
			Type string `json:"type"`
		} `json:"meta"`
		Values []map[string]json.RawMessage `json:"values"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, "", fmt.Errorf("parse series: %w", err)
	}
	return doc.Values, doc.Meta.Type, nil
}

func parseBars(body []byte) (Candles, error) {
	rows, instrument, err := parseRows(body)
	if err != nil {
		return Candles{}, err
	}
	bars := make([]Bar, 0, len(rows))
	for _, row := range rows {
		t, ok := rowTime(row)
		if !ok {
			continue
		}
		closePrice, ok := number(row["close"])
		if !ok {
			continue
		}
		bars = append(bars, Bar{Time: t, Close: closePrice})
	}
	// The API sends newest first; sorting rather than reversing also holds
	// if it ever does not.
	slices.SortStableFunc(bars, func(a, b Bar) int { return a.Time.Compare(b.Time) })
	return Candles{Bars: bars, Type: instrument}, nil
}

func parseIndicatorRows(body []byte) (IndicatorSeries, error) {
	rows, instrument, err := parseRows(body)
	if err != nil {
		return IndicatorSeries{}, err
	}
	out := make([]IndicatorRow, 0, len(rows))
	for _, row := range rows {
		t, ok := rowTime(row)
		if !ok {
			continue
		}
		// A row without a candle is kept: its values are still the
		// indicator's values for that date.
		closePrice, hasClose := number(row["close"])
		values := make(map[string]float64, len(row))
		for name, raw := range row {
			if candleKeys[name] {
				continue
			}
			// A value the API leaves out or sends as something else does not exist.
			if v, ok := number(raw); ok {
				values[name] = v
			}
		}
		out = append(out, IndicatorRow{Time: t, Values: values, Close: closePrice, HasClose: hasClose})
	}
	slices.SortStableFunc(out, func(a, b IndicatorRow) int { return a.Time.Compare(b.Time) })
	return IndicatorSeries{Rows: out, Type: instrument}, nil
}

func parseDocument(body []byte) (json.RawMessage, error) {
	if !json.Valid(body) {
		return nil, errors.New("not JSON")
	}
	return json.RawMessage(bytes.Clone(body)), nil
}

// rowTime reads a row's datetime, which is a date for daily rows and a date
// and time for intraday ones, as UTC.
func rowTime(row map[string]json.RawMessage) (time.Time, bool) {
	var s string
	if err := json.Unmarshal(row["datetime"], &s); err != nil {
		return time.Time{}, false
	}
	for _, layout := range []string{time.DateOnly, time.DateTime} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// number reads a value the API sends as a numeric string or a JSON number.
func number(raw json.RawMessage) (float64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	s := string(raw)
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, false
		}
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}
