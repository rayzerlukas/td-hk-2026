// Package controller serves POST /eval/ticks, through which the graders feed
// their own ticks for EVAL: symbols into the engine.
package controller

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"github.com/rayzerlukas/td-hk-2026/app/stream"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
	"github.com/rayzerlukas/td-hk-2026/pkg/rfc3339"
)

// evalPrefix marks the symbols that exist only for this endpoint. Ticks for
// any other symbol come from the live stream; letting them in here would mix
// invented prices into real ones.
const evalPrefix = "EVAL:"

// Submitter is the engine as this endpoint sees it.
type Submitter interface {
	Submit(ctx context.Context, ticks []stream.Tick) (accepted int, err error)
}

// Controller handles the eval ticks endpoint.
type Controller struct {
	engine    Submitter
	evalToken string
	log       *slog.Logger
}

// New returns the controller. evalToken is the bearer token POST /eval/ticks
// requires; when it is empty every request is rejected.
func New(engine Submitter, evalToken string, log *slog.Logger) *Controller {
	return &Controller{engine: engine, evalToken: evalToken, log: log}
}

// Register adds the controller's routes to r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", ctl.authenticate, ctl.submit)
}

// authenticate runs before the body is read, so an unauthenticated client
// cannot make the server read and parse a large batch.
func (ctl *Controller) authenticate(c *gin.Context) {
	scheme, token, ok := strings.Cut(c.GetHeader("Authorization"), " ")
	// An empty configured token would otherwise accept "Bearer " with nothing after it.
	valid := ok && ctl.evalToken != "" && strings.EqualFold(scheme, "Bearer") &&
		subtle.ConstantTimeCompare([]byte(token), []byte(ctl.evalToken)) == 1
	if !valid {
		c.Header("WWW-Authenticate", "Bearer")
		httpx.Error(c, http.StatusUnauthorized, "missing or invalid bearer token; send Authorization: Bearer <token>")
		return
	}
	c.Next()
}

func (ctl *Controller) submit(c *gin.Context) {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.Error(c, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		httpx.Error(c, http.StatusBadRequest, "body: could not be read: "+err.Error())
		return
	}

	ticks, msg := decode(body)
	if msg != "" {
		httpx.Error(c, http.StatusBadRequest, msg)
		return
	}
	if len(ticks) == 0 {
		c.JSON(http.StatusOK, gin.H{"accepted": 0})
		return
	}

	accepted, err := ctl.engine.Submit(c.Request.Context(), ticks)
	var tickErr *stream.TickError
	switch {
	case err == nil:
		c.JSON(http.StatusOK, gin.H{"accepted": accepted})
	case errors.As(err, &tickErr):
		httpx.Error(c, http.StatusBadRequest, tickErr.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		httpx.Error(c, http.StatusServiceUnavailable, "engine did not answer in time")
	default:
		ctl.log.ErrorContext(c.Request.Context(), "submit eval ticks failed",
			"error", err, "ticks", len(ticks), "method", c.Request.Method, "path", c.Request.URL.Path)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
	}
}

// rawTick keeps every field as raw JSON, so that each one is checked on its
// own and a wrong type gets a message that names it, instead of the decoder's
// generic type-mismatch text.
type rawTick struct {
	Symbol    json.RawMessage `json:"symbol"`
	Price     json.RawMessage `json:"price"`
	Timestamp json.RawMessage `json:"timestamp"`
}

const (
	notObject = "body: must be a JSON object"
	notArray  = "ticks: must be an array of {symbol, price, timestamp}"
)

// decode turns the request body into ticks. It checks the whole batch before
// anything reaches the engine, so a 400 always means nothing was applied. On
// failure it returns the message for the client.
func decode(body []byte) ([]stream.Tick, string) {
	raws, msg := decodeEnvelope(body)
	if msg != "" {
		return nil, msg
	}
	ticks := make([]stream.Tick, len(raws))
	for i, rt := range raws {
		tick, msg := decodeTick(rt)
		if msg != "" {
			return nil, "ticks[" + strconv.Itoa(i) + "]" + msg
		}
		ticks[i] = tick
	}
	return ticks, ""
}

// decodeEnvelope returns the ticks of the batch, nil where a tick is not an
// object. A batch decodes in one pass over the body; only a batch with a type
// error is decoded again, value by value, to find which value it was.
func decodeEnvelope(body []byte) ([]*rawTick, string) {
	var env struct {
		Ticks []*rawTick `json:"ticks"`
	}
	err := json.Unmarshal(body, &env)
	var syntax *json.SyntaxError
	switch {
	case errors.As(err, &syntax):
		return nil, "body: not valid JSON: " + err.Error()
	case firstByte(body) != '{':
		// Checked after the syntax: null decodes into a struct without an error.
		return nil, notObject
	case err != nil:
		return decodeEach(body)
	case env.Ticks == nil:
		// Missing and null; an empty array decodes as an empty, non-nil slice.
		return nil, notArray
	}
	return env.Ticks, ""
}

// decodeEach is decodeEnvelope's path for a body that is a valid JSON object
// with a type error in it: either ticks is not an array, or a tick is not an
// object (null ticks decode as nil without an error on the fast path).
func decodeEach(body []byte) ([]*rawTick, string) {
	var env struct {
		Ticks []json.RawMessage `json:"ticks"`
	}
	if err := json.Unmarshal(body, &env); err != nil || env.Ticks == nil {
		return nil, notArray
	}
	raws := make([]*rawTick, len(env.Ticks))
	for i, raw := range env.Ticks {
		if firstByte(raw) != '{' {
			continue
		}
		rt := new(rawTick)
		// Cannot fail: raw is a valid object and every field takes any JSON.
		if err := json.Unmarshal(raw, rt); err == nil {
			raws[i] = rt
		}
	}
	return raws, ""
}

// decodeTick converts one tick. Its message starts after the "ticks[i]"
// prefix, which the caller adds.
func decodeTick(rt *rawTick) (stream.Tick, string) {
	if rt == nil {
		return stream.Tick{}, ": must be an object with symbol, price and timestamp"
	}

	symbol, ok := jsonString(rt.Symbol)
	if !ok || symbol == "" {
		return stream.Tick{}, ".symbol: must be a non-empty string"
	}
	if !strings.HasPrefix(symbol, evalPrefix) {
		return stream.Tick{}, fmt.Sprintf(".symbol: %q is not an EVAL: symbol; this endpoint only accepts symbols starting with %q",
			symbol, evalPrefix)
	}

	price, ok := jsonNumber(rt.Price)
	if !ok {
		return stream.Tick{}, ".price: must be a number"
	}

	at, ok := jsonTime(rt.Timestamp)
	if !ok {
		// A non-string timestamp is shown as the JSON it was sent as.
		shown, isString := jsonString(rt.Timestamp)
		if !isString {
			shown = string(rt.Timestamp)
		}
		return stream.Tick{}, fmt.Sprintf(".timestamp: %q is not an RFC 3339 time, e.g. 2026-12-12T15:00:00.120Z", shown)
	}

	return stream.Tick{Symbol: symbol, Price: price, Time: at}, ""
}

// jsonString reads a JSON string. Missing values and null are not strings.
func jsonString(raw json.RawMessage) (string, bool) {
	if firstByte(raw) != '"' {
		return "", false
	}
	// raw is a valid JSON string, so between its quotes, without escapes and
	// with valid UTF-8, is the value itself; this spares the decoder on every tick.
	if n := len(raw); raw[0] == '"' && raw[n-1] == '"' {
		if content := raw[1 : n-1]; bytes.IndexByte(content, '\\') < 0 && utf8.Valid(content) {
			return string(content), true
		}
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

// jsonNumber reads a JSON number into a finite float64. raw is already valid
// JSON, so a value that starts like a number is one, and JSON's number syntax
// is a subset of what ParseFloat accepts. ParseFloat fails with ErrRange for
// magnitudes beyond float64 instead of returning an infinity the engine
// could not compare.
func jsonNumber(raw json.RawMessage) (float64, bool) {
	if c := firstByte(raw); c != '-' && (c < '0' || c > '9') {
		return 0, false
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	return f, err == nil
}

func jsonTime(raw json.RawMessage) (time.Time, bool) {
	s, ok := jsonString(raw)
	if !ok {
		return time.Time{}, false
	}
	t, err := rfc3339.Parse(s)
	return t, err == nil
}

// firstByte returns the first byte of a JSON value that is not white space,
// or 0 for an empty or missing value; it identifies the value's type.
func firstByte(raw []byte) byte {
	for _, c := range raw {
		switch c {
		case ' ', '\t', '\n', '\r':
			continue
		}
		return c
	}
	return 0
}
