package tdtest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RESTCreditLimit is what the real key allows per minute.
const RESTCreditLimit = 610

// Exhausted429 is the body the real API answers when the minute's credits are used up.
const Exhausted429 = `{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`

// Answer is a canned reply of the fake REST API.
type Answer struct {
	Status int    // HTTP status; 0 means 200
	Body   string // sent as JSON when it starts with '{', else as plain text
	// Gate, when set, holds the reply until it is closed, so a test can keep
	// a request in flight for as long as it needs.
	Gate <-chan struct{}
}

// Request is one request the fake REST API received.
type Request struct {
	Path  string
	Query url.Values
	URL   string    // the request URI exactly as sent, query included
	Auth  string    // the Authorization header
	At    time.Time // the fake clock's time when it arrived
}

// REST is a fake Twelve Data REST API. Like the real one it counts credits
// per clock minute, one for each request however many symbols it names,
// reports them in the Api-Credits-Used and Api-Credits-Left headers and
// answers 429 once a minute is over the limit. Paths it has no answer for get
// the real API's plain-text 404.
//
// A request for several symbols ("symbol=A,B") is answered like the real
// one: with an object keyed by symbol, each value being the answer set for
// that symbol alone. A symbol without an answer gets the API's 404 entry,
// and an answer that is an error becomes that symbol's error entry, so
// whoever asks sees the same per symbol whether its requests were sent
// together or one by one. Its methods may be called from any goroutine.
type REST struct {
	http *httptest.Server
	now  func() time.Time

	mu       sync.Mutex
	answers  map[string]Answer // by path + "?" + symbol; an empty symbol matches any
	queue    []Answer
	requests []Request
	minutes  map[time.Time]int
}

// NewREST starts a fake API that stamps requests with now, which is usually
// a test's fake Clock.Now; nil means time.Now. The caller must Close it.
func NewREST(now func() time.Time) *REST {
	if now == nil {
		now = time.Now
	}
	s := &REST{now: now, answers: map[string]Answer{}, minutes: map[time.Time]int{}}
	s.http = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// URL is the base URL to give the client.
func (s *REST) URL() string {
	return s.http.URL
}

// Close stops the server. Gated replies must have been released first.
func (s *REST) Close() {
	s.http.Close()
}

// Set makes requests for path and symbol get a. An empty symbol answers
// every symbol that has no answer of its own.
func (s *REST) Set(path, symbol string, a Answer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers[path+"?"+symbol] = a
}

// Queue makes the next requests, whatever they ask for, get these answers in
// order before Set's answers apply again.
func (s *REST) Queue(answers ...Answer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, answers...)
}

// Requests returns every request so far, in arrival order.
func (s *REST) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.requests...)
}

// PerMinute returns the number of requests per clock minute (UTC) of now.
func (s *REST) PerMinute() map[time.Time]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[time.Time]int, len(s.minutes))
	for m, n := range s.minutes {
		out[m] = n
	}
	return out
}

func (s *REST) serve(w http.ResponseWriter, r *http.Request) {
	at := s.now()
	minute := at.UTC().Truncate(time.Minute)

	s.mu.Lock()
	s.requests = append(s.requests, Request{
		Path:  r.URL.Path,
		Query: r.URL.Query(),
		URL:   r.RequestURI,
		Auth:  r.Header.Get("Authorization"),
		At:    at,
	})
	s.minutes[minute]++
	used := s.minutes[minute]
	var (
		a     Answer
		gates []<-chan struct{}
	)
	symbol := r.URL.Query().Get("symbol")
	switch answer, ok := s.lookup(r.URL.Path, symbol); {
	case len(s.queue) > 0:
		a = s.queue[0]
		s.queue = s.queue[1:]
	case used > RESTCreditLimit:
		a = Answer{Status: http.StatusTooManyRequests, Body: Exhausted429}
	case strings.Contains(symbol, ","):
		a, gates = s.batch(r.URL.Path, strings.Split(symbol, ","))
	case ok:
		a = answer
	default:
		a = Answer{Status: http.StatusNotFound, Body: "404 page not found"}
	}
	s.mu.Unlock()

	if a.Gate != nil {
		gates = append(gates, a.Gate)
	}
	for _, gate := range gates {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	h := w.Header()
	h.Set("Api-Credits-Used", strconv.Itoa(used))
	h.Set("Api-Credits-Left", strconv.Itoa(max(0, RESTCreditLimit-used)))
	if len(a.Body) > 0 && a.Body[0] == '{' {
		h.Set("Content-Type", "application/json; charset=utf-8")
	} else {
		h.Set("Content-Type", "text/plain; charset=utf-8")
	}
	status := a.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(a.Body))
}

// batch builds the answer to a request for several symbols, and returns the
// gates of the answers it is made of: the reply waits for all of them. s.mu
// must be held.
func (s *REST) batch(path string, symbols []string) (Answer, []<-chan struct{}) {
	if !s.serves(path) {
		return Answer{Status: http.StatusNotFound, Body: "404 page not found"}, nil
	}
	var (
		body  strings.Builder
		gates []<-chan struct{}
	)
	body.WriteByte('{')
	for i, symbol := range symbols {
		a, ok := s.lookup(path, symbol)
		if a.Gate != nil {
			gates = append(gates, a.Gate)
		}
		if i > 0 {
			body.WriteByte(',')
		}
		body.Write(jsonOf(symbol))
		body.WriteByte(':')
		switch {
		case !ok:
			body.Write(errorEntry(http.StatusNotFound,
				"**symbol** not found: "+symbol+". Please specify it correctly according to API Documentation."))
		case json.Valid([]byte(a.Body)) && strings.HasPrefix(a.Body, "{"):
			// The API reports an entry's error in the entry's own code, which
			// a canned error answer already carries.
			body.WriteString(a.Body)
		case a.Status >= http.StatusBadRequest:
			body.Write(errorEntry(a.Status, a.Body))
		default:
			body.Write(jsonOf(a.Body))
		}
	}
	body.WriteByte('}')
	return Answer{Body: body.String()}, gates
}

// serves reports whether any answer is set for path. A path without one is
// an endpoint the API does not have, which it says for the request as a
// whole and not per symbol. s.mu must be held.
func (s *REST) serves(path string) bool {
	for key := range s.answers {
		if strings.HasPrefix(key, path+"?") {
			return true
		}
	}
	return false
}

// errorEntry is one symbol's error inside a multi-symbol answer.
func errorEntry(code int, message string) []byte {
	return jsonOf(map[string]any{"code": code, "message": message, "status": "error"})
}

// jsonOf encodes v, which is a string or a map of strings and numbers and so
// cannot fail.
func jsonOf(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// lookup finds the answer set for path and symbol. s.mu must be held.
func (s *REST) lookup(path, symbol string) (Answer, bool) {
	if a, ok := s.answers[path+"?"+symbol]; ok {
		return a, true
	}
	a, ok := s.answers[path+"?"]
	return a, ok
}
