package tdtest

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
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
// per clock minute, reports them in the Api-Credits-Used and
// Api-Credits-Left headers and answers 429 once a minute is over the limit.
// Paths it has no answer for get the real API's plain-text 404. Its methods
// may be called from any goroutine.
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
	var a Answer
	switch answer, ok := s.lookup(r.URL.Path, r.URL.Query().Get("symbol")); {
	case len(s.queue) > 0:
		a = s.queue[0]
		s.queue = s.queue[1:]
	case used > RESTCreditLimit:
		a = Answer{Status: http.StatusTooManyRequests, Body: Exhausted429}
	case ok:
		a = answer
	default:
		a = Answer{Status: http.StatusNotFound, Body: "404 page not found"}
	}
	s.mu.Unlock()

	if a.Gate != nil {
		select {
		case <-a.Gate:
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

// lookup finds the answer set for path and symbol. s.mu must be held.
func (s *REST) lookup(path, symbol string) (Answer, bool) {
	if a, ok := s.answers[path+"?"+symbol]; ok {
		return a, true
	}
	a, ok := s.answers[path+"?"]
	return a, ok
}
