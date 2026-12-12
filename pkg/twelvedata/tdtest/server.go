// Package tdtest holds fakes of Twelve Data for tests of the clients and of
// what is built on them: a price WebSocket (this file), a REST API and a
// clock. The WebSocket speaks the documented protocol and can be told to fail
// the way the real server can: refuse the handshake, refuse symbols, drop the
// connection, go silent. Production code does not import it.
package tdtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// Message is one message a client sent.
type Message struct {
	Conn int       // which connection it came on, counted from 1
	Text string    // the message exactly as sent
	At   time.Time // when the server read it
}

// Server is the fake. Its methods may be called from any goroutine.
type Server struct {
	http   *httptest.Server
	ctx    context.Context
	cancel context.CancelFunc
	// handlers counts the running request handlers: a connection that was
	// upgraded is no longer the HTTP server's to wait for.
	handlers sync.WaitGroup

	mu         sync.Mutex
	refuse     int // HTTP status handshakes are answered with; 0 accepts
	hang       bool
	silent     bool
	nullFails  bool
	fails      map[string]struct{}
	handshakes []Handshake
	messages   []Message
	closes     []websocket.StatusCode
	conns      int
	current    *websocket.Conn
}

// Handshake is one connection attempt a client made.
type Handshake struct {
	Key string    // the X-TD-APIKEY header
	URL string    // the request URI, query included
	At  time.Time // when the request arrived
}

// NewServer starts a fake that accepts every handshake and confirms every
// symbol. The caller must Close it.
func NewServer() *Server {
	s := &Server{fails: map[string]struct{}{}}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.http = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// URL is the address to dial.
func (s *Server) URL() string {
	return "ws" + strings.TrimPrefix(s.http.URL, "http")
}

// Close drops the connection and stops the server.
func (s *Server) Close() {
	s.cancel()
	s.Drop()
	s.http.Close()
	s.handlers.Wait()
}

// Refuse makes the server answer handshakes with the HTTP status, and with a
// body that repeats the key it was sent; 0 makes it accept them again.
func (s *Server) Refuse(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refuse = status
}

// Hang makes handshakes get no answer for as long as it is on.
func (s *Server) Hang(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hang = on
}

// Silence stops the server from answering client messages while it is on.
// The connection stays open.
func (s *Server) Silence(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.silent = on
}

// Fail sets the symbols the server refuses to subscribe.
func (s *Server) Fail(symbols ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fails = map[string]struct{}{}
	for _, symbol := range symbols {
		s.fails[symbol] = struct{}{}
	}
}

// NullFails makes a status event without failed symbols carry "fails": null
// instead of an empty list.
func (s *Server) NullFails(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nullFails = on
}

// Drop cuts the current connection without a close frame, as a network
// fault or a restarted server does.
func (s *Server) Drop() {
	s.mu.Lock()
	conn := s.current
	s.current = nil
	s.mu.Unlock()
	if conn != nil {
		_ = conn.CloseNow()
	}
}

// Push sends a text frame on the current connection.
func (s *Server) Push(text string) error {
	s.mu.Lock()
	conn := s.current
	s.mu.Unlock()
	if conn == nil {
		return errors.New("tdtest: no client is connected")
	}
	return conn.Write(s.ctx, websocket.MessageText, []byte(text))
}

// PushPrice sends a price event shaped like the documented one.
func (s *Server) PushPrice(symbol string, price float64, unixSeconds int64) error {
	event, err := json.Marshal(map[string]any{
		"event":     "price",
		"symbol":    symbol,
		"currency":  "USD",
		"exchange":  "FAKE",
		"type":      "Common Stock",
		"timestamp": unixSeconds,
		"price":     price,
	})
	if err != nil {
		return err
	}
	return s.Push(string(event))
}

// Handshakes returns every connection attempt so far, refused ones included.
func (s *Server) Handshakes() []Handshake {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Handshake(nil), s.handshakes...)
}

// Messages returns every client message so far, in the order read.
func (s *Server) Messages() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Message(nil), s.messages...)
}

// Closes returns, for every connection that has ended, the status of the
// close frame the client sent, or -1 if it sent none.
func (s *Server) Closes() []websocket.StatusCode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]websocket.StatusCode(nil), s.closes...)
}

// Connections returns how many handshakes were accepted so far.
func (s *Server) Connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	s.handlers.Add(1)
	defer s.handlers.Done()

	key := r.Header.Get("X-TD-APIKEY")
	s.mu.Lock()
	s.handshakes = append(s.handshakes, Handshake{Key: key, URL: r.RequestURI, At: time.Now()})
	refuse, hang := s.refuse, s.hang
	s.mu.Unlock()

	if hang {
		select {
		case <-r.Context().Done():
		case <-s.ctx.Done():
		}
		return
	}
	if refuse != 0 {
		http.Error(w, fmt.Sprintf(`{"code":%d,"message":"apikey %s is not allowed"}`, refuse, key), refuse)
		return
	}

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	// A subscribe message is allowed to be 1 MB.
	conn.SetReadLimit(2 << 20)

	s.mu.Lock()
	s.conns++
	id := s.conns
	s.current = conn
	s.mu.Unlock()

	for {
		_, data, err := conn.Read(s.ctx)
		if err != nil {
			s.mu.Lock()
			s.closes = append(s.closes, websocket.CloseStatus(err))
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		s.messages = append(s.messages, Message{Conn: id, Text: string(data), At: time.Now()})
		silent := s.silent
		s.mu.Unlock()
		if silent {
			continue
		}
		if err := conn.Write(s.ctx, websocket.MessageText, s.answer(data)); err != nil {
			return
		}
	}
}

// symbolInfo is an element of a status event's lists.
type symbolInfo struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
	Country  string `json:"country"`
	Type     string `json:"type"`
}

// answer returns the server's reply to a client message.
func (s *Server) answer(message []byte) []byte {
	var request struct {
		Action string `json:"action"`
		Params struct {
			Symbols string `json:"symbols"`
		} `json:"params"`
	}
	if err := json.Unmarshal(message, &request); err != nil {
		return []byte(`{"event":"error","message":"invalid message"}`)
	}
	switch request.Action {
	case "heartbeat":
		return []byte(`{"event":"heartbeat","status":"ok"}`)
	case "subscribe", "unsubscribe":
	default:
		return []byte(`{"event":"error","message":"unknown action"}`)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	reply := struct {
		Event   string       `json:"event"`
		Status  string       `json:"status"`
		Success []symbolInfo `json:"success"`
		Fails   []symbolInfo `json:"fails"`
	}{Event: request.Action + "-status", Status: "ok", Success: []symbolInfo{}}
	if !s.nullFails {
		reply.Fails = []symbolInfo{}
	}
	for _, symbol := range strings.Split(request.Params.Symbols, ",") {
		info := symbolInfo{Symbol: symbol, Exchange: "FAKE", Type: "Common Stock"}
		if _, fails := s.fails[symbol]; fails && request.Action == "subscribe" {
			reply.Fails = append(reply.Fails, info)
		} else {
			reply.Success = append(reply.Success, info)
		}
	}
	if len(reply.Success) == 0 {
		reply.Status = "error"
	}
	data, err := json.Marshal(reply)
	if err != nil {
		// Strings always marshal; this is a broken build.
		panic("tdtest: marshal status event: " + err.Error())
	}
	return data
}
