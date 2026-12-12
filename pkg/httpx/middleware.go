// Package httpx holds the HTTP plumbing shared by all controllers: the
// middleware chain, JSON error responses and the server lifecycle.
package httpx

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Error writes the error body every non-2xx response uses: {"error": "..."}.
// The message is written as it is, without the HTML escaping gin's default
// JSON applies: a reason like "expected <endpoint>.<path>" is read by people
// and agents, not rendered by a browser.
func Error(c *gin.Context, status int, message string) {
	c.Abort()
	c.PureJSON(status, gin.H{"error": message})
}

// Recovery turns a panic in a handler into a logged 500 instead of a dropped
// connection.
func Recovery(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			r := recover()
			if r == nil {
				return
			}
			log.ErrorContext(c.Request.Context(), "panic in handler",
				"panic", r, "method", c.Request.Method, "path", c.Request.URL.Path)
			if c.Writer.Written() {
				// The response has started; a second status line would corrupt it.
				c.Abort()
				return
			}
			Error(c, http.StatusInternalServerError, "internal error")
		}()
		c.Next()
	}
}

// RequestLog writes one line per request after it has been served.
func RequestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		log.InfoContext(c.Request.Context(), "request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", float64(time.Since(start).Microseconds())/1000,
		)
	}
}

// BodyLimit rejects request bodies larger than maxBytes while they are read.
func BodyLimit(maxBytes int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBytes)
		c.Next()
	}
}
