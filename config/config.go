// Package config reads the engine's configuration from the environment.
package config

import (
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
)

const (
	// maxCreditsPerMinute is what the Twelve Data key allows.
	maxCreditsPerMinute     = 610
	defaultCreditsPerMinute = 590
)

// Config is everything the engine needs to know about its surroundings.
type Config struct {
	// Port is the TCP port the HTTP API listens on.
	Port int
	// DataDir holds the SQLite database; it must survive restarts.
	DataDir string
	// TwelveDataAPIKey authenticates REST and WebSocket calls to Twelve Data.
	TwelveDataAPIKey string
	// StreamEnabled says whether to connect to the live price stream. A key
	// allows three connections, so local runs can leave the stream to the
	// deployed engine.
	StreamEnabled bool
	// CreditsPerMinute is how many Twelve Data REST credits the engine spends
	// per clock minute at most. The default stays below what the key allows,
	// so that a call counted in the neighbouring minute does not cost a 429.
	CreditsPerMinute int
	// LogLevel is the minimum level written to the log.
	LogLevel slog.Level
}

// Load builds a Config from getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		Port:    8080,
		DataDir: "./data",
		// Trimmed: a secret pasted with a trailing newline is not a valid
		// header value, and the stream would never connect.
		TwelveDataAPIKey: strings.TrimSpace(getenv("TWELVEDATA_API_KEY")),
		StreamEnabled:    true,
		CreditsPerMinute: defaultCreditsPerMinute,
		LogLevel:         slog.LevelInfo,
	}
	if v := getenv("PORT"); v != "" {
		port, err := strconv.Atoi(v)
		if err != nil || port < 1 || port > 65535 {
			return Config{}, fmt.Errorf("PORT: %q is not a TCP port", v)
		}
		cfg.Port = port
	}
	if v := getenv("DATA_DIR"); v != "" {
		cfg.DataDir = v
	}
	switch v := getenv("STREAM_ENABLED"); v {
	case "", "true", "1":
	case "false", "0":
		cfg.StreamEnabled = false
	default:
		return Config{}, fmt.Errorf("STREAM_ENABLED: %q is not true, false, 1 or 0", v)
	}
	if v := getenv("CREDITS_PER_MINUTE"); v != "" {
		credits, err := strconv.Atoi(v)
		if err != nil || credits < 1 || credits > maxCreditsPerMinute {
			return Config{}, fmt.Errorf("CREDITS_PER_MINUTE: %q is not a whole number between 1 and %d", v, maxCreditsPerMinute)
		}
		cfg.CreditsPerMinute = credits
	}
	if v := getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			return Config{}, fmt.Errorf("LOG_LEVEL: %q is not debug, info, warn or error", v)
		}
	}
	return cfg, nil
}

// Addr is the listen address of the HTTP API.
func (c Config) Addr() string {
	return net.JoinHostPort("", strconv.Itoa(c.Port))
}
