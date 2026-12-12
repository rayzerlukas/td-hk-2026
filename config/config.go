// Package config reads the engine's configuration from the environment.
package config

import (
	"fmt"
	"log/slog"
	"net"
	"strconv"
)

// Config is everything the engine needs to know about its surroundings.
type Config struct {
	// Port is the TCP port the HTTP API listens on.
	Port int
	// DataDir holds the SQLite database; it must survive restarts.
	DataDir string
	// TwelveDataAPIKey authenticates REST and WebSocket calls to Twelve Data.
	TwelveDataAPIKey string
	// EvalToken is the bearer token required by POST /eval/ticks. When empty
	// the endpoint rejects every request.
	EvalToken string
	// LogLevel is the minimum level written to the log.
	LogLevel slog.Level
}

// Load builds a Config from getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		Port:             8080,
		DataDir:          "./data",
		TwelveDataAPIKey: getenv("TWELVEDATA_API_KEY"),
		EvalToken:        getenv("EVAL_TOKEN"),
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
