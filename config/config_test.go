package config

import (
	"log/slog"
	"testing"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		want    Config
		wantErr bool
	}{
		{
			name: "defaults",
			env:  map[string]string{},
			want: Config{Port: 8080, DataDir: "./data", StreamEnabled: true, CreditsPerMinute: 590, LogLevel: slog.LevelInfo},
		},
		{
			name: "everything set",
			env: map[string]string{
				"PORT": "9000", "DATA_DIR": "/data", "LOG_LEVEL": "debug",
				"TWELVEDATA_API_KEY": "k", "STREAM_ENABLED": "false", "CREDITS_PER_MINUTE": "120",
			},
			want: Config{Port: 9000, DataDir: "/data", LogLevel: slog.LevelDebug, TwelveDataAPIKey: "k", CreditsPerMinute: 120},
		},
		{
			name: "stream switched on with true",
			env:  map[string]string{"STREAM_ENABLED": "true"},
			want: Config{Port: 8080, DataDir: "./data", StreamEnabled: true, CreditsPerMinute: 590, LogLevel: slog.LevelInfo},
		},
		{
			name: "stream switched on with 1",
			env:  map[string]string{"STREAM_ENABLED": "1"},
			want: Config{Port: 8080, DataDir: "./data", StreamEnabled: true, CreditsPerMinute: 590, LogLevel: slog.LevelInfo},
		},
		{
			name: "stream switched off with 0",
			env:  map[string]string{"STREAM_ENABLED": "0"},
			want: Config{Port: 8080, DataDir: "./data", CreditsPerMinute: 590, LogLevel: slog.LevelInfo},
		},
		{name: "stream neither on nor off", env: map[string]string{"STREAM_ENABLED": "yes"}, wantErr: true},
		{name: "stream switch in capitals", env: map[string]string{"STREAM_ENABLED": "TRUE"}, wantErr: true},
		{
			name: "key with surrounding white space is trimmed",
			env:  map[string]string{"TWELVEDATA_API_KEY": " k\n"},
			want: Config{Port: 8080, DataDir: "./data", LogLevel: slog.LevelInfo, TwelveDataAPIKey: "k", StreamEnabled: true, CreditsPerMinute: 590},
		},
		{
			name: "one credit per minute",
			env:  map[string]string{"CREDITS_PER_MINUTE": "1"},
			want: Config{Port: 8080, DataDir: "./data", StreamEnabled: true, CreditsPerMinute: 1, LogLevel: slog.LevelInfo},
		},
		{
			name: "all the credits the key allows",
			env:  map[string]string{"CREDITS_PER_MINUTE": "610"},
			want: Config{Port: 8080, DataDir: "./data", StreamEnabled: true, CreditsPerMinute: 610, LogLevel: slog.LevelInfo},
		},
		{name: "no credits", env: map[string]string{"CREDITS_PER_MINUTE": "0"}, wantErr: true},
		{name: "more credits than the key allows", env: map[string]string{"CREDITS_PER_MINUTE": "611"}, wantErr: true},
		{name: "credits not a number", env: map[string]string{"CREDITS_PER_MINUTE": "many"}, wantErr: true},
		{name: "port not a number", env: map[string]string{"PORT": "http"}, wantErr: true},
		{name: "port out of range", env: map[string]string{"PORT": "70000"}, wantErr: true},
		{name: "unknown log level", env: map[string]string{"LOG_LEVEL": "loud"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Load(env(tt.env))
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("Load() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestAddr(t *testing.T) {
	if got := (Config{Port: 8080}).Addr(); got != ":8080" {
		t.Errorf("Addr() = %q, want %q", got, ":8080")
	}
}
