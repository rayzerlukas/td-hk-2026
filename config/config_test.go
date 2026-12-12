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
			want: Config{Port: 8080, DataDir: "./data", LogLevel: slog.LevelInfo},
		},
		{
			name: "everything set",
			env: map[string]string{
				"PORT": "9000", "DATA_DIR": "/data", "LOG_LEVEL": "debug",
				"TWELVEDATA_API_KEY": "k", "EVAL_TOKEN": "t",
			},
			want: Config{Port: 9000, DataDir: "/data", LogLevel: slog.LevelDebug, TwelveDataAPIKey: "k", EvalToken: "t"},
		},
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
