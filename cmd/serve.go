package cmd

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/rayzerlukas/td-hk-2026/app"
	"github.com/rayzerlukas/td-hk-2026/config"
	"github.com/rayzerlukas/td-hk-2026/pkg/httpx"
)

var serveCmd = &cobra.Command{
	Use:   "serve",
	Short: "Run the HTTP API and the engine",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cfg, err := config.Load(os.Getenv)
		if err != nil {
			return err
		}
		log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

		engine, err := app.New(cfg, log)
		if err != nil {
			return err
		}
		defer func() {
			if err := engine.Close(); err != nil {
				log.Error("close engine", "error", err)
			}
		}()

		ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		return httpx.Serve(ctx, log, cfg.Addr(), engine.Handler())
	},
}

func init() {
	rootCmd.AddCommand(serveCmd)
}
