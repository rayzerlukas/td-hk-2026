// Package cmd defines the run modes of the engine as cobra commands.
package cmd

import (
	"context"
	"os"

	"github.com/spf13/cobra"
)

var rootCmd = &cobra.Command{
	Use:           "engine",
	Short:         "Alert engine for Twelve Data market events",
	SilenceUsage:  true,
	SilenceErrors: true,
}

// Execute runs the command named on the command line and exits non-zero on error.
func Execute() {
	if err := rootCmd.ExecuteContext(context.Background()); err != nil {
		_, _ = os.Stderr.WriteString("engine: " + err.Error() + "\n")
		os.Exit(1)
	}
}
