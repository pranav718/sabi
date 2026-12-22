package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:          "sabi",
		Short:        "Single-binary, zero-config OpenTelemetry observability and storage engine",
		SilenceUsage: true,
	}

	root.AddCommand(newVersionCmd(), newServeCmd(), newTailCmd(), newQueryCmd(), newTraceCmd(), newStatusCmd(), newAlertsCmd(), newDiffCmd(), newServicesCmd(), newLogsCmd(), newMetricsCmd(), newTopologyCmd())
	return root
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the sabi version and build metadata",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "sabi %s (commit: %s, built: %s)\n", version, commit, date)
			return err
		},
	}
}

func main() {
	if err := newRootCmd().Execute(); err != nil {
		os.Exit(1)
	}
}
