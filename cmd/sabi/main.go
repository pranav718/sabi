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

	root.AddCommand(newVersionCmd(), newServeCmd(), newDemoCmd(), newDevCmd(), newRunCmd(), newCheckCmd(), newChangesCmd(), newShareCmd(), newMCPCmd(), newTailCmd(), newQueryCmd(), newTraceCmd(), newStatusCmd(), newAlertsCmd(), newDiffCmd(), newExplainCmd(), newServicesCmd(), newLogsCmd(), newMetricsCmd(), newTopologyCmd())
	return root
}

func addAuthTokenFlag(cmd *cobra.Command) {
	// Keep the secret out of Cobra's default value and generated help.
	cmd.Flags().String("auth-token", "", "Bearer token (defaults to SABI_AUTH_TOKEN, empty disables authentication)")
}

func authToken(cmd *cobra.Command) string {
	if cmd.Flags().Changed("auth-token") {
		token, _ := cmd.Flags().GetString("auth-token")
		return token
	}
	return os.Getenv("SABI_AUTH_TOKEN")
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

type exitStatus int

func (e exitStatus) Error() string { return fmt.Sprintf("command exited with status %d", e) }

func main() {
	if err := newRootCmd().Execute(); err != nil {
		if code, ok := err.(exitStatus); ok {
			os.Exit(int(code))
		}
		os.Exit(1)
	}
}
