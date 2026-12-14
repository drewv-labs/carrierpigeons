package cli

import (
	"fmt"

	"github.com/drewv-labs/carrierpigeons/pkg/buildinfo"
	"github.com/spf13/cobra"
)

var branchCmd = &cobra.Command{
	Use:   "branch",
	Short: "Print the short git commit hash of this binary",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		_, err := fmt.Fprintln(cmd.OutOrStdout(), buildinfo.BranchHash())
		return err
	},
}

func init() {
	rootCmd.AddCommand(branchCmd)
}
