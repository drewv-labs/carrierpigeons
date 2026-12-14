package cli

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/drewv-labs/carrierpigeons/pkg/brand"
	"github.com/drewv-labs/carrierpigeons/pkg/buildinfo"
)

func TestBranchCommandPrintsCommitWithoutConfig(t *testing.T) {
	origCommit := buildinfo.Commit
	t.Cleanup(func() { buildinfo.Commit = origCommit })
	buildinfo.Commit = "3bb49a0123456789abcdef0123456789abcdef01"

	// Isolate HOME/XDG and pass a non-existent --config to prove `branch`
	// never requires a valid workstation config or mesh profile.
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	cmd := NewRootCommand(brand.Spec{
		ProductName: "CustomMesh",
		CLIName:     "customcli",
	})
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"--config", filepath.Join(t.TempDir(), "missing.toml"), "branch"})

	if err := cmd.Execute(); err != nil {
		t.Fatalf("branch command failed: %v (stderr=%q)", err, stderr.String())
	}
	if got := stdout.String(); got != "3bb49a0\n" {
		t.Fatalf("expected '3bb49a0\\n', got %q", got)
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected empty stderr, got %q", stderr.String())
	}
}

func TestBranchCommandRejectsExtraArgs(t *testing.T) {
	cmd := NewRootCommand(brand.Default())
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	cmd.SetArgs([]string{"branch", "extra"})

	if err := cmd.Execute(); err == nil {
		t.Fatal("expected error for unexpected positional argument")
	}
}
