package main

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/drewv-labs/carrierpigeons/pkg/buildinfo"
)

func TestRunWithContextRedactsDSNCredentialsOnConnectError(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "pigeons.toml")
	secretDSN := "postgres://pigeoncare_ro:superSecretMCPPass99@127.0.0.1:1/pigeons_ctd\n?sslmode=disable"

	err := runWithContext(context.Background(), []string{
		"--config", cfgPath,
		"--db-url", secretDSN,
	})
	if err == nil {
		t.Fatal("expected DB parse/connect error for invalid DSN")
	}
	msg := err.Error()
	if strings.Contains(msg, "superSecretMCPPass99") {
		t.Fatalf("pigeonmcp startup error leaked DSN password: %s", msg)
	}
}

func TestRunWithContextBranchSubcommand(t *testing.T) {
	origCommit := buildinfo.Commit
	origOut := stdoutWriter
	t.Cleanup(func() {
		buildinfo.Commit = origCommit
		stdoutWriter = origOut
	})

	buildinfo.Commit = "adef2c1"
	var out bytes.Buffer
	stdoutWriter = &out

	if err := runWithContext(context.Background(), []string{"branch"}); err != nil {
		t.Fatalf("pigeonmcp branch failed: %v", err)
	}
	if out.String() != "adef2c1\n" {
		t.Fatalf("expected 'adef2c1\\n', got %q", out.String())
	}
}
