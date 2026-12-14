package buildinfo

import (
	"bytes"
	"runtime/debug"
	"strings"
	"testing"
)

func TestBranchHashResolutionOrder(t *testing.T) {
	origCommit := Commit
	origRead := readBuildInfo
	t.Cleanup(func() {
		Commit = origCommit
		readBuildInfo = origRead
	})

	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{
			Settings: []debug.BuildSetting{
				{Key: "vcs.revision", Value: "adef2c1987654321000000000000000000000000"},
			},
		}, true
	}

	// 1. ldflags Commit takes precedence over vcs.revision and truncates full hex SHA to 7 chars.
	Commit = "3bb49a0123456789abcdef0123456789abcdef01"
	if got := BranchHash(); got != "3bb49a0" {
		t.Fatalf("expected 3bb49a0 from full Commit SHA, got %q", got)
	}

	// 2. Short ldflags Commit is preserved as-is.
	Commit = "9f8e7d6"
	if got := BranchHash(); got != "9f8e7d6" {
		t.Fatalf("expected 9f8e7d6 from short Commit, got %q", got)
	}

	// 3. Falls back to vcs.revision when Commit is empty.
	Commit = ""
	if got := BranchHash(); got != "adef2c1" {
		t.Fatalf("expected adef2c1 from vcs.revision, got %q", got)
	}

	// 4. Falls back to "unknown" when neither Commit nor vcs.revision is present.
	readBuildInfo = func() (*debug.BuildInfo, bool) {
		return &debug.BuildInfo{}, true
	}
	if got := BranchHash(); got != "unknown" {
		t.Fatalf("expected unknown fallback, got %q", got)
	}
}

func TestHandleBranchSubcommand(t *testing.T) {
	origCommit := Commit
	t.Cleanup(func() { Commit = origCommit })
	Commit = "adef2c1"

	var out bytes.Buffer
	handled, err := HandleBranchSubcommand([]string{"--config", "foo.toml"}, "pigeoneer", &out)
	if handled || err != nil {
		t.Fatalf("expected non-branch args unhandled, got handled=%v err=%v", handled, err)
	}

	handled, err = HandleBranchSubcommand([]string{"branch"}, "pigeoneer", &out)
	if !handled || err != nil {
		t.Fatalf("expected branch handled cleanly, got handled=%v err=%v", handled, err)
	}
	if out.String() != "adef2c1\n" {
		t.Fatalf("expected 'adef2c1\\n', got %q", out.String())
	}

	out.Reset()
	handled, err = HandleBranchSubcommand([]string{"branch", "--help"}, "pigeoneer", &out)
	if !handled || err != nil {
		t.Fatalf("expected branch --help handled cleanly, got handled=%v err=%v", handled, err)
	}
	if !strings.Contains(out.String(), "pigeoneer branch") {
		t.Fatalf("expected usage text, got %q", out.String())
	}

	out.Reset()
	handled, err = HandleBranchSubcommand([]string{"branch", "--bogus"}, "pigeoneer", &out)
	if !handled || err == nil {
		t.Fatalf("expected error for extra arg, got handled=%v err=%v", handled, err)
	}
}
