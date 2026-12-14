package buildinfo

import (
	"fmt"
	"io"
	"runtime/debug"
	"strings"
)

// Commit can be injected at link time via:
//
//	-ldflags "-X github.com/drewv-labs/carrierpigeons/pkg/buildinfo.Commit=$(git rev-parse --short=7 HEAD)"
var Commit string

var readBuildInfo = debug.ReadBuildInfo

// BranchHash returns the short git commit hash baked into the binary via
// link-time Commit injection or Go's embedded VCS build info (vcs.revision).
// Returns "unknown" when neither source is available.
func BranchHash() string {
	if h := normalizeHash(Commit); h != "" {
		return h
	}
	if bi, ok := readBuildInfo(); ok && bi != nil {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" {
				if h := normalizeHash(s.Value); h != "" {
					return h
				}
			}
		}
	}
	return "unknown"
}

// HandleBranchSubcommand handles the `<bin> branch` subcommand for non-Cobra
// binaries. It returns handled=true when args[0] is "branch".
func HandleBranchSubcommand(args []string, binName string, stdout io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "branch" {
		return false, nil
	}
	if len(args) == 2 && (args[1] == "-h" || args[1] == "--help" || args[1] == "help") {
		_, err := fmt.Fprintf(stdout, "Usage:\n  %s branch    Print the short git commit hash of this binary\n", binName)
		return true, err
	}
	if len(args) > 1 {
		return true, fmt.Errorf("unknown argument for '%s branch': %s (try '%s branch --help')", binName, args[1], binName)
	}
	_, err := fmt.Fprintln(stdout, BranchHash())
	return true, err
}

func normalizeHash(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) > 7 && isHex(s) {
		return s[:7]
	}
	return s
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
