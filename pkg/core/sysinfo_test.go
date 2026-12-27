package core

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestParseCPUListCount(t *testing.T) {
	cases := []struct {
		name   string
		input  string
		want   int
		wantOK bool
	}{
		{name: "single_hart", input: "0\n", want: 1, wantOK: true},
		{name: "contiguous_16_harts", input: "0-15\n", want: 16, wantOK: true},
		{name: "split_clusters", input: "0-7,8-15", want: 16, wantOK: true},
		{name: "mixed_single_and_range", input: "0,2-3,8-11\n", want: 7, wantOK: true},
		{name: "empty", input: "  \n", want: 0, wantOK: false},
		{name: "reversed_range", input: "8-4", want: 0, wantOK: false},
		{name: "negative", input: "-1-3", want: 0, wantOK: false},
		{name: "garbage", input: "abc", want: 0, wantOK: false},
		{name: "trailing_comma", input: "0-7,", want: 0, wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParseCPUListCount(tc.input)
			if ok != tc.wantOK || got != tc.want {
				t.Fatalf("ParseCPUListCount(%q) = (%d, %v), want (%d, %v)", tc.input, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestOnlineCPUCountFromPath(t *testing.T) {
	tmpDir := t.TempDir()
	onlineFile := filepath.Join(tmpDir, "online")
	if err := os.WriteFile(onlineFile, []byte("0-15\n"), 0o644); err != nil {
		t.Fatalf("write online file: %v", err)
	}
	if got := OnlineCPUCountFromPath(onlineFile); got != 16 {
		t.Fatalf("expected 16 online harts from sysfs file, got %d", got)
	}

	badFile := filepath.Join(tmpDir, "bad")
	if err := os.WriteFile(badFile, []byte("corrupt"), 0o644); err != nil {
		t.Fatalf("write bad file: %v", err)
	}
	if got := OnlineCPUCountFromPath(badFile); got != runtime.NumCPU() {
		t.Fatalf("expected fallback runtime.NumCPU()=%d on corrupt file, got %d", runtime.NumCPU(), got)
	}

	if got := OnlineCPUCountFromPath(filepath.Join(tmpDir, "missing")); got != runtime.NumCPU() {
		t.Fatalf("expected fallback runtime.NumCPU()=%d on missing file, got %d", runtime.NumCPU(), got)
	}
}
