package core

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

const linuxOnlineCPUPath = "/sys/devices/system/cpu/online"

// ParseCPUListCount parses a Linux sysfs CPU list (e.g., "0-15", "0-7,8-15", "0,2,4-7")
// and returns the total count of online logical CPUs/harts.
func ParseCPUListCount(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	total := 0
	for part := range strings.SplitSeq(s, ",") {
		tok := strings.TrimSpace(part)
		if tok == "" {
			return 0, false
		}
		if loStr, hiStr, hasDash := strings.Cut(tok, "-"); hasDash {
			lo, errLo := strconv.Atoi(strings.TrimSpace(loStr))
			hi, errHi := strconv.Atoi(strings.TrimSpace(hiStr))
			if errLo != nil || errHi != nil || lo < 0 || hi < lo {
				return 0, false
			}
			total += (hi - lo) + 1
		} else {
			v, err := strconv.Atoi(tok)
			if err != nil || v < 0 {
				return 0, false
			}
			total++
		}
	}
	if total <= 0 {
		return 0, false
	}
	return total, true
}

// OnlineCPUCountFromPath reads a Linux sysfs CPU list file and returns its parsed hart count,
// falling back to runtime.NumCPU() if unreadable or malformed.
func OnlineCPUCountFromPath(path string) int {
	if raw, err := os.ReadFile(path); err == nil {
		if n, ok := ParseCPUListCount(string(raw)); ok && n > 0 {
			return n
		}
	}
	return runtime.NumCPU()
}

// OnlineCPUCount returns the total number of online logical CPUs/harts on the host.
// On Linux, runtime.NumCPU() reflects sched_getaffinity (which only exposes 8 X100 harts
// on heterogeneous 16-hart SpacemiT K3 systems where cpu8-15 are A100 AI harts), so we
// read /sys/devices/system/cpu/online directly and fall back to runtime.NumCPU().
func OnlineCPUCount() int {
	if runtime.GOOS == "linux" {
		return OnlineCPUCountFromPath(linuxOnlineCPUPath)
	}
	return runtime.NumCPU()
}
