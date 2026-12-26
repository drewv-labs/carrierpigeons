package observers

import (
	"context"
	"errors"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/drewv-labs/carrierpigeons/pkg/core"
)

type cachedTenstorrentDevice struct {
	componentID string
	classDir    string
	hwmonDir    string

	// Cached static identity & link descriptors (emitted in Params).
	arch         string
	cardType     string
	fwBundleVer  string
	m3AppFWVer   string
	asicID       string
	serial       string
	pciBusID     string
	pciLinkSpeed string
	pciLinkWidth string

	// Pre-probed class attribute flags.
	hasAIClk     bool
	hasARCClk    bool
	hasAXIClk    bool
	hasHeartbeat bool
	hasThermTrip bool

	// Pre-probed hwmon attribute flags.
	hasTemp1       bool
	temp1FaultPath string
	hasTemp1Max    bool
	hasPower1      bool
	hasPower1Max   bool
	hasVCore       bool
	hasVCoreMax    bool
	hasCurr1       bool
	hasCurr1Max    bool
	hasFan1        bool
	hasPWM1        bool
}

type tenstorrentSysfsEntry struct {
	discoveredAt time.Time
	dirty        bool
	devices      []cachedTenstorrentDevice
}

type tenstorrentSysfsCache struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]*tenstorrentSysfsEntry
}

func newTenstorrentSysfsCache() *tenstorrentSysfsCache {
	return &tenstorrentSysfsCache{
		now:     time.Now,
		entries: make(map[string]*tenstorrentSysfsEntry),
	}
}

var defaultTenstorrentSysfsCache = newTenstorrentSysfsCache()

func readSysfsTrimmed(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func readSysfsUint64Checked(path string) (uint64, bool, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false, errors.Is(err, os.ErrNotExist)
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, false, false
	}
	return v, true, false
}

func extractTenstorrentIndex(base string) string {
	if idx := strings.LastIndex(base, "!"); idx >= 0 && idx+1 < len(base) {
		return base[idx+1:]
	}
	trimmed := strings.TrimPrefix(base, "tenstorrent")
	trimmed = strings.TrimLeft(trimmed, "-_!")
	if trimmed != "" {
		return trimmed
	}
	return base
}

func isKnownTenstorrentArch(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "blackhole", "wormhole", "grayskull":
		return true
	default:
		return false
	}
}

func tenstorrentArchFromPCIID(pciDeviceID string) string {
	switch strings.ToLower(strings.TrimSpace(pciDeviceID)) {
	case "0xb140":
		return "blackhole"
	case "0x401e":
		return "wormhole"
	case "0xfaca":
		return "grayskull"
	default:
		return ""
	}
}

func discoverSysfsTenstorrentDevices(sysRoot string) []string {
	if sysRoot == "" {
		return nil
	}
	entries, err := filepath.Glob(filepath.Join(sysRoot, "class", "tenstorrent", "*"))
	if err != nil || len(entries) == 0 {
		return nil
	}
	slices.Sort(entries)

	out := make([]string, 0, len(entries))
	for _, entry := range entries {
		base := filepath.Base(entry)
		if !strings.HasPrefix(base, "tenstorrent") {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func hasSysfsTenstorrent(sysRoot string) bool {
	return len(discoverSysfsTenstorrentDevices(sysRoot)) > 0
}

func resolveTenstorrentPCIBusID(devDir string) string {
	resolved, err := filepath.EvalSymlinks(devDir)
	if err != nil {
		return ""
	}
	base := filepath.Base(resolved)
	// Match standard PCI BDF format (e.g. "0000:01:00.0").
	if strings.Count(base, ":") == 2 && strings.Contains(base, ".") {
		return base
	}
	return ""
}

func discoverCachedTenstorrentDevices(sysRoot string) []cachedTenstorrentDevice {
	classPaths := discoverSysfsTenstorrentDevices(sysRoot)
	devices := make([]cachedTenstorrentDevice, 0, len(classPaths))

	for _, classDir := range classPaths {
		idx := extractTenstorrentIndex(filepath.Base(classDir))
		if idx == "" {
			continue
		}

		devDir := filepath.Join(classDir, "device")
		hwmons, _ := filepath.Glob(filepath.Join(devDir, "hwmon", "hwmon*"))
		slices.Sort(hwmons)

		hwmonDir := ""
		hwmonName := ""
		if len(hwmons) > 0 {
			hwmonDir = hwmons[0]
			hwmonName = strings.ToLower(readSysfsTrimmed(filepath.Join(hwmonDir, "name")))
		}

		arch := ""
		if isKnownTenstorrentArch(hwmonName) {
			arch = hwmonName
		} else if pciArch := tenstorrentArchFromPCIID(readSysfsTrimmed(filepath.Join(devDir, "device"))); pciArch != "" {
			arch = pciArch
		}
		if arch == "" {
			arch = "npu"
		}

		componentID := "tenstorrent-" + arch + "-" + idx
		if core.ValidateTopicToken(componentID) != nil {
			continue
		}

		dev := cachedTenstorrentDevice{
			componentID:  componentID,
			classDir:     classDir,
			hwmonDir:     hwmonDir,
			arch:         arch,
			cardType:     readSysfsTrimmed(filepath.Join(classDir, "tt_card_type")),
			fwBundleVer:  readSysfsTrimmed(filepath.Join(classDir, "tt_fw_bundle_ver")),
			m3AppFWVer:   readSysfsTrimmed(filepath.Join(classDir, "tt_m3app_fw_ver")),
			asicID:       readSysfsTrimmed(filepath.Join(classDir, "tt_asic_id")),
			serial:       readSysfsTrimmed(filepath.Join(classDir, "tt_serial")),
			pciBusID:     resolveTenstorrentPCIBusID(devDir),
			pciLinkSpeed: readSysfsTrimmed(filepath.Join(devDir, "current_link_speed")),
			pciLinkWidth: readSysfsTrimmed(filepath.Join(devDir, "current_link_width")),
			hasAIClk:     pathExists(filepath.Join(classDir, "tt_aiclk")),
			hasARCClk:    pathExists(filepath.Join(classDir, "tt_arcclk")),
			hasAXIClk:    pathExists(filepath.Join(classDir, "tt_axiclk")),
			hasHeartbeat: pathExists(filepath.Join(classDir, "tt_heartbeat")),
			hasThermTrip: pathExists(filepath.Join(classDir, "tt_therm_trip_count")),
		}

		if hwmonDir != "" {
			temp1Path := filepath.Join(hwmonDir, "temp1_input")
			dev.hasTemp1 = pathExists(temp1Path)
			dev.temp1FaultPath = hwmonFaultPathForInput(temp1Path)
			dev.hasTemp1Max = pathExists(filepath.Join(hwmonDir, "temp1_max"))
			dev.hasPower1 = pathExists(filepath.Join(hwmonDir, "power1_input"))
			dev.hasPower1Max = pathExists(filepath.Join(hwmonDir, "power1_max"))
			dev.hasVCore = pathExists(filepath.Join(hwmonDir, "in0_input"))
			dev.hasVCoreMax = pathExists(filepath.Join(hwmonDir, "in0_max"))
			dev.hasCurr1 = pathExists(filepath.Join(hwmonDir, "curr1_input"))
			dev.hasCurr1Max = pathExists(filepath.Join(hwmonDir, "curr1_max"))
			dev.hasFan1 = pathExists(filepath.Join(hwmonDir, "fan1_input"))
			dev.hasPWM1 = pathExists(filepath.Join(hwmonDir, "pwm1"))
		}

		devices = append(devices, dev)
	}

	return devices
}

func (c *tenstorrentSysfsCache) getDevices(sysRoot string, forceRefresh bool) ([]cachedTenstorrentDevice, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	if !forceRefresh {
		if entry, ok := c.entries[sysRoot]; ok && !entry.dirty && now.Sub(entry.discoveredAt) < sysfsDiscoveryTTL {
			return entry.devices, false
		}
	}
	devices := discoverCachedTenstorrentDevices(sysRoot)
	c.entries[sysRoot] = &tenstorrentSysfsEntry{
		discoveredAt: now,
		devices:      devices,
	}
	return devices, true
}

func (c *tenstorrentSysfsCache) markDirty(sysRoot string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.entries[sysRoot]; ok {
		entry.dirty = true
	}
}

func (c *tenstorrentSysfsCache) collectSamples(sysRoot, nodeID string) ([]*core.CTDPayload, bool) {
	readPass := func(devices []cachedTenstorrentDevice) ([]*core.CTDPayload, bool) {
		var payloads []*core.CTDPayload
		missingErr := false

		for _, dev := range devices {
			ev := core.NewCTDPayload(nodeID, dev.componentID, "active")

			if dev.hwmonDir != "" {
				if dev.hasTemp1 && !isHwmonTempFault(dev.temp1FaultPath) {
					raw, err := os.ReadFile(filepath.Join(dev.hwmonDir, "temp1_input"))
					if err != nil {
						if errors.Is(err, os.ErrNotExist) {
							missingErr = true
						}
					} else if tempC, ok := parseSysfsMillidegreeTemp(raw); ok {
						ev.AddMetric("temperature_c", tempC)
					}
				}
				if dev.hasTemp1Max {
					raw, err := os.ReadFile(filepath.Join(dev.hwmonDir, "temp1_max"))
					if err != nil {
						if errors.Is(err, os.ErrNotExist) {
							missingErr = true
						}
					} else if tempMaxC, ok := parseSysfsMillidegreeTemp(raw); ok {
						ev.AddMetric("temperature_max_c", tempMaxC)
					}
				}
				if dev.hasPower1 {
					if microW, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "power1_input")); rMissing {
						missingErr = true
					} else if ok && microW >= 0 {
						ev.AddMetric("power_w", math.Round((microW/1_000_000.0)*10)/10)
					}
				}
				if dev.hasPower1Max {
					if microW, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "power1_max")); rMissing {
						missingErr = true
					} else if ok && microW > 0 {
						ev.AddMetric("power_limit_w", math.Round((microW/1_000_000.0)*10)/10)
					}
				}
				if dev.hasVCore {
					if milliV, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "in0_input")); rMissing {
						missingErr = true
					} else if ok && milliV >= 0 {
						ev.AddMetric("vcore_v", math.Round(milliV)/1000.0)
					}
				}
				if dev.hasVCoreMax {
					if milliV, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "in0_max")); rMissing {
						missingErr = true
					} else if ok && milliV > 0 {
						ev.AddMetric("vcore_max_v", math.Round(milliV)/1000.0)
					}
				}
				if dev.hasCurr1 {
					if milliA, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "curr1_input")); rMissing {
						missingErr = true
					} else if ok && milliA >= 0 {
						ev.AddMetric("current_a", math.Round((milliA/1000.0)*100)/100)
					}
				}
				if dev.hasCurr1Max {
					if milliA, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "curr1_max")); rMissing {
						missingErr = true
					} else if ok && milliA > 0 {
						ev.AddMetric("current_limit_a", math.Round((milliA/1000.0)*100)/100)
					}
				}
				if dev.hasFan1 {
					if rpm, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.hwmonDir, "fan1_input")); rMissing {
						missingErr = true
					} else if ok && rpm >= minValidFanRPM && rpm <= maxValidFanRPM {
						ev.AddMetric("fan_rpm", int(math.Round(rpm)))
					}
				}
				if dev.hasPWM1 {
					if pwmPct, ok, rMissing := readHwmonPWMPctChecked(filepath.Join(dev.hwmonDir, "pwm1")); rMissing {
						missingErr = true
					} else if ok {
						ev.AddMetric("fan_speed_pct", pwmPct)
					}
				}
			}

			if dev.hasAIClk {
				if mhz, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.classDir, "tt_aiclk")); rMissing {
					missingErr = true
				} else if ok && mhz >= 0 {
					ev.AddMetric("aiclk_mhz", mhz)
				}
			}
			if dev.hasARCClk {
				if mhz, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.classDir, "tt_arcclk")); rMissing {
					missingErr = true
				} else if ok && mhz >= 0 {
					ev.AddMetric("arcclk_mhz", mhz)
				}
			}
			if dev.hasAXIClk {
				if mhz, ok, rMissing := readSysfsFloatChecked(filepath.Join(dev.classDir, "tt_axiclk")); rMissing {
					missingErr = true
				} else if ok && mhz >= 0 {
					ev.AddMetric("axiclk_mhz", mhz)
				}
			}
			if dev.hasHeartbeat {
				if hb, ok, rMissing := readSysfsUint64Checked(filepath.Join(dev.classDir, "tt_heartbeat")); rMissing {
					missingErr = true
				} else if ok {
					ev.AddMetric("heartbeat", hb)
				}
			}
			if dev.hasThermTrip {
				if trips, ok, rMissing := readSysfsUint64Checked(filepath.Join(dev.classDir, "tt_therm_trip_count")); rMissing {
					missingErr = true
				} else if ok {
					ev.AddMetric("therm_trip_count", trips)
				}
			}

			if len(ev.Metrics) == 0 {
				continue
			}

			if dev.arch != "" {
				ev.AddParam("arch", dev.arch)
			}
			if dev.cardType != "" {
				ev.AddParam("card_type", dev.cardType)
			}
			if dev.fwBundleVer != "" {
				ev.AddParam("fw_bundle_ver", dev.fwBundleVer)
			}
			if dev.m3AppFWVer != "" {
				ev.AddParam("m3app_fw_ver", dev.m3AppFWVer)
			}
			if dev.asicID != "" {
				ev.AddParam("asic_id", dev.asicID)
			}
			if dev.serial != "" {
				ev.AddParam("serial", dev.serial)
			}
			if dev.pciBusID != "" {
				ev.AddParam("pci_bus_id", dev.pciBusID)
			}
			if dev.pciLinkSpeed != "" {
				ev.AddParam("pci_link_speed", dev.pciLinkSpeed)
			}
			if dev.pciLinkWidth != "" {
				ev.AddParam("pci_link_width", dev.pciLinkWidth)
			}

			payloads = append(payloads, ev)
		}

		return payloads, missingErr
	}

	devices, refreshed := c.getDevices(sysRoot, false)
	payloads, missingErr := readPass(devices)
	if missingErr && !refreshed {
		devices, _ = c.getDevices(sysRoot, true)
		payloads, missingErr = readPass(devices)
	}
	if missingErr {
		c.markDirty(sysRoot)
	}
	return payloads, missingErr
}

// observeNPUTenstorrent reads Tenstorrent accelerator telemetry (Blackhole, Wormhole, Grayskull)
// directly from Linux `/sys/class/tenstorrent/tenstorrent!*` and its PCI hwmon interface without
// spawning Python `tt-smi` subprocesses or contending on `/dev/tenstorrent/*`.
func observeNPUTenstorrent(ctx context.Context, pub core.TelemetryPublisher, nodeID string) {
	observeNPUTenstorrentWithRoot(ctx, pub, nodeID, "/sys", defaultTenstorrentSysfsCache)
}

func observeNPUTenstorrentWithRoot(ctx context.Context, pub core.TelemetryPublisher, nodeID, sysRoot string, cache *tenstorrentSysfsCache) {
	if cache == nil {
		cache = defaultTenstorrentSysfsCache
	}
	runPeriodicObserver(ctx, true, func() {
		payloads, _ := cache.collectSamples(sysRoot, nodeID)
		for _, ev := range payloads {
			if err := pub.Publish(ev); err != nil {
				log.Printf("[Tenstorrent NPU Observer] Publish failed for %s: %v", ev.Component, err)
			}
		}
	})
}
