package observers

import (
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/drewv-labs/carrierpigeons/pkg/core"
)

func writeSysfsFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
}

func TestObserveSysfsCoolingSoCPWMFan(t *testing.T) {
	sysRoot := t.TempDir()
	// Simulate RISC-V SBC / SiFive P550 SOM PWM fan controller
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "pwmfan\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "3120\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/pwm1", "128\n")

	ev := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
	observeSysfsCooling(sysRoot, ev)

	if got, ok := ev.Metrics["cpu_fan_rpm"].(int); !ok || got != 3120 {
		t.Fatalf("expected cpu_fan_rpm=3120, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	if got, ok := ev.Metrics["cpu_fan_pwm_pct"].(float64); !ok || got != 50.2 {
		t.Fatalf("expected cpu_fan_pwm_pct=50.2, got %v", ev.Metrics["cpu_fan_pwm_pct"])
	}
	fans, ok := ev.Metrics["fans_rpm"].(map[string]int)
	if !ok || fans["pwmfan:fan1"] != 3120 {
		t.Fatalf("expected fans_rpm[pwmfan:fan1]=3120, got %+v", ev.Metrics["fans_rpm"])
	}
}

func TestObserveSysfsCoolingDistinguishesCPUFromChassisAndGPU(t *testing.T) {
	sysRoot := t.TempDir()

	// Discrete AMD GPU fan (must be ignored by host CPU cooler observer)
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "amdgpu\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "2900\n")

	// Super I/O chip where fan1 is Chassis Intake, fan2 is CPU Cooler, and fan3 is unconnected (0 RPM)
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/name", "nct6775\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan1_label", "Chassis Fan 1\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan1_input", "950\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan2_label", "CPU Cooler Fan\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan2_input", "1640\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/pwm2", "255\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan3_input", "0\n")

	ev := core.NewCTDPayload("rv64-compute-01", "host-os", "active")
	observeSysfsCooling(sysRoot, ev)

	if got := ev.Metrics["cpu_fan_rpm"]; got != 1640 {
		t.Fatalf("expected cpu_fan_rpm=1640 (CPU Cooler Fan), got %v", got)
	}
	if got := ev.Metrics["cpu_fan_pwm_pct"]; got != 100.0 {
		t.Fatalf("expected cpu_fan_pwm_pct=100.0, got %v", got)
	}

	fans, ok := ev.Metrics["fans_rpm"].(map[string]int)
	if !ok {
		t.Fatalf("expected fans_rpm map, got %T", ev.Metrics["fans_rpm"])
	}
	if fans["nct6775:cpu_cooler_fan"] != 1640 || fans["nct6775:chassis_fan_1"] != 950 {
		t.Fatalf("unexpected fans_rpm entries: %+v", fans)
	}
	if _, exists := fans["nct6775:fan3"]; exists {
		t.Fatalf("unconnected 0-RPM unlabeled header should be omitted, got %+v", fans)
	}
	if _, exists := fans["amdgpu:fan1"]; exists {
		t.Fatalf("discrete GPU hwmon should be excluded from host fans_rpm, got %+v", fans)
	}
}

func TestObserveSysfsCoolingThermalDeviceFallback(t *testing.T) {
	sysRoot := t.TempDir()
	// 2-wire / 3-wire PWM fan without tachometer exposed via /sys/class/thermal/cooling_device0
	writeSysfsFile(t, sysRoot, "class/thermal/cooling_device0/type", "pwm-fan\n")
	writeSysfsFile(t, sysRoot, "class/thermal/cooling_device0/cur_state", "3\n")
	writeSysfsFile(t, sysRoot, "class/thermal/cooling_device0/max_state", "4\n")

	ev := core.NewCTDPayload("rv64-edge-01", "host-os", "active")
	observeSysfsCooling(sysRoot, ev)

	if _, hasRPM := ev.Metrics["cpu_fan_rpm"]; hasRPM {
		t.Fatalf("did not expect cpu_fan_rpm without tachometer, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	if got := ev.Metrics["cpu_fan_pwm_pct"]; got != 75.0 {
		t.Fatalf("expected cpu_fan_pwm_pct=75.0 from cooling_device0, got %v", got)
	}
}

func TestObserveSysfsThermalsAndDiscoverSysfsAMDCards(t *testing.T) {
	sysRoot := t.TempDir()
	// Simulate JH7110 sfctemp hwmon without thermal_zone0
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "sfctemp\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_input", "51250\n")
	// Discrete GPU hwmon should be ignored by host CPU thermal observer
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/name", "amdgpu\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/temp1_input", "88000\n")

	ev := core.NewCTDPayload("rv64-edge-02", "host-os", "active")
	observeSysfsThermals(sysRoot, ev)

	if got := ev.Metrics["cpu_temp_c"]; got != 51.3 {
		t.Fatalf("expected cpu_temp_c=51.3 from sfctemp hwmon, got %v", got)
	}
	if got := ev.Metrics["soc_temp_c"]; got != 51.3 {
		t.Fatalf("expected soc_temp_c=51.3 from sfctemp hwmon, got %v", got)
	}

	// Simulate DRM card discovery
	writeSysfsFile(t, sysRoot, "class/drm/card0/device/vendor", "0x1002\n")
	writeSysfsFile(t, sysRoot, "class/drm/card0-DP-1/status", "connected\n")
	writeSysfsFile(t, sysRoot, "class/drm/card1/device/vendor", "0x10de\n")

	cards := discoverSysfsAMDCards(sysRoot)
	if len(cards) != 1 || filepath.Base(cards[0]) != "card0" {
		t.Fatalf("expected only AMD card0 to be discovered, got %v", cards)
	}
}

func TestObserveSysfsThermalsMillidegreeScalingAndBounds(t *testing.T) {
	cases := []struct {
		name     string
		rawTemp  string
		wantOK   bool
		wantTemp float64
	}{
		{name: "near_zero_millidegrees", rawTemp: "150\n", wantOK: true, wantTemp: 0.2},
		{name: "exact_zero_c", rawTemp: "0\n", wantOK: true, wantTemp: 0.0},
		{name: "subzero_cold_soak", rawTemp: "-15240\n", wantOK: true, wantTemp: -15.2},
		{name: "min_bound_minus_40", rawTemp: "-40000\n", wantOK: true, wantTemp: -40.0},
		{name: "max_bound_150", rawTemp: "150000\n", wantOK: true, wantTemp: 150.0},
		{name: "below_min_bound", rawTemp: "-40100\n", wantOK: false},
		{name: "above_max_bound", rawTemp: "150100\n", wantOK: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sysRoot := t.TempDir()
			writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/type", "cpu-thermal\n")
			writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/temp", tc.rawTemp)

			ev := core.NewCTDPayload("rv64-cold", "host-os", "active")
			observeSysfsThermals(sysRoot, ev)

			gotCPU, hasCPU := ev.Metrics["cpu_temp_c"]
			gotSoC, hasSoC := ev.Metrics["soc_temp_c"]
			if tc.wantOK {
				if !hasCPU || !hasSoC {
					t.Fatalf("expected cpu_temp_c and soc_temp_c for %q, got metrics=%+v", tc.rawTemp, ev.Metrics)
				}
				if gotCPU != tc.wantTemp || gotSoC != tc.wantTemp {
					t.Fatalf("expected %.1f C, got cpu=%v soc=%v", tc.wantTemp, gotCPU, gotSoC)
				}
			} else if hasCPU || hasSoC {
				t.Fatalf("expected out-of-range temp %q to be rejected, got cpu=%v soc=%v", tc.rawTemp, gotCPU, gotSoC)
			}
		})
	}
}

func TestObserveSysfsThermalsFiltersNonHostThermalZoneTypes(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/type", "iwlwifi_1\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/temp", "95000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone1/type", "mt7915_phy0\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone1/temp", "92000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone2/type", "acpitz\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone2/temp", "42000\n")

	ev := core.NewCTDPayload("edge-node", "host-os", "active")
	observeSysfsThermals(sysRoot, ev)

	if got := ev.Metrics["cpu_temp_c"]; got != 42.0 {
		t.Fatalf("expected non-host thermal_zone types to be filtered leaving 42.0 C, got %v", got)
	}
}

func TestObserveSysfsThermalsCorePVTUltraRISCPriority(t *testing.T) {
	sysRoot := t.TempDir()
	// Generic ACPI thermal zone (priority 3 as thermal_zone0) should lose to on-die PVT hwmon (priority 4).
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/type", "acpitz\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/temp", "65000\n")
	// NVMe and discrete Tenstorrent Blackhole accelerator must be ignored.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "nvme\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_input", "31000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/name", "blackhole\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/temp1_input", "88000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/fan1_input", "1528\n")
	// UltraRISC UR-DP1000 on-die corepvt_ultrarisc hwmon exposing multi-core die sensors.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/name", "corepvt_ultrarisc\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/temp1_label", "Core temp0\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/temp1_input", "41250\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/temp2_label", "Core temp1\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/temp2_input", "43240\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/in0_label", "Cluster0 voltage\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/in0_input", "845\n")

	ev := core.NewCTDPayload("rv64-compute-01", "host-os", "active")
	observeSysfsThermals(sysRoot, ev)
	observeSysfsCooling(sysRoot, ev)

	if got := ev.Metrics["cpu_temp_c"]; got != 43.2 {
		t.Fatalf("expected cpu_temp_c=43.2 from corepvt_ultrarisc peak die sensor, got %v", got)
	}
	if got := ev.Metrics["soc_temp_c"]; got != 43.2 {
		t.Fatalf("expected soc_temp_c=43.2 from corepvt_ultrarisc peak die sensor, got %v", got)
	}
	if _, hasFan := ev.Metrics["cpu_fan_rpm"]; hasFan {
		t.Fatalf("expected discrete accelerator fan to be excluded from host cpu_fan_rpm, got %v", ev.Metrics["cpu_fan_rpm"])
	}
}

func TestObserveSysfsThermalsIgnoresFaultyHwmonSensors(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "coretemp\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_input", "110000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_fault", "1\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp2_input", "48500\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp2_fault", "0\n")

	ev := core.NewCTDPayload("edge-node", "host-os", "active")
	observeSysfsThermals(sysRoot, ev)
	if got := ev.Metrics["cpu_temp_c"]; got != 48.5 {
		t.Fatalf("expected faulty temp1 to be ignored and temp2=48.5 selected, got %v", got)
	}

	// Flip temp2_fault to 1 dynamically; cached reader must immediately ignore temp2 as well.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp2_fault", "1\n")
	ev2 := core.NewCTDPayload("edge-node", "host-os", "active")
	observeSysfsThermals(sysRoot, ev2)
	if _, hasTemp := ev2.Metrics["cpu_temp_c"]; hasTemp {
		t.Fatalf("expected all faulty hwmon sensors to be ignored, got %v", ev2.Metrics["cpu_temp_c"])
	}
}

func TestSysfsDiscoveryCacheReuseReadErrorAndTTLExpiry(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "coretemp\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_input", "45000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_label", "CPU Fan\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "1500\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/pwm1", "128\n")

	now := time.Unix(1_700_000_000, 0)
	var nowMu sync.Mutex
	cache := &sysfsDiscoveryCache{
		now: func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		},
		thermals: make(map[string]*cachedThermalTopology),
		coolings: make(map[string]*cachedCoolingTopology),
	}

	// Tick 1: initial discovery.
	ev1 := core.NewCTDPayload("cache-node", "host-os", "active")
	cache.observeThermals(sysRoot, ev1)
	cache.observeCooling(sysRoot, ev1)
	if ev1.Metrics["cpu_temp_c"] != 45.0 || ev1.Metrics["cpu_fan_rpm"] != 1500 {
		t.Fatalf("unexpected initial cached sample: %+v", ev1.Metrics)
	}

	// Tick 2: update existing cached files AND add hwmon1; within 5m TTL, cached hwmon0 paths/labels must be reused.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/temp1_input", "47000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "1800\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_label", "Changed Label Should Wait For Refresh\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/name", "coretemp\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon1/temp1_input", "80000\n")

	ev2 := core.NewCTDPayload("cache-node", "host-os", "active")
	cache.observeThermals(sysRoot, ev2)
	cache.observeCooling(sysRoot, ev2)
	if ev2.Metrics["cpu_temp_c"] != 47.0 {
		t.Fatalf("expected cached hwmon0 temp 47.0 (ignoring uncached hwmon1 80.0 within TTL), got %v", ev2.Metrics["cpu_temp_c"])
	}
	fans2 := ev2.Metrics["fans_rpm"].(map[string]int)
	if fans2["coretemp:cpu_fan"] != 1800 {
		t.Fatalf("expected cached fan1_label key coretemp:cpu_fan=1800, got %+v", fans2)
	}

	// Tick 3: remove cached hwmon0 files to force read error -> cache must refresh immediately and discover hwmon1.
	if err := os.Remove(filepath.Join(sysRoot, "class/hwmon/hwmon0/temp1_input")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(sysRoot, "class/hwmon/hwmon0/fan1_input")); err != nil {
		t.Fatal(err)
	}
	ev3 := core.NewCTDPayload("cache-node", "host-os", "active")
	cache.observeThermals(sysRoot, ev3)
	cache.observeCooling(sysRoot, ev3)
	if ev3.Metrics["cpu_temp_c"] != 80.0 {
		t.Fatalf("expected read error to refresh thermal cache and read hwmon1=80.0, got %v", ev3.Metrics["cpu_temp_c"])
	}
	if _, hasFan := ev3.Metrics["cpu_fan_rpm"]; hasFan {
		t.Fatalf("expected cooling cache refresh after fan1_input removal to omit stale fan, got %v", ev3.Metrics["cpu_fan_rpm"])
	}

	// Tick 4: add hwmon2 and advance clock >= 5m -> TTL expiry refreshes cache.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/name", "coretemp\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/temp1_input", "91000\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/fan1_label", "CPU Cooler\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon2/fan1_input", "2400\n")

	nowMu.Lock()
	now = now.Add(5*time.Minute + time.Second)
	nowMu.Unlock()

	ev4 := core.NewCTDPayload("cache-node", "host-os", "active")
	cache.observeThermals(sysRoot, ev4)
	cache.observeCooling(sysRoot, ev4)
	if ev4.Metrics["cpu_temp_c"] != 91.0 || ev4.Metrics["cpu_fan_rpm"] != 2400 {
		t.Fatalf("expected 5m TTL expiry to refresh caches and pick up hwmon2, got %+v", ev4.Metrics)
	}
}

func TestObserveSysfsCoolingTachGlitchFilterOverflow(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "eswin_fan_control\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/pwm1", "130\n")

	now := time.Unix(1_700_000_000, 0)
	cache := newSysfsDiscoveryCache()
	cache.now = func() time.Time { return now }

	// Tick 1: Cold-start 50MHz divide-by-one counter overflow must be omitted while still preserving PWM.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "3000000000\n")
	ev1 := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
	cache.observeCooling(sysRoot, ev1)
	if _, hasRPM := ev1.Metrics["cpu_fan_rpm"]; hasRPM {
		t.Fatalf("expected cold-start overflow RPM to be omitted, got %v", ev1.Metrics["cpu_fan_rpm"])
	}
	if got := ev1.Metrics["cpu_fan_pwm_pct"]; got != 51.0 {
		t.Fatalf("expected cpu_fan_pwm_pct=51.0 preserved during cold-start tach overflow, got %v", got)
	}
	if got := ev1.Metrics["fan_tach_glitches_dropped"]; got != uint64(1) {
		t.Fatalf("expected fan_tach_glitches_dropped=1, got %v", got)
	}

	// Tick 2: First valid reading establishes baseline immediately.
	now = now.Add(5 * time.Second)
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "3280\n")
	ev2 := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
	cache.observeCooling(sysRoot, ev2)
	if got := ev2.Metrics["cpu_fan_rpm"]; got != 3280 {
		t.Fatalf("expected baseline cpu_fan_rpm=3280, got %v", got)
	}

	// Ticks 3 & 4: Consecutive counter overflows (1.6M then 3.0B) hold lastGoodRPM=3280 and increment counter.
	for i, glitch := range []string{"1602136\n", "3000000000\n"} {
		now = now.Add(5 * time.Second)
		writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", glitch)
		ev := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
		cache.observeCooling(sysRoot, ev)
		if got := ev.Metrics["cpu_fan_rpm"]; got != 3280 {
			t.Fatalf("overflow #%d: expected held cpu_fan_rpm=3280, got %v", i+1, got)
		}
		fans := ev.Metrics["fans_rpm"].(map[string]int)
		if fans["eswin_fan_control:fan1"] != 3280 {
			t.Fatalf("overflow #%d: expected filtered fans_rpm=3280, got %+v", i+1, fans)
		}
		wantGlitches := uint64(2 + i)
		if got := ev.Metrics["fan_tach_glitches_dropped"]; got != wantGlitches {
			t.Fatalf("overflow #%d: expected fan_tach_glitches_dropped=%d, got %v", i+1, wantGlitches, got)
		}
	}

	// Tick 5: Normal reading resumes cleanly.
	now = now.Add(5 * time.Second)
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", "3310\n")
	ev5 := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
	cache.observeCooling(sysRoot, ev5)
	if got := ev5.Metrics["cpu_fan_rpm"]; got != 3310 {
		t.Fatalf("expected recovery cpu_fan_rpm=3310, got %v", got)
	}
}

func TestObserveSysfsCoolingTachGlitchFilterHarmonicsAndDrops(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "eswin_fan_control\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/pwm1", "134\n")

	now := time.Unix(1_700_000_000, 0)
	cache := newSysfsDiscoveryCache()
	cache.now = func() time.Time { return now }

	tick := func(raw string) *core.CTDPayload {
		now = now.Add(5 * time.Second)
		writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", raw+"\n")
		ev := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
		cache.observeCooling(sysRoot, ev)
		return ev
	}

	// Establish baseline 3368 RPM.
	if ev := tick("3368"); ev.Metrics["cpu_fan_rpm"] != 3368 {
		t.Fatalf("unexpected baseline: %+v", ev.Metrics)
	}

	// 2x double-edge harmonic glitch (6759) is suppressed and reverts to 3372 on next tick.
	if ev := tick("6759"); ev.Metrics["cpu_fan_rpm"] != 3368 {
		t.Fatalf("expected 2x harmonic 6759 to be held at 3368, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	if ev := tick("3372"); ev.Metrics["cpu_fan_rpm"] != 3372 || ev.Metrics["fan_tach_glitches_dropped"] != uint64(1) {
		t.Fatalf("expected revert to 3372 with glitches=1, got %+v", ev.Metrics)
	}

	// Single-tick near-zero drop glitch (7 RPM) is suppressed and reverts to 3360.
	if ev := tick("7"); ev.Metrics["cpu_fan_rpm"] != 3372 {
		t.Fatalf("expected low-side glitch 7 to be held at 3372, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	if ev := tick("3360"); ev.Metrics["cpu_fan_rpm"] != 3360 || ev.Metrics["fan_tach_glitches_dropped"] != uint64(2) {
		t.Fatalf("expected revert to 3360 with glitches=2, got %+v", ev.Metrics)
	}

	// Single-tick 0.5x missed-edge glitch (1650 RPM) is suppressed and reverts to 3355.
	if ev := tick("1650"); ev.Metrics["cpu_fan_rpm"] != 3360 {
		t.Fatalf("expected 0.5x glitch 1650 to be held at 3360, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	if ev := tick("3355"); ev.Metrics["cpu_fan_rpm"] != 3355 || ev.Metrics["fan_tach_glitches_dropped"] != uint64(3) {
		t.Fatalf("expected revert to 3355 with glitches=3, got %+v", ev.Metrics)
	}
}

func TestObserveSysfsCoolingTachGlitchFilterConfirmsRealTransitionsAndTTLExpiry(t *testing.T) {
	sysRoot := t.TempDir()
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/name", "eswin_fan_control\n")

	now := time.Unix(1_700_000_000, 0)
	cache := newSysfsDiscoveryCache()
	cache.now = func() time.Time { return now }

	tick := func(raw string) *core.CTDPayload {
		now = now.Add(5 * time.Second)
		writeSysfsFile(t, sysRoot, "class/hwmon/hwmon0/fan1_input", raw+"\n")
		ev := core.NewCTDPayload("rv64-coop-01", "host-os", "active")
		cache.observeCooling(sysRoot, ev)
		return ev
	}

	// Normal smooth ramp passes through with zero lag and zero glitch count.
	for _, want := range []int{1500, 1800, 2400, 3280} {
		ev := tick(strconv.Itoa(want))
		if ev.Metrics["cpu_fan_rpm"] != want {
			t.Fatalf("expected zero-lag ramp to %d, got %v", want, ev.Metrics["cpu_fan_rpm"])
		}
		if _, hasGlitch := ev.Metrics["fan_tach_glitches_dropped"]; hasGlitch {
			t.Fatalf("did not expect glitches on normal ramp: %+v", ev.Metrics)
		}
	}

	// Genuine fan stall (3280 -> 0 -> 0): held 1 tick, confirmed on tick 2 with 0 glitches.
	if ev := tick("0"); ev.Metrics["cpu_fan_rpm"] != 3280 {
		t.Fatalf("expected first 0-RPM tick to debounce at 3280, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	evStall := tick("0")
	if evStall.Metrics["cpu_fan_rpm"] != 0 {
		t.Fatalf("expected second consecutive 0-RPM tick to confirm stall=0, got %v", evStall.Metrics["cpu_fan_rpm"])
	}
	if _, hasGlitch := evStall.Metrics["fan_tach_glitches_dropped"]; hasGlitch {
		t.Fatalf("genuine confirmed stall must not increment glitch counter: %+v", evStall.Metrics)
	}

	// Genuine instant PWM slam (0 -> 5500 -> 5520): confirmed on tick 2 with 0 glitches.
	if ev := tick("5500"); ev.Metrics["cpu_fan_rpm"] != 0 {
		t.Fatalf("expected first jump from 0 to 5500 to debounce at 0, got %v", ev.Metrics["cpu_fan_rpm"])
	}
	evSlam := tick("5520")
	if evSlam.Metrics["cpu_fan_rpm"] != 5520 {
		t.Fatalf("expected second tick 5520 to confirm step transition, got %v", evSlam.Metrics["cpu_fan_rpm"])
	}
	if _, hasGlitch := evSlam.Metrics["fan_tach_glitches_dropped"]; hasGlitch {
		t.Fatalf("genuine confirmed PWM slam must not increment glitch counter: %+v", evSlam.Metrics)
	}

	// Stale TTL expiry (>5m gap) accepts new reading immediately without debouncing against old state.
	now = now.Add(6 * time.Minute)
	evAfterTTL := tick("1200")
	if evAfterTTL.Metrics["cpu_fan_rpm"] != 1200 {
		t.Fatalf("expected immediate acceptance after >5m state TTL expiry, got %v", evAfterTTL.Metrics["cpu_fan_rpm"])
	}
}

func TestObserveSysfsSpacemiTK3ClusterThermalsAndSplitFanPWM(t *testing.T) {
	sysRoot := t.TempDir()

	// SpacemiT K3 exposes thermal_top/vpu/gpu plus 4 CPU hart clusters (cluster0..3).
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/type", "thermal_top\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone0/temp", "29000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone1/type", "thermal_vpu\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone1/temp", "27000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone2/type", "thermal_gpu\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone2/temp", "30000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone3/type", "thermal_cluster0\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone3/temp", "31400\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone4/type", "thermal_cluster1\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone4/temp", "28000\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone5/type", "thermal_cluster2\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone5/temp", "30100\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone6/type", "thermal_cluster3\n")
	writeSysfsFile(t, sysRoot, "class/thermal/thermal_zone6/temp", "28500\n")

	// Split fan tachometer (cros_ec) and PWM duty controller (pwmfan) as seen on Milk-V Jupiter 2.
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon7/name", "cros_ec\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon7/fan1_input", "1743\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon8/name", "pwmfan\n")
	writeSysfsFile(t, sysRoot, "class/hwmon/hwmon8/pwm1", "60\n")

	cache := newSysfsDiscoveryCache()
	ev := core.NewCTDPayload("rv64-k3-01", "host-os", "active")
	cache.observeThermals(sysRoot, ev)
	cache.observeCooling(sysRoot, ev)

	if got := ev.Metrics["cpu_temp_c"]; got != 31.4 {
		t.Fatalf("expected hottest CPU cluster thermal_cluster0=31.4 over thermal_top=29.0, got %v", got)
	}
	if got := ev.Metrics["soc_temp_c"]; got != 31.4 {
		t.Fatalf("expected soc_temp_c=31.4, got %v", got)
	}
	if got := ev.Metrics["cpu_fan_rpm"]; got != 1743 {
		t.Fatalf("expected cpu_fan_rpm=1743 from cros_ec, got %v", got)
	}
	if got := ev.Metrics["cpu_fan_pwm_pct"]; got != 23.5 {
		t.Fatalf("expected cpu_fan_pwm_pct=23.5 from split pwmfan hwmon, got %v", got)
	}
	fans, ok := ev.Metrics["fans_rpm"].(map[string]int)
	if !ok || fans["cros_ec:fan1"] != 1743 {
		t.Fatalf("expected fans_rpm[cros_ec:fan1]=1743, got %#v", ev.Metrics["fans_rpm"])
	}
}
