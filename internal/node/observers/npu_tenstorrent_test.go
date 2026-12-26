package observers

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/drewv-labs/carrierpigeons/pkg/core"
)

func writeTestSysfsFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func setupBlackholeP150aSysfs(t *testing.T, sysRoot, hwmonName string) (classDir, pciDir, hwmonDir string) {
	t.Helper()
	pciDir = filepath.Join(sysRoot, "devices", "platform", "soc", "pcie", "0000:01:00.0")
	classDir = filepath.Join(sysRoot, "class", "tenstorrent", "tenstorrent!0")
	hwmonDir = filepath.Join(pciDir, "hwmon", hwmonName)

	if err := os.MkdirAll(classDir, 0o755); err != nil {
		t.Fatalf("mkdir classDir: %v", err)
	}
	if err := os.MkdirAll(hwmonDir, 0o755); err != nil {
		t.Fatalf("mkdir hwmonDir: %v", err)
	}
	if err := os.Symlink(pciDir, filepath.Join(classDir, "device")); err != nil {
		t.Fatalf("symlink device: %v", err)
	}

	// Class attributes (TT-KMD 2.13.0 Blackhole P150a layout)
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_card_type"), "p150a\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_aiclk"), "800\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_arcclk"), "800\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_axiclk"), "960\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_heartbeat"), "9138\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_therm_trip_count"), "0\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_fw_bundle_ver"), "19.17.1.0\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_m3app_fw_ver"), "0.33.1.0\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_asic_id"), "C666C20011F7FD20\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_serial"), "000004033192803B\n")

	// PCI device attributes
	writeTestSysfsFile(t, filepath.Join(pciDir, "vendor"), "0x1e52\n")
	writeTestSysfsFile(t, filepath.Join(pciDir, "device"), "0xb140\n")
	writeTestSysfsFile(t, filepath.Join(pciDir, "current_link_speed"), "16.0 GT/s PCIe\n")
	writeTestSysfsFile(t, filepath.Join(pciDir, "current_link_width"), "16\n")

	// hwmon attributes
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "name"), "blackhole\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "temp1_input"), "39574\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "temp1_max"), "90000\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "power1_input"), "16000000\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "power1_max"), "150000000\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "in0_input"), "718\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "in0_max"), "900\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "curr1_input"), "23000\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "curr1_max"), "200000\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "fan1_input"), "1528\n")

	return classDir, pciDir, hwmonDir
}

func TestTenstorrentBlackholeP150aSysfsCollection(t *testing.T) {
	sysRoot := t.TempDir()
	setupBlackholeP150aSysfs(t, sysRoot, "hwmon1")

	if !hasSysfsTenstorrent(sysRoot) {
		t.Fatal("expected hasSysfsTenstorrent to detect tenstorrent!0")
	}

	cache := newTenstorrentSysfsCache()
	payloads, missingErr := cache.collectSamples(sysRoot, "rv64-npu-01")
	if missingErr {
		t.Fatal("did not expect missingErr on clean sysfs tree")
	}
	if len(payloads) != 1 {
		t.Fatalf("expected 1 payload, got %d", len(payloads))
	}

	ev := payloads[0]
	if ev.NodeID != "rv64-npu-01" {
		t.Fatalf("unexpected NodeID %q", ev.NodeID)
	}
	if ev.Component != "tenstorrent-blackhole-0" {
		t.Fatalf("expected component tenstorrent-blackhole-0, got %q", ev.Component)
	}
	if ev.Status != "active" {
		t.Fatalf("expected status active, got %q", ev.Status)
	}

	wantMetrics := map[string]any{
		"temperature_c":     39.6,
		"temperature_max_c": 90.0,
		"power_w":           16.0,
		"power_limit_w":     150.0,
		"vcore_v":           0.718,
		"vcore_max_v":       0.9,
		"current_a":         23.0,
		"current_limit_a":   200.0,
		"fan_rpm":           1528,
		"aiclk_mhz":         800.0,
		"arcclk_mhz":        800.0,
		"axiclk_mhz":        960.0,
		"heartbeat":         uint64(9138),
		"therm_trip_count":  uint64(0),
	}
	for k, want := range wantMetrics {
		got, ok := ev.Metrics[k]
		if !ok {
			t.Errorf("missing metric %q", k)
			continue
		}
		if got != want {
			t.Errorf("metric %q = %v (%T), want %v (%T)", k, got, got, want, want)
		}
	}

	wantParams := map[string]string{
		"arch":           "blackhole",
		"card_type":      "p150a",
		"fw_bundle_ver":  "19.17.1.0",
		"m3app_fw_ver":   "0.33.1.0",
		"asic_id":        "C666C20011F7FD20",
		"serial":         "000004033192803B",
		"pci_bus_id":     "0000:01:00.0",
		"pci_link_speed": "16.0 GT/s PCIe",
		"pci_link_width": "16",
	}
	for k, want := range wantParams {
		if got := ev.Params[k]; got != want {
			t.Errorf("param %q = %q, want %q", k, got, want)
		}
	}
}

func TestTenstorrentArchFallbackFromPCIDeviceID(t *testing.T) {
	sysRoot := t.TempDir()
	cases := []struct {
		name     string
		pciID    string
		wantComp string
		wantArch string
	}{
		{"tenstorrent!0", "0xb140", "tenstorrent-blackhole-0", "blackhole"},
		{"tenstorrent!1", "0x401e", "tenstorrent-wormhole-1", "wormhole"},
		{"tenstorrent!2", "0xfaca", "tenstorrent-grayskull-2", "grayskull"},
		{"tenstorrent!3", "0x9999", "tenstorrent-npu-3", "npu"},
	}

	for _, tc := range cases {
		cDir := filepath.Join(sysRoot, "class", "tenstorrent", tc.name)
		writeTestSysfsFile(t, filepath.Join(cDir, "device", "device"), tc.pciID+"\n")
		writeTestSysfsFile(t, filepath.Join(cDir, "tt_aiclk"), "1000\n")
	}

	cache := newTenstorrentSysfsCache()
	payloads, _ := cache.collectSamples(sysRoot, "rv64-npu-01")
	if len(payloads) != len(cases) {
		t.Fatalf("expected %d payloads, got %d", len(cases), len(payloads))
	}
	for i, tc := range cases {
		if payloads[i].Component != tc.wantComp {
			t.Errorf("case %d: component = %q, want %q", i, payloads[i].Component, tc.wantComp)
		}
		if payloads[i].Params["arch"] != tc.wantArch {
			t.Errorf("case %d: arch = %q, want %q", i, payloads[i].Params["arch"], tc.wantArch)
		}
	}
}

func TestTenstorrentOmitsFaultyAndInvalidReadings(t *testing.T) {
	sysRoot := t.TempDir()
	classDir, _, hwmonDir := setupBlackholeP150aSysfs(t, sysRoot, "hwmon1")

	// Mark temperature sensor faulted, overflow fan RPM, negative power, invalid heartbeat.
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "temp1_fault"), "1\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "fan1_input"), "9999999\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "power1_input"), "-500\n")
	writeTestSysfsFile(t, filepath.Join(classDir, "tt_heartbeat"), "not-a-number\n")

	cache := newTenstorrentSysfsCache()
	payloads, _ := cache.collectSamples(sysRoot, "rv64-npu-01")
	if len(payloads) != 1 {
		t.Fatalf("expected 1 payload with remaining valid metrics, got %d", len(payloads))
	}

	ev := payloads[0]
	for _, omitted := range []string{"temperature_c", "fan_rpm", "power_w", "heartbeat"} {
		if _, exists := ev.Metrics[omitted]; exists {
			t.Errorf("expected faulty/invalid metric %q to be omitted, got %v", omitted, ev.Metrics[omitted])
		}
	}
	if ev.Metrics["aiclk_mhz"] != 800.0 {
		t.Errorf("expected valid aiclk_mhz=800.0 to remain, got %v", ev.Metrics["aiclk_mhz"])
	}
}

func TestTenstorrentReenumeratesHwmonAfterCardReset(t *testing.T) {
	sysRoot := t.TempDir()
	_, pciDir, hwmon1 := setupBlackholeP150aSysfs(t, sysRoot, "hwmon1")

	cache := newTenstorrentSysfsCache()
	now := time.Date(2026, 12, 25, 19, 0, 0, 0, time.UTC)
	cache.now = func() time.Time { return now }

	p1, missing1 := cache.collectSamples(sysRoot, "rv64-npu-01")
	if missing1 || len(p1) != 1 || p1[0].Metrics["temperature_c"] != 39.6 {
		t.Fatalf("initial sample failed: missing=%v payloads=%+v", missing1, p1)
	}

	// Simulate card reset: hwmon1 disappears and kernel registers hwmon2 with new temp/RPM.
	if err := os.RemoveAll(hwmon1); err != nil {
		t.Fatalf("remove hwmon1: %v", err)
	}
	hwmon2 := filepath.Join(pciDir, "hwmon", "hwmon2")
	writeTestSysfsFile(t, filepath.Join(hwmon2, "name"), "blackhole\n")
	writeTestSysfsFile(t, filepath.Join(hwmon2, "temp1_input"), "42100\n")
	writeTestSysfsFile(t, filepath.Join(hwmon2, "fan1_input"), "1850\n")

	// Advance only 5s (well under sysfsDiscoveryTTL) and ensure immediate cache refresh recovers.
	now = now.Add(5 * time.Second)
	p2, missing2 := cache.collectSamples(sysRoot, "rv64-npu-01")
	if missing2 || len(p2) != 1 {
		t.Fatalf("expected immediate recovery on hwmon2, got missing=%v len=%d", missing2, len(p2))
	}
	if p2[0].Metrics["temperature_c"] != 42.1 || p2[0].Metrics["fan_rpm"] != 1850 {
		t.Fatalf("unexpected recovered metrics: %+v", p2[0].Metrics)
	}
}

func TestTenstorrentExcludedFromHostCPUCoolingAndThermal(t *testing.T) {
	sysRoot := t.TempDir()
	hwmonDir := filepath.Join(sysRoot, "class", "hwmon", "hwmon1")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "name"), "blackhole\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "temp1_input"), "39574\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "temp1_label"), "asic_temp\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "fan1_input"), "1528\n")
	writeTestSysfsFile(t, filepath.Join(hwmonDir, "fan1_label"), "fan_rpm\n")

	ev := core.NewCTDPayload("rv64-npu-01", "host-os", "active")
	cache := newSysfsDiscoveryCache()
	cache.observeThermals(sysRoot, ev)
	cache.observeCooling(sysRoot, ev)

	for _, forbidden := range []string{"cpu_temp_c", "soc_temp_c", "cpu_fan_rpm", "fans_rpm"} {
		if _, exists := ev.Metrics[forbidden]; exists {
			t.Errorf("expected Tenstorrent blackhole hwmon to be excluded from host-os %q, got %v", forbidden, ev.Metrics[forbidden])
		}
	}
}

func TestObserveNPUTenstorrentLifecycle(t *testing.T) {
	sysRoot := t.TempDir()
	setupBlackholeP150aSysfs(t, sysRoot, "hwmon1")

	ctx, cancel := context.WithCancel(WithPollInterval(context.Background(), 20*time.Millisecond))
	defer cancel()

	pub := &capturePublisher{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		observeNPUTenstorrentWithRoot(ctx, pub, "rv64-npu-01", sysRoot, newTenstorrentSysfsCache())
	}()

	deadline := time.Now().Add(2 * time.Second)
	for len(pub.snapshot()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	evs := pub.snapshot()
	if len(evs) == 0 {
		t.Fatal("expected at least one published Tenstorrent CTD event")
	}
	if evs[0].Component != "tenstorrent-blackhole-0" {
		t.Fatalf("unexpected component %q", evs[0].Component)
	}
}

func TestTenstorrentLiveSysfsHardware(t *testing.T) {
	if !hasSysfsTenstorrent("/sys") {
		t.Skip("no /sys/class/tenstorrent hardware attached on this host")
	}

	cache := newTenstorrentSysfsCache()
	payloads, missingErr := cache.collectSamples("/sys", "rv64-live-test")
	if missingErr {
		t.Fatal("unexpected missingErr reading live /sys/class/tenstorrent")
	}
	if len(payloads) == 0 {
		t.Fatal("expected at least 1 live Tenstorrent CTD payload")
	}

	for _, ev := range payloads {
		t.Logf("live component=%s status=%s params=%v metrics=%v", ev.Component, ev.Status, ev.Params, ev.Metrics)
		if _, ok := ev.Metrics["temperature_c"]; !ok {
			t.Errorf("%s: missing temperature_c", ev.Component)
		}
		if _, ok := ev.Metrics["power_w"]; !ok {
			t.Errorf("%s: missing power_w", ev.Component)
		}
		if _, ok := ev.Metrics["aiclk_mhz"]; !ok {
			t.Errorf("%s: missing aiclk_mhz", ev.Component)
		}
	}

	// Verify live host-os cooling observer does not misclassify Tenstorrent hwmon as host CPU fan/temp.
	hostEv := core.NewCTDPayload("rv64-live-test", "host-os", "active")
	sysCache := newSysfsDiscoveryCache()
	sysCache.observeThermals("/sys", hostEv)
	sysCache.observeCooling("/sys", hostEv)
	if fans, ok := hostEv.Metrics["fans_rpm"].(map[string]int); ok {
		for k := range fans {
			if len(k) >= 9 && k[:9] == "blackhole" {
				t.Errorf("live host-os fans_rpm leaked blackhole fan key %q", k)
			}
		}
	}
}
