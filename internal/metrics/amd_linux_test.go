package metrics

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAMDDeviceMetricsAndMissingSensors(t *testing.T) {
	root := t.TempDir()
	device := filepath.Join(root, "card3", "device")
	if err := os.MkdirAll(filepath.Join(device, "hwmon", "hwmon7"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/sys/bus/pci/drivers/amdgpu", filepath.Join(device, "driver")); err != nil {
		t.Fatal(err)
	}
	write := func(name, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(device, name), []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"vendor": "0x1002", "device": "0x744c", "unique_id": "0123456789abcdef",
		"gpu_busy_percent": "27", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "1073741824",
		"hwmon/hwmon7/name": "amdgpu", "hwmon/hwmon7/temp1_input": "42500",
	} {
		write(name, value)
	}
	read := func() GPU {
		t.Helper()
		gpus := readAMDGPUs(context.Background(), root)
		if len(gpus) != 1 {
			t.Fatalf("GPU count = %d", len(gpus))
		}
		return gpus[0]
	}
	gpu := read()
	if gpu.UUID != "AMD-0123456789abcdef" || gpu.Name != "AMD GPU (1002:744c)" || gpu.UtilizationPercent == nil || *gpu.UtilizationPercent != 27 || gpu.VRAMTotalBytes == nil || *gpu.VRAMTotalBytes != 8589934592 || gpu.VRAMUsedBytes == nil || *gpu.VRAMUsedBytes != 1073741824 || gpu.TemperatureCelsius == nil || *gpu.TemperatureCelsius != 42 {
		t.Fatalf("unexpected metrics: %+v", gpu)
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for n, script := range []string{"#!/bin/sh\nexit 1\n", "#!/bin/sh\nprintf 'GPU-test, 0, NVIDIA fixture, 0, 1024, 0, 30\\n'\n"} {
		if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		mixed := readGPUs(context.Background(), root)
		if len(mixed) != n+1 {
			t.Fatalf("mixed GPU count = %d; want %d", len(mixed), n+1)
		}
		last := mixed[len(mixed)-1]
		if last.UUID != gpu.UUID || last.Index != uint64(len(mixed)-1) {
			t.Fatal("AMD lost when NVIDIA failed, or mixed-vendor indexes collided")
		}
	}
	write("product_name", "AMD Instinct")
	write("unique_id", "0")
	write("gpu_busy_percent", "101")
	write("mem_info_vram_used", "8589934593")
	write("hwmon/hwmon7/temp1_input", "N/A")
	gpu = read()
	if gpu.UUID != "" || gpu.Name != "AMD Instinct" || gpu.UtilizationPercent != nil || gpu.VRAMUsedBytes != nil || gpu.TemperatureCelsius != nil || gpu.VRAMTotalBytes == nil {
		t.Fatal("unavailable readings or identity fabricated")
	}
	write("product_name", strings.Repeat("x", 4097))
	if read().Name != "AMD GPU (1002:744c)" {
		t.Fatal("oversized attribute accepted")
	}
	write("unique_id", "0123456789abcdef")
	if err := os.Mkdir(filepath.Join(root, "card4"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(device, filepath.Join(root, "card4", "device")); err != nil {
		t.Fatal(err)
	}
	duplicates := readAMDGPUs(context.Background(), root)
	if len(duplicates) != 2 || duplicates[0].UUID != "" || duplicates[1].UUID != "" {
		t.Fatal("ambiguous identities would merge two cards' history")
	}
	write("vendor", "0x8086")
	if len(readAMDGPUs(context.Background(), root)) != 0 {
		t.Fatal("non-AMD card accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if len(readAMDGPUs(ctx, root)) != 0 || len(readAMDGPUs(context.Background(), filepath.Join(root, "missing"))) != 0 {
		t.Fatal("cancelled or missing sysfs query returned a device")
	}
}
