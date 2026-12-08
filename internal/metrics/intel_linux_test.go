package metrics

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestMixedIntelAMDAndNvidiaMetricsRemainIndependent(t *testing.T) {
	root := t.TempDir()
	write := func(path, value string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for card, bdf := range map[string]string{"card3": "0000:03:00.0", "card7": "0000:07:00.0"} {
		physical := filepath.Join(root, "pci", bdf)
		for n, v := range map[string]string{"vendor": "0x8086", "device": "0x56a0", "subsystem_vendor": "0x8086", "subsystem_device": "0x1020", "revision": "0x08", "hwmon/hwmon0/name": "xe", "hwmon/hwmon0/temp2_input": "41000"} {
			write(filepath.Join(physical, n), v)
		}
		if err := os.Symlink("/sys/bus/pci/drivers/xe", filepath.Join(physical, "driver")); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(root, card), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(physical, filepath.Join(root, card, "device")); err != nil {
			t.Fatal(err)
		}
	}
	amd := filepath.Join(root, "card1", "device")
	write(filepath.Join(amd, "vendor"), "0x1002")
	write(filepath.Join(amd, "unique_id"), "0123456789abcdef")
	if err := os.Symlink("/sys/bus/pci/drivers/amdgpu", filepath.Join(amd, "driver")); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for _, nvidia := range []bool{false, true} {
		if nvidia {
			if err := os.WriteFile(filepath.Join(bin, "nvidia-smi"), []byte("#!/bin/sh\nprintf 'GPU-test, 0, NVIDIA fixture, 0, 1024, 0, 30\\n'\n"), 0700); err != nil {
				t.Fatal(err)
			}
		}
		g := readGPUs(context.Background(), root)
		want := 3
		if nvidia {
			want++
		}
		if len(g) != want {
			t.Fatalf("got %d GPUs, want %d", len(g), want)
		}
		ids := map[string]bool{}
		indexes := map[uint64]bool{}
		for _, gpu := range g {
			if gpu.UUID == "" || ids[gpu.UUID] || indexes[gpu.Index] {
				t.Fatalf("ambiguous identity/index: %+v", g)
			}
			ids[gpu.UUID] = true
			indexes[gpu.Index] = true
			if gpu.Driver == "xe" && (gpu.UtilizationPercent != nil || gpu.VRAMUsedBytes != nil || gpu.VRAMTotalBytes != nil || gpu.MemoryKind != "unknown" || gpu.TemperatureCelsius == nil || *gpu.TemperatureCelsius != 41) {
				t.Fatalf("fabricated or missing Intel metrics: %+v", gpu)
			}
		}
	}
}
