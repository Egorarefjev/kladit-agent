package metrics

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var drmCard = regexp.MustCompile(`^card[0-9]+$`)

// Read only amdgpu sysfs attributes. Missing counters stay null; neither ROCm
// nor access to the GPU device nodes is required for this host telemetry.
func readAMDGPUs(ctx context.Context, root string) []GPU {
	entries, err := os.ReadDir(root)
	if err != nil {
		return []GPU{}
	}
	gpus := []GPU{}
	for _, entry := range entries {
		if ctx.Err() != nil || len(gpus) >= 64 {
			break
		}
		if !drmCard.MatchString(entry.Name()) {
			continue
		}
		device := filepath.Join(root, entry.Name(), "device")
		if readAMDAttribute(device, "vendor") != "0x1002" {
			continue
		}
		driver, err := os.Readlink(filepath.Join(device, "driver"))
		if err != nil || filepath.Base(driver) != "amdgpu" {
			continue
		}
		name := readAMDAttribute(device, "product_name")
		if name == "" {
			name = "AMD GPU"
			if id := readAMDAttribute(device, "device"); len(id) == 6 && strings.HasPrefix(id, "0x") {
				if _, err := strconv.ParseUint(id[2:], 16, 16); err == nil {
					name += " (1002:" + id[2:] + ")"
				}
			}
		}
		gpu := GPU{Name: name, Index: uint64(len(gpus))}
		// Never manufacture a durable identity from cardN or a PCI slot. Older
		// cards without unique_id can be monitored but cannot bind history/Jobs.
		id, err := strconv.ParseUint(strings.TrimPrefix(readAMDAttribute(device, "unique_id"), "0x"), 16, 64)
		if err == nil && id != 0 {
			gpu.UUID = fmt.Sprintf("AMD-%016x", id)
		}
		gpu.UtilizationPercent = amdValue(device, "gpu_busy_percent", 100, 1)
		gpu.VRAMTotalBytes = amdValue(device, "mem_info_vram_total", maxSafeInteger, 1)
		gpu.VRAMUsedBytes = amdValue(device, "mem_info_vram_used", maxSafeInteger, 1)
		if gpu.VRAMTotalBytes != nil && gpu.VRAMUsedBytes != nil && *gpu.VRAMUsedBytes > *gpu.VRAMTotalBytes {
			gpu.VRAMUsedBytes = nil
		}
		monitors, _ := os.ReadDir(filepath.Join(device, "hwmon"))
		for _, monitor := range monitors {
			path := filepath.Join(device, "hwmon", monitor.Name())
			if readAMDAttribute(path, "name") == "amdgpu" {
				gpu.TemperatureCelsius = amdValue(path, "temp1_input", maxSafeInteger, 1000)
				break
			}
		}
		gpus = append(gpus, gpu)
	}
	counts := map[string]int{}
	for _, gpu := range gpus {
		counts[gpu.UUID]++
	}
	for i := range gpus {
		if counts[gpus[i].UUID] > 1 {
			gpus[i].UUID = "" // Ambiguous identities must never merge two cards' history.
		}
	}
	return gpus
}

func readAMDAttribute(root, name string) string {
	f, err := os.Open(filepath.Join(root, name))
	if err != nil {
		return ""
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(data) > 4096 {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func amdValue(root, name string, maximum, divisor uint64) *uint64 {
	value, err := strconv.ParseUint(readAMDAttribute(root, name), 10, 64)
	if err != nil || value/divisor > maximum {
		return nil
	}
	value /= divisor
	return &value
}
