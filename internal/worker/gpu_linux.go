package worker

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"strconv"
	"strings"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/nvidia"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func nvidiaQuery(ctx context.Context, query string) ([][]string, error) {
	out, err := nvidia.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	reader := csv.NewReader(bytes.NewReader(out))
	reader.TrimLeadingSpace = true
	reader.FieldsPerRecord = -1
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return rows, nil
}

// Keep only unambiguous rows, including when the first occurrence has
// invalid counters. Both pool discovery and preflight use this snapshot.
func nvidiaCards(ctx context.Context) (map[string][]string, error) {
	rows, err := nvidiaQuery(ctx, "--query-gpu=uuid,memory.total,memory.used,utilization.gpu,display_active,mig.mode.current,compute_mode")
	if err != nil {
		return nil, err
	}
	cards := make(map[string][]string, len(rows))
	for _, row := range rows {
		if len(row) != 7 {
			return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		for i := range row {
			row[i] = strings.TrimSpace(row[i])
		}
		if _, seen := cards[row[0]]; seen {
			cards[row[0]] = nil
		} else {
			cards[row[0]] = row
		}
	}
	return cards, nil
}

func nvidiaFreeVRAM(row []string, idleLimit uint64) (uint64, error) {
	if row == nil {
		return 0, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	total, e1 := strconv.ParseUint(row[1], 10, 43)
	used, e2 := strconv.ParseUint(row[2], 10, 43)
	util, e3 := strconv.ParseUint(row[3], 10, 7)
	if e1 != nil || e2 != nil || e3 != nil || used > total || util > 100 ||
		row[4] != "Disabled" || (row[5] != "Disabled" && row[5] != "[N/A]" && row[5] != "N/A") || row[6] != "Default" {
		return 0, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	if util != 0 || used<<20 > idleLimit {
		return 0, fmt.Errorf("GPU_BUSY")
	}
	return (total - used) << 20, nil
}

func nvidiaProcesses(ctx context.Context) (map[string]bool, error) {
	rows, err := nvidiaQuery(ctx, "--query-compute-apps=gpu_uuid,pid")
	if err != nil {
		return nil, err
	}
	busy := make(map[string]bool)
	for _, row := range rows {
		if len(row) != 2 {
			return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		id := strings.TrimSpace(row[0])
		pid, err := strconv.ParseUint(strings.TrimSpace(row[1]), 10, 32)
		if !gpuUUID.MatchString(id) || err != nil || pid == 0 {
			return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		busy[id] = true
	}
	return busy, nil
}

func nvidiaCapacityCards(ctx context.Context, p policy.Worker, ids []string) []connection.JobCapacityGPU {
	if len(ids) == 0 {
		return nil
	}
	cards, err := nvidiaCards(ctx)
	if err != nil {
		return nil
	}
	busy, err := nvidiaProcesses(ctx)
	if err != nil {
		return nil
	}
	var gpus []connection.JobCapacityGPU
	for _, id := range ids {
		free, err := nvidiaFreeVRAM(cards[id], p.GPUIdleMemoryBytes)
		if err == nil && !busy[id] {
			gpus = append(gpus, connection.JobCapacityGPU{UUID: id, Vendor: "nvidia", FreeVRAMBytes: &free})
		}
	}
	return gpus
}

func gpuPreflight(ctx context.Context, s jobSpec, p policy.Worker) error {
	if s.GPUUUID == nil {
		return nil
	}
	if strings.HasPrefix(*s.GPUUUID, "INTEL-") {
		return intelPreflight(ctx, s, p)
	}
	if strings.HasPrefix(*s.GPUUUID, "AMD-") {
		return amdPreflight(ctx, s, p)
	}
	cards, err := nvidiaCards(ctx)
	if err != nil {
		return err
	}
	free, err := nvidiaFreeVRAM(cards[*s.GPUUUID], p.GPUIdleMemoryBytes)
	if err != nil {
		return err
	}
	if free < *s.MinVRAMBytes {
		return fmt.Errorf("GPU_BUSY")
	}
	busy, err := nvidiaProcesses(ctx)
	if err != nil {
		return err
	}
	if busy[*s.GPUUUID] {
		return fmt.Errorf("GPU_BUSY")
	}
	return nil
}
