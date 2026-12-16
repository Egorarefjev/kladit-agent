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

// nvidiaTrimCardRow enforces the fixed seven-column GPU row shape and trims it.
func nvidiaTrimCardRow(row []string) ([]string, bool) {
	if len(row) != 7 {
		return nil, false
	}
	for i := range row {
		row[i] = strings.TrimSpace(row[i])
	}
	return row, true
}

// nvidiaCardState is the validated counter set of one trimmed NVIDIA row.
type nvidiaCardState struct {
	TotalMiB uint64
	UsedMiB  uint64
	UtilPct  uint64
}

// nvidiaParseCardState applies the preflight's numeric and mode bounds to one
// trimmed row; ok is false when the card's state cannot be trusted.
func nvidiaParseCardState(row []string) (nvidiaCardState, bool) {
	total, e1 := strconv.ParseUint(row[1], 10, 43)
	used, e2 := strconv.ParseUint(row[2], 10, 43)
	util, e3 := strconv.ParseUint(row[3], 10, 7)
	if e1 != nil || e2 != nil || e3 != nil || used > total || util > 100 {
		return nvidiaCardState{}, false
	}
	if row[4] != "Disabled" || (row[5] != "Disabled" && row[5] != "[N/A]" && row[5] != "N/A") || row[6] != "Default" {
		return nvidiaCardState{}, false
	}
	return nvidiaCardState{TotalMiB: total, UsedMiB: used, UtilPct: util}, true
}

// nvidiaProcessRow validates one compute-apps row and returns its GPU UUID.
func nvidiaProcessRow(row []string) (string, bool) {
	if len(row) != 2 {
		return "", false
	}
	id := strings.TrimSpace(row[0])
	pid, err := strconv.ParseUint(strings.TrimSpace(row[1]), 10, 32)
	if !gpuUUID.MatchString(id) || err != nil || pid == 0 {
		return "", false
	}
	return id, true
}

// nvidiaCapacityCards probes every allowlisted NVIDIA card through the same two
// batched queries the runner uses. A card that is missing, duplicated, busy,
// display-active, partitioned or carrying compute processes is skipped alone;
// structurally corrupt output distrusts every card instead of guessing.
func nvidiaCapacityCards(ctx context.Context, p policy.Worker, ids []string) []connection.JobCapacityGPU {
	if len(ids) == 0 {
		return nil
	}
	allowed := make(map[string]bool, len(ids))
	for _, id := range ids {
		allowed[id] = true
	}
	rows, err := nvidiaQuery(ctx, "--query-gpu=uuid,memory.total,memory.used,utilization.gpu,display_active,mig.mode.current,compute_mode")
	if err != nil {
		return nil
	}
	states := map[string]nvidiaCardState{}
	duplicated := map[string]bool{}
	for _, row := range rows {
		trimmed, ok := nvidiaTrimCardRow(row)
		if !ok {
			return nil
		}
		if !allowed[trimmed[0]] {
			continue
		}
		if _, exists := states[trimmed[0]]; exists {
			duplicated[trimmed[0]] = true
			continue
		}
		state, ok := nvidiaParseCardState(trimmed)
		if !ok {
			continue
		}
		states[trimmed[0]] = state
	}
	rows, err = nvidiaQuery(ctx, "--query-compute-apps=gpu_uuid,pid")
	if err != nil {
		return nil
	}
	busy := map[string]bool{}
	for _, row := range rows {
		id, ok := nvidiaProcessRow(row)
		if !ok {
			return nil
		}
		if allowed[id] {
			busy[id] = true
		}
	}
	gpus := []connection.JobCapacityGPU{}
	for _, id := range ids {
		if duplicated[id] || busy[id] {
			continue
		}
		state, ok := states[id]
		if !ok || state.UtilPct != 0 || state.UsedMiB*(1<<20) > p.GPUIdleMemoryBytes {
			continue
		}
		free := (state.TotalMiB - state.UsedMiB) * (1 << 20)
		if free > 9007199254740991 {
			continue
		}
		gpus = append(gpus, connection.JobCapacityGPU{UUID: id, Vendor: "nvidia", FreeVRAMBytes: &free})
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
	rows, err := nvidiaQuery(ctx, "--query-gpu=uuid,memory.total,memory.used,utilization.gpu,display_active,mig.mode.current,compute_mode")
	if err != nil {
		return err
	}
	found := false
	for _, row := range rows {
		trimmed, ok := nvidiaTrimCardRow(row)
		if !ok {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		if trimmed[0] != *s.GPUUUID {
			continue
		}
		if found {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		found = true
		state, ok := nvidiaParseCardState(trimmed)
		if !ok {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		if state.UtilPct != 0 || state.UsedMiB*(1<<20) > p.GPUIdleMemoryBytes || (state.TotalMiB-state.UsedMiB)*(1<<20) < *s.MinVRAMBytes {
			return fmt.Errorf("GPU_BUSY")
		}
	}
	if !found {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	rows, err = nvidiaQuery(ctx, "--query-compute-apps=gpu_uuid,pid")
	if err != nil {
		return err
	}
	for _, row := range rows {
		id, ok := nvidiaProcessRow(row)
		if !ok {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		if id == *s.GPUUUID {
			return fmt.Errorf("GPU_BUSY")
		}
	}
	return nil
}
