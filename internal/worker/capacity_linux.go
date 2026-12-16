package worker

import (
	"encoding/json"
	"runtime"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/metrics"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

// buildCapacity reports the policy-bounded capacity of an idle worker. Missing or
// unreliable host data skips the whole block; GPU probing is not part of this step.
func buildCapacity(p policy.Worker) *connection.JobCapacity {
	if arch := runtime.GOARCH; arch != "amd64" && arch != "arm64" {
		return nil
	}
	cpus := runtime.NumCPU()
	if cpus < 1 || uint64(cpus) > 9007199254740991/1000 {
		return nil
	}
	_, available, err := metrics.ReadMemory()
	if err != nil || available < p.MinFreeMemoryBytes {
		return nil
	}
	return &connection.JobCapacity{
		Arch:           runtime.GOARCH,
		CPUMillis:      min(p.Limits.CPUMillis, uint64(cpus)*1000),
		MemoryBytes:    min(p.Limits.MemoryBytes, available),
		TimeoutSeconds: p.Limits.TimeoutSeconds,
		GPUs:           []connection.JobCapacityGPU{},
	}
}

// attachCapacity adds the block only when the complete request still fits the
// unchanged 16 KiB sync bound.
func attachCapacity(request *connection.JobsRequest, p policy.Worker) {
	block := buildCapacity(p)
	if block == nil {
		return
	}
	request.Capacity = block
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		request.Capacity = nil
	}
}
