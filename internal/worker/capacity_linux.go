package worker

import (
	"context"
	"encoding/json"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/metrics"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

// capacityProbeTimeout is the single shared deadline for every GPU probe of one
// capacity block. A card not verified within it is skipped, never guessed.
const capacityProbeTimeout = 10 * time.Second

// maxCapacityGPUs mirrors the wire bound; the loaded worker policy caps its
// allowlist at the same number.
const maxCapacityGPUs = 16

// buildCapacity reports the policy-bounded capacity of an idle worker. Missing or
// unreliable host data skips the whole block. GPU probing shares one deadline and
// never replaces the runner's per-job preflight before a container starts.
func buildCapacity(ctx context.Context, p policy.Worker) *connection.JobCapacity {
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
	probeCtx, cancel := context.WithTimeout(ctx, capacityProbeTimeout)
	defer cancel()
	return &connection.JobCapacity{
		Arch:           runtime.GOARCH,
		CPUMillis:      min(p.Limits.CPUMillis, uint64(cpus)*1000),
		MemoryBytes:    min(p.Limits.MemoryBytes, available),
		TimeoutSeconds: p.Limits.TimeoutSeconds,
		GPUs:           capacityGPUs(probeCtx, p, "/sys/class/drm", "/sys/dev/char", statDeviceNode),
	}
}

// capacityGPUs reports at most maxCapacityGPUs unambiguous, allowlisted and
// verified NVIDIA/AMD/Intel cards. Intel entries require the explicit shared
// opt-in and always carry null free VRAM. Invalid or duplicated allowlist
// entries are skipped defensively; a loaded policy already rejects them. The
// block never carries policy details, paths or utility text.
func capacityGPUs(ctx context.Context, p policy.Worker, drmRoot, charRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	var nvidiaIDs, amdIDs, intelIDs []string
	seen := map[string]bool{}
	for _, id := range p.GPUs {
		if seen[id] || !policy.ValidGPUIdentity(id) {
			continue
		}
		seen[id] = true
		switch {
		case strings.HasPrefix(id, "GPU-"):
			nvidiaIDs = append(nvidiaIDs, id)
		case strings.HasPrefix(id, "AMD-"):
			amdIDs = append(amdIDs, id)
		case strings.HasPrefix(id, "INTEL-"):
			intelIDs = append(intelIDs, id)
		}
	}
	gpus := []connection.JobCapacityGPU{}
	gpus = append(gpus, nvidiaCapacityCards(ctx, p, nvidiaIDs)...)
	gpus = append(gpus, amdCapacityCards(ctx, p, amdIDs, drmRoot, statNode)...)
	gpus = append(gpus, intelCapacityCards(ctx, p, intelIDs, drmRoot, charRoot, statNode)...)
	if len(gpus) > maxCapacityGPUs {
		gpus = gpus[:maxCapacityGPUs]
	}
	return gpus
}

// GPU probes can take seconds. Never send a snapshot after the operator
// revoked execution, removed a card or tightened the resource limits.
func probeCapacity(ctx context.Context, p policy.Worker, policyPath string) (*connection.JobCapacity, bool) {
	block := buildCapacity(ctx, p)
	current, err := policy.LoadWorker(policyPath)
	if err != nil || !current.ExecuteAllowed() || current.Limits != p.Limits ||
		current.MinFreeMemoryBytes != p.MinFreeMemoryBytes || current.MinFreeDiskBytes != p.MinFreeDiskBytes ||
		current.GPUIdleMemoryBytes != p.GPUIdleMemoryBytes || current.AllowIntelSharedGPU != p.AllowIntelSharedGPU ||
		!slices.Equal(current.GPUs, p.GPUs) {
		return nil, false
	}
	return block, true
}

// attachCapacityBlock drops the whole block instead of truncating a full list
// or exceeding the unchanged 16 KiB request bound.
func attachCapacityBlock(request *connection.JobsRequest, block *connection.JobCapacity) {
	request.Capacity = block
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		request.Capacity = nil
	}
}
