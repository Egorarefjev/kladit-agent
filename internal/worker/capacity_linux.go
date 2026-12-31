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

// reservedAttempt is one active (non-terminal) attempt already holding
// resources. Its CPU/memory are reserved once; they are never multiplied
// by the number of GPUs or slots.
type reservedAttempt struct {
	AttemptID  string
	CPUMillis  uint64
	MemoryBytes uint64
	GPU        string
}

// remainingBudget subtracts reserved attempts from the policy limits.
// Limits stay a total machine ceiling in parallel mode: a job still
// must fit within Limits, and the remainder is Limits minus reserves.
func remainingBudget(p policy.Worker, reserved []reservedAttempt) (uint64, uint64, bool) {
	if p.Limits.CPUMillis > 9007199254740991 || p.Limits.MemoryBytes > 9007199254740991 {
		return 0, 0, false
	}
	seen := map[string]bool{}
	var cpu, mem uint64
	for _, r := range reserved {
		if seen[r.AttemptID] {
			continue
		}
		seen[r.AttemptID] = true
		// Reject reserved values above the safe bound or the policy
		// limits before any subtraction/accumulation, so a huge
		// value can never underflow the safe-bound check or wrap
		// the sum and overstate the remainder.
		if r.CPUMillis > 9007199254740991 || r.CPUMillis > p.Limits.CPUMillis ||
			r.MemoryBytes > 9007199254740991 || r.MemoryBytes > p.Limits.MemoryBytes {
			return 0, 0, false
		}
		if cpu > 9007199254740991-r.CPUMillis || mem > 9007199254740991-r.MemoryBytes {
			return 0, 0, false
		}
		cpu += r.CPUMillis
		mem += r.MemoryBytes
	}
	if cpu > p.Limits.CPUMillis || mem > p.Limits.MemoryBytes {
		return 0, 0, false
	}
	return p.Limits.CPUMillis - cpu, p.Limits.MemoryBytes - mem, true
}

// effectiveParallelSlots caps parallel use by the local limit and by
// the number of unique allowlisted physical GPUs.
func effectiveParallelSlots(p policy.Worker) int {
	seen := map[string]bool{}
	unique := 0
	for _, id := range p.GPUs {
		if !seen[id] && policy.ValidGPUIdentity(id) {
			seen[id] = true
			unique++
		}
	}
	return min(p.EffectiveMaxParallelGPUJobs(), unique)
}

// capacityGPUsExcluding probes like capacityGPUs but omits reserved GPUs.
func capacityGPUsExcluding(ctx context.Context, p policy.Worker, excluded map[string]bool, drmRoot, charRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	gpus := capacityGPUs(ctx, p, drmRoot, charRoot, statNode)
	out := make([]connection.JobCapacityGPU, 0, len(gpus))
	for _, g := range gpus {
		if !excluded[g.UUID] {
			out = append(out, g)
		}
	}
	return out
}

// buildParallelCapacity reports the fresh remainder for one new parallel
// issuance: policy limits minus active reserves, bounded by the host.
// It never multiplies the budget by the number of cards or slots.
func buildParallelCapacity(ctx context.Context, p policy.Worker, reserved []reservedAttempt) *connection.JobCapacity {
	if connection.ArchCapability(runtime.GOARCH) == "" {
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
	remCPU, remMem, ok := remainingBudget(p, reserved)
	if !ok || remCPU == 0 || remMem == 0 {
		return nil
	}
	excluded := map[string]bool{}
	for _, r := range reserved {
		if r.GPU != "" {
			excluded[r.GPU] = true
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, capacityProbeTimeout)
	defer cancel()
	return &connection.JobCapacity{
		Arch:           runtime.GOARCH,
		CPUMillis:      min(remCPU, uint64(cpus)*1000),
		MemoryBytes:    min(remMem, available),
		TimeoutSeconds: p.Limits.TimeoutSeconds,
		GPUs:           capacityGPUsExcluding(probeCtx, p, excluded, "/sys/class/drm", "/sys/dev/char", statDeviceNode),
	}
}

func probeParallelCapacity(ctx context.Context, p policy.Worker, policyPath string, reserved []reservedAttempt) (*connection.JobCapacity, bool) {
	block := buildParallelCapacity(ctx, p, reserved)
	current, err := policy.LoadWorker(policyPath)
	if err != nil || !current.ExecuteAllowed() || current.Limits != p.Limits ||
		current.MinFreeMemoryBytes != p.MinFreeMemoryBytes || current.MinFreeDiskBytes != p.MinFreeDiskBytes ||
		current.GPUIdleMemoryBytes != p.GPUIdleMemoryBytes || current.AllowIntelSharedGPU != p.AllowIntelSharedGPU ||
		current.EffectiveMaxParallelGPUJobs() != p.EffectiveMaxParallelGPUJobs() ||
		!slices.Equal(current.GPUs, p.GPUs) {
		return nil, false
	}
	return block, true
}

// buildCapacity reports the policy-bounded capacity of an idle worker. Missing or
// unreliable host data skips the whole block. GPU probing shares one deadline and
// never replaces the runner's per-job preflight before a container starts.
func buildCapacity(ctx context.Context, p policy.Worker) *connection.JobCapacity {
	if connection.ArchCapability(runtime.GOARCH) == "" {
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
		current.EffectiveMaxParallelGPUJobs() != p.EffectiveMaxParallelGPUJobs() ||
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

// attachParallelCapacityBlock drops the whole v2 block instead of
// exceeding the unchanged 16 KiB request bound.
func attachParallelCapacityBlock(request *connection.JobsRequestV2, block *connection.JobCapacity) {
	request.Capacity = block
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		request.Capacity = nil
	}
}
