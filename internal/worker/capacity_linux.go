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

// reservedAttempt is one active attempt already holding resources.
// Its CPU/memory are reserved once; they are never multiplied by the
// number of GPUs or slots. MemoryBytes is the full quota (the policy
// ceiling bound). MemoryUnconsumed is the part of that quota not yet
// consumed against host MemAvailable; when no reliable measurement is
// available it stays the full quota (conservative bound), because
// MemAvailable already reflects current RSS and the quota covers
// future growth. A zero MemoryUnconsumed with a non-zero quota is
// treated as the full quota.
type reservedAttempt struct {
	AttemptID        string
	CPUMillis        uint64
	MemoryBytes      uint64
	MemoryUnconsumed uint64
	GPU              string
}

// Host counters are variables so tests can substitute fake system
// counters. Production defaults read the real host.
var hostNumCPU = runtime.NumCPU
var hostMemory = metrics.ReadMemory

// saturatingSub returns a-b only when a >= b; otherwise it fails
// closed instead of underflowing.
func saturatingSub(a, b uint64) (uint64, bool) {
	if a < b {
		return 0, false
	}
	return a - b, true
}

// freeRemainder computes the free CPU/memory for one new issuance.
// CPU is min(policy ceiling, available processors in millis) minus
// the reserved CPU quotas. Memory is the smaller of the policy
// remainder (Limits minus full quotas) and the host remainder
// (MemAvailable past MinFreeMemoryBytes minus not-yet-consumed
// quotas). All arithmetic is saturating and safe-bound checked.
func freeRemainder(p policy.Worker, reserved []reservedAttempt, hostCPUMillis, hostMemoryExcess uint64) (uint64, uint64, bool) {
	if p.Limits.CPUMillis > 9007199254740991 || p.Limits.MemoryBytes > 9007199254740991 ||
		hostCPUMillis > 9007199254740991 || hostMemoryExcess > 9007199254740991 {
		return 0, 0, false
	}
	seen := map[string]bool{}
	var cpuSum, memSum, unconsumedSum uint64
	for _, r := range reserved {
		if seen[r.AttemptID] {
			continue
		}
		seen[r.AttemptID] = true
		unconsumed := r.MemoryUnconsumed
		if unconsumed == 0 && r.MemoryBytes != 0 {
			unconsumed = r.MemoryBytes
		}
		// Reject reserved values above the safe bound or the policy
		// limits before any subtraction/accumulation, so a huge
		// value can never underflow the safe-bound check or wrap
		// the sum and overstate the remainder.
		if r.CPUMillis > 9007199254740991 || r.CPUMillis > p.Limits.CPUMillis ||
			r.MemoryBytes > 9007199254740991 || r.MemoryBytes > p.Limits.MemoryBytes ||
			unconsumed > 9007199254740991 || unconsumed > r.MemoryBytes {
			return 0, 0, false
		}
		if cpuSum > 9007199254740991-r.CPUMillis || memSum > 9007199254740991-r.MemoryBytes ||
			unconsumedSum > 9007199254740991-unconsumed {
			return 0, 0, false
		}
		cpuSum += r.CPUMillis
		memSum += r.MemoryBytes
		unconsumedSum += unconsumed
	}
	cpuBase := min(p.Limits.CPUMillis, hostCPUMillis)
	cpu, ok := saturatingSub(cpuBase, cpuSum)
	if !ok {
		return 0, 0, false
	}
	policyRem, ok := saturatingSub(p.Limits.MemoryBytes, memSum)
	if !ok {
		return 0, 0, false
	}
	hostRem, ok := saturatingSub(hostMemoryExcess, unconsumedSum)
	if !ok {
		return 0, 0, false
	}
	return cpu, min(policyRem, hostRem), true
}

// remainingBudget subtracts reserved attempts from the policy limits.
// Limits stay a total machine ceiling in parallel mode: a job still
// must fit within Limits, and the remainder is Limits minus reserves.
func remainingBudget(p policy.Worker, reserved []reservedAttempt) (uint64, uint64, bool) {
	return freeRemainder(p, reserved, p.Limits.CPUMillis, p.Limits.MemoryBytes)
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

// buildCapacityReserved reports the fresh remainder for one new
// issuance: the policy ceiling bounded by the host, minus the
// reserved attempts from one snapshot. Reserved GPUs are excluded
// before probing, so an occupied card (or an alias of the same
// physical device) is never reported as free. It never multiplies
// the budget by the number of cards or slots. Missing or
// unreliable host data skips the whole block. GPU probing shares
// one deadline and never replaces the runner's per-job preflight
// before a container starts.
func buildCapacityReserved(ctx context.Context, p policy.Worker, reserved []reservedAttempt) *connection.JobCapacity {
	if connection.ArchCapability(runtime.GOARCH) == "" {
		return nil
	}
	cpus := hostNumCPU()
	if cpus < 1 || uint64(cpus) > 9007199254740991/1000 {
		return nil
	}
	_, available, err := hostMemory()
	if err != nil || available < p.MinFreeMemoryBytes {
		return nil
	}
	hostExcess, ok := saturatingSub(available, p.MinFreeMemoryBytes)
	if !ok {
		return nil
	}
	cpu, mem, ok := freeRemainder(p, reserved, uint64(cpus)*1000, hostExcess)
	if !ok || cpu == 0 || mem == 0 {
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
		CPUMillis:      cpu,
		MemoryBytes:    mem,
		TimeoutSeconds: p.Limits.TimeoutSeconds,
		GPUs:           capacityGPUsReserved(probeCtx, p, excluded, "/sys/class/drm", "/sys/dev/char", statDeviceNode),
	}
}

// buildCapacity reports the capacity of an idle worker (no reserves).
func buildCapacity(ctx context.Context, p policy.Worker) *connection.JobCapacity {
	return buildCapacityReserved(ctx, p, nil)
}

// buildParallelCapacity reports the fresh remainder for one new
// parallel issuance from the given reserve snapshot.
func buildParallelCapacity(ctx context.Context, p policy.Worker, reserved []reservedAttempt) *connection.JobCapacity {
	return buildCapacityReserved(ctx, p, reserved)
}

// probeCapacityWithReserved builds a block from one snapshot and
// rechecks the policy after probing, so a snapshot is never sent
// after the operator revoked execution, removed a card or
// tightened the resource limits.
func probeCapacityWithReserved(ctx context.Context, p policy.Worker, policyPath string, reserved []reservedAttempt) (*connection.JobCapacity, bool) {
	block := buildCapacityReserved(ctx, p, reserved)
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

func probeParallelCapacity(ctx context.Context, p policy.Worker, policyPath string, reserved []reservedAttempt) (*connection.JobCapacity, bool) {
	return probeCapacityWithReserved(ctx, p, policyPath, reserved)
}

// capacityGPUsReserved reports at most maxCapacityGPUs unambiguous,
// allowlisted and verified NVIDIA/AMD/Intel cards. Excluded
// (reserved) GPUs are filtered out before any vendor probe runs,
// and each vendor helper deduplicates by physical identity, so
// different render nodes/aliases of one physical device are never
// reported as separate free cards. Intel entries require the
// explicit shared opt-in and always carry null free VRAM. Invalid
// or duplicated allowlist entries are skipped defensively; a
// loaded policy already rejects them. The block never carries
// policy details, paths or utility text.
func capacityGPUsReserved(ctx context.Context, p policy.Worker, excluded map[string]bool, drmRoot, charRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	var nvidiaIDs, amdIDs, intelIDs []string
	seen := map[string]bool{}
	for _, id := range p.GPUs {
		if seen[id] || excluded[id] || !policy.ValidGPUIdentity(id) {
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

// capacityGPUs reports capacity for an idle worker (no exclusions).
func capacityGPUs(ctx context.Context, p policy.Worker, drmRoot, charRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	return capacityGPUsReserved(ctx, p, nil, drmRoot, charRoot, statNode)
}

// probeCapacity builds an idle block and rechecks the policy
// after probing (see probeCapacityWithReserved).
func probeCapacity(ctx context.Context, p policy.Worker, policyPath string) (*connection.JobCapacity, bool) {
	return probeCapacityWithReserved(ctx, p, policyPath, nil)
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
