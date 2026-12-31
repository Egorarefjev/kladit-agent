package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func capacityPolicy(cpu, memory, timeout uint64) policy.Worker {
	return policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": true}, Limits: policy.WorkerLimits{CPUMillis: cpu, MemoryBytes: memory, TimeoutSeconds: timeout}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1}
}

// Rename keeps concurrent supervisor reloads on either the old or the new complete file.
func writeCapacityPolicy(t *testing.T, path string, p policy.Worker) {
	t.Helper()
	data, err := json.Marshal(p)
	if err != nil {
		t.Error(err)
		return
	}
	temp := path + ".tmp"
	if err = os.WriteFile(temp, data, 0600); err != nil {
		t.Error(err)
		return
	}
	if err = os.Rename(temp, path); err != nil {
		t.Error(err)
	}
}

func assertCapacityBlock(t *testing.T, got *connection.JobCapacity, cpu, memory, timeout uint64) {
	t.Helper()
	if got == nil || got.Arch != runtime.GOARCH || got.CPUMillis != cpu || got.MemoryBytes != memory || got.TimeoutSeconds != timeout || got.GPUs == nil || len(got.GPUs) != 0 {
		t.Errorf("unexpected capacity %+v; want cpu=%d memory=%d timeout=%d", got, cpu, memory, timeout)
	}
}

func TestBuildCapacityUsesPolicyAndHostBounds(t *testing.T) {
	block := buildCapacity(context.Background(), capacityPolicy(500, 4096, 100))
	if block == nil {
		t.Fatal("reliable host produced no capacity")
	}
	if block.Arch != runtime.GOARCH || (block.Arch != "amd64" && block.Arch != "arm64") {
		t.Fatalf("unsupported architecture: %q", block.Arch)
	}
	if block.CPUMillis != 500 || block.MemoryBytes != 4096 || block.TimeoutSeconds != 100 {
		t.Fatalf("policy bounds not applied: %+v", block)
	}
	if block.GPUs == nil || len(block.GPUs) != 0 {
		t.Fatal("gpus must be an explicit empty list")
	}
	data, err := json.Marshal(block)
	if err != nil || !strings.Contains(string(data), `"gpus":[]`) {
		t.Fatalf("capacity wire shape lost: %s %v", data, err)
	}
	p := capacityPolicy(9007199254740991, 4096, 100)
	block = buildCapacity(context.Background(), p)
	if block == nil || block.CPUMillis != uint64(runtime.NumCPU())*1000 {
		t.Fatal("cpu quota not bounded by available processors")
	}
	p.MinFreeMemoryBytes = 1 << 50
	if buildCapacity(context.Background(), p) != nil {
		t.Fatal("memory below the local threshold produced capacity")
	}
}

func TestRemainingBudgetNeverMultiplies(t *testing.T) {
	p := capacityPolicy(1000, 4096, 100)
	p.MaxParallelGPUJobs = 4
	cpu, mem, ok := remainingBudget(p, []reservedAttempt{
		{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024},
		{AttemptID: "b", CPUMillis: 300, MemoryBytes: 1024},
		{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024}, // duplicate attempt counted once
	})
	if !ok || cpu != 300 || mem != 2048 {
		t.Fatalf("budget remainder wrong: cpu=%d mem=%d ok=%v", cpu, mem, ok)
	}
	if _, _, ok := remainingBudget(p, []reservedAttempt{{AttemptID: "x", CPUMillis: 1001}}); ok {
		t.Fatal("over-reserved budget accepted")
	}
	// Values above the safe bound must be rejected before accumulation;
	// otherwise 9007199254740991-r underflows and the sum wraps,
	// overstating the remainder.
	for _, bad := range []reservedAttempt{
		{AttemptID: "huge-cpu", CPUMillis: 9007199254740992},
		{AttemptID: "huge-cpu", CPUMillis: ^uint64(0)},
		{AttemptID: "huge-mem", MemoryBytes: 9007199254740992},
		{AttemptID: "huge-mem", MemoryBytes: ^uint64(0)},
		{AttemptID: "over-limit-cpu", CPUMillis: 1001, MemoryBytes: 1},
		{AttemptID: "over-limit-mem", CPUMillis: 1, MemoryBytes: 4097},
	} {
		if _, _, ok := remainingBudget(p, []reservedAttempt{bad}); ok {
			t.Fatalf("reserved value above safe bound/limits accepted: %+v", bad)
		}
	}
	if _, _, ok := remainingBudget(capacityPolicy(9007199254740992, 4096, 100), []reservedAttempt{}); ok {
		t.Fatal("policy limit above safe bound accepted")
	}
	p.GPUs = []string{"GPU-a", "GPU-a", "GPU-b", "bad"}
	if got := effectiveParallelSlots(p); got != 2 {
		t.Fatalf("effective slots must cap by unique GPUs, got %d", got)
	}
	if got := effectiveParallelSlots(capacityPolicy(1000, 4096, 100)); got != 0 {
		t.Fatalf("no GPUs must give 0 parallel slots, got %d", got)
	}
}

func TestReservedAttemptsFailClosedOnInvalidSpec(t *testing.T) {
	j, err := openJournal(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	p := capacityPolicy(1000, 4096, 100)
	// A raw spec with cpu above the safe bound and policy limit must
	// not be trusted as a reserve; it reserves the full limits.
	j.state.Current = &record{Assignment: connection.JobAssignment{
		AttemptID: "12345678-1234-4234-8234-123456789bbb",
		Spec:      json.RawMessage(`{"argv":["/bin/true"],"cpu_millis":9007199254740992,"memory_bytes":4096,"network":"none"}`),
	}}
	reserved := reservedAttempts(j, p)
	if len(reserved) != 1 || reserved[0].CPUMillis != p.Limits.CPUMillis || reserved[0].MemoryBytes != p.Limits.MemoryBytes {
		t.Fatalf("invalid spec did not reserve full limits: %+v", reserved)
	}
	if cpu, mem, ok := remainingBudget(p, reserved); !ok || cpu != 0 || mem != 0 {
		t.Fatalf("full-limit reserve must leave a zero remainder: cpu=%d mem=%d ok=%v", cpu, mem, ok)
	}
	if buildParallelCapacity(context.Background(), p, reserved) != nil {
		t.Fatal("zero remainder must not produce parallel capacity")
	}
}

// setHostCounters substitutes fake system counters for capacity
// builders and restores the real ones afterwards.
func setHostCounters(t *testing.T, cpus int, total, available uint64, err error) {
	t.Helper()
	oldCPU, oldMem := hostNumCPU, hostMemory
	hostNumCPU = func() int { return cpus }
	hostMemory = func() (uint64, uint64, error) { return total, available, err }
	t.Cleanup(func() { hostNumCPU, hostMemory = oldCPU, oldMem })
}

func TestFreeRemainderSubtractsFromHostBounds(t *testing.T) {
	p := capacityPolicy(1000, 4096, 100)
	reserved := []reservedAttempt{{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024, MemoryUnconsumed: 1024}}
	// Host CPU bound (800) tighter than policy: 800-400=400.
	// Host excess 2048: min(4096-1024, 2048-1024)=1024.
	cpu, mem, ok := freeRemainder(p, reserved, 800, 2048)
	if !ok || cpu != 400 || mem != 1024 {
		t.Fatalf("host-bound remainder wrong: cpu=%d mem=%d ok=%v", cpu, mem, ok)
	}
	// Reliable consumed portion reduces only the host bound:
	// unconsumed 512 -> min(3072, 2048-512)=1536.
	cpu, mem, ok = freeRemainder(p, []reservedAttempt{{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024, MemoryUnconsumed: 512}}, 800, 2048)
	if !ok || cpu != 400 || mem != 1536 {
		t.Fatalf("unconsumed remainder wrong: cpu=%d mem=%d ok=%v", cpu, mem, ok)
	}
	// External load: host excess below unconsumed quota must fail.
	if _, _, ok := freeRemainder(p, reserved, 2000, 512); ok {
		t.Fatal("host excess below unconsumed quota accepted")
	}
	// CPU base below reserved sum must fail.
	if _, _, ok := freeRemainder(p, reserved, 300, 2048); ok {
		t.Fatal("CPU base below reserved sum accepted")
	}
	// Duplicate attempt counted once.
	cpu, mem, ok = freeRemainder(p, []reservedAttempt{
		{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024, MemoryUnconsumed: 1024},
		{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024, MemoryUnconsumed: 1024},
	}, 2000, 4096)
	if !ok || cpu != 600 || mem != 3072 {
		t.Fatalf("duplicate reserve counted twice: cpu=%d mem=%d ok=%v", cpu, mem, ok)
	}
	// Saturating: unconsumed above quota and huge values fail.
	if _, _, ok := freeRemainder(p, []reservedAttempt{{AttemptID: "x", MemoryBytes: 1024, MemoryUnconsumed: 2048}}, 2000, 4096); ok {
		t.Fatal("unconsumed above quota accepted")
	}
	if _, _, ok := freeRemainder(p, []reservedAttempt{{AttemptID: "x", CPUMillis: ^uint64(0)}}, 2000, 4096); ok {
		t.Fatal("huge reserved CPU accepted")
	}
}

func TestBuildCapacityUsesFakeHostCounters(t *testing.T) {
	p := capacityPolicy(5000, 4096, 100)
	p.MinFreeMemoryBytes = 1000
	setHostCounters(t, 2, 100000, 2000, nil)
	// cpu: min(5000, 2000)=2000; memory: min(4096, 2000-1000)=1000.
	block := buildCapacity(context.Background(), p)
	if block == nil || block.CPUMillis != 2000 || block.MemoryBytes != 1000 || block.TimeoutSeconds != 100 {
		t.Fatalf("fake host counters not applied: %+v", block)
	}
	setHostCounters(t, 2, 100000, 999, nil)
	if buildCapacity(context.Background(), p) != nil {
		t.Fatal("MemAvailable below MinFreeMemoryBytes produced capacity")
	}
	setHostCounters(t, 2, 100000, 2000, fmt.Errorf("incomplete counters"))
	if buildCapacity(context.Background(), p) != nil {
		t.Fatal("unreliable host counters produced capacity")
	}
}

func TestBuildParallelCapacitySubtractsFromHostBounds(t *testing.T) {
	p := capacityPolicy(1000, 4096, 100)
	p.MinFreeMemoryBytes = 1000
	setHostCounters(t, 2, 100000, 5000, nil)
	reserved := []reservedAttempt{{AttemptID: "a", CPUMillis: 400, MemoryBytes: 1024, MemoryUnconsumed: 1024}}
	// cpu: min(1000,2000)-400=600; memory: min(3072, 4000-1024)=2976.
	block := buildParallelCapacity(context.Background(), p, reserved)
	if block == nil || block.CPUMillis != 600 || block.MemoryBytes != 2976 {
		t.Fatalf("parallel host-bound remainder wrong: %+v", block)
	}
	// External load drops MemAvailable: excess 1000 < unconsumed 1024.
	setHostCounters(t, 2, 100000, 2000, nil)
	if buildParallelCapacity(context.Background(), p, reserved) != nil {
		t.Fatal("external load left no host memory for unconsumed quota")
	}
}

func TestCapacitySnapshotIncludesAllPhases(t *testing.T) {
	j, err := openJournal(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	p := capacityPolicy(1000, 4096, 100)
	mk := func(attempt, phase string) *record {
		a := connection.JobAssignment{JobID: "12345678-1234-4234-8234-123456789aaa", AttemptID: attempt, WorkerGeneration: j.state.Generation, Spec: json.RawMessage(`{"argv":["/bin/true"],"cpu_millis":400,"memory_bytes":1024,"gpu_uuid":"GPU-a","min_vram_bytes":1,"network":"none"}`), SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), State: "assigned", PrepareDeadlineAt: time.Now().Add(10 * time.Minute)}
		canonical, err := canonicalSpec(a.Spec)
		if err != nil {
			t.Fatal(err)
		}
		a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
		r := &record{Assignment: a, Runtime: &execution{Phase: phase}}
		return r
	}
	j.state.Current = mk("12345678-1234-4234-8234-123456789bbb", "unknown")
	j.state.Slots = map[int]*record{
		1: mk("12345678-1234-4234-8234-123456789ccc", "stopped_before_start"),
		2: mk("12345678-1234-4234-8234-123456789ddd", "running"),
	}
	j.state.Slots[1].Runtime.DesiredStop = "CANCEL_REQUESTED"
	reserved, ids := capacitySnapshot(j, p)
	if len(reserved) != 3 || len(ids) != 3 {
		t.Fatalf("snapshot must include all phases: reserved=%+v ids=%v", reserved, ids)
	}
	for i, r := range reserved {
		if r.AttemptID != ids[i] || r.CPUMillis != 400 || r.MemoryBytes != 1024 || r.MemoryUnconsumed != 1024 || r.GPU != "GPU-a" {
			t.Fatalf("phase %d reserve wrong: %+v", i, r)
		}
	}
}

func TestCapacityGPUsReservedExcludesOccupiedBeforeProbe(t *testing.T) {
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
case "$1" in
 --query-gpu=*) printf '%s\n' "$GPU_ROWS" ;;
 --query-compute-apps=*) exit 0 ;;
 *) exit 1 ;;
esac
`)
	t.Setenv("GPU_ROWS", strings.Join([]string{
		"GPU-reserved, 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-free, 4096, 8, 0, Disabled, Disabled, Default",
	}, "\n"))
	p := capacityPolicy(500, 4096, 100)
	p.GPUIdleMemoryBytes = 16 << 20
	p.GPUs = []string{"GPU-reserved", "GPU-free"}
	gpus := capacityGPUsReserved(context.Background(), p, map[string]bool{"GPU-reserved": true}, privateDir(t), privateDir(t), statDeviceNode)
	if len(gpus) != 1 || gpus[0].UUID != "GPU-free" {
		t.Fatalf("reserved GPU must be excluded before probing: %+v", gpus)
	}
}

func TestAcceptRejectsNewV1AssignmentWhenOtherSlotActive(t *testing.T) {
	j, err := openJournal(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a1 := gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("slot 1 assignment rejected", err)
	}
	a0 := assignmentFixture(j.state.Generation)
	if err := j.accept(connection.JobsResponse{Assignment: &a0}); err == nil {
		t.Fatal("new v1 assignment accepted while slot 1 is active")
	}
}

func TestAttachCapacityRespectsRequestBound(t *testing.T) {
	p := capacityPolicy(500, 4096, 100)
	request := connection.JobsRequest{Version: 1, WorkerGeneration: "12345678-1234-4234-8234-123456789abc", AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", connection.QueueCapability, connection.QueueIdleCapability, connection.CapacityCapability}, ExecuteAllowed: true, PreflightOK: true}
	profile := filepath.Join(privateDir(t), "policy.json")
	writeCapacityPolicy(t, profile, p)
	block, ok := probeCapacity(context.Background(), p, profile)
	if !ok {
		t.Fatal("unchanged policy rejected")
	}
	attachCapacityBlock(&request, block)
	if request.Capacity == nil {
		t.Fatal("capacity not attached to a fitting request")
	}
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		t.Fatal("attached capacity exceeded the request bound")
	}
	oversized := request
	oversized.Report = &connection.JobReport{AttemptID: "12345678-1234-4234-8234-123456789abc", SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), Event: connection.JobEvent{Seq: 1, State: "preparing", Reason: strings.Repeat("x", 17000)}}
	attachCapacityBlock(&oversized, block)
	if oversized.Capacity != nil {
		t.Fatal("capacity sent beyond the 16 KiB bound")
	}
}

func TestCapacityRejectsPolicyChangeDuringProbe(t *testing.T) {
	p := capacityPolicy(500, 4096, 100)
	profile := filepath.Join(privateDir(t), "policy.json")
	writeCapacityPolicy(t, profile, capacityPolicy(250, 4096, 100))
	if block, ok := probeCapacity(context.Background(), p, profile); ok || block != nil {
		t.Fatal("stale policy still advertised capacity or readiness")
	}
}

func TestSupervisorCapacityFollowsRequestAndPolicy(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(500, 4096, 100)
	p.AllowIntelSharedGPU = true
	writeCapacityPolicy(t, profile, p)
	socket := fakeDocker(t, engineInfo())
	var count atomic.Int32
	done := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid sync")
			return
		}
		n := count.Add(1)
		switch n {
		case 1:
			if !slices.Contains(request.Capabilities, connection.CapacityCapability) {
				t.Error("capacity capability not advertised in normal mode")
			}
			if !slices.Contains(request.Capabilities, connection.IntelExecutionCapability) {
				t.Error("Intel capability not advertised with the shared opt-in")
			}
			if !slices.Contains(request.Capabilities, connection.QueueIdleCapability) {
				t.Error("idle worker did not advertise queue idle")
			}
			seen := make(map[string]bool)
			for _, flag := range request.Capabilities {
				if seen[flag] || len(flag) > 64 {
					t.Errorf("duplicate or oversized capability %q", flag)
				}
				seen[flag] = true
			}
			for _, arch := range []string{"amd64", "arm64"} {
				if seen[connection.ArchCapability(arch)] != (runtime.GOARCH == arch) {
					t.Errorf("incorrect architecture advertisement for %s: %v", runtime.GOARCH, request.Capabilities)
				}
			}
			if len(request.Capabilities) > 16 {
				t.Errorf("capability list exceeded the backend bound: %v", request.Capabilities)
			}
			if request.Capacity != nil {
				t.Error("capacity sent without a fresh request")
			}
		case 2:
			assertCapacityBlock(t, request.Capacity, 500, 4096, 100)
			writeCapacityPolicy(t, profile, capacityPolicy(900, 8192, 200))
		case 3:
			assertCapacityBlock(t, request.Capacity, 900, 8192, 200)
		case 4:
			if request.Capacity != nil {
				t.Error("capacity survived a response without a fresh request")
			}
			close(done)
		}
		json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration, CapacityRequested: n <= 2})
	}))
	runCapacitySupervisor(t, root, profile, socket, server, done)
}

func TestSupervisorCapacityResetsAfterDeliveryError(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	writeCapacityPolicy(t, profile, capacityPolicy(500, 4096, 100))
	socket := fakeDocker(t, engineInfo())
	var count atomic.Int32
	done := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid sync")
			return
		}
		n := count.Add(1)
		switch n {
		case 1:
			if request.Capacity != nil {
				t.Error("capacity sent without a fresh request")
			}
		case 2:
			assertCapacityBlock(t, request.Capacity, 500, 4096, 100)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case 3:
			if request.Capacity != nil {
				t.Error("capacity request survived a lost response")
			}
			close(done)
		}
		json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration, CapacityRequested: n == 1})
	}))
	runCapacitySupervisor(t, root, profile, socket, server, done)
}

func TestSupervisorCapacityWaitsForIdleWorker(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	writeCapacityPolicy(t, profile, capacityPolicy(500, 4096, 100))
	socket := filepath.Join(privateDir(t), "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	dockerServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/info" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(engineInfo())
	})}
	go dockerServer.Serve(listener)
	t.Cleanup(func() { dockerServer.Close() })
	var count atomic.Int32
	done := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid sync")
			return
		}
		response := connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration, Enabled: true}
		switch n := count.Add(1); n {
		case 1:
			if request.Capacity != nil {
				t.Error("capacity sent without a fresh request")
			}
			response.CapacityRequested = true
			assignment := assignmentFixture(request.WorkerGeneration)
			response.Assignment = &assignment
		case 2:
			if request.Capacity != nil {
				t.Error("busy worker sent capacity")
			}
			if slices.Contains(request.Capabilities, connection.QueueIdleCapability) {
				t.Error("busy worker advertised idle")
			}
			if request.Report == nil {
				t.Error("pending preparing report was not replayed")
			}
			close(done)
		}
		json.NewEncoder(w).Encode(response)
	}))
	runCapacitySupervisor(t, root, profile, socket, server, done)
}

func runCapacitySupervisor(t *testing.T, root, profile, socket string, server *httptest.Server, done <-chan struct{}) {
	t.Helper()
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token})
	}()
	select {
	case <-done:
	case <-time.After(40 * time.Second):
		t.Fatal("capacity lifecycle syncs timed out")
	}
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("supervisor did not stop")
	}
}

func writeFakeTool(t *testing.T, name, script string) {
	t.Helper()
	bin := privateDir(t)
	if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
}

func fakeDeviceStat(t *testing.T, nodes map[string]deviceNode) func(string) (deviceNode, error) {
	t.Helper()
	return func(path string) (deviceNode, error) {
		if node, ok := nodes[path]; ok {
			return node, nil
		}
		return deviceNode{}, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
}

func TestCapacityGPUsNvidiaFixtures(t *testing.T) {
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
case "$1" in
 --query-gpu=*) printf '%s\n' "$GPU_ROWS" ;;
 --query-compute-apps=*) if [ -n "$GPU_PROCESSES" ]; then printf '%s\n' "$GPU_PROCESSES"; fi ;;
 *) exit 1 ;;
esac
`)
	const idle = "GPU-3f1a9b2c-0d4e-5f60-8192-a3b4c5d6e7f8"
	t.Setenv("GPU_ROWS", strings.Join([]string{
		idle + ", 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-busy-util, 4096, 8, 10, Disabled, Disabled, Default",
		"GPU-busy-memory, 4096, 100, 0, Disabled, Disabled, Default",
		"GPU-display, 4096, 8, 0, Enabled, Disabled, Default",
		"GPU-mig, 4096, 8, 0, Disabled, Enabled, Default",
		"GPU-unknown-memory, N/A, 8, 0, Disabled, Disabled, Default",
		"GPU-valid-duplicate, 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-valid-duplicate, 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-duplicate, N/A, 8, 0, Disabled, Disabled, Default",
		"GPU-duplicate, 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-compute-busy, 4096, 8, 0, Disabled, Disabled, Default",
		"GPU-not-allowlisted, 4096, 8, 0, Disabled, Disabled, Default",
	}, "\n"))
	t.Setenv("GPU_PROCESSES", "GPU-compute-busy, 123\nGPU-not-allowlisted, 456")
	p := capacityPolicy(500, 4096, 100)
	p.GPUIdleMemoryBytes = 16 << 20
	p.GPUs = []string{idle, "GPU-busy-util", "GPU-busy-memory", "GPU-display", "GPU-mig", "GPU-unknown-memory", "GPU-duplicate", "GPU-valid-duplicate", "GPU-compute-busy", "GPU-missing", intelID, "not-a-gpu"}
	gpus := capacityGPUs(context.Background(), p, privateDir(t), privateDir(t), statDeviceNode)
	if len(gpus) != 1 {
		t.Fatalf("unexpected NVIDIA capacity: %+v", gpus)
	}
	free := uint64((4096 - 8) * (1 << 20))
	if gpus[0].UUID != idle || gpus[0].Vendor != "nvidia" || gpus[0].FreeVRAMBytes == nil || *gpus[0].FreeVRAMBytes != free {
		t.Fatalf("unexpected NVIDIA capacity entry: %+v", gpus[0])
	}
}

// amdCardFixture builds one fake amdgpu sysfs card: root/<card>/device links to
// a physical directory carrying the BDF name, identity and requested attributes.
func amdCardFixture(t *testing.T, root, card, bdf string, attrs map[string]string) {
	t.Helper()
	physical := filepath.Join(root, "pci", bdf)
	if err := os.MkdirAll(filepath.Join(physical, "drm", "renderD128"), 0700); err != nil {
		t.Fatal(err)
	}
	for name, value := range attrs {
		path := filepath.Join(physical, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("/sys/bus/pci/drivers/amdgpu", filepath.Join(physical, "driver")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, card), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(physical, filepath.Join(root, card, "device")); err != nil {
		t.Fatal(err)
	}
}

func TestCapacityGPUsAMDFixtures(t *testing.T) {
	writeFakeTool(t, "amd-smi", `#!/bin/sh
case "$1" in
 version) printf '[{"amdsmi_library_version":"%s"}]\n' "$AMD_VERSION" ;;
 list) case "$3" in
  0000:03:00.0) printf '%s\n' '[{"gpu":0,"bdf":"0000:03:00.0","partition_id":0}]' ;;
  0000:06:00.0) printf '%s\n' '[{"gpu":1,"bdf":"0000:06:00.0","partition_id":0}]' ;;
  *) exit 1 ;;
 esac ;;
 process) case "$3" in
  0000:03:00.0) printf '%s\n' '[{"gpu":0,"process_list":[{"process_info":"No running processes detected"}]}]' ;;
  0000:06:00.0) printf '%s\n' '[{"gpu":1,"process_list":[{"process_info":{"pid":4242,"name":"train"}}]}]' ;;
  *) exit 1 ;;
 esac ;;
 *) exit 1 ;;
esac
`)
	t.Setenv("AMD_VERSION", "27.0.0")
	root := privateDir(t)
	idleAttrs := map[string]string{
		"unique_id":           "0000000000000001",
		"vendor":              "0x1002",
		"gpu_busy_percent":    "0",
		"mem_info_vram_total": "8589934592",
		"mem_info_vram_used":  "8388608",
	}
	amdCardFixture(t, root, "card3", "0000:03:00.0", idleAttrs)
	busyMemory := map[string]string{"unique_id": "0000000000000002", "vendor": "0x1002", "gpu_busy_percent": "0", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "1073741824"}
	amdCardFixture(t, root, "card4", "0000:04:00.0", busyMemory)
	busyUtil := map[string]string{"unique_id": "0000000000000003", "vendor": "0x1002", "gpu_busy_percent": "50", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "8388608"}
	amdCardFixture(t, root, "card5", "0000:05:00.0", busyUtil)
	processBusy := map[string]string{"unique_id": "0000000000000004", "vendor": "0x1002", "gpu_busy_percent": "0", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "8388608"}
	amdCardFixture(t, root, "card6", "0000:06:00.0", processBusy)
	duplicate := map[string]string{"unique_id": "0000000000000005", "vendor": "0x1002", "gpu_busy_percent": "0", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "8388608"}
	amdCardFixture(t, root, "card7", "0000:07:00.0", duplicate)
	amdCardFixture(t, root, "card8", "0000:08:00.0", duplicate)
	noSensor := map[string]string{"unique_id": "0000000000000006", "vendor": "0x1002", "gpu_busy_percent": "N/A", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "8388608"}
	amdCardFixture(t, root, "card9", "0000:09:00.0", noSensor)
	displayAttrs := map[string]string{"unique_id": "0000000000000008", "vendor": "0x1002", "gpu_busy_percent": "0", "mem_info_vram_total": "8589934592", "mem_info_vram_used": "8388608"}
	amdCardFixture(t, root, "card10", "0000:0a:00.0", displayAttrs)
	if err := os.MkdirAll(filepath.Join(root, "card10-DP-1"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "card10-DP-1", "enabled"), []byte("enabled\n"), 0600); err != nil {
		t.Fatal(err)
	}
	stat := fakeDeviceStat(t, map[string]deviceNode{
		"/dev/dri/renderD128": {1, 2, 226<<8 | 128, 109},
		"/dev/kfd":            {1, 3, 234 << 8, 110},
	})
	p := capacityPolicy(500, 4096, 100)
	p.GPUIdleMemoryBytes = 16 << 20
	p.GPUs = []string{"AMD-0000000000000001", "AMD-0000000000000002", "AMD-0000000000000003", "AMD-0000000000000004", "AMD-0000000000000005", "AMD-0000000000000006", "AMD-0000000000000007", "AMD-0000000000000008", intelID, "not-a-gpu"}
	gpus := capacityGPUs(context.Background(), p, root, root, stat)
	if len(gpus) != 1 {
		t.Fatalf("unexpected AMD capacity: %+v", gpus)
	}
	free := uint64(8589934592 - 8388608)
	if gpus[0].UUID != "AMD-0000000000000001" || gpus[0].Vendor != "amd" || gpus[0].FreeVRAMBytes == nil || *gpus[0].FreeVRAMBytes != free {
		t.Fatalf("unexpected AMD capacity entry: %+v", gpus[0])
	}
	data, err := json.Marshal(gpus)
	if err != nil || strings.Contains(string(data), root) || strings.Contains(string(data), "0000:0") {
		t.Fatalf("AMD capacity leaked local data: %s %v", data, err)
	}
	t.Setenv("AMD_VERSION", "26.2.0")
	if gpus = capacityGPUs(context.Background(), p, root, root, stat); len(gpus) != 0 {
		t.Fatalf("unsupported ROCm library reported cards: %+v", gpus)
	}
}

// intelCardFixture builds one fake Intel DRM card: root/<card>/device links to
// a physical PCI directory carrying the identity attributes, and root/<render>
// plus root/char/<226:minor>/device map back to the same physical directory.
func intelCardFixture(t *testing.T, root, card, bdf, render, device, subDevice, revision, driver string) {
	t.Helper()
	physical := filepath.Join(root, "pci", bdf)
	renderDir := filepath.Join(physical, "drm", render)
	dev := "226:" + strings.TrimPrefix(render, "renderD")
	charDir := filepath.Join(root, "char", dev)
	for _, dir := range []string{renderDir, charDir, filepath.Join(root, card)} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{"vendor": "0x8086", "device": device, "subsystem_vendor": "0x8086", "subsystem_device": subDevice, "revision": revision} {
		if err := os.WriteFile(filepath.Join(physical, name), []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(renderDir, "dev"), []byte(dev+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, l := range []struct{ target, path string }{
		{"/sys/bus/pci/drivers/" + driver, filepath.Join(physical, "driver")},
		{physical, filepath.Join(root, card, "device")},
		{physical, filepath.Join(renderDir, "device")},
		{renderDir, filepath.Join(root, render)},
		{physical, filepath.Join(charDir, "device")},
	} {
		if err := os.Symlink(l.target, l.path); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCapacityGPUsIntelSharedFixture(t *testing.T) {
	root := privateDir(t)
	chars := filepath.Join(root, "char")
	intelCardFixture(t, root, "card5", "0000:03:00.0", "renderD128", "0x56a0", "0x1020", "0x08", "xe")
	// Display sharing is never implicitly allowed, even for Intel shared mode.
	intelCardFixture(t, root, "card6", "0000:06:00.0", "renderD129", "0x56a1", "0x1020", "0x08", "i915")
	if err := os.MkdirAll(filepath.Join(root, "card6-DP-1"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "card6-DP-1", "enabled"), []byte("enabled\n"), 0600); err != nil {
		t.Fatal(err)
	}
	// Two entries for one physical device: the shared identity is not
	// unambiguous, so discovery blanks it and neither entry matches.
	intelCardFixture(t, root, "card7", "0000:0a:00.0", "renderD130", "0x56a2", "0x1020", "0x08", "xe")
	if err := os.MkdirAll(filepath.Join(root, "card8"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "pci", "0000:0a:00.0"), filepath.Join(root, "card8", "device")); err != nil {
		t.Fatal(err)
	}
	// A lost character-device mapping fails closed.
	intelCardFixture(t, root, "card9", "0000:07:00.0", "renderD131", "0x56a3", "0x1020", "0x08", "xe")
	if err := os.Remove(filepath.Join(chars, "226:131", "device")); err != nil {
		t.Fatal(err)
	}
	// A valid card outside the allowlist is never probed or reported.
	intelCardFixture(t, root, "card10", "0000:0c:00.0", "renderD132", "0x56a4", "0x1020", "0x08", "xe")
	stat := fakeDeviceStat(t, map[string]deviceNode{
		"/dev/dri/renderD128": {1, 2, 226<<8 | 128, 109},
		"/dev/dri/renderD129": {1, 2, 226<<8 | 129, 109},
		"/dev/dri/renderD130": {1, 2, 226<<8 | 130, 109},
		"/dev/dri/renderD131": {1, 2, 226<<8 | 131, 109},
		"/dev/dri/renderD132": {1, 2, 226<<8 | 132, 109},
	})
	p := capacityPolicy(500, 4096, 100)
	p.AllowIntelSharedGPU = true
	p.GPUs = []string{intelID, "INTEL-PCI-0000-06-00-0-56a1-8086-1020-08", "INTEL-PCI-0000-0a-00-0-56a2-8086-1020-08", "INTEL-PCI-0000-07-00-0-56a3-8086-1020-08", "INTEL-PCI-0000-0d-00-0-56a5-8086-1020-08", "not-a-gpu"}
	gpus := capacityGPUs(context.Background(), p, root, chars, stat)
	if len(gpus) != 1 || gpus[0].UUID != intelID || gpus[0].Vendor != "intel" || gpus[0].FreeVRAMBytes != nil {
		t.Fatalf("unexpected Intel capacity: %+v", gpus)
	}
	data, err := json.Marshal(gpus)
	if err != nil || string(data) != `[{"uuid":"`+intelID+`","vendor":"intel","free_vram_bytes":null}]` {
		t.Fatalf("Intel capacity wire shape lost: %s %v", data, err)
	}
	if strings.Contains(string(data), root) || strings.Contains(string(data), "pci/") {
		t.Fatalf("Intel capacity leaked local data: %s", data)
	}
}

func TestCapacityGPUsIntelRequiresSharedOptIn(t *testing.T) {
	root := privateDir(t)
	intelCardFixture(t, root, "card5", "0000:03:00.0", "renderD128", "0x56a0", "0x1020", "0x08", "xe")
	stat := fakeDeviceStat(t, map[string]deviceNode{"/dev/dri/renderD128": {1, 2, 226<<8 | 128, 109}})
	p := capacityPolicy(500, 4096, 100)
	p.GPUs = []string{intelID}
	if gpus := capacityGPUs(context.Background(), p, root, filepath.Join(root, "char"), stat); len(gpus) != 0 {
		t.Fatalf("Intel reported without the shared opt-in: %+v", gpus)
	}
	p.AllowIntelSharedGPU = true
	if gpus := capacityGPUs(context.Background(), p, root, filepath.Join(root, "char"), stat); len(gpus) != 1 || gpus[0].FreeVRAMBytes != nil {
		t.Fatalf("explicit opt-in lost the shared card: %+v", gpus)
	}
	if err := os.Mkdir(filepath.Join(root, "card5-DP-1"), 0700); err != nil {
		t.Fatal(err)
	}
	if gpus := capacityGPUs(context.Background(), p, root, filepath.Join(root, "char"), stat); len(gpus) != 0 {
		t.Fatal("Intel card advertised with unknown display state")
	}
}

func TestCapacityGPUsMixedVendorsAndBounds(t *testing.T) {
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
case "$1" in
 --query-gpu=*) printf '%s\n' "$GPU_ROWS" ;;
 --query-compute-apps=*) exit 0 ;;
 *) exit 1 ;;
esac
`)
	const nvidia = "GPU-mixed-nvidia"
	t.Setenv("GPU_ROWS", nvidia+", 4096, 8, 0, Disabled, Disabled, Default")
	root := privateDir(t)
	intelCardFixture(t, root, "card5", "0000:03:00.0", "renderD128", "0x56a0", "0x1020", "0x08", "xe")
	stat := fakeDeviceStat(t, map[string]deviceNode{"/dev/dri/renderD128": {1, 2, 226<<8 | 128, 109}})
	p := capacityPolicy(500, 4096, 100)
	p.GPUIdleMemoryBytes = 16 << 20
	p.AllowIntelSharedGPU = true
	p.GPUs = []string{nvidia, "AMD-0000000000000009", intelID, nvidia, "not-a-gpu"}
	gpus := capacityGPUs(context.Background(), p, root, filepath.Join(root, "char"), stat)
	if len(gpus) != 2 || gpus[0].UUID != nvidia || gpus[0].Vendor != "nvidia" || gpus[1].UUID != intelID || gpus[1].Vendor != "intel" || gpus[1].FreeVRAMBytes != nil {
		t.Fatalf("unexpected mixed-vendor capacity: %+v", gpus)
	}
	var many []string
	var rows []string
	for i := range 17 {
		id := fmt.Sprintf("GPU-cap-%02d", i)
		many = append(many, id)
		rows = append(rows, id+", 4096, 8, 0, Disabled, Disabled, Default")
	}
	t.Setenv("GPU_ROWS", strings.Join(rows, "\n"))
	p.GPUs = many
	gpus = capacityGPUs(context.Background(), p, root, filepath.Join(root, "char"), stat)
	if len(gpus) != maxCapacityGPUs {
		t.Fatalf("GPU list exceeded the wire bound: %d", len(gpus))
	}
	for i, gpu := range gpus {
		if gpu.UUID != fmt.Sprintf("GPU-cap-%02d", i) {
			t.Fatalf("GPU order changed: %+v", gpus)
		}
	}
}

func TestCapacityGPUsDeadlineKeepsCPU(t *testing.T) {
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
printf '%s\n' "GPU-deadline, 4096, 8, 0, Disabled, Disabled, Default"
`)
	p := capacityPolicy(500, 4096, 100)
	p.GPUs = []string{"GPU-deadline", "AMD-0000000000000001"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	gpus := capacityGPUs(ctx, p, privateDir(t), privateDir(t), statDeviceNode)
	if len(gpus) != 0 {
		t.Fatalf("lost probe deadline reported cards: %+v", gpus)
	}
	block := buildCapacity(ctx, p)
	if block == nil {
		t.Fatal("CPU capacity was lost with the GPU probe")
	}
	if block.GPUs == nil || len(block.GPUs) != 0 {
		t.Fatalf("deadline failure must keep an explicit empty GPU list: %+v", block.GPUs)
	}
	if block.CPUMillis != 500 || block.TimeoutSeconds != 100 {
		t.Fatalf("CPU bounds changed: %+v", block)
	}
}

func TestCapacityBlockJSONHasNoLocalData(t *testing.T) {
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
case "$1" in
 --query-gpu=*) printf '%s\n' "GPU-json, 4096, 8, 0, Disabled, Disabled, Default" ;;
 --query-compute-apps=*) exit 0 ;;
 *) exit 1 ;;
esac
`)
	p := capacityPolicy(500, 4096, 100)
	p.GPUIdleMemoryBytes = 16 << 20
	p.GPUs = []string{"GPU-json"}
	block := buildCapacity(context.Background(), p)
	if block == nil || len(block.GPUs) != 1 {
		t.Fatalf("fixture produced no capacity: %+v", block)
	}
	data, err := json.Marshal(block)
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	for _, leaked := range []string{"/dev/", "/sys/", "/proc/", "secret", "policy", "input"} {
		if strings.Contains(text, leaked) {
			t.Fatalf("capacity block leaked local data: %s", text)
		}
	}
	var parsed struct {
		GPUs []map[string]json.RawMessage `json:"gpus"`
	}
	if json.Unmarshal(data, &parsed) != nil || len(parsed.GPUs) != 1 {
		t.Fatalf("capacity wire shape lost: %s", text)
	}
	for key := range parsed.GPUs[0] {
		if key != "uuid" && key != "vendor" && key != "free_vram_bytes" {
			t.Fatalf("unexpected capacity GPU field %q", key)
		}
	}
}

// TestCapacityWireMatchesQ08Fixtures pins the canonical CPU and per-vendor
// capacity objects to the approved contract fixtures, including the null Intel
// free VRAM form.
func TestCapacityWireMatchesQ08Fixtures(t *testing.T) {
	free := func(v uint64) *uint64 { return &v }
	cases := []struct {
		name  string
		block *connection.JobCapacity
		want  string
	}{
		{"cpu-only",
			&connection.JobCapacity{Arch: "amd64", CPUMillis: 4000, MemoryBytes: 12884901888, TimeoutSeconds: 7200, GPUs: []connection.JobCapacityGPU{}},
			`{"arch":"amd64","cpu_millis":4000,"memory_bytes":12884901888,"timeout_seconds":7200,"gpus":[]}`},
		{"nvidia",
			&connection.JobCapacity{Arch: "amd64", CPUMillis: 8000, MemoryBytes: 34359738368, TimeoutSeconds: 86400, GPUs: []connection.JobCapacityGPU{
				{UUID: "GPU-3f1a9b2c-0d4e-5f60-8192-a3b4c5d6e7f8", Vendor: "nvidia", FreeVRAMBytes: free(15032385536)},
			}},
			`{"arch":"amd64","cpu_millis":8000,"memory_bytes":34359738368,"timeout_seconds":86400,"gpus":[{"uuid":"GPU-3f1a9b2c-0d4e-5f60-8192-a3b4c5d6e7f8","vendor":"nvidia","free_vram_bytes":15032385536}]}`},
		{"amd",
			&connection.JobCapacity{Arch: "arm64", CPUMillis: 2000, MemoryBytes: 17179869184, TimeoutSeconds: 3600, GPUs: []connection.JobCapacityGPU{
				{UUID: "AMD-0123456789abcdef", Vendor: "amd", FreeVRAMBytes: free(8589934592)},
			}},
			`{"arch":"arm64","cpu_millis":2000,"memory_bytes":17179869184,"timeout_seconds":3600,"gpus":[{"uuid":"AMD-0123456789abcdef","vendor":"amd","free_vram_bytes":8589934592}]}`},
		{"intel-shared",
			&connection.JobCapacity{Arch: "amd64", CPUMillis: 4000, MemoryBytes: 12884901888, TimeoutSeconds: 7200, GPUs: []connection.JobCapacityGPU{
				{UUID: intelID, Vendor: "intel"},
			}},
			`{"arch":"amd64","cpu_millis":4000,"memory_bytes":12884901888,"timeout_seconds":7200,"gpus":[{"uuid":"INTEL-PCI-0000-03-00-0-56a0-8086-1020-08","vendor":"intel","free_vram_bytes":null}]}`},
	}
	for _, c := range cases {
		data, err := json.Marshal(c.block)
		if err != nil || string(data) != c.want {
			t.Errorf("%s capacity wire mismatch: %s (%v)", c.name, data, err)
		}
	}
}

func TestAttachCapacityBlockFullListWithinBound(t *testing.T) {
	var gpus []connection.JobCapacityGPU
	for i := range 16 {
		gpus = append(gpus, connection.JobCapacityGPU{UUID: fmt.Sprintf("INTEL-PCI-0000-%02x-00-0-56a0-8086-1020-08", i), Vendor: "intel"})
	}
	block := &connection.JobCapacity{Arch: "amd64", CPUMillis: 4000, MemoryBytes: 12884901888, TimeoutSeconds: 7200, GPUs: gpus}
	request := connection.JobsRequest{Version: 1, WorkerGeneration: "12345678-1234-4234-8234-123456789abc", AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", connection.CapacityCapability}, ExecuteAllowed: true, PreflightOK: true}
	attachCapacityBlock(&request, block)
	if request.Capacity == nil || len(request.Capacity.GPUs) != 16 {
		t.Fatal("full 16-card list was dropped although the request fits")
	}
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		t.Fatalf("attached full list exceeded the request bound: %d", len(body))
	}
	request.Report = &connection.JobReport{AttemptID: "12345678-1234-4234-8234-123456789abc", SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), Event: connection.JobEvent{Seq: 1, State: "preparing", Reason: strings.Repeat("x", 17000)}}
	attachCapacityBlock(&request, block)
	if request.Capacity != nil {
		t.Fatal("capacity sent beyond the 16 KiB bound with a full list")
	}
}
