package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

// e2eAssignment builds a full GPU or non-GPU assignment whose spec hash is
// computed with the same canonical form the runner validates.
func e2eAssignment(generation, attempt, gpu string, cpu uint64) (connection.JobAssignment, error) {
	a := connection.JobAssignment{JobID: "12345678-1234-4234-8234-123456789aaa", AttemptID: attempt, WorkerGeneration: generation, State: "assigned", PrepareDeadlineAt: time.Now().Add(10 * time.Minute)}
	spec := jobSpec{ServerID: a.JobID, Image: "registry.example/jobs@sha256:" + strings.Repeat("a", 64), Argv: []string{"/bin/sh", "-c", "echo done > /output/done"}, CPUMillis: cpu, MemoryBytes: 32 << 20, TimeoutSeconds: 180, Env: map[string]string{}, SecretRefs: []string{}, Network: "none"}
	spec.ResultDestination.ServerID = spec.ServerID
	spec.ResultDestination.StorageID = "default"
	if gpu != "" {
		g := gpu
		minVRAM := uint64(1)
		spec.GPUUUID = &g
		spec.MinVRAMBytes = &minVRAM
	}
	data, err := json.Marshal(spec)
	if err != nil {
		return a, err
	}
	canonical, err := canonicalSpec(data)
	if err != nil {
		return a, err
	}
	a.Spec = data
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	a.AssignmentToken = strings.Repeat("b", 43)
	return a, nil
}

func e2eControl(a connection.JobAssignment) connection.JobAssignment {
	c := a
	c.State = "preparing"
	c.AcknowledgedSeq = 1
	permit := time.Now().Add(20 * time.Second)
	c.StartPermitExpiresAt = &permit
	return c
}

func waitParallelE2E(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timeout waiting for %s", desc)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

type parallelE2ERequest struct {
	Slot        int
	HasReport   bool
	ReportState string
	Accounted   []string
	CapacityCPU uint64
	HasCapacity bool
}

type parallelE2EBackend struct {
	mu              sync.Mutex
	generation      string
	bySlot          map[int]connection.JobAssignment
	issued          map[int]bool
	controlDone     map[string]bool
	cancelEnabled   map[string]bool
	cancelDone      map[string]bool
	terminalAcked   map[string]bool
	replayed        map[string]bool
	replays         int
	mismatches      int
	candidate       connection.JobAssignment
	candidateGPU    string
	candidateCPU    uint64
	candidateOn     bool
	candidateIssued bool
	refusals        int
	requests        []parallelE2ERequest
	logCalls        atomic.Int32
}

func newParallelE2EBackend(generation string, a, b, candidate connection.JobAssignment) *parallelE2EBackend {
	return &parallelE2EBackend{
		generation:    generation,
		bySlot:        map[int]connection.JobAssignment{},
		issued:        map[int]bool{},
		controlDone:   map[string]bool{},
		cancelEnabled: map[string]bool{},
		cancelDone:    map[string]bool{},
		terminalAcked: map[string]bool{},
		replayed:      map[string]bool{},
		candidate:     candidate,
		candidateGPU:  "GPU-b",
		candidateCPU:  cpuOfCandidate(candidate),
	}
}

func cpuOfCandidate(a connection.JobAssignment) uint64 {
	var spec jobSpec
	if json.Unmarshal(a.Spec, &spec) != nil {
		return 0
	}
	return spec.CPUMillis
}

func (b *parallelE2EBackend) enableCancel(attempt string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancelEnabled[attempt] = true
}

func (b *parallelE2EBackend) isTerminalAcked(attempt string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.terminalAcked[attempt]
}

func (b *parallelE2EBackend) refusalCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.refusals
}

func (b *parallelE2EBackend) enableCandidate() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.candidateOn = true
}

func (b *parallelE2EBackend) setCandidate(gpu string, cpu uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.candidateGPU = gpu
	b.candidateCPU = cpu
}

func (b *parallelE2EBackend) clearRefusals() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refusals = 0
}

func (b *parallelE2EBackend) replayCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replays
}

func (b *parallelE2EBackend) accountedMismatchCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.mismatches
}

func (b *parallelE2EBackend) requestsCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.requests)
}

func (b *parallelE2EBackend) lastGateRequest(slot int) (parallelE2ERequest, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := len(b.requests) - 1; i >= 0; i-- {
		if r := b.requests[i]; r.Slot == slot && !r.HasReport && r.HasCapacity {
			return r, true
		}
	}
	return parallelE2ERequest{}, false
}

func (b *parallelE2EBackend) hasIdlePassAfter(start int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := start; i+1 < len(b.requests); i++ {
		if b.requests[i].Slot == 0 && !b.requests[i].HasReport &&
			b.requests[i+1].Slot == 1 && !b.requests[i+1].HasReport {
			return true
		}
	}
	return false
}

func (b *parallelE2EBackend) handleSyncV2(w http.ResponseWriter, r *http.Request, assignments map[int]connection.JobAssignment) {
	var req connection.JobsRequestV2
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		w.WriteHeader(400)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if req.Version != 2 || req.WorkerGeneration != b.generation || !connection.ValidSlotRange(req.Slot, req.SlotCount) || req.SlotReady == nil || !connection.ValidAccountedAttemptIDs(req.AccountedAttemptIDs) {
		w.WriteHeader(400)
		return
	}
	{
		expected := make([]string, 0, len(b.bySlot))
		for _, a := range b.bySlot {
			expected = append(expected, a.AttemptID)
		}
		sort.Strings(expected)
		got := append([]string(nil), req.AccountedAttemptIDs...)
		sort.Strings(got)
		if !slices.Equal(expected, got) {
			b.mismatches++
			w.WriteHeader(400)
			return
		}
	}
	rec := parallelE2ERequest{Slot: req.Slot, HasReport: req.Report != nil, Accounted: append([]string(nil), req.AccountedAttemptIDs...)}
	if req.Report != nil {
		rec.ReportState = req.Report.Event.State
	}
	if req.Capacity != nil {
		rec.HasCapacity = true
		rec.CapacityCPU = req.Capacity.CPUMillis
	}
	b.requests = append(b.requests, rec)
	resp := connection.JobsResponseV2{Version: 2, WorkerGeneration: req.WorkerGeneration, Slot: req.Slot, SlotCount: req.SlotCount, Enabled: true}
	if req.Report != nil {
		if terminalState(req.Report.Event.State) {
			b.terminalAcked[req.Report.AttemptID] = true
			for slot, a := range b.bySlot {
				if a.AttemptID == req.Report.AttemptID {
					delete(b.bySlot, slot)
				}
			}
		} else if !b.replayed[req.Report.AttemptID] {
			for _, a := range b.bySlot {
				if a.AttemptID == req.Report.AttemptID {
					b.replayed[req.Report.AttemptID] = true
					b.replays++
					aa := a
					resp.Assignment = &aa
					break
				}
			}
		}
		resp.ACK = &connection.JobACK{AttemptID: req.Report.AttemptID, Seq: req.Report.Event.Seq}
		json.NewEncoder(w).Encode(resp)
		return
	}
	if a, active := b.bySlot[req.Slot]; active {
		if !b.controlDone[a.AttemptID] {
			b.controlDone[a.AttemptID] = true
			c := e2eControl(a)
			resp.Assignment = &c
		} else if b.cancelEnabled[a.AttemptID] && !b.cancelDone[a.AttemptID] {
			b.cancelDone[a.AttemptID] = true
			c := a
			c.CancelRequested = true
			resp.Assignment = &c
		}
		json.NewEncoder(w).Encode(resp)
		return
	}
	if a, ok := assignments[req.Slot]; ok && !b.issued[req.Slot] {
		b.issued[req.Slot] = true
		a.Slot = &req.Slot
		b.bySlot[req.Slot] = a
		aa := a
		resp.Assignment = &aa
		json.NewEncoder(w).Encode(resp)
		return
	}
	if b.candidateOn && !b.candidateIssued {
		occupied := false
		for _, other := range b.bySlot {
			if other.AttemptID == b.candidate.AttemptID {
				continue
			}
			var spec jobSpec
			if json.Unmarshal(other.Spec, &spec) == nil && spec.GPUUUID != nil && *spec.GPUUUID == b.candidateGPU {
				occupied = true
			}
		}
		if occupied || (req.Capacity != nil && b.candidateCPU > req.Capacity.CPUMillis) {
			b.refusals++
			json.NewEncoder(w).Encode(resp)
			return
		}
		b.candidateIssued = true
		b.candidate.Slot = &req.Slot
		b.bySlot[req.Slot] = b.candidate
		c := b.candidate
		resp.Assignment = &c
		json.NewEncoder(w).Encode(resp)
		return
	}
	json.NewEncoder(w).Encode(resp)
}

func handleParallelLogs(w http.ResponseWriter, r *http.Request, logCalls *atomic.Int32) {
	var req connection.JobLogsRequest
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		w.WriteHeader(400)
		return
	}
	logCalls.Add(1)
	fmt.Fprintf(w, `{"ack":{"attempt_id":%q,"seq":%d},"next_seq":%d}`, req.AttemptID, req.Seq, req.Seq+1)
}

func startParallelRun(t *testing.T, options Options) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, options) }()
	return cancel, done
}

func waitRunDone(t *testing.T, done <-chan error, timeout time.Duration) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("supervisor returned error", err)
		}
	case <-time.After(timeout):
		t.Fatal("supervisor did not stop")
	}
}

func installSyntheticNVIDIA(t *testing.T) {
	t.Helper()
	writeFakeTool(t, "nvidia-smi", `#!/bin/sh
case "$1" in
 --query-gpu=*) printf '%s\n' 'GPU-a, 4096, 8, 0, Disabled, Disabled, Default' 'GPU-b, 4096, 8, 0, Disabled, Disabled, Default' ;;
 --query-compute-apps=*) ;;
 *) exit 1 ;;
esac
`)
}

func TestParallelRunEndToEnd(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 1<<30, 3600)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	p.GPUIdleMemoryBytes = 16 << 20
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	aAttempt := "12345678-1234-4234-8234-123456789bbb"
	bAttempt := "12345678-1234-4234-8234-123456789ccc"
	cAttempt := "12345678-1234-4234-8234-123456789ddd"
	a, err := e2eAssignment(generation, aAttempt, "GPU-a", 100)
	if err != nil {
		t.Fatal(err)
	}
	b, err := e2eAssignment(generation, bAttempt, "GPU-b", 100)
	if err != nil {
		t.Fatal(err)
	}
	c, err := e2eAssignment(generation, cAttempt, "GPU-b", 950)
	if err != nil {
		t.Fatal(err)
	}
	backend := newParallelE2EBackend(generation, a, b, c)
	backend.candidateCPU = cpuOfCandidate(c)
	assignments := map[int]connection.JobAssignment{0: a, 1: b}
	_, socket, f := fakeRunnerDocker(t)
	f.logsEmpty = true
	installSyntheticNVIDIA(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/agent/jobs/sync-v2":
			backend.handleSyncV2(w, r, assignments)
		case "/api/v1/agent/jobs/logs":
			handleParallelLogs(w, r, &backend.logCalls)
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	options := Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"}
	aName := "kladit-" + aAttempt
	bName := "kladit-" + bAttempt
	cName := "kladit-" + cAttempt

	cancel, done := startParallelRun(t, options)
	waitParallelE2E(t, 30*time.Second, "both containers running", func() bool {
		return f.containerStatus(aName) == "running" && f.containerStatus(bName) == "running"
	})
	// Both slots run on distinct physical GPUs, exactly once each.
	f.mu.Lock()
	if f.createsByName[aName] != 1 || f.startsByName[aName] != 1 || f.createsByName[bName] != 1 || f.startsByName[bName] != 1 {
		t.Fatalf("duplicate create/start: %+v", f.createsByName)
	}
	for name, gpu := range map[string]string{aName: "GPU-a", bName: "GPU-b"} {
		cc := f.containers[name]
		if cc == nil || len(cc.HostConfig.DeviceRequests) != 1 || len(cc.HostConfig.DeviceRequests[0].DeviceIDs) != 1 || cc.HostConfig.DeviceRequests[0].DeviceIDs[0] != gpu {
			t.Fatalf("container %s not bound to %s", name, gpu)
		}
		if _, err := os.Stat(filepath.Join(state, "jobs", a.JobID, strings.TrimPrefix(name, "kladit-"), "output")); err != nil {
			t.Fatalf("missing isolated output for %s: %v", name, err)
		}
	}
	f.mu.Unlock()

	// Replay of the initial assignment (returned on the first report)
	// must not duplicate a container or start.
	if backend.replayCount() < 2 {
		t.Fatalf("initial assignment replay missing: replays=%d", backend.replayCount())
	}

	// Journal records for A and B are running on distinct slots.
	cancel()
	waitRunDone(t, done, 5*time.Second)
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Generation != generation || j.slotCount() != 2 {
		t.Fatalf("journal lost generation/slot_count: %+v", j.state)
	}
	for slot, attempt := range map[int]string{0: aAttempt, 1: bAttempt} {
		rec := j.slotRecord(slot)
		if rec == nil || rec.Assignment.AttemptID != attempt || rec.Report.Event.State != "running" {
			t.Fatalf("journal slot %d not running %s: %+v", slot, attempt, rec)
		}
	}
	j.Close()
	baseline := backend.requestsCount()
	cancel, done = startParallelRun(t, options)
	waitParallelE2E(t, 20*time.Second, "post-restart sync pass", func() bool {
		return backend.requestsCount() >= baseline+2
	})
	f.mu.Lock()
	if f.createsByName[aName] != 1 || f.startsByName[aName] != 1 || f.createsByName[bName] != 1 || f.startsByName[bName] != 1 {
		t.Fatalf("restart re-started A/B: %+v", f.createsByName)
	}
	f.mu.Unlock()

	// Cancel A while B is still running: the signal must stop only
	// A's slot and leave B running and un-signalled.
	backend.enableCancel(aAttempt)
	waitParallelE2E(t, 20*time.Second, "A terminal ACK", func() bool { return backend.isTerminalAcked(aAttempt) })
	if f.containerStatus(bName) != "running" {
		t.Fatal("cancel disturbed B: B is no longer running")
	}
	f.mu.Lock()
	if f.termsByName[aName] != 1 || f.termsByName[bName] != 0 {
		t.Fatalf("cancel leaked to other slot: %+v", f.termsByName)
	}
	f.mu.Unlock()

	// Occupied-card phase: candidate fits the fresh budget (100 <= 900)
	// but targets GPU-b, still held by B. Only occupancy may refuse it.
	backend.setCandidate("GPU-b", 100)
	backend.clearRefusals()
	backend.enableCandidate()
	waitParallelE2E(t, 20*time.Second, "occupied-GPU candidate refusal", func() bool { return backend.refusalCount() >= 1 })
	gate, ok := backend.lastGateRequest(0)
	if !ok || !gate.HasCapacity || gate.CapacityCPU != 900 || len(gate.Accounted) != 1 || gate.Accounted[0] != bAttempt {
		t.Fatalf("occupied-GPU gate request wrong: %+v ok=%v", gate, ok)
	}
	if f.containerStatus(cName) != "" || f.containerStatus(bName) != "running" {
		t.Fatal("candidate issued on occupied GPU-b or B disturbed")
	}

	// Budget phase: GPU-a is free, but candidate CPU 950 exceeds the
	// fresh remainder 900 (policy 1000 minus B's reserve 100).
	backend.setCandidate("GPU-a", 950)
	backend.clearRefusals()
	waitParallelE2E(t, 20*time.Second, "over-budget candidate refusal", func() bool { return backend.refusalCount() >= 1 })
	gate, ok = backend.lastGateRequest(0)
	if !ok || !gate.HasCapacity || gate.CapacityCPU != 900 || len(gate.Accounted) != 1 || gate.Accounted[0] != bAttempt {
		t.Fatalf("over-budget gate request wrong: %+v ok=%v", gate, ok)
	}
	if f.containerStatus(cName) != "" {
		t.Fatal("candidate issued over the remaining budget")
	}

	// Natural exit of B frees slot 1; with no reserves left, the full
	// budget is available and C is issued on the free slot 0.
	f.exitContainer(bName, 0)
	waitParallelE2E(t, 20*time.Second, "B terminal ACK", func() bool { return backend.isTerminalAcked(bAttempt) })
	waitParallelE2E(t, 30*time.Second, "C running", func() bool { return f.containerStatus(cName) == "running" })
	f.mu.Lock()
	if f.createsByName[cName] != 1 || f.startsByName[cName] != 1 {
		t.Fatalf("duplicate create/start for C: %+v", f.createsByName)
	}
	f.mu.Unlock()

	// Restart preserves generation, slot_count and the running C record.
	cancel()
	waitRunDone(t, done, 5*time.Second)
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Generation != generation || j.slotCount() != 2 {
		t.Fatalf("restart lost generation/slot_count: %+v", j.state)
	}
	rec := j.slotRecord(0)
	if rec == nil || rec.Assignment.AttemptID != cAttempt || rec.Report.Event.State != "running" {
		t.Fatalf("restart lost running C record: %+v", rec)
	}
	if _, err := os.Stat(filepath.Join(state, ".done-"+aAttempt+".json")); err != nil {
		t.Fatal("A tombstone lost on restart", err)
	}
	if _, err := os.Stat(filepath.Join(state, ".done-"+bAttempt+".json")); err != nil {
		t.Fatal("B tombstone lost on restart", err)
	}
	j.Close()
	baseline = backend.requestsCount()
	cancel, done = startParallelRun(t, options)
	waitParallelE2E(t, 20*time.Second, "post-restart sync pass for C", func() bool {
		return backend.requestsCount() >= baseline+2
	})
	f.mu.Lock()
	if f.startsByName[cName] != 1 || f.createsByName[cName] != 1 {
		t.Fatalf("restart re-started C: starts=%d creates=%d", f.startsByName[cName], f.createsByName[cName])
	}
	f.mu.Unlock()
	cancel()
	waitRunDone(t, done, 5*time.Second)

	// Drain with C still active stops it, then requires a full idle
	// pass over every slot before completing.
	drainBaseline := backend.requestsCount()
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer drainCancel()
	if err := Run(drainCtx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test", Drain: true}); err != nil {
		t.Fatal("drain failed", err)
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Drain != "complete" || j.state.Generation != generation || j.slotCount() != 2 || j.anyActive() {
		t.Fatalf("drain did not preserve generation/slot_count or free slots: %+v", j.state)
	}
	if _, err := os.Stat(filepath.Join(state, ".done-"+cAttempt+".json")); err != nil {
		t.Fatal("C tombstone lost on drain", err)
	}
	j.Close()
	if !backend.hasIdlePassAfter(drainBaseline) {
		t.Fatal("drain completed without an idle sync pass over slot 0 then slot 1")
	}
	if backend.accountedMismatchCount() != 0 {
		t.Fatalf("accounted_attempt_ids mismatches: %d", backend.accountedMismatchCount())
	}
	resumeCtx, resumeCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer resumeCancel()
	if err := Run(resumeCtx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test", Resume: true}); err != nil {
		t.Fatal("resume run failed", err)
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.draining() || j.state.Generation != generation || j.slotCount() != 2 {
		t.Fatalf("resume changed drain/generation/slot_count: %+v", j.state)
	}
}

func TestParallelRunV1OrdinarySingleSlot(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	writeCapacityPolicy(t, profile, capacityPolicy(1000, 1<<30, 3600))
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	attempt := "12345678-1234-4234-8234-123456789bbb"
	a, err := e2eAssignment(generation, attempt, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	issued, controlDone, terminalAcked := false, false, false
	var v2Calls atomic.Int32
	var backendLogCalls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/agent/jobs/sync-v2":
			v2Calls.Add(1)
			w.WriteHeader(404)
		case "/api/v1/agent/jobs/logs":
			handleParallelLogs(w, r, &backendLogCalls)
		case "/api/v1/agent/jobs/sync":
			var req connection.JobsRequest
			if json.NewDecoder(r.Body).Decode(&req) != nil {
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			resp := connection.JobsResponse{Version: 1, WorkerGeneration: generation, Enabled: true}
			if req.Report != nil {
				if terminalState(req.Report.Event.State) {
					terminalAcked = true
				}
				resp.ACK = &connection.JobACK{AttemptID: req.Report.AttemptID, Seq: req.Report.Event.Seq}
				json.NewEncoder(w).Encode(resp)
				return
			}
			if !issued {
				issued = true
				aa := a
				resp.Assignment = &aa
			} else if !controlDone {
				controlDone = true
				c := e2eControl(a)
				resp.Assignment = &c
			}
			json.NewEncoder(w).Encode(resp)
		default:
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	_, socket, f := fakeRunnerDocker(t)
	f.logsEmpty = true
	config, token := connectionFixture(t, root, server)
	options := Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"}
	name := "kladit-" + attempt
	cancel, done := startParallelRun(t, options)
	waitParallelE2E(t, 30*time.Second, "v1 container running", func() bool { return f.containerStatus(name) == "running" })
	f.exitContainer(name, 0)
	waitParallelE2E(t, 20*time.Second, "v1 terminal ACK", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return terminalAcked
	})
	cancel()
	waitRunDone(t, done, 5*time.Second)
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.state.Version != 1 || j.state.Current != nil || j.state.Generation != generation || v2Calls.Load() != 0 {
		t.Fatalf("v1 run changed journal version or used sync-v2: %+v v2=%d", j.state, v2Calls.Load())
	}
	if _, err := os.Stat(filepath.Join(state, ".done-"+attempt+".json")); err != nil {
		t.Fatal("v1 tombstone missing", err)
	}
}
