package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func privateDir(t *testing.T) string {
	t.Helper()
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	return path
}

func assignmentFixture(generation string) connection.JobAssignment {
	a := connection.JobAssignment{JobID: "12345678-1234-4234-8234-123456789aaa", AttemptID: "12345678-1234-4234-8234-123456789bbb", WorkerGeneration: generation, Spec: json.RawMessage(`{"argv":["/bin/true"],"network":"none"}`), SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), State: "assigned", PrepareDeadlineAt: time.Now().Add(10 * time.Minute)}
	canonical, err := canonicalSpec(a.Spec)
	if err != nil {
		panic(err)
	}
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	return a
}

func gpuAssignmentFixture(generation, attempt, gpu string) connection.JobAssignment {
	a := connection.JobAssignment{JobID: "12345678-1234-4234-8234-123456789aaa", AttemptID: attempt, WorkerGeneration: generation, Spec: json.RawMessage(`{"argv":["/bin/true"],"network":"none","gpu_uuid":"` + gpu + `","min_vram_bytes":1}`), SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), State: "assigned", PrepareDeadlineAt: time.Now().Add(10 * time.Minute)}
	canonical, err := canonicalSpec(a.Spec)
	if err != nil {
		panic(err)
	}
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	return a
}

func TestAcceptSlotParallelDistinctGPUs(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	if err := j.setSlotCount(3); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 3, Assignment: &a0}); err != nil {
		t.Fatal("slot 0 assignment rejected", err)
	}
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 3, Assignment: &a1}); err != nil {
		t.Fatal("slot 1 assignment rejected", err)
	}
	if len(j.allRecords()) != 2 {
		t.Fatal("parallel slots not retained")
	}
	// Replay of the same slot returns the persisted record unchanged.
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 3, Assignment: &a0}); err != nil {
		t.Fatal("replay rejected", err)
	}
	// Same GPU in a free slot fails via the GPU reservation check.
	dup := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ddd", "GPU-a")
	if err := j.acceptSlot(2, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 2, SlotCount: 3, Assignment: &dup}); err == nil {
		t.Fatal("duplicate GPU accepted")
	}
	if err := j.acceptSlot(2, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 2, SlotCount: 3, Assignment: &a0}); err == nil {
		t.Fatal("duplicate attempt accepted")
	}
	// Slot count may not change while slots are occupied.
	if err := j.setSlotCount(1); err == nil {
		t.Fatal("slot count changed while occupied")
	}
}

func TestJournalV2ReopenTwoIndependentSlots(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal("slot 0 assignment rejected", err)
	}
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("slot 1 assignment rejected", err)
	}
	if j.state.Version != 2 {
		t.Fatal("active non-zero slot did not promote journal to version 2")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal("v2 journal did not reopen", err)
	}
	defer j.Close()
	if j.state.Generation != generation || j.state.Version != 2 || j.state.SlotCount != 2 {
		t.Fatalf("reopened v2 journal lost generation/version/slot_count: %+v", j.state)
	}
	if j.slotRecord(0) == nil || j.slotRecord(1) == nil || j.slotRecord(0).Report.Event.Seq != 1 || j.slotRecord(1).Report.Event.Seq != 1 {
		t.Fatal("reopened slots lost independent reports")
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 1}}); err != nil {
		t.Fatal("non-terminal ACK for slot 1 rejected", err)
	}
	if !j.slotRecord(1).Acked || j.slotRecord(0).Acked {
		t.Fatal("ACK was not isolated to slot 1")
	}
	if err := j.emitRecord(j.slotRecord(1), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal("terminal ACK for slot 1 rejected", err)
	}
	if j.slotRecord(1) != nil || j.slotRecord(0) == nil {
		t.Fatal("terminal ACK did not free only slot 1")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal("journal did not reopen after slot 1 freed", err)
	}
	defer j.Close()
	if j.state.Version != 1 || j.slotRecord(0) == nil {
		t.Fatal("journal did not demote to v1 after last non-zero slot freed")
	}
}

func TestJournalV1CurrentOnlyStaysVersion1(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	a := assignmentFixture(j.state.Generation)
	if err := j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
		t.Fatal(err)
	}
	if j.state.Version != 1 || len(j.state.Slots) != 0 {
		t.Fatal("exclusive v1 assignment was not stored as version 1")
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal("v1 journal did not reopen", err)
	}
	defer j.Close()
	if j.state.Version != 1 || j.state.Current == nil || len(j.state.Slots) != 0 {
		t.Fatal("reopened v1 journal lost Current")
	}
}

func TestJournalRejectsCorruptVersionAndDuplicates(t *testing.T) {
	// Unknown version.
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	j.Close()
	if err := os.WriteFile(filepath.Join(path, "state.json"), []byte(`{"version":3,"generation":"`+generation+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openJournal(path); err == nil {
		t.Fatal("unknown journal version accepted")
	}
	// Version 1 carrying Slots.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation = j.state.Generation
	j.Close()
	if err := os.WriteFile(filepath.Join(path, "state.json"), []byte(`{"version":1,"generation":"`+generation+`","slots":{"1":null}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openJournal(path); err == nil {
		t.Fatal("version 1 with slots accepted")
	}
	// Duplicate attempt between Current and a non-zero slot.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a1 := gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal(err)
	}
	j.state.Current = j.slotRecord(1)
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := openJournal(path); err == nil {
		t.Fatal("duplicate attempt across slots accepted")
	}
	// Duplicate GPU across slots.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	dup := gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789ddd", "GPU-a")
	j.state.Slots = make(map[int]*record)
	j.state.Slots[1] = &record{Assignment: dup, Runtime: &execution{Phase: "preparing"}, Report: connection.JobReport{AttemptID: dup.AttemptID, SpecHash: dup.SpecHash, AssignmentToken: dup.AssignmentToken, Event: connection.JobEvent{Seq: 1, State: "preparing"}}}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := openJournal(path); err == nil {
		t.Fatal("duplicate GPU across slots accepted")
	}
	// Nil slot entry.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	j.state.Slots = map[int]*record{1: nil}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := openJournal(path); err == nil {
		t.Fatal("nil slot entry accepted")
	}
	// Negative slot key: a valid record under "-1" must not reopen.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a1 = gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal(err)
	}
	j.state.Slots[-1] = j.state.Slots[1]
	delete(j.state.Slots, 1)
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := openJournal(path); err == nil {
		t.Fatal("negative slot key accepted")
	}
	// Slot 0 key in Slots: slot 0 belongs to Current, not Slots.
	path = privateDir(t)
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a2 := gpuAssignmentFixture(j.state.Generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 1, SlotCount: 2, Assignment: &a2}); err != nil {
		t.Fatal(err)
	}
	j.state.Slots[0] = j.state.Slots[1]
	delete(j.state.Slots, 1)
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := openJournal(path); err == nil {
		t.Fatal("slot 0 in Slots accepted")
	}
}

func TestSupervisorSyncV2VisitsSlotsSequentially(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	socket := fakeDocker(t, engineInfo())
	slots := make(chan int, 10)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.Version != 2 || request.SlotCount != 2 || request.SlotReady == nil || request.AccountedAttemptIDs == nil {
			t.Error("bad sync-v2 request")
			return
		}
		slots <- request.Slot
		json.NewEncoder(w).Encode(connection.JobsResponseV2{Version: 2, WorkerGeneration: request.WorkerGeneration, Slot: request.Slot, SlotCount: request.SlotCount})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	for _, want := range []int{0, 1} {
		select {
		case got := <-slots:
			if got != want {
				t.Fatalf("sync-v2 slot order wrong: got %d want %d", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("sync-v2 slot did not arrive")
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop")
	}
}

func TestSupervisorPolicyReductionKeepsV2AndSlotCount(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 1
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	_, socket, _ := fakeRunnerDocker(t)
	type observed struct {
		slot  int
		count int
		ready bool
	}
	seen := make(chan observed, 10)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.Version != 2 || request.SlotReady == nil {
			t.Error("bad sync-v2 request")
			return
		}
		seen <- observed{slot: request.Slot, count: request.SlotCount, ready: *request.SlotReady}
		json.NewEncoder(w).Encode(connection.JobsResponseV2{Version: 2, WorkerGeneration: request.WorkerGeneration, Slot: request.Slot, SlotCount: request.SlotCount})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	deadline := time.Now().Add(10 * time.Second)
	var slot1 observed
	for time.Now().Before(deadline) {
		select {
		case got := <-seen:
			if got.slot == 1 {
				slot1 = got
				goto found
			}
		case <-time.After(10 * time.Second):
			t.Fatal("free slot 1 sync did not arrive")
		}
	}
found:
	if slot1.count != 2 {
		t.Fatalf("slot_count renumbered while slot 0 active: %d", slot1.count)
	}
	if slot1.ready {
		t.Fatal("reduced parallel limit advertised slot_ready for free slot")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop")
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotCount() != 2 || j.slotRecord(0) == nil {
		t.Fatalf("policy reduction lost slot_count/record: slot_count=%d", j.slotCount())
	}
}

func TestSupervisorSyncV2UnauthorizedStopsAllSlotsPreservingFirstReason(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	for slot, pair := range []struct{ attempt, gpu string }{
		{"12345678-1234-4234-8234-123456789bbb", "GPU-a"},
		{"12345678-1234-4234-8234-123456789ccc", "GPU-b"},
	} {
		a := gpuAssignmentFixture(generation, pair.attempt, pair.gpu)
		if err := j.acceptSlot(slot, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: slot, SlotCount: 2, Assignment: &a}); err != nil {
			t.Fatal(err)
		}
	}
	j.slotRecord(0).Runtime.DesiredStop = "CANCEL_REQUESTED"
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	_, socket, _ := fakeRunnerDocker(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := Run(ctx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"}); err == nil {
		t.Fatal("401 sync did not fail the supervisor")
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotRecord(0).Runtime.DesiredStop != "CANCEL_REQUESTED" {
		t.Fatalf("addressed first stop overwritten: %+v", j.slotRecord(0).Runtime)
	}
	if j.slotRecord(1).Runtime.DesiredStop != "AGENT_REVOKED" {
		t.Fatalf("401 did not stop other slot: %+v", j.slotRecord(1).Runtime)
	}
}

func TestSupervisorDrainRequiresFullV2Pass(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	for slot, pair := range []struct{ attempt, gpu string }{
		{"12345678-1234-4234-8234-123456789bbb", "GPU-a"},
		{"12345678-1234-4234-8234-123456789ccc", "GPU-b"},
	} {
		a := gpuAssignmentFixture(generation, pair.attempt, pair.gpu)
		if err := j.acceptSlot(slot, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: slot, SlotCount: 2, Assignment: &a}); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	_, socket, _ := fakeRunnerDocker(t)
	var slot0Terminal atomic.Bool
	var slot1AfterSlot0Terminal atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.Version != 2 {
			t.Error("bad sync-v2 request")
			return
		}
		if request.Report == nil && request.Slot == 1 && slot0Terminal.Load() {
			slot1AfterSlot0Terminal.Store(true)
		}
		if request.Report != nil && terminalState(request.Report.Event.State) && request.Slot == 0 {
			slot0Terminal.Store(true)
		}
		resp := connection.JobsResponseV2{Version: 2, WorkerGeneration: request.WorkerGeneration, Slot: request.Slot, SlotCount: request.SlotCount}
		if request.Report != nil {
			resp.ACK = &connection.JobACK{AttemptID: request.Report.AttemptID, Seq: request.Report.Event.Seq}
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := Run(ctx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test", Drain: true}); err != nil {
		t.Fatal(err)
	}
	if !slot1AfterSlot0Terminal.Load() {
		t.Fatal("drain completed before slot 1 was synced after slot 0 terminal ACK")
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.state.Drain != "complete" || j.anyActive() {
		t.Fatalf("drain did not complete cleanly: %+v", j.state)
	}
}

func TestNoteStopAllStopsEveryActiveSlot(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal("slot 0 assignment rejected", err)
	}
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("slot 1 assignment rejected", err)
	}
	if err := j.noteStopAll("AGENT_REVOKED"); err != nil {
		t.Fatal(err)
	}
	for _, rec := range j.allRecords() {
		if rec.Runtime == nil || rec.Runtime.DesiredStop != "AGENT_REVOKED" {
			t.Fatalf("noteStopAll did not stop every active record: %+v", rec)
		}
	}
}

func TestJournalRestartLockACKAndTombstone(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if _, err = openJournal(path); err == nil {
		t.Fatal("second supervisor acquired lock")
	}
	a := assignmentFixture(generation)
	if err = j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
		t.Fatal(err)
	}
	report := j.state.Current.Report
	if report.Event.State != "preparing" {
		t.Fatal("assignment was not durably prepared")
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.state.Generation != generation || j.state.Current.Report != report {
		t.Fatal("journal lost generation/pending report")
	}
	changed := a
	changed.Spec = json.RawMessage(`{"argv":["/bin/evil"]}`)
	if j.accept(connection.JobsResponse{Assignment: &changed}) == nil {
		t.Fatal("mutated assignment accepted")
	}
	if j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: 2}}) == nil {
		t.Fatal("unknown ACK accepted")
	}
	if err = j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: 1}}); err != nil {
		t.Fatal(err)
	}
	if j.state.Current == nil || !j.state.Current.Acked {
		t.Fatal("preparing ACK lost active state")
	}
	if err = j.emitRecord(j.slotRecord(0), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	report = j.state.Current.Report
	if err = j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: 2}}); err != nil {
		t.Fatal(err)
	}
	if j.state.Current != nil {
		t.Fatal("terminal ACK did not close report")
	}
	if !j.prepareQueueSync(&connection.JobsRequest{ExecuteAllowed: true}, t.Output()) {
		t.Fatal("terminal ACK did not restore queue capacity")
	}
	// Backend replay, even after ACK, must reuse exactly the old terminal event.
	if err = j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report != report {
		t.Fatal("tombstone allowed a new lifecycle")
	}
}

func TestJournalRejectsLostUnsafeOrUnknownState(t *testing.T) {
	t.Run("lost", func(t *testing.T) {
		path := privateDir(t)
		j, err := openJournal(path)
		if err != nil {
			t.Fatal(err)
		}
		j.Close()
		if err = os.Remove(filepath.Join(path, "state.json")); err != nil {
			t.Fatal(err)
		}
		if _, err = openJournal(path); err == nil {
			t.Fatal("lost state created a new generation")
		}
	})
	t.Run("symlink-root", func(t *testing.T) {
		path := filepath.Join(privateDir(t), "link")
		if err := os.Symlink(privateDir(t), path); err != nil {
			t.Fatal(err)
		}
		if _, err := openJournal(path); err == nil {
			t.Fatal("symlink state accepted")
		}
	})
	for _, mode := range []string{"symlink-file", "public-file", "unknown-state", "unknown-attempt"} {
		t.Run(mode, func(t *testing.T) {
			path := privateDir(t)
			j, err := openJournal(path)
			if err != nil {
				t.Fatal(err)
			}
			j.Close()
			state := filepath.Join(path, "state.json")
			switch mode {
			case "symlink-file":
				os.Remove(state)
				if err = os.Symlink(filepath.Join(privateDir(t), "missing"), state); err != nil {
					t.Fatal(err)
				}
			case "public-file":
				if err = os.Chmod(state, 0644); err != nil {
					t.Fatal(err)
				}
			case "unknown-attempt":
				a := assignmentFixture(j.state.Generation)
				a.State = "running"
				j.state.Current = &record{Assignment: a, Report: connection.JobReport{AttemptID: a.AttemptID, SpecHash: a.SpecHash, AssignmentToken: a.AssignmentToken, Event: connection.JobEvent{Seq: 1, State: "failed", Reason: "RUNNER_NOT_IMPLEMENTED", FinishedAt: time.Now().UTC().Format(time.RFC3339Nano)}}}
				data, encodeErr := json.Marshal(j.state)
				if encodeErr != nil {
					t.Fatal(encodeErr)
				}
				if err = os.WriteFile(state, data, 0600); err != nil {
					t.Fatal(err)
				}
			case "unknown-state":
				if err = os.WriteFile(state, []byte(`{"version":99}`), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = openJournal(path); err == nil {
				t.Fatal("unsafe journal accepted")
			}
		})
	}
}

func fakeDocker(t *testing.T, info map[string]any) string {
	t.Helper()
	socket := filepath.Join(privateDir(t), "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/info" {
			t.Error("preflight attempted a mutating Docker operation")
		}
		json.NewEncoder(w).Encode(info)
	})}
	go server.Serve(listener)
	t.Cleanup(func() { server.Close() })
	return socket
}

func engineInfo() map[string]any {
	return map[string]any{"OSType": "linux", "Architecture": runtime.GOARCH, "CgroupVersion": "2", "MemoryLimit": true, "SwapLimit": true, "CpuCfsQuota": true, "PidsLimit": true}
}

func TestPreflightRejectsMissingRuntimeAndUnsupportedLimits(t *testing.T) {
	p := policy.Worker{MinFreeMemoryBytes: 1, MinFreeDiskBytes: 1}
	state := filepath.Join(privateDir(t), "state")
	if preflight(context.Background(), p, state, "/missing/docker.sock") == nil {
		t.Fatal("missing runtime accepted")
	}
	for _, test := range []struct {
		field string
		value any
		valid bool
	}{
		{"CgroupVersion", "2", true}, {"MemoryLimit", false, false}, {"SwapLimit", false, false}, {"SecurityOptions", []string{"name=rootless"}, false},
	} {
		info := engineInfo()
		info[test.field] = test.value
		err := preflight(context.Background(), p, state, fakeDocker(t, info))
		if (err == nil) != test.valid {
			t.Fatalf("unexpected preflight for %s: %v", test.field, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if preflight(ctx, p, state, fakeDocker(t, engineInfo())) == nil {
		t.Fatal("cancelled preflight accepted")
	}
}

func TestPolicyDenyDoesNotCreateState(t *testing.T) {
	root := privateDir(t)
	path := filepath.Join(root, "policy.json")
	p := policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": false}, Limits: policy.WorkerLimits{CPUMillis: 1, MemoryBytes: 1, TimeoutSeconds: 1}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	if Run(context.Background(), Options{PolicyPath: path, StatePath: state}) == nil {
		t.Fatal("denied policy started worker")
	}
	if _, err = os.Stat(state); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("denied worker touched its journal")
	}
}

func TestSupervisorRechecksPermissionAndReleasesLock(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": true}, Limits: policy.WorkerLimits{CPUMillis: 1, MemoryBytes: 1, TimeoutSeconds: 1}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1}
	writePolicy := func() {
		data, err := json.Marshal(p)
		if err != nil {
			t.Error(err)
		}
		if err = os.WriteFile(profile, data, 0600); err != nil {
			t.Error(err)
		}
	}
	writePolicy()
	state := filepath.Join(root, "state")
	calls := make(chan connection.JobsRequest, 2)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("invalid sync")
			return
		}
		// Generation must be durable before the very first outgoing request.
		data, err := os.ReadFile(filepath.Join(state, "state.json"))
		if err != nil {
			t.Error(err)
		}
		var saved journalState
		if json.Unmarshal(data, &saved) != nil || saved.Generation != request.WorkerGeneration {
			t.Error("non-durable generation")
		}
		if request.PreflightOK || slices.Contains(request.Capabilities, connection.QueueIdleCapability) {
			t.Error("unavailable runtime advertised execution readiness")
		}
		calls <- request
		if request.ExecuteAllowed {
			p.Capabilities["jobs.execute"] = false
			writePolicy()
		}
		json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, ConfigPath: config, TokenPath: token, StatePath: state, DockerSocket: "/missing/docker.sock", Version: "test"})
	}()
	for _, allowed := range []bool{true, false} {
		select {
		case request := <-calls:
			if request.ExecuteAllowed != allowed {
				t.Fatal("local policy was not rechecked")
			}
		case <-time.After(8 * time.Second):
			t.Fatal("worker sync timed out")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("supervisor did not stop")
	}
	j, err := openJournal(state)
	if err != nil {
		t.Fatal("lock was not released", err)
	}
	j.Close()
}

func TestAssignmentSpecComparison(t *testing.T) {
	a := assignmentFixture("12345678-1234-4234-8234-123456789abc")
	a.Spec = json.RawMessage(`{"count":9007199254740993,"argv":["/bin/true"]}`)
	for _, test := range []struct {
		name string
		spec string
		same bool
	}{
		{"key-order", `{"argv":["/bin/true"],"count":9007199254740993}`, true},
		{"large-integer", `{"count":9007199254740992,"argv":["/bin/true"]}`, false},
		{"changed-argv", `{"count":9007199254740993,"argv":["/bin/false"]}`, false},
		{"invalid-json", `{"count":`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := a
			b.Spec = json.RawMessage(test.spec)
			if sameAssignment(a, b) != test.same || sameAssignment(b, a) != test.same {
				t.Fatal("incorrect assignment comparison")
			}
		})
	}
}

func connectionFixture(t *testing.T, root string, server *httptest.Server) (string, string) {
	t.Helper()
	cert := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SSL_CERT_FILE", cert)
	config := filepath.Join(root, "connection.json")
	token := filepath.Join(root, "token")
	if err := os.WriteFile(config, []byte(`{"endpoint":"`+server.URL+`/api/v1/agent/metrics"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte(strings.Repeat("a", 43)), 0600); err != nil {
		t.Fatal(err)
	}
	return config, token
}

func TestSupervisorReplaysLegacyReportWithDisabledPolicy(t *testing.T) {
	j, options, _ := runnerFixture(t, "registry.example/jobs@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	r := j.state.Current
	r.Runtime = nil
	r.Acked = false
	r.Report.Event = connection.JobEvent{Seq: 1, State: "failed", Reason: "RUNNER_NOT_IMPLEMENTED", FinishedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	original := r.Report
	generation := j.state.Generation
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if err := os.WriteFile(options.PolicyPath, []byte(`{"version":1,"capabilities":{"jobs.execute":false}}`), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		if !slices.Contains(request.Capabilities, connection.QueueCapability) || slices.Contains(request.Capabilities, connection.QueueIdleCapability) {
			t.Error("pending terminal report must advertise queue support without idle")
		}
		if request.ExecuteAllowed || request.Report == nil || *request.Report != original {
			t.Error("legacy report changed or permission enabled")
		}
		calls++
		if calls == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: generation, ACK: &connection.JobACK{AttemptID: original.AttemptID, Seq: original.Event.Seq}})
	}))
	defer server.Close()
	options.ConfigPath, options.TokenPath = connectionFixture(t, filepath.Dir(options.StatePath), server)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	if err := Run(ctx, options); err == nil || ctx.Err() != nil {
		t.Fatal("legacy replay did not finish after ACK", err)
	}
	saved, err := openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer saved.Close()
	if saved.state.Current != nil {
		t.Fatal("legacy terminal report was not acknowledged")
	}
}

func TestAcceptSlotStaleAfterSlotFreed(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := j.emitRecord(j.slotRecord(1), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1) != nil {
		t.Fatal("terminal ACK did not free slot 1")
	}
	report0 := j.slotRecord(0).Report
	// Late ACK and replayed assignment for the freed attempt must be
	// no-ops and must not stop or change slot 0.
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal("late ACK after slot freed was not dropped", err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("replayed completed assignment was not a no-op", err)
	}
	if j.slotRecord(1) != nil || j.slotRecord(0) == nil || j.slotRecord(0).Report != report0 {
		t.Fatal("late response reactivated slot 1 or changed slot 0")
	}
}

func TestAcceptSlotLateACKAfterReopen(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := j.emitRecord(j.slotRecord(1), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	report0 := j.slotRecord(0).Report
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal("late ACK after reopen was not dropped", err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("replayed completed assignment after reopen was not a no-op", err)
	}
	if j.slotRecord(1) != nil || j.slotRecord(0) == nil || j.slotRecord(0).Report != report0 || j.slotCount() != 2 {
		t.Fatal("late response after reopen reactivated slot 1 or changed slot 0/slot_count")
	}
}

func TestAcceptSlotTerminalReplayAfterSlotReoccupied(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 2, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := j.emitRecord(j.slotRecord(1), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a1.AttemptID, Seq: 2}}); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1) != nil {
		t.Fatal("terminal ACK did not free slot 1")
	}
	// Reoccupy slot 1 with a different attempt, then replay the
	// completed attempt for that slot.
	b := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ddd", "GPU-c")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &b}); err != nil {
		t.Fatal(err)
	}
	reportB := j.slotRecord(1).Report
	a1.CancelRequested = true
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		t.Fatal("terminal replay after slot reoccupied was not dropped", err)
	}
	if err := j.controlRecord(j.slotRecord(1), &a1, true); err != nil || j.slotRecord(1).Runtime.DesiredStop != "" {
		t.Fatal("late cancellation reached the replacement attempt", err)
	}
	if j.slotRecord(1) == nil || j.slotRecord(1).Assignment.AttemptID != b.AttemptID || j.slotRecord(1).Report != reportB || j.slotRecord(0) == nil {
		t.Fatal("terminal replay replaced the new occupant or changed slot 0")
	}
}

func TestJournalSizeCandidateRejectsWithoutMutation(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	a0 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789bbb", "GPU-a")
	if err := j.acceptSlot(0, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 0, SlotCount: 1, Assignment: &a0}); err != nil {
		t.Fatal(err)
	}
	huge := &record{Assignment: connection.JobAssignment{AttemptID: "12345678-1234-4234-8234-123456789ccc", Spec: json.RawMessage(strings.Repeat("x", journalByteLimit))}}
	if !j.wouldExceedJournalLimit(j.candidateStateWith(1, huge)) {
		t.Fatal("oversized candidate was not rejected")
	}
	if j.slotRecord(1) != nil || j.slotRecord(0) == nil {
		t.Fatal("size check mutated journal state")
	}
	if j.wouldExceedJournalLimit(j.candidateStateWith(1, &record{Assignment: connection.JobAssignment{AttemptID: "12345678-1234-4234-8234-123456789ccc"}})) {
		t.Fatal("ordinary candidate rejected by size check")
	}
}

func TestLogBackoffIsPerAttempt(t *testing.T) {
	now := time.Now()
	backoffs := map[string]time.Duration{}
	next := map[string]time.Time{}
	logRecordError("attempt-a", backoffs, next, now, 60*time.Second)
	if backoffs["attempt-a"] != 60*time.Second || logReadyForAttempt(next, "attempt-a", now) {
		t.Fatal("attempt A backoff not recorded")
	}
	if !logReadyForAttempt(next, "attempt-b", now) {
		t.Fatal("attempt A backoff blocked attempt B")
	}
	logRecordError("attempt-b", backoffs, next, now, 0)
	if backoffs["attempt-b"] != 2*time.Second || logReadyForAttempt(next, "attempt-b", now) {
		t.Fatal("attempt B backoff not doubled from one second")
	}
	logRecordSuccess("attempt-a", backoffs, next, now)
	if backoffs["attempt-a"] != time.Second || !logReadyForAttempt(next, "attempt-a", now.Add(2*time.Second)) {
		t.Fatal("attempt A success did not reset its backoff")
	}
}

func TestSupervisorSyncV2OutagePreservesBothSlots(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	socket := fakeDocker(t, engineInfo())
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		var request connection.JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.Version != 2 || request.SlotCount != 2 {
			t.Error("bad sync-v2 request")
			return
		}
		json.NewEncoder(w).Encode(connection.JobsResponseV2{Version: 2, WorkerGeneration: request.WorkerGeneration, Slot: request.Slot, SlotCount: request.SlotCount})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	// Wait until the outage retry reaches both slots, then stop.
	deadline := time.Now().Add(10 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop after sync outage")
	}
	j, err := openJournal(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if len(j.allRecords()) != 0 {
		t.Fatal("sync outage created records")
	}
}

func TestPrepareV2SlotGatesFreeAllowedAndDraining(t *testing.T) {
	j, err := openJournal(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if !j.prepareV2Slot(true, true, false) {
		t.Fatal("free allowed non-draining slot must be ready")
	}
	if j.prepareV2Slot(false, true, false) {
		t.Fatal("occupied slot must not be ready")
	}
	if j.prepareV2Slot(true, false, false) {
		t.Fatal("denied slot must not be ready")
	}
	if j.prepareV2Slot(true, true, true) {
		t.Fatal("draining slot must not be ready")
	}
}

func TestSupervisorSyncV2UnsupportedFallsBackToV1WhenEmpty(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	socket := fakeDocker(t, engineInfo())
	var v2Calls, v1Calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/agent/jobs/sync-v2":
			v2Calls.Add(1)
			w.WriteHeader(404)
		case "/api/v1/agent/jobs/sync":
			v1Calls.Add(1)
			var request connection.JobsRequest
			if json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Error("bad v1 request")
				return
			}
			json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration})
		default:
			t.Error("unexpected sync path")
		}
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	deadline := time.Now().Add(10 * time.Second)
	for v1Calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if v2Calls.Load() == 0 || v1Calls.Load() == 0 {
		t.Fatalf("explicit sync-v2 unavailability did not fall back to v1: v2=%d v1=%d", v2Calls.Load(), v1Calls.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop after v1 fallback")
	}
	j, err := openJournal(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotCount() != 1 {
		t.Fatalf("fallback did not reset slot_count to 1: %d", j.slotCount())
	}
}

func TestSupervisorSyncV2UnsupportedDoesNotFallBackWithActiveSlot(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		j.Close()
		t.Fatal(err)
	}
	a1 := gpuAssignmentFixture(generation, "12345678-1234-4234-8234-123456789ccc", "GPU-b")
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: generation, Slot: 1, SlotCount: 2, Assignment: &a1}); err != nil {
		j.Close()
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	_, socket, _ := fakeRunnerDocker(t)
	var v1Calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/agent/jobs/sync" {
			v1Calls.Add(1)
			json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: generation})
			return
		}
		w.WriteHeader(404)
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("active-slot sync-v2 404 did not stop the supervisor")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("active-slot sync-v2 404 did not stop the supervisor")
	}
	if v1Calls.Load() != 0 {
		t.Fatalf("v1 fallback used with an active slot: %d calls", v1Calls.Load())
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotRecord(1) == nil || j.slotRecord(1).Assignment.AttemptID != a1.AttemptID {
		t.Fatal("active slot was lost after sync-v2 404")
	}
}

func TestSupervisorSyncV2UnsupportedFallbackPersistsAfterV1Assignment(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	_, socket, _ := fakeRunnerDocker(t)
	var v2Calls, v1Calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/agent/jobs/sync-v2":
			v2Calls.Add(1)
			w.WriteHeader(404)
		case "/api/v1/agent/jobs/sync":
			var request connection.JobsRequest
			if json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Error("bad v1 request")
				return
			}
			response := connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration, Enabled: true}
			if v1Calls.Add(1) == 1 {
				assignment := assignmentFixture(request.WorkerGeneration)
				response.Assignment = &assignment
			}
			json.NewEncoder(w).Encode(response)
		default:
			t.Error("unexpected sync path")
		}
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	deadline := time.Now().Add(15 * time.Second)
	for v1Calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if v2Calls.Load() != 1 || v1Calls.Load() < 2 {
		t.Fatalf("fallback did not persist after v1 assignment: v2=%d v1=%d", v2Calls.Load(), v1Calls.Load())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop after persistent v1 fallback")
	}
	j, err := openJournal(filepath.Join(root, "state"))
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotCount() != 1 {
		t.Fatalf("fallback slot_count not reset to 1: %d", j.slotCount())
	}
	if rec := j.slotRecord(0); rec == nil || rec.Assignment.AttemptID != "12345678-1234-4234-8234-123456789bbb" {
		t.Fatal("v1 assignment lost after fallback")
	}
}

func TestSupervisorSyncV2UnsupportedSlotCountNotRestoredAfterPolicyDenial(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	state := filepath.Join(root, "state")
	j, err := openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.setSlotCount(2); err != nil {
		j.Close()
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	socket := fakeDocker(t, engineInfo())
	var v2Calls, v1Calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/agent/jobs/sync-v2":
			v2Calls.Add(1)
			w.WriteHeader(404)
		case "/api/v1/agent/jobs/sync":
			v1Calls.Add(1)
			var request connection.JobsRequest
			if json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Error("bad v1 request")
				return
			}
			json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration})
		default:
			t.Error("unexpected sync path")
		}
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: state, DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	deadline := time.Now().Add(10 * time.Second)
	for v1Calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if v1Calls.Load() == 0 {
		t.Fatal("fallback did not reach v1")
	}
	deniedBaseline := v1Calls.Load()
	p.Capabilities["jobs.execute"] = false
	writeCapacityPolicy(t, profile, p)
	// Wait for a sync cycle dispatched after the denial was reloaded,
	// not merely for the initial fallback sync.
	deadline = time.Now().Add(10 * time.Second)
	for v1Calls.Load() <= deniedBaseline && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if v1Calls.Load() <= deniedBaseline {
		t.Fatal("no sync cycle ran after policy denial")
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("supervisor did not stop after policy denial")
	}
	if v2Calls.Load() != 1 {
		t.Fatalf("sync-v2 retried after fallback: %d calls", v2Calls.Load())
	}
	j, err = openJournal(state)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotCount() != 1 {
		t.Fatalf("fallback slot_count restored after policy denial: %d", j.slotCount())
	}
}

func TestSupervisorFreeSlotCapacityProbeFailureAdvertisesNotReady(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := capacityPolicy(1000, 4096, 100)
	p.GPUs = []string{"GPU-a", "GPU-b"}
	p.MaxParallelGPUJobs = 2
	writeCapacityPolicy(t, profile, p)
	socket := fakeDocker(t, engineInfo())
	oldMemory := hostMemory
	hostMemory = func() (uint64, uint64, error) { return 0, 0, fmt.Errorf("unavailable") }
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var request connection.JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			t.Error("bad sync-v2 request")
			return
		}
		if request.SlotReady == nil || *request.SlotReady || request.Capacity != nil {
			t.Error("capacity probe failure advertised slot_ready or capacity")
			return
		}
		json.NewEncoder(w).Encode(connection.JobsResponseV2{Version: 2, WorkerGeneration: request.WorkerGeneration, Slot: request.Slot, SlotCount: request.SlotCount})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token, Version: "test"})
	}()
	// One complete pass visits both slots; wait for the second request.
	deadline := time.Now().Add(10 * time.Second)
	for requests.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if requests.Load() < 2 {
		t.Fatal("second slot did not arrive after capacity probe failure")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop after capacity probe failure")
	}
	hostMemory = oldMemory
}

func TestRunnerParallelBothStart(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for slot, control := range controls {
		if f.startsByName[containerName(j.slotRecord(slot))] != 1 {
			t.Fatalf("slot %d did not start exactly once: startsByName=%v", slot, f.startsByName)
		}
		_ = control
	}
	if f.starts != 2 {
		t.Fatalf("parallel attempts did not both start: starts=%d", f.starts)
	}
}

func TestRunnerRestartTwoContainersNoRestart(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	options.DockerSocket = socket
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	starts, creates := f.starts, f.creates
	f.mu.Unlock()
	if starts != 2 || creates != 2 {
		t.Fatalf("restart restarted a container: starts=%d creates=%d", starts, creates)
	}
	for slot := range controls {
		if j.slotRecord(slot).Runtime.Phase != "running" {
			t.Fatalf("slot %d not running after restart: %+v", slot, j.slotRecord(slot).Runtime)
		}
	}
}

func TestRunnerRestartOneDisappearedUnknownHoldsReserve(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	delete(f.containers, containerName(j.slotRecord(1)))
	f.mu.Unlock()
	if err := j.tickRecord(j.slotRecord(1), context.Background(), d, options, &controls[1], true, nil); err != nil {
		t.Fatal(err)
	}
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &controls[0], true, nil); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1).Runtime.Phase != "unknown" {
		t.Fatalf("disappeared container not unknown: %+v", j.slotRecord(1).Runtime)
	}
	if j.slotRecord(0).Runtime.Phase != "running" {
		t.Fatalf("other slot disturbed by disappeared container: %+v", j.slotRecord(0).Runtime)
	}
	f.mu.Lock()
	starts := f.starts
	f.mu.Unlock()
	if starts != 2 {
		t.Fatalf("disappeared container restarted: starts=%d", starts)
	}
	p, err := policy.LoadWorker(options.PolicyPath)
	if err != nil {
		t.Fatal(err)
	}
	_, ids := capacitySnapshot(j, p)
	if len(ids) != 2 {
		t.Fatalf("unknown attempt lost its reserve: %v", ids)
	}
}

func TestRunnerParallelTimeoutBDoesNotCancelPullA(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	f.mu.Lock()
	f.imageMissing = true
	f.pullBlock = true
	f.mu.Unlock()
	pulls := newImagePulls([]time.Duration{time.Millisecond})
	var calls sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &controls[0], true, &pulls); err != nil {
		t.Fatal(err)
	}
	pulls.launch(ctx, d, &calls, time.Now())
	if !pulls.isActive(controls[0].AttemptID) {
		t.Fatal("attempt A pull did not start")
	}
	expired := controls[1]
	expired.PrepareDeadlineAt = time.Now().Add(-time.Minute)
	if err := j.tickRecord(j.slotRecord(1), ctx, d, options, &expired, true, &pulls); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	startedB := f.startsByName[containerName(j.slotRecord(1))]
	f.mu.Unlock()
	if startedB != 0 {
		t.Fatal("expired attempt B started")
	}
	if !pulls.isActive(controls[0].AttemptID) {
		t.Fatal("attempt B timeout cancelled attempt A pull")
	}
	if pulls.isActive(controls[1].AttemptID) {
		t.Fatal("expired attempt B pull became active")
	}
}

func TestSyncProtocolAcrossPolicyChangeAndRestart(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	j.state.Current = &record{}
	if j.useSyncV2(true) {
		t.Fatal("parallel opt-in interrupted an active v1 attempt")
	}
	j.state.Current = nil
	if !j.useSyncV2(true) {
		t.Fatal("idle worker did not upgrade")
	}
	j.state.SyncV2 = true
	if err := j.setSlotCount(1); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if !j.useSyncV2(false) {
		t.Fatal("idle worker attempted a forbidden protocol downgrade")
	}
}

func TestIdleJournalPreservesCurrentForReinstall(t *testing.T) {
	data, err := encodeJournalValue(journalState{Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["current"]) != "null" {
		t.Fatal("idle journal must include an explicit null current record")
	}
}
