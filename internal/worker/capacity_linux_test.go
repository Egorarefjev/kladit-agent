package worker

import (
	"context"
	"encoding/json"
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
	block := buildCapacity(capacityPolicy(500, 4096, 100))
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
	block = buildCapacity(p)
	if block == nil || block.CPUMillis != uint64(runtime.NumCPU())*1000 {
		t.Fatal("cpu quota not bounded by available processors")
	}
	p.MinFreeMemoryBytes = 1 << 50
	if buildCapacity(p) != nil {
		t.Fatal("memory below the local threshold produced capacity")
	}
}

func TestAttachCapacityRespectsRequestBound(t *testing.T) {
	p := capacityPolicy(500, 4096, 100)
	request := connection.JobsRequest{Version: 1, WorkerGeneration: "12345678-1234-4234-8234-123456789abc", AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", connection.QueueCapability, connection.QueueIdleCapability, connection.CapacityCapability}, ExecuteAllowed: true, PreflightOK: true}
	attachCapacity(&request, p)
	if request.Capacity == nil {
		t.Fatal("capacity not attached to a fitting request")
	}
	if body, err := json.Marshal(request); err != nil || len(body) > 16384 {
		t.Fatal("attached capacity exceeded the request bound")
	}
	oversized := request
	oversized.Report = &connection.JobReport{AttemptID: "12345678-1234-4234-8234-123456789abc", SpecHash: strings.Repeat("a", 64), AssignmentToken: strings.Repeat("b", 43), Event: connection.JobEvent{Seq: 1, State: "preparing", Reason: strings.Repeat("x", 17000)}}
	attachCapacity(&oversized, p)
	if oversized.Capacity != nil {
		t.Fatal("capacity sent beyond the 16 KiB bound")
	}
}

func TestSupervisorCapacityFollowsRequestAndPolicy(t *testing.T) {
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
			if !slices.Contains(request.Capabilities, connection.CapacityCapability) {
				t.Error("capacity capability not advertised in normal mode")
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
	case <-time.After(30 * time.Second):
		t.Fatal("capacity reset syncs timed out")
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
	case <-time.After(30 * time.Second):
		t.Fatal("idle capacity syncs timed out")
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
