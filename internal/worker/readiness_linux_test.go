package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func TestSupervisorReadinessFollowsRuntime(t *testing.T) {
	root := privateDir(t)
	profile := filepath.Join(root, "policy.json")
	p := policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": true}, Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 128 << 20, TimeoutSeconds: 30}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(profile, data, 0600); err != nil {
		t.Fatal(err)
	}
	socket := fakeDocker(t, engineInfo())
	calls := make(chan connection.JobsRequest, 2)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request connection.JobsRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		calls <- request
		json.NewEncoder(w).Encode(connection.JobsResponse{Version: 1, WorkerGeneration: request.WorkerGeneration})
	}))
	defer server.Close()
	config, token := connectionFixture(t, root, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Options{PolicyPath: profile, StatePath: filepath.Join(root, "state"), DockerSocket: socket, ConfigPath: config, TokenPath: token})
	}()
	for _, ready := range []bool{true, false} {
		select {
		case request := <-calls:
			if request.PreflightOK != ready || !request.ExecuteAllowed {
				t.Fatalf("runtime readiness=%v, permission=%v; want readiness=%v", request.PreflightOK, request.ExecuteAllowed, ready)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("runtime readiness sync timed out")
		}
		if ready {
			if err := os.Remove(socket); err != nil {
				t.Fatal(err)
			}
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("readiness task did not stop")
	}
}
