package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
			if !slices.Contains(request.Capabilities, "jobs.queue.v1") || slices.Contains(request.Capabilities, "jobs.queue.idle.v1") != ready {
				t.Fatalf("unexpected queue readiness: %v", request.Capabilities)
			}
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

func TestQueueHistoryBoundAtTerminalACK(t *testing.T) {
	for _, test := range []struct {
		name, prefix string
		limit        int
	}{
		{"tombstones", ".done-", historyLimit},
		{"directory", "extra-", journalEntryLimit},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := privateDir(t)
			j, err := openJournal(path)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			request := connection.JobsRequest{ExecuteAllowed: true}
			if !j.prepareQueueSync(&request, io.Discard) {
				t.Fatal("empty journal unavailable")
			}
			start := 0
			if test.limit == journalEntryLimit {
				entries, err := os.ReadDir(path)
				if err != nil {
					t.Fatal(err)
				}
				start = len(entries)
			}
			for i := start; i < test.limit-1; i++ {
				if err := j.root.WriteFile(fmt.Sprintf("%s%d", test.prefix, i), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if !j.prepareQueueSync(&request, io.Discard) {
				t.Fatal("last slot unavailable")
			}
			a := assignmentFixture(j.state.Generation)
			if err := j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
				t.Fatal(err)
			}
			acknowledge(t, j)
			if j.prepareQueueSync(&request, io.Discard) {
				t.Fatal("active attempt advertised capacity")
			}
			if err := j.emitRecord(j.slotRecord(0), "failed", "PREPARATION_FAILED", nil); err != nil {
				t.Fatal(err)
			}
			if j.prepareQueueSync(&request, io.Discard) {
				t.Fatal("pending terminal ACK advertised capacity")
			}
			acknowledge(t, j)
			if j.prepareQueueSync(&request, io.Discard) || !slices.Equal(request.Capabilities, []string{"jobs.queue.history_full.v1"}) {
				t.Fatalf("expected full history after ACK, got %v", request.Capabilities)
			}
			a.AttemptID = a.JobID
			var full historyFullError
			if err := j.accept(connection.JobsResponse{Assignment: &a}); !errors.As(err, &full) {
				t.Fatal("accept did not independently enforce the history bound")
			}
		})
	}
}

func TestQueueHistoryReadFailure(t *testing.T) {
	j, err := openJournal(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	j.Close()
	var log strings.Builder
	request := connection.JobsRequest{}
	if j.prepareQueueSync(&request, &log) || log.Len() != 0 {
		t.Fatal("denied policy probed history")
	}
	request.ExecuteAllowed = true
	if j.prepareQueueSync(&request, &log) || len(request.Capabilities) != 0 || log.String() != "Worker history unavailable, queue intake paused\n" {
		t.Fatal("history read failure must suppress intake and log only a safe diagnostic")
	}
}
