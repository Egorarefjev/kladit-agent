package connection

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const workerGeneration = "12345678-1234-4234-8234-123456789abc"

func TestJobsProtocol(t *testing.T) {
	request := JobsRequest{Version: 1, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1"}, ExecuteAllowed: true}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/agent/jobs/sync" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+testToken {
			t.Error("wrong jobs destination/authentication")
		}
		var sent JobsRequest
		if json.NewDecoder(r.Body).Decode(&sent) != nil || sent.PreflightOK || sent.WorkerGeneration != workerGeneration {
			t.Error("bad worker handshake")
		}
		if len(sent.Capabilities) > 1 {
			_ = json.NewEncoder(w).Encode(JobsResponse{Version: 1, WorkerGeneration: workerGeneration, ReadRequests: []ResultReadRequest{{RequestID: workerGeneration, JobID: workerGeneration, AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), WorkerGeneration: workerGeneration, RequestToken: testToken, Kind: "list", ExpiresAt: time.Now().Add(time.Second)}}})
			return
		}
		fmt.Fprintf(w, `{"version":1,"worker_generation":%q,"enabled":false,"ack":null,"assignment":null}`, workerGeneration)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	response, err := c.SyncJobs(context.Background(), request)
	if err != nil || response.Assignment != nil || response.Enabled {
		t.Fatal("handshake failed", err)
	}
	request.Capabilities = append(request.Capabilities, ResultReadCapability)
	response, err = c.SyncJobs(context.Background(), request)
	if err != nil || len(response.ReadRequests) != 1 || !ValidResultReadRequest(response.ReadRequests[0], workerGeneration) {
		t.Fatal("listing command not decoded", err)
	}
	c.endpoint = server.URL + "/custom-metrics"
	if _, err = c.SyncJobs(context.Background(), request); err == nil {
		t.Fatal("custom path used for worker")
	}
}

func TestJobsResponsesAreBoundedAndDoNotReflectSecrets(t *testing.T) {
	for _, test := range []struct {
		status    int
		body      string
		permanent bool
	}{
		{401, `{"error":{"code":"secret-canary"}}`, true},
		{409, `{"error":{"code":"WORKER_BUSY"}}`, false},
		{409, `{"error":{"code":"WORKER_GENERATION_MISMATCH"}}`, true},
		{200, strings.Repeat("x", 32769), false},
		{200, `{"version":1,"worker_generation":"wrong","secret":"secret-canary"}`, false},
		{200, `{"version":1,"worker_generation":"12345678-1234-4234-8234-123456789abc","assignment":{"attempt_id":"../../escape"}}`, false},
	} {
		t.Run(fmt.Sprintf("%d-%d", test.status, len(test.body)), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(test.status); fmt.Fprint(w, test.body) }))
			defer server.Close()
			c := trustedClient(t, server)
			_, err := c.SyncJobs(context.Background(), JobsRequest{Version: 1, WorkerGeneration: workerGeneration})
			if err == nil || strings.Contains(err.Error(), "secret-canary") || strings.Contains(err.Error(), server.URL) || strings.Contains(err.Error(), testToken) {
				t.Fatal("invalid response accepted or leaked")
			}
			var rejected *JobsError
			if test.status != 200 && (!errors.As(err, &rejected) || rejected.Permanent() != test.permanent) {
				t.Fatal("wrong retry classification")
			}
		})
	}
}

func TestJobsCapacityBlockAndRequestFlag(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var sent JobsRequest
		if json.Unmarshal(data, &sent) != nil {
			t.Error("invalid sync")
			return
		}
		if sent.Capacity == nil {
			if bytes.Contains(data, []byte(`"capacity"`)) {
				t.Error("empty capacity field sent")
			}
			fmt.Fprintf(w, `{"version":1,"worker_generation":%q}`, workerGeneration)
			return
		}
		if sent.Capacity.Arch != "amd64" || sent.Capacity.CPUMillis != 4000 || sent.Capacity.MemoryBytes != 12884901888 || sent.Capacity.TimeoutSeconds != 7200 || sent.Capacity.GPUs == nil || len(sent.Capacity.GPUs) != 0 {
			t.Error("unexpected capacity block")
		}
		fmt.Fprintf(w, `{"version":1,"worker_generation":%q,"capacity_requested":true}`, workerGeneration)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	request := JobsRequest{Version: 1, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", CapacityCapability}}
	response, err := c.SyncJobs(context.Background(), request)
	if err != nil || response.CapacityRequested {
		t.Fatal("response without the field invented a capacity request", err)
	}
	request.Capacity = &JobCapacity{Arch: "amd64", CPUMillis: 4000, MemoryBytes: 12884901888, TimeoutSeconds: 7200, GPUs: []JobCapacityGPU{}}
	response, err = c.SyncJobs(context.Background(), request)
	if err != nil || !response.CapacityRequested {
		t.Fatal("capacity request was not acknowledged", err)
	}
}

func TestArchCapability(t *testing.T) {
	for _, test := range []struct {
		arch string
		want string
	}{
		{"amd64", "jobs.arch.amd64.v1"},
		{"arm64", "jobs.arch.arm64.v1"},
		{"386", ""},
		{"", ""},
	} {
		if got := ArchCapability(test.arch); got != test.want {
			t.Errorf("ArchCapability(%q) = %q, want %q", test.arch, got, test.want)
		}
	}
}

// A connection lost after response headers is still a transient outage, not revocation.
func TestJobsInterruptedResponseRemainsRetryable(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		fmt.Fprint(w, `{"version":1`)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	_, err := c.SyncJobs(context.Background(), JobsRequest{Version: 1, WorkerGeneration: workerGeneration})
	var delivery *JobsError
	if !errors.As(err, &delivery) || delivery.Permanent() {
		t.Fatal("interrupted transport treated as permanent control rejection", err)
	}
}
