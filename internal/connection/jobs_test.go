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
	"sync/atomic"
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

func TestJobsV2Protocol(t *testing.T) {
	ready := true
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/agent/jobs/sync-v2" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+testToken {
			t.Error("wrong sync-v2 destination/authentication")
			return
		}
		var sent JobsRequestV2
		if json.NewDecoder(r.Body).Decode(&sent) != nil || sent.Version != 2 || sent.Slot != 1 || sent.SlotCount != 2 || sent.SlotReady == nil || !*sent.SlotReady || sent.AccountedAttemptIDs == nil || len(sent.AccountedAttemptIDs) != 1 {
			t.Error("bad v2 handshake")
			return
		}
		_ = json.NewEncoder(w).Encode(JobsResponseV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 1, SlotCount: 2, SlotReady: &ready})
	}))
	defer server.Close()
	c := trustedClient(t, server)
	req := JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, Slot: 1, SlotCount: 2, SlotReady: &ready, AccountedAttemptIDs: []string{workerGeneration}}
	resp, err := c.SyncJobsV2(context.Background(), req)
	if err != nil || resp.Slot != 1 || resp.SlotCount != 2 || resp.SlotReady == nil || !*resp.SlotReady {
		t.Fatal("sync-v2 handshake failed", err)
	}
	// Invalid requests must be rejected locally before any HTTP call.
	if _, err = c.SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 2, SlotCount: 2, SlotReady: &ready, AccountedAttemptIDs: []string{}}); err == nil {
		t.Fatal("out-of-range slot accepted")
	}
	if _, err = c.SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 0, SlotCount: 2, SlotReady: &ready, AccountedAttemptIDs: []string{workerGeneration, workerGeneration}}); err == nil {
		t.Fatal("duplicate accounted_attempt_ids accepted")
	}
	if _, err = c.SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 0, SlotCount: 2, SlotReady: &ready, AccountedAttemptIDs: []string{workerGeneration}, Report: &JobReport{AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), AssignmentToken: testToken}, Capacity: &JobCapacity{Arch: "amd64", CPUMillis: 1, MemoryBytes: 1, TimeoutSeconds: 1, GPUs: []JobCapacityGPU{}}}); err == nil {
		t.Fatal("report with capacity accepted")
	}
}

func TestJobsV2RejectsMissingSlotReadyAndReportAssignment(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"version":2,"worker_generation":%q,"slot":0,"slot_count":1}`, workerGeneration)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	ready := false
	if _, err := c.SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}}); err == nil {
		t.Fatal("response without slot_ready accepted")
	}
	server2 := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"assignment":{"job_id":%q,"attempt_id":%q,"worker_generation":%q,"spec":{},"spec_hash":%q,"assignment_token":%q,"state":"assigned","acknowledged_seq":0,"prepare_deadline_at":"2099-01-01T00:00:00Z"}}`, workerGeneration, workerGeneration, workerGeneration, workerGeneration, strings.Repeat("a", 64), testToken)
	}))
	defer server2.Close()
	c2 := trustedClient(t, server2)
	if _, err := c2.SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}, Report: &JobReport{AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), AssignmentToken: testToken, Event: JobEvent{Seq: 1, State: "preparing"}}}); err == nil {
		t.Fatal("new assignment in a report request accepted")
	}
}

func TestJobsV2WirePreservesSlotZeroAndEmptyAccountedIDs(t *testing.T) {
	ready := false
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/agent/jobs/sync-v2" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+testToken {
			t.Error("wrong sync-v2 destination/authentication")
			return
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(raw), `"slot":0`) || !strings.Contains(string(raw), `"slot_count":1`) || !strings.Contains(string(raw), `"slot_ready":false`) || !strings.Contains(string(raw), `"accounted_attempt_ids":[]`) {
			t.Error("slot zero or empty accounted list was omitted or encoded as null")
			return
		}
		fmt.Fprintf(w, `{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":null}`, workerGeneration)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	req := JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}}
	resp, err := c.SyncJobsV2(context.Background(), req)
	if err != nil || resp.Slot != 0 || resp.SlotCount != 1 || resp.SlotReady == nil || *resp.SlotReady {
		t.Fatal("slot-zero sync-v2 handshake failed", err)
	}
}

func TestJobsV2RejectsInvalidRequestsLocally(t *testing.T) {
	ready := true
	base := func() JobsRequestV2 {
		return JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}}
	}
	validReport := func() *JobReport {
		return &JobReport{AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), AssignmentToken: testToken, Event: JobEvent{Seq: 1, State: "preparing"}}
	}
	for _, test := range []struct {
		name   string
		mutate func(*JobsRequestV2)
	}{
		{"version 1", func(r *JobsRequestV2) { r.Version = 1 }},
		{"version 3", func(r *JobsRequestV2) { r.Version = 3 }},
		{"bad generation", func(r *JobsRequestV2) { r.WorkerGeneration = "bad" }},
		{"negative slot", func(r *JobsRequestV2) { r.Slot = -1 }},
		{"slot equals count", func(r *JobsRequestV2) { r.Slot = 1 }},
		{"slot_count zero", func(r *JobsRequestV2) { r.SlotCount = 0 }},
		{"slot_count 17", func(r *JobsRequestV2) { r.SlotCount = 17 }},
		{"nil slot_ready", func(r *JobsRequestV2) { r.SlotReady = nil }},
		{"nil accounted", func(r *JobsRequestV2) { r.AccountedAttemptIDs = nil }},
		{"accounted too many", func(r *JobsRequestV2) { r.AccountedAttemptIDs = make([]string, 17) }},
		{"duplicate accounted", func(r *JobsRequestV2) { r.AccountedAttemptIDs = []string{workerGeneration, workerGeneration} }},
		{"non-UUID accounted", func(r *JobsRequestV2) { r.AccountedAttemptIDs = []string{"bad"} }},
		{"report bad attempt", func(r *JobsRequestV2) { r.Report = validReport(); r.Report.AttemptID = "bad" }},
		{"report bad spec_hash", func(r *JobsRequestV2) { r.Report = validReport(); r.Report.SpecHash = "bad" }},
		{"report bad token", func(r *JobsRequestV2) { r.Report = validReport(); r.Report.AssignmentToken = "short" }},
		{"report seq zero", func(r *JobsRequestV2) { r.Report = validReport(); r.Report.Event.Seq = 0 }},
		{"report seq too large", func(r *JobsRequestV2) { r.Report = validReport(); r.Report.Event.Seq = 9007199254740992 }},
		{"report with capacity", func(r *JobsRequestV2) { r.Report = validReport(); r.Capacity = &JobCapacity{Arch: "amd64", CPUMillis: 1, MemoryBytes: 1, TimeoutSeconds: 1, GPUs: []JobCapacityGPU{}} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				t.Error("invalid v2 request reached the server")
			}))
			defer server.Close()
			req := base()
			test.mutate(&req)
			if _, err := trustedClient(t, server).SyncJobsV2(context.Background(), req); err == nil || requests.Load() != 0 {
				t.Fatal("invalid v2 request accepted or sent", err)
			}
		})
	}
}

func TestJobsV2RejectsInvalidResponses(t *testing.T) {
	ready := false
	assignment := func(token, hash, generation string) string {
		return fmt.Sprintf(`{"job_id":%q,"attempt_id":%q,"worker_generation":%q,"spec":{},"spec_hash":%q,"assignment_token":%q,"state":"assigned","acknowledged_seq":0,"prepare_deadline_at":"2099-01-01T00:00:00Z"}`, workerGeneration, workerGeneration, generation, hash, token)
	}
	otherGeneration := "12345678-1234-4234-8234-123456789abd"
	otherAttempt := "12345678-1234-4234-8234-123456789def"
	validBody := func() string {
		return fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":null}`, workerGeneration)
	}
	for _, test := range []struct {
		name       string
		body       string
		withReport bool
	}{
		{"version 1", strings.Replace(validBody(), `"version":2`, `"version":1`, 1), false},
		{"generation mismatch", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":null}`, otherGeneration), false},
		{"slot mismatch", strings.Replace(validBody(), `"slot":0`, `"slot":1`, 1), false},
		{"slot_count mismatch", strings.Replace(validBody(), `"slot_count":1`, `"slot_count":2`, 1), false},
		{"missing slot_ready", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"ack":null,"assignment":null}`, workerGeneration), false},
		{"unknown field", strings.Replace(validBody(), `"assignment":null`, `"assignment":null,"unknown":true`, 1), false},
		{"trailing JSON", validBody() + " {}", false},
		{"oversized", strings.Repeat("x", 32769), false},
		{"ack seq zero", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":{"attempt_id":%q,"seq":0},"assignment":null}`, workerGeneration, workerGeneration), false},
		{"ack bad attempt", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":{"attempt_id":"bad","seq":1},"assignment":null}`, workerGeneration), false},
		{"ack seq too large", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":{"attempt_id":%q,"seq":9007199254740992},"assignment":null}`, workerGeneration, workerGeneration), false},
		{"ack binding mismatch", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":{"attempt_id":%q,"seq":1},"assignment":null}`, workerGeneration, otherAttempt), true},
		{"assignment bad token", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":%s}`, workerGeneration, assignment("short", strings.Repeat("a", 64), workerGeneration)), false},
		{"assignment bad spec_hash", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":%s}`, workerGeneration, assignment(testToken, "bad", workerGeneration)), false},
		{"assignment bad generation", fmt.Sprintf(`{"version":2,"worker_generation":%q,"slot":0,"slot_count":1,"slot_ready":false,"ack":null,"assignment":%s}`, workerGeneration, assignment(testToken, strings.Repeat("a", 64), otherGeneration)), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, test.body) }))
			defer server.Close()
			req := JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}}
			if test.withReport {
				req.Report = &JobReport{AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), AssignmentToken: testToken, Event: JobEvent{Seq: 1, State: "preparing"}}
			}
			if _, err := trustedClient(t, server).SyncJobsV2(context.Background(), req); err == nil {
				t.Fatal("invalid v2 response accepted")
			}
		})
	}
}

func TestJobsV2HTTPStatusesAndTransport(t *testing.T) {
	ready := true
	for _, test := range []struct {
		status    int
		body      string
		permanent bool
	}{
		{401, `{"error":{"code":"secret-canary"}}`, true},
		{403, `{"error":{"code":"secret-canary"}}`, true},
		{408, `{"error":{"code":"secret-canary"}}`, false},
		{429, `{"error":{"code":"secret-canary"}}`, false},
		{409, `{"error":{"code":"WORKER_BUSY"}}`, false},
		{409, `{"error":{"code":"WORKER_GENERATION_MISMATCH"}}`, true},
		{500, `{"error":{"code":"secret-canary"}}`, false},
	} {
		t.Run(fmt.Sprintf("%d-%s", test.status, test.body), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(test.status); fmt.Fprint(w, test.body) }))
			defer server.Close()
			_, err := trustedClient(t, server).SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}})
			if err == nil || strings.Contains(err.Error(), "secret-canary") || strings.Contains(err.Error(), server.URL) || strings.Contains(err.Error(), testToken) {
				t.Fatal("invalid v2 response accepted or leaked")
			}
			var rejected *JobsError
			if !errors.As(err, &rejected) || rejected.Permanent() != test.permanent {
				t.Fatal("wrong v2 retry classification", err)
			}
		})
	}

	// Interrupted response remains retryable, like the v1 path.
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		fmt.Fprint(w, `{"version":2`)
	}))
	defer server.Close()
	_, err := trustedClient(t, server).SyncJobsV2(context.Background(), JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}})
	var delivery *JobsError
	if !errors.As(err, &delivery) || delivery.Permanent() {
		t.Fatal("interrupted v2 response treated as permanent", err)
	}

	// Cancellation is not a delivery failure.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = trustedClient(t, server).SyncJobsV2(ctx, JobsRequestV2{Version: 2, WorkerGeneration: workerGeneration, AgentVersion: "test", Capabilities: []string{"jobs.execute.v1", ParallelGPUCapability}, ExecuteAllowed: true, PreflightOK: true, Slot: 0, SlotCount: 1, SlotReady: &ready, AccountedAttemptIDs: []string{}})
	if !errors.Is(err, context.Canceled) || errors.As(err, &delivery) {
		t.Fatal("v2 cancellation treated as delivery failure", err)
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
