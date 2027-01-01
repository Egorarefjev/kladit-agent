package connection

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestParallelGPUFixtureContract(t *testing.T) {
	data, err := os.ReadFile("../../docs/fixtures/parallel-gpu-v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version    int    `json:"version"`
		Endpoint   string `json:"endpoint"`
		Capability string `json:"capability"`
		Cases      []struct {
			Name     string          `json:"name"`
			Request  json.RawMessage `json:"request"`
			Response json.RawMessage `json:"expected_response"`
		} `json:"cases"`
	}
	if json.Unmarshal(data, &fixture) != nil || fixture.Version != 2 || fixture.Endpoint != "/api/v1/agent/jobs/sync-v2" || fixture.Capability != ParallelGPUCapability || len(fixture.Cases) == 0 {
		t.Fatal("fixture header mismatch")
	}
	for _, c := range fixture.Cases {
		if c.Name == "" || len(c.Request) == 0 {
			t.Fatalf("fixture case %q missing request", c.Name)
		}
		var req JobsRequestV2
		if json.Unmarshal(c.Request, &req) != nil {
			t.Fatalf("fixture case %q request undecodable", c.Name)
		}
		if c.Name == "invalid-slot-count" || c.Name == "duplicate-accounted-attempt-ids" {
			if ValidSlotRange(req.Slot, req.SlotCount) && ValidAccountedAttemptIDs(req.AccountedAttemptIDs) {
				t.Fatalf("fixture case %q must be invalid", c.Name)
			}
			// Invalid requests are rejected locally before any HTTP call.
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Error("invalid fixture case reached the server")
			}))
			defer server.Close()
			if _, err := trustedClient(t, server).SyncJobsV2(context.Background(), req); err == nil {
				t.Fatalf("fixture case %q accepted by SyncJobsV2", c.Name)
			}
			continue
		}
		if !ValidSlotRange(req.Slot, req.SlotCount) || req.SlotReady == nil || !ValidAccountedAttemptIDs(req.AccountedAttemptIDs) || req.Version != 2 {
			t.Fatalf("fixture case %q request invalid", c.Name)
		}
		if len(c.Response) == 0 || string(c.Response) == "null" {
			t.Fatalf("fixture case %q missing expected response", c.Name)
		}
		var expected JobsResponseV2
		if json.Unmarshal(c.Response, &expected) != nil || expected.Version != 2 || expected.Slot != req.Slot || expected.SlotCount != req.SlotCount || expected.SlotReady == nil {
			t.Fatalf("fixture case %q response mismatch", c.Name)
		}
		if req.Report != nil && expected.Assignment != nil {
			t.Fatalf("fixture case %q gives a new assignment in a report request", c.Name)
		}
		// Case-specific invariants.
		switch c.Name {
		case "fresh-capacity-is-remainder":
			// Policy limits 1000/1073741824 minus one reserve
			// 600/536870912 leave exactly 400/536870912.
			if req.Capacity == nil || req.Capacity.CPUMillis != 400 || req.Capacity.MemoryBytes != 536870912 || len(req.AccountedAttemptIDs) != 1 {
				t.Fatalf("fixture case %q capacity is not the remainder: %+v", c.Name, req.Capacity)
			}
		case "slot-count-change-only-after-all-free":
			if req.SlotCount != 1 || req.AccountedAttemptIDs == nil || len(req.AccountedAttemptIDs) != 0 {
				t.Fatalf("fixture case %q changes slot_count with active reserves", c.Name)
			}
		}
		// Run the expected response through the real SyncJobsV2 transport.
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/agent/jobs/sync-v2" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer "+testToken {
				t.Error("wrong sync-v2 destination/authentication")
				return
			}
			var sent JobsRequestV2
			if json.NewDecoder(r.Body).Decode(&sent) != nil || sent.Slot != req.Slot || sent.SlotCount != req.SlotCount {
				t.Error("sent v2 request does not match fixture request")
				return
			}
			w.Write(c.Response)
		}))
		defer server.Close()
		client := trustedClient(t, server)
		got, err := client.SyncJobsV2(context.Background(), req)
		if err != nil {
			t.Fatalf("fixture case %q transport failed: %v", c.Name, err)
		}
		if got.Version != expected.Version || got.WorkerGeneration != expected.WorkerGeneration || got.Enabled != expected.Enabled || got.Slot != expected.Slot || got.SlotCount != expected.SlotCount || got.SlotReady == nil || expected.SlotReady == nil || *got.SlotReady != *expected.SlotReady {
			t.Fatalf("fixture case %q transport response mismatch: got %+v want %+v", c.Name, got, expected)
		}
		if (got.ACK == nil) != (expected.ACK == nil) || (got.ACK != nil && expected.ACK != nil && (got.ACK.AttemptID != expected.ACK.AttemptID || got.ACK.Seq != expected.ACK.Seq)) {
			t.Fatalf("fixture case %q ACK mismatch: got %+v want %+v", c.Name, got.ACK, expected.ACK)
		}
		if (got.Assignment == nil) != (expected.Assignment == nil) {
			t.Fatalf("fixture case %q assignment presence mismatch", c.Name)
		}
		if got.Assignment != nil && expected.Assignment != nil {
			if got.Assignment.AttemptID != expected.Assignment.AttemptID || got.Assignment.JobID != expected.Assignment.JobID || got.Assignment.SpecHash != expected.Assignment.SpecHash || got.Assignment.AssignmentToken != expected.Assignment.AssignmentToken {
				t.Fatalf("fixture case %q assignment mismatch", c.Name)
			}
			if string(got.Assignment.Spec) != string(expected.Assignment.Spec) {
				t.Fatalf("fixture case %q assignment spec mismatch", c.Name)
			}
		}
		if c.Name == "replay-same-slot-assignment" {
			// A repeated call for the same slot returns the same assignment.
			again, err := client.SyncJobsV2(context.Background(), req)
			if err != nil || again.Assignment == nil || got.Assignment == nil || again.Assignment.AttemptID != got.Assignment.AttemptID || again.Assignment.JobID != got.Assignment.JobID || string(again.Assignment.Spec) != string(got.Assignment.Spec) || again.Assignment.SpecHash != got.Assignment.SpecHash {
				t.Fatalf("fixture case %q replay did not return the same assignment: %v", c.Name, err)
			}
		}
	}
}
