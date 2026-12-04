package connection

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// Every Jobs operation must reject custom receivers and escaped path aliases
// locally, before transmitting machine or assignment credentials.
func TestJobsRejectNonCanonicalMetricsEndpoint(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	ctx := context.Background()
	operations := map[string]func() error{
		"sync": func() error { _, err := c.SyncJobs(ctx, JobsRequest{}); return err },
		"logs": func() error {
			return c.SendJobLogs(ctx, JobLogsRequest{Version: 1, WorkerGeneration: workerGeneration, AttemptID: workerGeneration, SpecHash: strings.Repeat("a", 64), AssignmentToken: testToken, JobLogChunk: JobLogChunk{Seq: 1, Stream: "stdout", Data: []byte("x")}})
		},
		"reply":  func() error { _, err := c.SendResultReply(ctx, workerGeneration, ResultReadReply{}); return err },
		"upload": func() error { return c.UploadResult(ctx, workerGeneration, testToken, strings.NewReader(""), 0) },
	}
	for _, path := range []string{"/custom-metrics", "/api/v1/agent/metrics/", "/api/v1/agent/%6detrics"} {
		c.endpoint = server.URL + path
		for name, operation := range operations {
			t.Run(name+path, func(t *testing.T) {
				if err := operation(); err == nil || strings.Contains(err.Error(), server.URL) || strings.Contains(err.Error(), testToken) {
					t.Fatal("endpoint accepted or credentials reflected", err)
				}
			})
		}
	}
	if calls.Load() != 0 {
		t.Fatal("noncanonical receiver received credentials")
	}
}
