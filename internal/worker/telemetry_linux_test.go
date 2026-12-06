package worker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func TestTelemetryValues(t *testing.T) {
	var stats dockerStats
	if json.Unmarshal([]byte(`{"cpu_stats":{"cpu_usage":{"total_usage":250},"system_cpu_usage":600,"online_cpus":4},"precpu_stats":{"cpu_usage":{"total_usage":100},"system_cpu_usage":200},"memory_stats":{"usage":100,"limit":1000,"stats":{"inactive_file":20}}}`), &stats) != nil {
		t.Fatal("fixture")
	}
	cpu, used, limit := telemetryValues(stats)
	if cpu == nil || *cpu != 1.5 || used == nil || *used != 80 || limit == nil || *limit != 1000 {
		t.Fatal(cpu, used, limit)
	}
	stats.PreviousCPU.SystemCPUUsage = 0
	stats.Memory.Stats["inactive_file"] = 101
	cpu, used, _ = telemetryValues(stats)
	if cpu != nil || used != nil {
		t.Fatal("unknown counters became known")
	}
	delete(stats.Memory.Stats, "inactive_file")
	_, used, _ = telemetryValues(stats)
	if used != nil {
		t.Fatal("missing cache counter became zero")
	}
	stats.Memory.Usage = nil
	stats.Memory.Limit = nil
	_, used, limit = telemetryValues(stats)
	if used != nil || limit != nil {
		t.Fatal("missing memory became zero")
	}
	stats.PreviousCPU.SystemCPUUsage = 200
	stats.CPU.CPUUsage.TotalUsage = 99
	cpu, _, _ = telemetryValues(stats)
	if cpu != nil {
		t.Fatal("reset CPU counter accepted")
	}
}

type telemetryTransport func(*http.Request) (*http.Response, error)

func (f telemetryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestTelemetryChecksIdentityAndPolicyAfterStats(t *testing.T) {
	for _, scenario := range []string{"valid", "replaced", "stopped", "policy-revoked", "wrong-stats", "cancelled"} {
		t.Run(scenario, func(t *testing.T) {
			j, options, _ := runnerFixture(t, "docker.io/library/alpine@sha256:"+strings.Repeat("a", 64))
			defer j.Close()
			r := j.state.Current
			r.Runtime.Phase = "running"
			r.Runtime.ImageID = "sha256:" + strings.Repeat("a", 64)
			r.Runtime.ContainerID = strings.Repeat("b", 64)
			r.Runtime.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
			c := containerFixture(buildContainer(r, jobSpec{Argv: []string{"/bin/true"}}, "/unused"))
			c.State.Status = "running"
			c.State.StartedAt = r.Runtime.StartedAt
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			inspects := 0
			d := &dockerClient{http: &http.Client{Transport: telemetryTransport(func(req *http.Request) (*http.Response, error) {
				var value any = c
				if strings.Contains(req.URL.Path, "/stats") {
					id := c.ID
					if scenario == "wrong-stats" {
						id = strings.Repeat("c", 64)
					}
					value = map[string]any{"id": id, "memory_stats": map[string]any{"usage": 0, "limit": 1000, "stats": map[string]uint64{"inactive_file": 0}}}
					if scenario == "policy-revoked" {
						if err := os.WriteFile(options.PolicyPath, []byte(`{"version":1,"capabilities":{}}`), 0600); err != nil {
							t.Fatal(err)
						}
					}
					if scenario == "cancelled" {
						cancel()
					}
				} else {
					inspects++
					if inspects == 2 {
						if scenario == "replaced" {
							c.ID = strings.Repeat("c", 64)
						}
						if scenario == "stopped" {
							c.State.Status = "exited"
						}
					}
				}
				b, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(b)))}, nil
			})}}
			got := collectJobTelemetry(ctx, d, options, r)
			if (got != nil) != (scenario == "valid") {
				t.Fatalf("unexpected sample: %+v", got)
			}
			if got != nil && (got.MemoryUsedBytes == nil || *got.MemoryUsedBytes != 0 || got.AssignmentToken != r.Assignment.AssignmentToken) {
				t.Fatal("sample binding/zero lost")
			}
		})
	}
}
