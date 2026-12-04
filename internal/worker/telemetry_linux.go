package worker

import (
	"context"
	"net/http"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type dockerCPUStats struct {
	CPUUsage struct {
		TotalUsage uint64 `json:"total_usage"`
	} `json:"cpu_usage"`
	SystemCPUUsage uint64 `json:"system_cpu_usage"`
	OnlineCPUs     uint64 `json:"online_cpus"`
}
type dockerStats struct {
	ID          string         `json:"id"`
	CPU         dockerCPUStats `json:"cpu_stats"`
	PreviousCPU dockerCPUStats `json:"precpu_stats"`
	Memory      struct {
		Usage *uint64           `json:"usage"`
		Limit *uint64           `json:"limit"`
		Stats map[string]uint64 `json:"stats"`
	} `json:"memory_stats"`
}

func telemetryValues(stats dockerStats) (cpu *float64, used, limit *uint64) {
	c, p := stats.CPU, stats.PreviousCPU
	if p.SystemCPUUsage != 0 && c.SystemCPUUsage > p.SystemCPUUsage && c.CPUUsage.TotalUsage >= p.CPUUsage.TotalUsage && c.OnlineCPUs > 0 {
		cores := float64(c.CPUUsage.TotalUsage-p.CPUUsage.TotalUsage) / float64(c.SystemCPUUsage-p.SystemCPUUsage) * float64(c.OnlineCPUs)
		if cores <= 9007199254740991 {
			cpu = &cores
		}
	}
	if stats.Memory.Limit != nil && *stats.Memory.Limit <= 9007199254740991 {
		limit = stats.Memory.Limit
	}
	if stats.Memory.Usage != nil && *stats.Memory.Usage <= 9007199254740991 {
		cache, known := stats.Memory.Stats["inactive_file"] // Worker requires cgroup v2.
		if known && cache <= *stats.Memory.Usage {
			working := *stats.Memory.Usage - cache
			used = &working
		}
	}
	return
}

// Runs in the bounded sync task, never the local stop observer. No journal
// mutation or sample replay: a failed probe leaves the last sample stale.
func collectJobTelemetry(ctx context.Context, d *dockerClient, options Options, r *record) *connection.JobTelemetry {
	if r.Runtime == nil || r.Runtime.Phase != "running" {
		return nil
	}
	// Docker waits for two collection cycles; include transport/inspect overhead.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	allowed := func() bool { p, err := policy.LoadWorker(options.PolicyPath); return err == nil && p.ExecuteAllowed() }
	if !allowed() {
		return nil
	}
	matches := func(c *containerInfo) bool {
		return ownsContainer(r, c) && c.State.Status == "running" && c.State.StartedAt == r.Runtime.StartedAt
	}
	c, err := d.inspect(ctx, containerName(r))
	if err != nil || !matches(c) {
		return nil
	}
	var stats dockerStats
	if d.request(ctx, http.MethodGet, "/containers/"+c.ID+"/stats?stream=false", nil, &stats) != nil || stats.ID != c.ID {
		return nil
	}
	c, err = d.inspect(ctx, containerName(r))
	if err != nil || !matches(c) || !allowed() || ctx.Err() != nil {
		return nil
	}
	cpu, used, limit := telemetryValues(stats)
	if cpu == nil && used == nil && limit == nil {
		return nil
	}
	return &connection.JobTelemetry{AttemptID: r.Assignment.AttemptID, SpecHash: r.Assignment.SpecHash, AssignmentToken: r.Assignment.AssignmentToken, ContainerID: c.ID, CollectedAt: time.Now().UTC(), CPUUsageCores: cpu, MemoryUsedBytes: used, MemoryLimitBytes: limit}
}
