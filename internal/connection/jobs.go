package connection

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"
)

// JobResult describes the locally persisted output, never its contents.
type JobResult struct {
	Status    string `json:"status"`
	StorageID string `json:"storage_id,omitempty"`
}

// JobEvent is one durable report replayed unchanged until acknowledged.
type JobEvent struct {
	Result      *JobResult `json:"result,omitempty"`
	Seq         uint64     `json:"seq"`
	State       string     `json:"state"`
	FinishedAt  string     `json:"finished_at,omitempty"`
	Reason      string     `json:"reason,omitempty"`
	ContainerID string     `json:"container_id,omitempty"`
	StartedAt   string     `json:"started_at,omitempty"`
	ExitCode    *int       `json:"exit_code,omitempty"`
	OOMKilled   *bool      `json:"oom_killed,omitempty"`
}

// JobReport binds an event to the existing machine's assignment.
type JobReport struct {
	AttemptID       string   `json:"attempt_id"`
	SpecHash        string   `json:"spec_hash"`
	AssignmentToken string   `json:"assignment_token"`
	Event           JobEvent `json:"event"`
}

// Queue capabilities use the existing sync v1 string list.
const (
	QueueCapability            = "jobs.queue.v1"
	QueueIdleCapability        = "jobs.queue.idle.v1"
	QueueHistoryFullCapability = "jobs.queue.history_full.v1"
)

// CapacityCapability opts an idle worker into the optional pool capacity block.
const CapacityCapability = "jobs.capacity.v1"

// archCapabilities is the single table of supported build architectures and
// their one advertisement capability each. Older backends ignore unknown strings.
var archCapabilities = map[string]string{
	"amd64": "jobs.arch.amd64.v1",
	"arm64": "jobs.arch.arm64.v1",
}

// ArchCapability returns the architecture capability for arch, or an empty
// string for unsupported architectures.
func ArchCapability(arch string) string { return archCapabilities[arch] }

// JobCapacity is the optional pool capacity block of one clean idle sync. The API
// never stores or echoes it and it grants nothing by itself.
type JobCapacity struct {
	Arch           string           `json:"arch"`
	CPUMillis      uint64           `json:"cpu_millis"`
	MemoryBytes    uint64           `json:"memory_bytes"`
	TimeoutSeconds uint64           `json:"timeout_seconds"`
	GPUs           []JobCapacityGPU `json:"gpus"`
}

// JobCapacityGPU is one eligible card; free VRAM is null for Intel shared devices.
type JobCapacityGPU struct {
	UUID          string  `json:"uuid"`
	Vendor        string  `json:"vendor"`
	FreeVRAMBytes *uint64 `json:"free_vram_bytes"`
}

// JobsRequest is independent from the metrics POST and its 204 response.
type JobsRequest struct {
	Capacity         *JobCapacity  `json:"capacity,omitempty"`
	Telemetry        *JobTelemetry `json:"telemetry,omitempty"`
	Version          int           `json:"version"`
	WorkerGeneration string        `json:"worker_generation"`
	AgentVersion     string        `json:"agent_version"`
	Capabilities     []string      `json:"capabilities"`
	ExecuteAllowed   bool          `json:"execute_allowed"`
	PreflightOK      bool          `json:"preflight_ok"`
	Report           *JobReport    `json:"report,omitempty"`
}

// JobAssignment is transport data; the worker validates the executable spec locally.
type JobAssignment struct {
	Slot                 *int            `json:"slot,omitempty"`
	JobID                string          `json:"job_id"`
	AttemptID            string          `json:"attempt_id"`
	WorkerGeneration     string          `json:"worker_generation"`
	Spec                 json.RawMessage `json:"spec"`
	SpecHash             string          `json:"spec_hash"`
	AssignmentToken      string          `json:"assignment_token"`
	State                string          `json:"state"`
	AcknowledgedSeq      uint64          `json:"acknowledged_seq"`
	PrepareDeadlineAt    time.Time       `json:"prepare_deadline_at"`
	DeadlineAt           *time.Time      `json:"deadline_at"`
	CancelRequested      bool            `json:"cancel_requested"`
	StopReason           *string         `json:"stop_reason"`
	StartPermitExpiresAt *time.Time      `json:"start_permit_expires_at"`
}

// JobACK acknowledges a persisted event, not successful execution.
type JobACK struct {
	AttemptID string `json:"attempt_id"`
	Seq       uint64 `json:"seq"`
}

// JobsResponse contains at most one assignment, on the same backend origin.
type JobsResponse struct {
	TelemetryEnabled  bool                `json:"telemetry_enabled,omitempty"`
	CapacityRequested bool                `json:"capacity_requested,omitempty"`
	ReadRequests      []ResultReadRequest `json:"read_requests,omitempty"`
	Version           int                 `json:"version"`
	WorkerGeneration  string              `json:"worker_generation"`
	Enabled           bool                `json:"enabled"`
	ACK               *JobACK             `json:"ack"`
	Assignment        *JobAssignment      `json:"assignment"`
}

// ParallelGPUCapability advertises local opt-in for parallel GPU slots.
const ParallelGPUCapability = "jobs.parallel_gpu.v1"

// JobsRequestV2 is the separate parallel-GPU sync. It reuses v1 fields
// and protections, but carries slot identity in every request/response.
type JobsRequestV2 struct {
	Capacity            *JobCapacity  `json:"capacity,omitempty"`
	Telemetry           *JobTelemetry `json:"telemetry,omitempty"`
	Version             int           `json:"version"`
	WorkerGeneration    string        `json:"worker_generation"`
	AgentVersion        string        `json:"agent_version"`
	Capabilities        []string      `json:"capabilities"`
	ExecuteAllowed      bool          `json:"execute_allowed"`
	PreflightOK         bool          `json:"preflight_ok"`
	Slot                int           `json:"slot"`
	SlotCount           int           `json:"slot_count"`
	SlotReady           *bool         `json:"slot_ready"`
	AccountedAttemptIDs []string      `json:"accounted_attempt_ids"`
	Report              *JobReport    `json:"report,omitempty"`
}

// JobsResponseV2 mirrors JobsRequestV2 slot fields. At most one report,
// ACK, or assignment is returned, only for the requested slot.
type JobsResponseV2 struct {
	TelemetryEnabled  bool                `json:"telemetry_enabled,omitempty"`
	CapacityRequested bool                `json:"capacity_requested,omitempty"`
	ReadRequests      []ResultReadRequest `json:"read_requests,omitempty"`
	Version           int                 `json:"version"`
	WorkerGeneration  string              `json:"worker_generation"`
	Enabled           bool                `json:"enabled"`
	Slot              int                 `json:"slot"`
	SlotCount         int                 `json:"slot_count"`
	SlotReady         *bool               `json:"slot_ready"`
	ACK               *JobACK             `json:"ack"`
	Assignment        *JobAssignment      `json:"assignment"`
}

func ValidSlotRange(slot, slotCount int) bool {
	return slotCount >= 1 && slotCount <= 16 && slot >= 0 && slot < slotCount
}

// ValidAccountedAttemptIDs requires a present, unique, bounded UUID list.
func ValidAccountedAttemptIDs(ids []string) bool {
	if ids == nil || len(ids) > 16 {
		return false
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if !ValidJobIdentity(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// JobsError contains only a status, never a URL, response body or secret.
type JobsError struct {
	Status int
	Code   string
}

func (e *JobsError) Error() string { return fmt.Sprintf("worker sync failed (HTTP %d)", e.Status) }

// Permanent means retry cannot safely adopt another identity or revoked permission.
func (e *JobsError) Permanent() bool {
	if e.Status == 409 && e.Code == "WORKER_BUSY" {
		return false
	}
	return e.Status >= 300 && e.Status < 500 && e.Status != 408 && e.Status != 429
}

var jobUUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
var jobHash = regexp.MustCompile(`^[a-f0-9]{64}$`)
var jobToken = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

// ValidJobIdentity checks the bounded identifiers used in journal filenames and bindings.
func ValidJobIdentity(id string) bool { return jobUUID.MatchString(id) }

// SyncJobs reuses the verified HTTPS transport without proxy/redirect fallback.
func (c *Client) SyncJobs(ctx context.Context, request JobsRequest) (JobsResponse, error) {
	endpoint, err := c.jobsEndpoint("sync")
	if err != nil {
		return JobsResponse{}, err
	}
	body, err := json.Marshal(request)
	if err != nil || len(body) > 16384 {
		return JobsResponse{}, fmt.Errorf("worker request exceeds its bound")
	}
	req, err := c.newRequest(ctx, endpoint, bytes.NewReader(body), "application/json")
	if err != nil {
		return JobsResponse{}, fmt.Errorf("invalid worker request")
	}
	response, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return JobsResponse{}, ctx.Err()
		}
		return JobsResponse{}, &JobsError{}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		var body struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		data, _ := io.ReadAll(io.LimitReader(response.Body, 1025))
		code := ""
		if len(data) <= 1024 && json.Unmarshal(data, &body) == nil && body.Error.Code == "WORKER_BUSY" {
			code = "WORKER_BUSY"
		}
		return JobsResponse{}, &JobsError{Status: response.StatusCode, Code: code}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 32769))
	if err != nil {
		if ctx.Err() != nil {
			return JobsResponse{}, ctx.Err()
		}
		return JobsResponse{}, &JobsError{}
	}
	if len(data) > 32768 {
		return JobsResponse{}, fmt.Errorf("invalid worker response size")
	}
	var result JobsResponse
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&result) != nil || d.Decode(new(any)) != io.EOF || result.Version != 1 || result.WorkerGeneration != request.WorkerGeneration || len(result.ReadRequests) > 2 {
		return JobsResponse{}, fmt.Errorf("invalid worker response")
	}
	if result.ACK != nil && (!ValidJobIdentity(result.ACK.AttemptID) || result.ACK.Seq == 0 || result.ACK.Seq > 9007199254740991) {
		return JobsResponse{}, fmt.Errorf("invalid worker ACK")
	}
	if result.Assignment != nil && !ValidJobAssignment(result.Assignment, request.WorkerGeneration) {
		return JobsResponse{}, fmt.Errorf("invalid worker assignment")
	}

	return result, nil
}

// validJobReport checks the bounded identifiers and sequence of a report
// before it is encoded. It mirrors the ACK/assignment bounds used on
// responses, so an invalid report never reaches the transport.
func validJobReport(report *JobReport) bool {
	return report != nil && ValidJobIdentity(report.AttemptID) && jobHash.MatchString(report.SpecHash) && jobToken.MatchString(report.AssignmentToken) && report.Event.Seq >= 1 && report.Event.Seq <= 9007199254740991
}

// SyncJobsV2 reuses the verified HTTPS transport for sync-v2 only.
// It never retries, and a report request carries no capacity and
// must not receive a new assignment.
func (c *Client) SyncJobsV2(ctx context.Context, request JobsRequestV2) (JobsResponseV2, error) {
	if request.Version != 2 || !ValidJobIdentity(request.WorkerGeneration) || !ValidSlotRange(request.Slot, request.SlotCount) || request.SlotReady == nil || !ValidAccountedAttemptIDs(request.AccountedAttemptIDs) || (request.Report != nil && request.Capacity != nil) || (request.Report != nil && !validJobReport(request.Report)) {
		return JobsResponseV2{}, fmt.Errorf("invalid worker v2 request")
	}
	endpoint, err := c.jobsEndpoint("sync-v2")
	if err != nil {
		return JobsResponseV2{}, err
	}
	body, err := json.Marshal(request)
	if err != nil || len(body) > 16384 {
		return JobsResponseV2{}, fmt.Errorf("worker request exceeds its bound")
	}
	req, err := c.newRequest(ctx, endpoint, bytes.NewReader(body), "application/json")
	if err != nil {
		return JobsResponseV2{}, fmt.Errorf("invalid worker request")
	}
	response, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return JobsResponseV2{}, ctx.Err()
		}
		return JobsResponseV2{}, &JobsError{}
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		var body struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		data, _ := io.ReadAll(io.LimitReader(response.Body, 1025))
		code := ""
		if len(data) <= 1024 && json.Unmarshal(data, &body) == nil && body.Error.Code == "WORKER_BUSY" {
			code = "WORKER_BUSY"
		}
		return JobsResponseV2{}, &JobsError{Status: response.StatusCode, Code: code}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 32769))
	if err != nil {
		if ctx.Err() != nil {
			return JobsResponseV2{}, ctx.Err()
		}
		return JobsResponseV2{}, &JobsError{}
	}
	if len(data) > 32768 {
		return JobsResponseV2{}, fmt.Errorf("invalid worker response size")
	}
	var result JobsResponseV2
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&result) != nil || d.Decode(new(any)) != io.EOF || result.Version != 2 || result.WorkerGeneration != request.WorkerGeneration || result.Slot != request.Slot || result.SlotCount != request.SlotCount || len(result.ReadRequests) > 2 || (request.Report != nil && result.ACK != nil && (result.ACK.AttemptID != request.Report.AttemptID || result.ACK.Seq != request.Report.Event.Seq)) {
		return JobsResponseV2{}, fmt.Errorf("invalid worker v2 response")
	}
	if result.ACK != nil && (!ValidJobIdentity(result.ACK.AttemptID) || result.ACK.Seq == 0 || result.ACK.Seq > 9007199254740991) {
		return JobsResponseV2{}, fmt.Errorf("invalid worker ACK")
	}
	if a := result.Assignment; a != nil {
		if a.Slot == nil || *a.Slot != request.Slot || !ValidJobAssignment(a, request.WorkerGeneration) {
			return JobsResponseV2{}, fmt.Errorf("invalid worker assignment")
		}
		// Reports can carry updated control for the same attempt, never new work.
		if request.Report != nil && (result.ACK == nil || a.AttemptID != request.Report.AttemptID || a.SpecHash != request.Report.SpecHash || a.AssignmentToken != request.Report.AssignmentToken) {
			return JobsResponseV2{}, fmt.Errorf("unexpected assignment with report")
		}
	}
	return result, nil
}

// ValidJobAssignment checks transport data before it can become a journal record or filename.
func ValidJobAssignment(a *JobAssignment, generation string) bool {
	if a == nil {
		return false
	}
	var spec map[string]json.RawMessage
	return ValidJobIdentity(a.JobID) && ValidJobIdentity(a.AttemptID) && a.WorkerGeneration == generation && jobHash.MatchString(a.SpecHash) && jobToken.MatchString(a.AssignmentToken) && len(a.Spec) <= 16384 && json.Unmarshal(a.Spec, &spec) == nil && spec != nil && !a.PrepareDeadlineAt.IsZero() && a.AcknowledgedSeq <= 9007199254740991
}

// TelemetryCapability negotiates optional, non-durable per-attempt samples.
const TelemetryCapability = "jobs.telemetry.v1"
const AMDExecutionCapability = "jobs.gpu.amd.v1"

type JobTelemetry struct {
	AttemptID        string    `json:"attempt_id"`
	SpecHash         string    `json:"spec_hash"`
	AssignmentToken  string    `json:"assignment_token"`
	ContainerID      string    `json:"container_id"`
	CollectedAt      time.Time `json:"collected_at"`
	CPUUsageCores    *float64  `json:"cpu_usage_cores"`
	MemoryUsedBytes  *uint64   `json:"memory_used_bytes"`
	MemoryLimitBytes *uint64   `json:"memory_limit_bytes"`
}

const IntelExecutionCapability = "jobs.gpu.intel.shared.v1"
