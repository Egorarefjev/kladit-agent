package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/metrics"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

var imageID = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var containerID = regexp.MustCompile(`^[a-f0-9]{64}$`)

type execution struct {
	Intel           *intelBinding    `json:"intel,omitempty"`
	AMD             *amdBinding      `json:"amd,omitempty"`
	Secrets         []secretBinding  `json:"secrets,omitempty"`
	Input           *localResource   `json:"input,omitempty"`
	Completion      *completion      `json:"completion,omitempty"`
	DesiredStop     string           `json:"desired_stop,omitempty"`
	StopReason      string           `json:"stop_reason,omitempty"`
	StopRequestedAt string           `json:"stop_requested_at,omitempty"`
	TermSentAt      string           `json:"term_sent_at,omitempty"`
	TermAccepted    bool             `json:"term_accepted,omitempty"`
	Exit            *exitObservation `json:"exit,omitempty"`
	Phase           string           `json:"phase"`
	TimeoutSeconds  uint64           `json:"timeout_seconds,omitempty"`
	UnknownReason   string           `json:"unknown_reason,omitempty"`
	ContainerID     string           `json:"container_id,omitempty"`
	ImageID         string           `json:"image_id,omitempty"`
	StartedAt       string           `json:"started_at,omitempty"`
	Deadline        string           `json:"deadline,omitempty"`
}

func containerName(r *record) string { return "kladit-" + r.Assignment.AttemptID }
func containerLabels(r *record) map[string]string {
	return map[string]string{"kladit.attempt": r.Assignment.AttemptID, "kladit.job": r.Assignment.JobID, "kladit.spec": r.Assignment.SpecHash, "kladit.generation": r.Assignment.WorkerGeneration}
}
func ownsContainer(r *record, c *containerInfo) bool {
	if !containerID.MatchString(c.ID) || c.Image != r.Runtime.ImageID || (r.Runtime.ContainerID != "" && r.Runtime.ContainerID != c.ID) {
		return false
	}
	for k, v := range containerLabels(r) {
		if c.Config.Labels[k] != v {
			return false
		}
	}
	return true
}

func (j *journal) emitRecord(r *record, state, reason string, c *containerInfo) error {
	event := connection.JobEvent{Seq: r.Report.Event.Seq + 1, State: state, Reason: reason}
	if r.Runtime != nil && r.Runtime.StartedAt != "" {
		event.ContainerID = r.Runtime.ContainerID
		event.StartedAt = r.Runtime.StartedAt
	}
	if c != nil && state == "finalizing" {
		event.ExitCode = &c.State.ExitCode
		event.OOMKilled = &c.State.OOMKilled
	}
	if terminalState(state) {
		event.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
		if r.Runtime != nil && r.Runtime.Completion != nil {
			event.FinishedAt = r.Runtime.Completion.FinishedAt
			result := r.Runtime.Completion.Result
			event.Result = &result
		}
	}
	r.Report.Event = event
	r.Acked = false
	return j.save()
}

// tickRecord reconciles local evidence first for one specific record.
// An unacknowledged report is replayed exactly. start_intent is a one-way
// barrier: neither created nor absent containers cross it twice. A nil
// pulls coordinator disables background image pulls; a cache miss then
// stays preparing.
func (j *journal) tickRecord(r *record, ctx context.Context, d *dockerClient, options Options, control *connection.JobAssignment, enabled bool, pulls *imagePulls) error {
	if r == nil || r.Runtime == nil || terminalState(r.Report.Event.State) {
		return nil
	}
	if j.draining() {
		if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
			return err
		}
	}
	if advanced, err := j.advanceExitRecord(r); advanced || err != nil {
		return err
	}
	relative := filepath.Join("jobs", r.Assignment.JobID, r.Assignment.AttemptID, "output")
	output := filepath.Join(options.StatePath, relative)
	run := r.Runtime
	if run.Phase == "exited" {
		return nil
	}
	p, policyErr := policy.LoadWorker(options.PolicyPath)
	if policyErr != nil || !p.ExecuteAllowed() {
		if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
			return err
		}
	}
	if run.Input != nil && !inputPolicyAllowed(*run.Input, p) {
		if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
			return err
		}
	}
	for _, secret := range run.Secrets {
		if p.Secrets[secret.ID] != secret.Source {
			if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
				return err
			}
		}
	}
	if run.Intel != nil && (!intelAllowed(p, run.Intel.ID) || !run.Intel.current(ctx)) {
		if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
			return err
		}
	}
	if run.AMD != nil && !run.AMD.current() {
		if err := j.noteStopRecord(r, "EXECUTION_DISABLED"); err != nil {
			return err
		}
	}
	c, err := d.inspect(ctx, containerName(r))
	if err == nil && !ownsContainer(r, c) {
		return j.markUnknownRecord(r, "CONTAINER_IDENTITY_MISMATCH")
	}
	missing := false
	if e, ok := err.(*dockerError); ok && e.status == 404 {
		missing = true
	} else if err != nil {
		return nil
	}
	if err := j.enforceRecord(r, ctx, d, c, policyErr == nil && p.ExecuteAllowed()); err != nil {
		return err
	}
	if advanced, err := j.advanceExitRecord(r); advanced || err != nil {
		return err
	}
	if run.Phase == "unknown" {
		if r.Acked && r.Report.Event.State != "unknown" {
			return j.emitRecord(r, "unknown", run.UnknownReason, nil)
		}
		return nil
	}
	if !missing {
		var spec jobSpec
		if json.Unmarshal(r.Assignment.Spec, &spec) != nil || len(spec.Argv) == 0 || !matchesProfile(c, buildContainer(r, spec, output)) {
			return j.markUnknownRecord(r, "CONTAINER_PROFILE_MISMATCH")
		}
		if run.Phase == "preparing" && c.State.Status != "created" {
			return j.markUnknownRecord(r, "UNEXPECTED_CONTAINER_START")
		}
	}
	if run.Phase != "preparing" {
		if missing || c.State.Status == "created" {
			return j.markUnknownRecord(r, "START_OUTCOME_UNKNOWN")
		}
		if c.State.Status != "running" && c.State.Status != "exited" {
			return j.markUnknownRecord(r, "CONTAINER_STATE_UNKNOWN")
		}
		started, parseErr := time.Parse(time.RFC3339Nano, c.State.StartedAt)
		if parseErr != nil || started.IsZero() {
			return j.markUnknownRecord(r, "START_OUTCOME_UNKNOWN")
		}
		if run.StartedAt != "" && run.StartedAt != c.State.StartedAt {
			return j.markUnknownRecord(r, "CONTAINER_START_CHANGED")
		}
		if run.ContainerID == "" {
			run.ContainerID = c.ID
		}
		if !r.Acked {
			return nil
		}
		if run.StartedAt == "" {
			run.StartedAt = c.State.StartedAt
			run.Deadline = started.Add(time.Duration(run.TimeoutSeconds) * time.Second).UTC().Format(time.RFC3339Nano)
			run.Phase = "running"
			return j.emitRecord(r, "running", "", nil)
		}
		return nil
	}
	if !r.Acked || run.StopReason != "" || run.DesiredStop != "" {
		return nil
	}
	if control == nil || control.State != "preparing" || control.AcknowledgedSeq != r.Report.Event.Seq || !sameAssignment(r.Assignment, *control) || !enabled || control.CancelRequested || control.StopReason != nil || control.StartPermitExpiresAt == nil || time.Now().After(*control.StartPermitExpiresAt) || time.Now().After(control.PrepareDeadlineAt) {
		return nil
	}
	if policyErr != nil || !p.ExecuteAllowed() {
		return nil
	}
	spec, err := parseSpec(r.Assignment, p)
	if err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	if gpuReservedByOther(j, r, spec) {
		return j.emitRecord(r, "failed", "GPU_NOT_ALLOWED", nil)
	}
	if err = j.selectIntelRecord(r, ctx, spec); err != nil {
		return j.emitRecord(r, "failed", "GPU_STATE_UNKNOWN", nil)
	}
	if err = j.selectAMDRecord(r, ctx, spec); err != nil {
		return j.emitRecord(r, "failed", "GPU_STATE_UNKNOWN", nil)
	}
	if err = j.selectInputRecord(r, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	if err = j.selectSecretsRecord(r, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	run.TimeoutSeconds = spec.TimeoutSeconds
	if err = j.jobPreflightRecord(r, ctx, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	if missing {
		key := pullKey{attemptID: r.Assignment.AttemptID, generation: r.Assignment.WorkerGeneration, digest: spec.Image}
		image, err := pulls.prepareImage(ctx, d, key, r.Assignment.PrepareDeadlineAt)
		if err != nil {
			if errors.Is(err, errImageProfile) || errors.Is(err, errImageUnavailable) {
				return j.emitRecord(r, "failed", err.Error(), nil)
			}
			return nil
		}
		run.ImageID = image.ID
		if err = j.root.MkdirAll(relative, 0700); err != nil {
			return j.emitRecord(r, "failed", "OUTPUT_UNAVAILABLE", nil)
		}
		if err = privateOutput(j.root, relative); err != nil {
			return j.emitRecord(r, "failed", "OUTPUT_UNAVAILABLE", nil)
		}
		if err = j.save(); err != nil {
			return err
		}
		config := buildContainer(r, spec, output)
		if time.Now().After(*control.StartPermitExpiresAt) || time.Now().After(control.PrepareDeadlineAt) {
			return nil
		}
		var created struct {
			ID string `json:"Id"`
		}
		if err = d.request(ctx, http.MethodPost, "/containers/create?name="+containerName(r), config, &created); err != nil {
			if rejected, ok := err.(*dockerError); ok && rejected.status == 400 {
				return j.emitRecord(r, "failed", "CONTAINER_PROFILE_REJECTED", nil)
			}
			return nil
		}
		if !containerID.MatchString(created.ID) {
			return j.markUnknownRecord(r, "CONTAINER_IDENTITY_MISMATCH")
		}
		run.ContainerID = created.ID
		if err = j.save(); err != nil {
			return err
		}
		c, err = d.inspect(ctx, containerName(r))
		if err != nil {
			return nil
		}
		if !ownsContainer(r, c) {
			return j.markUnknownRecord(r, "CONTAINER_IDENTITY_MISMATCH")
		}
	}
	if !matchesProfile(c, buildContainer(r, spec, output)) {
		return j.markUnknownRecord(r, "CONTAINER_PROFILE_MISMATCH")
	}
	if c.State.Status != "created" {
		return j.markUnknownRecord(r, "UNEXPECTED_CONTAINER_START")
	}
	// Refresh permission/preflight after pulling; never spend an expired start permit.
	p, err = policy.LoadWorker(options.PolicyPath)
	if err != nil || !p.ExecuteAllowed() || time.Now().After(*control.StartPermitExpiresAt) {
		return nil
	}
	if _, err = parseSpec(r.Assignment, p); err != nil {
		return nil
	}
	if err = j.selectIntelRecord(r, ctx, spec); err != nil {
		return j.emitRecord(r, "failed", "GPU_STATE_UNKNOWN", nil)
	}
	if err = j.selectAMDRecord(r, ctx, spec); err != nil {
		return j.emitRecord(r, "failed", "GPU_STATE_UNKNOWN", nil)
	}
	if err = j.selectInputRecord(r, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	if err = j.selectSecretsRecord(r, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	if err = j.jobPreflightRecord(r, ctx, options, p, spec); err != nil {
		return j.emitRecord(r, "failed", err.Error(), nil)
	}
	// Re-check the GPU reservation immediately before start, excluding
	// this record's own reserve exactly once, as before create.
	if gpuReservedByOther(j, r, spec) {
		return j.emitRecord(r, "failed", "GPU_NOT_ALLOWED", nil)
	}
	if time.Now().After(*control.StartPermitExpiresAt) || time.Now().After(control.PrepareDeadlineAt) {
		return nil
	}
	run.ContainerID = c.ID
	run.Phase = "start_intent"
	run.Deadline = time.Now().Add(time.Duration(spec.TimeoutSeconds) * time.Second).UTC().Format(time.RFC3339Nano)
	if err = j.save(); err != nil {
		return err
	}
	// No retry, including ambiguous transport failure. Next tick can only inspect.
	startCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_ = d.request(startCtx, http.MethodPost, "/containers/"+run.ContainerID+"/start", nil, nil)
	return nil
}

// gpuReservedByOther reports whether another active record already
// reserves the same physical GPU. One launch occupies one card. The
// record itself is excluded exactly once, by attempt identity, so its
// own reserve never blocks itself. A valid non-GPU other record does
// not reserve a GPU; an unparseable other spec fails closed because
// its GPU reservation cannot be proved absent.
func gpuReservedByOther(j *journal, r *record, spec jobSpec) bool {
	if spec.GPUUUID == nil {
		return false
	}
	for _, other := range j.allRecords() {
		if other.Assignment.AttemptID == r.Assignment.AttemptID {
			continue
		}
		var otherSpec jobSpec
		if json.Unmarshal(other.Assignment.Spec, &otherSpec) != nil {
			return true
		}
		if otherSpec.GPUUUID != nil && *otherSpec.GPUUUID == *spec.GPUUUID {
			return true
		}
	}
	return false
}

func (j *journal) markUnknownRecord(r *record, reason string) error {
	if r == nil || r.Runtime == nil {
		return fmt.Errorf("unknown worker state; reconciliation required")
	}
	r.Runtime.Phase = "unknown"
	r.Runtime.UnknownReason = reason
	if !r.Acked {
		return j.save()
	}
	return j.emitRecord(r, "unknown", reason, nil)
}
func privateOutput(root *os.Root, path string) error {
	// Every component was created below the anchored private worker directory.
	for current := path; current != "."; current = filepath.Dir(current) {
		info, err := root.Lstat(current)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unsafe output")
		}
	}
	return nil
}

// Capacity sent to the server is only a snapshot. Recheck the combined
// reservations against current local policy before both create and start.
func (j *journal) withinParallelLimits(p policy.Worker) bool {
	if !j.hasNonZeroSlot() {
		return true
	}
	reserved := reservedAttempts(j, p)
	if len(reserved) > effectiveParallelSlots(p) {
		return false
	}
	_, _, ok := remainingBudget(p, reserved)
	return ok
}

func (j *journal) jobPreflightRecord(r *record, ctx context.Context, options Options, p policy.Worker, s jobSpec) error {
	if !j.withinParallelLimits(p) {
		return fmt.Errorf("JOB_LIMITS_DENIED")
	}
	if err := preflight(ctx, p, options.StatePath, options.DockerSocket); err != nil {
		return err
	}
	_, available, err := metrics.ReadMemory()
	if err != nil || available < s.MemoryBytes {
		return fmt.Errorf("MEMORY_UNAVAILABLE")
	}
	if err := gpuPreflight(ctx, s, p); err != nil {
		return err
	}
	// The container profile uses the journaled node. A fresh query for the same
	// PCI ID is insufficient if DRM renumbered between selection and preflight.
	if r != nil && r.Runtime != nil && r.Runtime.Intel != nil && !r.Runtime.Intel.current(ctx) {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return nil
}
