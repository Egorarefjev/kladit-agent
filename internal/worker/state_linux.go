package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

type record struct {
	Logs       *logState                `json:"logs,omitempty"`
	Assignment connection.JobAssignment `json:"assignment"`
	Report     connection.JobReport     `json:"report"`
	Acked      bool                     `json:"acked,omitempty"`
	Runtime    *execution               `json:"runtime,omitempty"`
}

type journalState struct {
	SyncV2     bool            `json:"sync_v2,omitempty"`
	Drain      string          `json:"drain,omitempty"`
	Version    int             `json:"version"`
	Generation string          `json:"generation"`
	Current    *record         `json:"current,omitempty"`
	Slots      map[int]*record `json:"slots,omitempty"`
	SlotCount  int             `json:"slot_count,omitempty"`
}

// slotRecord returns the record for a slot. Slot 0 is stored in Current
// for backward compatibility with existing state files.
func (j *journal) slotRecord(slot int) *record {
	if slot == 0 {
		return j.state.Current
	}
	return j.state.Slots[slot]
}

// journalVersion reports the durable format: 2 only while a non-zero
// slot is active. Slot 0 remains Current, so an exclusive v1 state
// stays version 1 and can be finished by the old protocol.
func (j *journal) journalVersion() int {
	if len(j.state.Slots) > 0 {
		return 2
	}
	return 1
}

func (j *journal) setSlotRecord(slot int, r *record) {
	if slot == 0 {
		j.state.Current = r
		return
	}
	if j.state.Slots == nil {
		j.state.Slots = map[int]*record{}
	}
	if r == nil {
		delete(j.state.Slots, slot)
		return
	}
	j.state.Slots[slot] = r
}

func (j *journal) slotCount() int {
	if j.state.SlotCount >= 1 && j.state.SlotCount <= 16 {
		return j.state.SlotCount
	}
	return 1
}

// allRecords returns active records in slot order (0 first).
func (j *journal) allRecords() []*record {
	var out []*record
	if j.state.Current != nil {
		out = append(out, j.state.Current)
	}
	slots := make([]int, 0, len(j.state.Slots))
	for slot := range j.state.Slots {
		slots = append(slots, slot)
	}
	for i := 0; i < len(slots); i++ {
		for k := i + 1; k < len(slots); k++ {
			if slots[k] < slots[i] {
				slots[i], slots[k] = slots[k], slots[i]
			}
		}
	}
	for _, slot := range slots {
		if r := j.state.Slots[slot]; r != nil {
			out = append(out, r)
		}
	}
	return out
}

func (j *journal) anyActive() bool { return len(j.allRecords()) > 0 }

// hasNonZeroSlot reports an occupied slot other than Current (slot 0).
// Such slots must be served through sync-v2, not the exclusive v1 path.
func (j *journal) hasNonZeroSlot() bool {
	for _, r := range j.state.Slots {
		if r != nil {
			return true
		}
	}
	return false
}

// recordByAttempt finds an active record by attempt ID.
func (j *journal) recordByAttempt(id string) *record {
	for _, r := range j.allRecords() {
		if r.Assignment.AttemptID == id {
			return r
		}
	}
	return nil
}

// The API refuses a downgrade after a successful v2 handshake. A live
// v1 assignment must finish on v1 before we can upgrade this generation.
func (j *journal) useSyncV2(parallel bool) bool {
	if j.state.SyncV2 || j.hasNonZeroSlot() {
		return true
	}
	if j.anyActive() {
		return j.slotCount() > 1
	}
	return parallel
}

// setSlotCount may only change when every slot is free.
func (j *journal) setSlotCount(n int) error {
	if n < 1 || n > 16 || j.anyActive() {
		return fmt.Errorf("slot count may change only when all slots are free")
	}
	if j.state.SlotCount == n {
		return nil
	}
	j.state.SlotCount = n
	return j.save()
}

func (j *journal) accept(response connection.JobsResponse) error {
	if response.ACK != nil {
		r := j.state.Current
		if r == nil || response.ACK.AttemptID != r.Report.AttemptID || response.ACK.Seq != r.Report.Event.Seq {
			return fmt.Errorf("unexpected worker ACK; reconciliation required")
		}
		if terminalState(r.Report.Event.State) {
			if err := j.write(".done-"+r.Assignment.AttemptID+".json", r); err != nil {
				return err
			}
			j.queueLogs(r.Assignment.AttemptID)
			j.state.Current = nil
		} else {
			r.Acked = true
		}
		if err := j.save(); err != nil {
			return err
		}
	}
	a := response.Assignment
	if a == nil {
		return nil
	}
	// A new v1 assignment would be exclusive to the whole server; never
	// accept one while a non-zero slot is occupied. Current replay
	// below remains allowed.
	if j.hasNonZeroSlot() && j.state.Current == nil {
		return fmt.Errorf("assignment while other slots are active; reconciliation required")
	}
	if !connection.ValidJobAssignment(a, j.state.Generation) {
		return fmt.Errorf("invalid assignment; reconciliation required")
	}
	if r := j.state.Current; r != nil {
		if !sameAssignment(r.Assignment, *a) {
			return fmt.Errorf("assignment changed before ACK; reconciliation required")
		}
		return nil
	}
	var r record
	err := j.read(".done-"+a.AttemptID+".json", &r)
	if err == nil {
		if !validRecord(&r, j.state.Generation) || !sameAssignment(r.Assignment, *a) {
			return fmt.Errorf("completed assignment changed; reconciliation required")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("invalid assignment history; reconciliation required")
	}

	if err != nil {
		if err := j.checkHistoryBound(); err != nil {
			return err
		}
		if a.State != "assigned" || a.AcknowledgedSeq != 0 {
			return fmt.Errorf("unknown assignment; reconciliation required")
		}
		r = record{
			Assignment: *a,
			Runtime:    &execution{Phase: "preparing"},
			Report: connection.JobReport{
				AttemptID:       a.AttemptID,
				SpecHash:        a.SpecHash,
				AssignmentToken: a.AssignmentToken,
				Event: connection.JobEvent{
					Seq:   1,
					State: "preparing",
				},
			},
		}
	}
	j.state.Current = &r
	return j.save() // Persist the report before any subsequent sync can acknowledge receipt.
}

// acceptSlot handles one v2 response for a specific slot. A lost
// response replay returns the already persisted record; a changed
// assignment for the same slot or attempt is rejected.
// isStaleACK reports whether an ACK refers to an already completed
// attempt whose terminal ACK freed its slot. Such a late ACK must be
// dropped without stopping the attempt now occupying the slot.
func (j *journal) isStaleACK(ack *connection.JobACK) bool {
	if ack == nil || !connection.ValidJobIdentity(ack.AttemptID) || ack.Seq == 0 || ack.Seq > 9007199254740991 {
		return false
	}
	for _, other := range j.allRecords() {
		if other.Assignment.AttemptID == ack.AttemptID {
			return false
		}
	}
	var r record
	if err := j.read(".done-"+ack.AttemptID+".json", &r); err != nil {
		return false
	}
	return validRecord(&r, j.state.Generation) && terminalState(r.Report.Event.State) &&
		r.Report.AttemptID == ack.AttemptID && r.Report.Event.Seq == ack.Seq
}

func (j *journal) acceptSlot(slot int, response connection.JobsResponseV2) error {
	if !connection.ValidSlotRange(slot, j.slotCount()) || response.Slot != slot || response.SlotCount != j.slotCount() {
		return fmt.Errorf("invalid slot response; reconciliation required")
	}
	if response.ACK != nil {
		r := j.slotRecord(slot)
		if r == nil || response.ACK.AttemptID != r.Report.AttemptID || response.ACK.Seq != r.Report.Event.Seq {
			if !j.isStaleACK(response.ACK) {
				return fmt.Errorf("unexpected worker ACK; reconciliation required")
			}
			// Late ACK for a freed slot: drop it and handle any
			// new assignment below without touching other slots.
		} else {
			if terminalState(r.Report.Event.State) {
				if err := j.write(".done-"+r.Assignment.AttemptID+".json", r); err != nil {
					return err
				}
				j.queueLogs(r.Assignment.AttemptID)
				j.setSlotRecord(slot, nil)
			} else {
				r.Acked = true
			}
			if err := j.save(); err != nil {
				return err
			}
		}
	}
	a := response.Assignment
	if a == nil {
		return nil
	}
	if !connection.ValidJobAssignment(a, j.state.Generation) {
		return fmt.Errorf("invalid assignment; reconciliation required")
	}
	// No attempt may live in two slots, and no GPU may be used twice.
	for _, other := range j.allRecords() {
		if other.Assignment.AttemptID == a.AttemptID {
			if other != j.slotRecord(slot) {
				return fmt.Errorf("attempt already active in another slot; reconciliation required")
			}
			if !sameAssignment(other.Assignment, *a) {
				return fmt.Errorf("assignment changed before ACK; reconciliation required")
			}
			return nil
		}
	}
	// A replay of a terminally completed attempt is a no-op even
	// when this slot has since been reoccupied by another attempt.
	// Check it before the occupant and GPU-reservation checks, as
	// for stale ACKs, so a lost response cannot stop the new occupant.
	var done record
	if err := j.read(".done-"+a.AttemptID+".json", &done); err == nil &&
		validRecord(&done, j.state.Generation) && sameAssignment(done.Assignment, *a) &&
		terminalState(done.Report.Event.State) {
		return nil
	}
	if r := j.slotRecord(slot); r != nil {
		if !sameAssignment(r.Assignment, *a) {
			return fmt.Errorf("assignment changed before ACK; reconciliation required")
		}
		return nil
	}
	var spec jobSpec
	if json.Unmarshal(a.Spec, &spec) != nil || spec.GPUUUID == nil {
		// Non-GPU assignments are still exclusive to the whole server
		// when parallel mode is active; the server must not send them
		// via sync-v2 for a free slot. Reject to stay fail-closed.
		if spec.GPUUUID == nil && json.Unmarshal(a.Spec, &spec) == nil {
			return fmt.Errorf("non-GPU assignment via sync-v2; reconciliation required")
		}
		return fmt.Errorf("invalid assignment spec; reconciliation required")
	}
	if gpuReservedByOther(j, &record{Assignment: *a}, spec) {
		return fmt.Errorf("GPU already reserved in another slot; reconciliation required")
	}
	var r record
	err := j.read(".done-"+a.AttemptID+".json", &r)
	if err == nil {
		if !validRecord(&r, j.state.Generation) || !sameAssignment(r.Assignment, *a) {
			return fmt.Errorf("completed assignment changed; reconciliation required")
		}
		if terminalState(r.Report.Event.State) {
			// Terminal ACK already freed this slot; a replay must
			// not reactivate the completed attempt.
			return nil
		}
		if j.wouldExceedJournalLimit(j.candidateStateWith(slot, &r)) {
			return fmt.Errorf("worker journal exceeds its bound; reconciliation required")
		}
		j.setSlotRecord(slot, &r)
		return j.save()
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("invalid assignment history; reconciliation required")
	}
	if err := j.checkHistoryBound(); err != nil {
		return err
	}
	if a.State != "assigned" || a.AcknowledgedSeq != 0 {
		return fmt.Errorf("unknown assignment; reconciliation required")
	}
	r = record{
		Assignment: *a,
		Runtime:    &execution{Phase: "preparing"},
		Report: connection.JobReport{
			AttemptID:       a.AttemptID,
			SpecHash:        a.SpecHash,
			AssignmentToken: a.AssignmentToken,
			Event:           connection.JobEvent{Seq: 1, State: "preparing"},
		},
	}
	if j.wouldExceedJournalLimit(j.candidateStateWith(slot, &r)) {
		return fmt.Errorf("worker journal exceeds its bound; reconciliation required")
	}
	j.setSlotRecord(slot, &r)
	return j.save()
}

func terminalState(state string) bool {
	return state == "failed" || state == "succeeded" || state == "cancelled" || state == "timed_out"
}

func validRecord(r *record, generation string) bool {
	a := r.Assignment
	p := r.Report
	if !validLogs(r.Logs) || !connection.ValidJobAssignment(&a, generation) || p.AttemptID != a.AttemptID || p.SpecHash != a.SpecHash || p.AssignmentToken != a.AssignmentToken || p.Event.Seq == 0 || p.Event.Seq > 9007199254740991 {
		return false
	}
	if r.Runtime == nil {
		_, err := time.Parse(time.RFC3339Nano, p.Event.FinishedAt)
		return err == nil && a.State == "assigned" && a.AcknowledgedSeq == 0 && p.Event.Seq == 1 && p.Event.State == "failed" && p.Event.Reason == "RUNNER_NOT_IMPLEMENTED"
	}
	canonical, err := canonicalSpec(a.Spec)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(canonical)) != a.SpecHash || a.State != "assigned" || a.AcknowledgedSeq != 0 {
		return false
	}

	if !validAMDSelection(r) || !validIntelSelection(r) {
		return false
	}
	if !validInputSelection(r) || !validSecretSelections(r) {
		return false
	}
	for _, reason := range []string{r.Runtime.DesiredStop, r.Runtime.StopReason} {
		switch reason {
		case "", "CANCEL_REQUESTED", "EXECUTION_DISABLED", "PREPARATION_TIMEOUT", "TIMEOUT", "AGENT_REVOKED", "CONTROL_REJECTED":
		default:
			return false
		}
	}
	if r.Runtime.StopReason != "" {
		if _, err := time.Parse(time.RFC3339Nano, r.Runtime.StopRequestedAt); err != nil {
			return false
		}
	}
	if r.Runtime.TermSentAt != "" {
		if _, err := time.Parse(time.RFC3339Nano, r.Runtime.TermSentAt); err != nil || r.Runtime.StopReason == "" {
			return false
		}
	}
	if r.Runtime.TermAccepted && r.Runtime.TermSentAt == "" {
		return false
	}
	if e := r.Runtime.Exit; e != nil {
		start, e1 := time.Parse(time.RFC3339Nano, e.StartedAt)
		end, e2 := time.Parse(time.RFC3339Nano, e.FinishedAt)
		if e1 != nil || e2 != nil || start.IsZero() || end.Before(start) || e.ExitCode < 0 || e.ExitCode > 255 || r.Runtime.Deadline == "" {
			return false
		}
	}
	if r.Runtime.Phase == "stopped_before_start" && (r.Runtime.StopReason == "" || r.Runtime.StartedAt != "" || r.Runtime.Deadline != "") {
		return false
	}
	switch r.Runtime.Phase {
	case "preparing", "start_intent", "running", "exited", "unknown", "stopped_before_start":
	default:
		return false
	}
	switch p.Event.State {
	case "preparing", "running", "finalizing", "unknown", "succeeded", "failed", "cancelled", "timed_out":
	default:
		return false
	}
	if r.Runtime.ContainerID != "" && !containerID.MatchString(r.Runtime.ContainerID) {
		return false
	}
	if r.Runtime.ImageID != "" && !imageID.MatchString(r.Runtime.ImageID) {
		return false
	}
	if r.Runtime.Phase == "start_intent" || r.Runtime.Phase == "running" || r.Runtime.Phase == "exited" {
		var spec jobSpec
		if json.Unmarshal(a.Spec, &spec) != nil || spec.TimeoutSeconds != r.Runtime.TimeoutSeconds {
			return false
		}
		if _, err := time.Parse(time.RFC3339Nano, r.Runtime.Deadline); err != nil {
			return false
		}
		if !containerID.MatchString(r.Runtime.ContainerID) || !imageID.MatchString(r.Runtime.ImageID) || r.Runtime.TimeoutSeconds == 0 || r.Runtime.TimeoutSeconds > 86400 {
			return false
		}
	}
	if !validCompletion(r) {
		return false
	}
	if terminalState(p.Event.State) {
		_, err := time.Parse(time.RFC3339Nano, p.Event.FinishedAt)
		return err == nil
	}
	return p.Event.FinishedAt == ""
}

func sameAssignment(a, b connection.JobAssignment) bool {
	first, err := canonicalSpec(a.Spec)
	if err != nil {
		return false
	}
	second, err := canonicalSpec(b.Spec)
	if err != nil {
		return false
	}
	return a.AttemptID == b.AttemptID &&
		a.JobID == b.JobID &&
		a.WorkerGeneration == b.WorkerGeneration &&
		a.SpecHash == b.SpecHash &&
		a.AssignmentToken == b.AssignmentToken &&
		bytes.Equal(first, second)
}
