package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type syncResult struct {
	response connection.JobsResponse
	v2       connection.JobsResponseV2
	slot     int
	isV2     bool
	err      error
}

// reservedAttempts snapshots active attempts for budget accounting.
// Every active record is reserved regardless of phase — preparing,
// start_intent, running, unknown, stopped_before_start/cancel and
// exited awaiting ACK — until its ACK frees the slot. Specs that
// fail parseSpec — including values above the safe bound or the
// policy limits — reserve the full policy limits (fail closed).
// MemoryUnconsumed stays the full quota: the snapshot has no
// reliable per-container RSS measurement, so the conservative
// bound is used and current RSS is not subtracted a second time.
func reservedAttempts(j *journal, p policy.Worker) []reservedAttempt {
	reserved, _ := capacitySnapshot(j, p)
	return reserved
}

func accountedAttemptIDs(j *journal) []string {
	ids := make([]string, 0, len(j.allRecords()))
	for _, r := range j.allRecords() {
		ids = append(ids, r.Assignment.AttemptID)
	}
	return ids
}

// capacitySnapshot derives reserves and accounted IDs from one
// allRecords() pass, so both describe the same journal revision.
func capacitySnapshot(j *journal, p policy.Worker) ([]reservedAttempt, []string) {
	records := j.allRecords()
	ids := make([]string, 0, len(records))
	reserved := make([]reservedAttempt, 0, len(records))
	for _, r := range records {
		ids = append(ids, r.Assignment.AttemptID)
		spec, err := parseSpec(r.Assignment, p)
		if err != nil {
			reserved = append(reserved, reservedAttempt{AttemptID: r.Assignment.AttemptID, CPUMillis: p.Limits.CPUMillis, MemoryBytes: p.Limits.MemoryBytes, MemoryUnconsumed: p.Limits.MemoryBytes})
			continue
		}
		gpu := ""
		if spec.GPUUUID != nil {
			gpu = *spec.GPUUUID
		}
		reserved = append(reserved, reservedAttempt{AttemptID: r.Assignment.AttemptID, CPUMillis: spec.CPUMillis, MemoryBytes: spec.MemoryBytes, MemoryUnconsumed: spec.MemoryBytes, GPU: gpu})
	}
	return reserved, ids
}

// logReadyForAttempt reports whether this attempt may be launched now.
// A backoff recorded for one attempt never blocks another attempt;
// the global nextLog gate still enforces one upload per second.
func logReadyForAttempt(next map[string]time.Time, attempt string, now time.Time) bool {
	until, ok := next[attempt]
	return !ok || !now.Before(until)
}

// logRecordError records a per-attempt backoff for a failed log task.
// The global rate gate remains one second; only this attempt waits
// for the longer backoff.
func logRecordError(attempt string, backoffs map[string]time.Duration, next map[string]time.Time, now time.Time, retryAfter time.Duration) {
	backoff := backoffs[attempt]
	if backoff == 0 {
		backoff = time.Second
	}
	backoff = min(backoff*2, 60*time.Second)
	if retryAfter > backoff {
		backoff = retryAfter
	}
	backoffs[attempt] = backoff
	next[attempt] = now.Add(backoff)
}

// logRecordSuccess resets only this attempt's backoff.
func logRecordSuccess(attempt string, backoffs map[string]time.Duration, next map[string]time.Time, now time.Time) {
	backoffs[attempt] = time.Second
	next[attempt] = now.Add(time.Second)
}

// Only the supervisor reads the journal. A free slot still requires a successful
// runtime preflight in the outgoing sync task before advertising idle.
func (j *journal) prepareQueueSync(request *connection.JobsRequest, log io.Writer) bool {
	if !request.ExecuteAllowed || j.anyActive() {
		return false
	}
	if err := j.checkHistoryBound(); err != nil {
		var full historyFullError
		if errors.As(err, &full) {
			request.Capabilities = append(request.Capabilities, connection.QueueHistoryFullCapability)
		} else {
			fmt.Fprintln(log, "Worker history unavailable, queue intake paused")
		}
		return false
	}
	return true
}

// prepareV2Slot reports whether one specific slot may advertise slot_ready.
// Unlike the exclusive v1 idle signal, other active slots do not block this
// slot; their reserves are accounted separately through capacitySnapshot.
// The caller supplies the slot's freeness from its captured record, so the
// sync goroutine does not race the supervisor's journal mutations.
func (j *journal) prepareV2Slot(free, allowed, draining bool) bool {
	if !free || !allowed || draining {
		return false
	}
	return j.checkHistoryBound() == nil
}

// Run owns all journal mutations. One bounded outgoing sync runs independently so
// a blocked API request cannot delay the local timeout/stop observer.
func Run(ctx context.Context, options Options) error {
	if (options.Drain && options.Resume) || (options.Check && (options.Drain || options.Resume)) || (options.Maintenance && (options.Check || options.Drain || options.Resume)) {
		return fmt.Errorf("worker modes are mutually exclusive")
	}

	if options.Maintenance {
		return checkMaintenance(options.StatePath)
	}
	p, policyErr := policy.LoadWorker(options.PolicyPath)
	if policyErr != nil || !p.ExecuteAllowed() {
		if _, err := os.Lstat(filepath.Join(options.StatePath, "state.json")); err != nil || options.Check {
			if policyErr != nil {
				return policyErr
			}
			return fmt.Errorf("capability denied: jobs.execute")
		}
	}
	if options.Check {
		if err := preflight(ctx, p, options.StatePath, options.DockerSocket); err != nil {
			return err
		}
		if options.Log != nil {
			_, err := fmt.Fprintln(options.Log, "Worker prerequisites passed; owner permission and per-job checks still required")
			if err != nil {
				return err
			}
			if p.EffectiveMaxParallelGPUJobs() > 1 {
				eff := effectiveParallelSlots(p)
				if eff < 1 {
					eff = 1
				}
				_, err = fmt.Fprintf(options.Log, "Parallel GPU jobs locally enabled: effective_parallel_slots=%d; limits remain a total machine ceiling (not multiplied by cards); issuance requires sync-v2\n", eff)
			}
			return err
		}
		return nil
	}
	j, err := openJournal(options.StatePath)
	if err != nil {
		return err
	}
	defer j.Close()
	if err = j.setDrainMode(options); err != nil {
		return err
	}
	if j.state.Drain == "complete" {
		if options.Log != nil {
			fmt.Fprintln(options.Log, "Worker drained; explicit --resume required")
		}
		return nil
	}

	docker := newDocker(options.DockerSocket)
	defer docker.close()
	client, fatal := workerClient(options)
	if client != nil {
		defer client.Close()
	}
	if fatal != nil {
		for _, rec := range j.allRecords() {
			if err = j.noteStopRecord(rec, "CONTROL_REJECTED"); err != nil {
				return err
			}
		}
	}
	log := options.Log
	if log == nil {
		log = io.Discard
	}
	fmt.Fprintln(log, "Worker runner active; local prerequisites checked before sync")
	ctx, cancel := context.WithCancel(ctx)
	var calls sync.WaitGroup
	defer func() { cancel(); calls.Wait() }()
	pulls := newImagePulls(pullRetryDelays)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var pending <-chan syncResult
	readPending := make(chan resultReadDone, 2)
	readActive := map[string]bool{}
	readConsumed := map[string]time.Time{}
	var logPending <-chan logResult
	var logCancel context.CancelFunc
	nextLog := time.Time{}
	logNextByAttempt := map[string]time.Time{}
	logBackoffByAttempt := map[string]time.Duration{}
	nextSync := time.Time{}
	v2Slot, v2Pass := 0, false
	v2Unsupported := false
	notifiedDenied, sentAllowed, failed := false, false, false
	backendIdle := false
	drainIdleSeen := map[int]bool{}
	telemetryEnabled := false
	capacityRequested := false
	drainWarning := false
	for {
		if ctx.Err() != nil {
			return j.stopResult()
		}
		if err = j.completeOutput(ctx); err != nil {
			if ctx.Err() != nil {
				return j.stopResult()
			}
			return err
		}
		for _, rec := range j.allRecords() {
			// Each record gets its own observation deadline so one
			// attempt cannot consume another attempt's timer.
			observeCtx, done := context.WithTimeout(ctx, 2*time.Second)
			err = j.tickRecord(rec, observeCtx, docker, options, nil, false, &pulls)
			done()
			if err != nil {
				return err
			}
		}
		if err != nil {
			return err
		}
		if fatal != nil && logCancel != nil {
			logCancel()
		}
		if fatal != nil {
			stoppedAll := true
			for _, rec := range j.allRecords() {
				if !j.stoppedRecord(rec) {
					stoppedAll = false
				}
			}
			if stoppedAll {
				return fatal
			}
		}
		if j.draining() {
			if j.drainLogBlocked && !drainWarning {
				fmt.Fprintln(log, "Worker drain waiting for log reconciliation")
				drainWarning = true
			}
			if pending == nil && logPending == nil && len(readActive) == 0 {
				if err = j.finishDrain(backendIdle); err != nil {
					return err
				}
				if j.state.Drain == "complete" {
					fmt.Fprintln(log, "Worker drained; reports/logs acknowledged and backend idle")
					return nil
				}
			}
		}
		p, policyErr = policy.LoadWorker(options.PolicyPath)
		allowed := policyErr == nil && p.ExecuteAllowed()
		r := j.slotRecord(0)
		for _, rec := range j.allRecords() {
			pulls.recheck(rec, allowed, time.Now())
		}
		settled := true
		for _, rec := range j.allRecords() {
			if !(rec.Runtime != nil && j.stoppedRecord(rec) && rec.Runtime.StopReason == "" && rec.Acked && rec.Report.Event.State == "finalizing") {
				settled = false
			}
		}
		if !allowed && notifiedDenied && settled {
			if policyErr != nil {
				return policyErr
			}
			return fmt.Errorf("capability denied: jobs.execute")
		}
		parallel := policyErr == nil && allowed && !j.draining() && effectiveParallelSlots(p) > 1
		// Any active slot in a multi-slot journal must keep using sync-v2 even if the local
		// parallel limit was lowered or a GPU was removed, until all slots
		// are free. The stored slot_count is preserved while active.
		useV2 := parallel || j.hasNonZeroSlot() || (j.slotCount() > 1 && j.anyActive())
		if v2Unsupported {
			// Explicit sync-v2 unavailability: fall back to single-slot v1
			// for the rest of this Run, even if a v1 assignment later
			// becomes active. The multi-slot count is durably reset to 1
			// only while no slot is active; setSlotCount itself also
			// refuses a change while a slot is occupied.
			useV2 = false
			if !j.anyActive() && j.slotCount() != 1 {
				if err = j.setSlotCount(1); err != nil {
					return err
				}
			}
		}
		if !parallel && !v2Unsupported && policyErr == nil && !j.anyActive() {
			if eff := effectiveParallelSlots(p); eff >= 1 && eff != j.slotCount() {
				if err = j.setSlotCount(eff); err != nil {
					return err
				}
			}
		}
		if fatal == nil && pending == nil && !time.Now().Before(nextSync) && useV2 {
			slot := v2Slot
			if !v2Pass {
				v2Slot = 0
				v2Pass = true
				slot = 0
				backendIdle = false
				drainIdleSeen = map[int]bool{}
			}
			slotCount := j.slotCount()
			if !j.anyActive() && policyErr == nil {
				slotCount = effectiveParallelSlots(p)
				if slotCount < 1 {
					slotCount = 1
				}
				if err = j.setSlotCount(slotCount); err != nil {
					return err
				}
			}
			rec := j.slotRecord(slot)
			reserved, accountedIDs := capacitySnapshot(j, p)
			v2req := connection.JobsRequestV2{
				Version: 2, WorkerGeneration: j.state.Generation, AgentVersion: options.Version,
				ExecuteAllowed: allowed && !j.draining(),
				Capabilities:   []string{"jobs.execute.v1", connection.ParallelGPUCapability, connection.ResultReadCapability, connection.ResultStreamCapability, connection.TelemetryCapability, connection.AMDExecutionCapability, connection.QueueCapability, connection.CapacityCapability},
				Slot:           slot, SlotCount: slotCount, AccountedAttemptIDs: accountedIDs,
			}
			if policyErr == nil && p.AllowIntelSharedGPU {
				v2req.Capabilities = append(v2req.Capabilities, connection.IntelExecutionCapability)
			}
			if arch := connection.ArchCapability(runtime.GOARCH); arch != "" {
				v2req.Capabilities = append(v2req.Capabilities, arch)
			}
			if rec != nil && !rec.Acked {
				report := rec.Report
				v2req.Report = &report
			}
			sentAllowed = v2req.ExecuteAllowed
			localPolicy := p
			draining := j.draining()
			isParallel := parallel
			var telemetryRecord *record
			if telemetryEnabled && rec != nil && rec.Runtime != nil && rec.Acked && rec.Report.Event.State == "running" {
				copy := *rec
				runtime := *rec.Runtime
				copy.Runtime = &runtime
				telemetryRecord = &copy
			}
			result := make(chan syncResult, 1)
			pending = result
			calls.Add(1)
			go func() {
				defer calls.Done()
				if v2req.ExecuteAllowed {
					v2req.PreflightOK = preflight(ctx, localPolicy, options.StatePath, options.DockerSocket) == nil
					ready := false
					// Only current parallel consent may advertise a free
					// slot or fresh capacity. Occupied slots keep sync-v2
					// for reports/ACK/cancel, but a lowered limit must
					// not enable new parallel issuance.
					if isParallel && v2req.PreflightOK && j.prepareV2Slot(rec == nil, v2req.ExecuteAllowed, draining) {
						// Advertise readiness only with a fresh capacity
						// remainder from this snapshot; a failed probe
						// leaves slot_ready false.
						if block, ok := probeParallelCapacity(ctx, localPolicy, options.PolicyPath, reserved); ok && block != nil && v2req.Report == nil {
							attachParallelCapacityBlock(&v2req, block)
							ready = true
						}
					}
					v2req.SlotReady = &ready
					if telemetryRecord != nil {
						v2req.Telemetry = collectJobTelemetry(ctx, docker, options, telemetryRecord)
					}
				} else {
					ready := false
					v2req.SlotReady = &ready
				}
				response, err := client.SyncJobsV2(ctx, v2req)
				result <- syncResult{v2: response, slot: slot, isV2: true, err: err}
			}()
		} else if fatal == nil && pending == nil && !time.Now().Before(nextSync) {
			request := connection.JobsRequest{
				Version: 1, WorkerGeneration: j.state.Generation, AgentVersion: options.Version,
				ExecuteAllowed: allowed && !j.draining(),
				Capabilities:   []string{"jobs.execute.v1"},
			}
			if !j.draining() {
				request.Capabilities = append(request.Capabilities, connection.ResultReadCapability,
					connection.ResultStreamCapability, connection.TelemetryCapability,
					connection.AMDExecutionCapability, connection.QueueCapability, connection.CapacityCapability)
				if policyErr == nil && p.AllowIntelSharedGPU {
					request.Capabilities = append(request.Capabilities, connection.IntelExecutionCapability)
				}
				if arch := connection.ArchCapability(runtime.GOARCH); arch != "" {
					request.Capabilities = append(request.Capabilities, arch)
				}
			} else {
				capacityRequested = false
			}
			queueSlot := j.prepareQueueSync(&request, log)
			if r != nil && !r.Acked {
				report := r.Report
				request.Report = &report
			}
			sentAllowed = request.ExecuteAllowed
			localPolicy := p
			capacityWanted := capacityRequested
			var telemetryRecord *record
			if telemetryEnabled && r != nil && r.Runtime != nil && r.Acked && r.Report.Event.State == "running" {
				copy := *r
				runtime := *r.Runtime
				copy.Runtime = &runtime
				telemetryRecord = &copy
			}
			result := make(chan syncResult, 1)
			pending = result
			calls.Add(1)
			go func() {
				defer calls.Done()
				// Probe in the sync task: a stalled Docker daemon must not block local stop/timeout observations.
				if request.ExecuteAllowed {
					request.PreflightOK = preflight(ctx, localPolicy, options.StatePath, options.DockerSocket) == nil
					var capacity *connection.JobCapacity
					if capacityWanted && queueSlot && request.PreflightOK {
						capacity, request.PreflightOK = probeCapacity(ctx, localPolicy, options.PolicyPath)
					}
					if queueSlot && request.PreflightOK {
						request.Capabilities = append(request.Capabilities, connection.QueueIdleCapability)
						if capacity != nil {
							attachCapacityBlock(&request, capacity)
						}
					}
					if telemetryRecord != nil {
						request.Telemetry = collectJobTelemetry(ctx, docker, options, telemetryRecord)
					}
				}
				response, err := client.SyncJobs(ctx, request)
				result <- syncResult{response: response, err: err}
			}()
		}
		if fatal == nil && allowed && logPending == nil && !time.Now().Before(nextLog) {
			record, logErr := j.nextLogRecord()
			if logErr != nil {
				return logErr
			}
			if record != nil && !logReadyForAttempt(logNextByAttempt, record.Assignment.AttemptID, time.Now()) {
				// This attempt is backing off; nextLogRecord has
				// already rotated it to the tail, so the next
				// pass can launch another attempt.
			} else if record != nil {
				result := make(chan logResult, 1)
				logPending = result
				budget := 2 * time.Second
				if record.Logs != nil && record.Logs.Pending != nil {
					budget = 10 * time.Second
				}
				taskCtx, taskCancel := context.WithTimeout(ctx, budget)
				logCancel = taskCancel
				calls.Add(1)
				go func() {
					defer calls.Done()
					defer taskCancel()
					result <- runLogTask(taskCtx, docker, client, options, *record)
				}()
			} else {
				nextLog = time.Now().Add(5 * time.Second)
			}
		}
		select {
		case <-ctx.Done():
			return j.stopResult()
		case <-ticker.C:
		case outcome := <-pulls.outcomes:
			pulls.settle(outcome, j.recordByAttempt(outcome.key.attemptID), allowed, time.Now())
		case read := <-readPending:
			delete(readActive, read.id)
			if read.consumed {
				readConsumed[read.id] = read.expires
			}
			if read.err != nil {
				fatal = read.err
				for _, rec := range j.allRecords() {
					if err = j.noteStopRecord(rec, "AGENT_REVOKED"); err != nil {
						return err
					}
				}
			}
		case result := <-logPending:
			logPending = nil
			logCancel = nil
			nextLog = time.Now().Add(time.Second)
			if result.err != nil {
				var rejected *connection.JobLogsError
				retryAfter := time.Duration(0)
				if errors.As(result.err, &rejected) {
					retryAfter = rejected.RetryAfter
					if rejected.Status == 401 || rejected.Status == 403 {
						fatal = result.err
						if err = j.noteStopAll("AGENT_REVOKED"); err != nil {
							return err
						}
					}
				}
				logRecordError(result.attempt, logBackoffByAttempt, logNextByAttempt, time.Now(), retryAfter)
			} else {
				logRecordSuccess(result.attempt, logBackoffByAttempt, logNextByAttempt, time.Now())
				if err = j.saveLogs(result); err != nil {
					return err
				}
			}
		case result := <-pending:
			pending = nil
			notifiedDenied = !sentAllowed
			nextSync = time.Now().Add(5 * time.Second)
			if result.err != nil {
				capacityRequested = false
				backendIdle = false
				drainIdleSeen = map[int]bool{}
				v2Pass = false
				var delivery *connection.JobsError
				if result.isV2 && errors.As(result.err, &delivery) && delivery.Status == 404 && !j.anyActive() {
					// Explicit sync-v2 unavailability with no active
					// reserves: do not stop work, do not retry v2, and
					// fall back to single-slot v1 on the next pass.
					v2Unsupported = true
					nextSync = time.Now()
					continue
				}
				if !errors.As(result.err, &delivery) || delivery.Permanent() {
					fatal = result.err
					reason := "CONTROL_REJECTED"
					if delivery != nil && (delivery.Status == 401 || delivery.Status == 403) {
						reason = "AGENT_REVOKED"
					}
					// Permanent sync errors stop every active record, not
					// only the slot or Current that happened to be synced.
					if err = j.noteStopAll(reason); err != nil {
						return err
					}
				} else if !failed {
					fmt.Fprintln(log, "Worker sync unavailable; preserving local state")
					failed = true
				}
				continue
			}
			if result.isV2 {
				telemetryEnabled = result.v2.TelemetryEnabled
				capacityRequested = result.v2.CapacityRequested
				if failed {
					fmt.Fprintln(log, "Worker sync recovered")
					failed = false
				}
				if err = j.acceptSlot(result.slot, result.v2); err != nil {
					fatal = err
					backendIdle = false
					drainIdleSeen = map[int]bool{}
					// Fatal accept stops every active record, as for
					// permanent sync: other slots must not keep
					// running without ACK delivery.
					if err = j.noteStopAll("CONTROL_REJECTED"); err != nil {
						return err
					}
					v2Pass = false
					continue
				}
				if err = j.controlRecord(j.slotRecord(result.slot), result.v2.Assignment, result.v2.Enabled); err != nil {
					fatal = err
					backendIdle = false
					drainIdleSeen = map[int]bool{}
					// Fatal control stops every active record, as for
					// permanent sync: other slots must not keep
					// running without ACK delivery.
					if err = j.noteStopAll("CONTROL_REJECTED"); err != nil {
						return err
					}
					v2Pass = false
					continue
				}
				if rec := j.slotRecord(result.slot); rec != nil {
					pulls.recheck(rec, allowed, time.Now())
				}
				if !j.draining() || sentAllowed || j.anyActive() || result.v2.Assignment != nil {
					backendIdle = false
					drainIdleSeen = map[int]bool{}
				} else {
					drainIdleSeen[result.slot] = true
					backendIdle = true
					for slot := 0; slot < j.slotCount(); slot++ {
						if !drainIdleSeen[slot] {
							backendIdle = false
							break
						}
					}
				}
				for id, expires := range readConsumed {
					if !time.Now().Before(expires) {
						delete(readConsumed, id)
					}
				}
				for _, item := range j.prepareResultReads(result.v2.ReadRequests) {
					id := item.request.RequestID
					if j.draining() || readActive[id] || !readConsumed[id].IsZero() || len(readActive) >= 2 {
						continue
					}
					readActive[id] = true
					calls.Add(1)
					go func(item resultReadWork) {
						defer calls.Done()
						consumed, err := runResultRead(ctx, client, options, j.root, item)
						readPending <- resultReadDone{item.request.RequestID, item.request.ExpiresAt, consumed, err}
					}(item)
				}
				budget := 2 * time.Second
				if rec := j.slotRecord(result.slot); rec != nil && rec.Runtime != nil && rec.Runtime.Phase == "preparing" {
					budget = 30 * time.Second
				}
				observeCtx, done := context.WithTimeout(ctx, budget)
				err = j.tickRecord(j.slotRecord(result.slot), observeCtx, docker, options, result.v2.Assignment, result.v2.Enabled, &pulls)
				done()
				if err != nil {
					return err
				}
				pulls.launch(ctx, docker, &calls, time.Now())
				if result.slot+1 < j.slotCount() {
					v2Slot = result.slot + 1
					nextSync = time.Now()
				} else {
					v2Pass = false
					nextSync = time.Now().Add(5 * time.Second)
				}
				continue
			}
			telemetryEnabled = result.response.TelemetryEnabled
			capacityRequested = result.response.CapacityRequested
			if failed {
				fmt.Fprintln(log, "Worker sync recovered")
				failed = false
			}
			if err = j.accept(result.response); err != nil {
				fatal = err
				backendIdle = false
				if err = j.noteStopAll("CONTROL_REJECTED"); err != nil {
					return err
				}
				continue
			}
			if err = j.controlRecord(j.slotRecord(0), result.response.Assignment, result.response.Enabled); err != nil {
				fatal = err
				backendIdle = false
				if err = j.noteStopAll("CONTROL_REJECTED"); err != nil {
					return err
				}
				continue
			}
			// A control cancel/disable/stop must drop an in-flight pull without waiting on its channel.
			pulls.recheck(j.slotRecord(0), allowed, time.Now())
			backendIdle = j.draining() && !sentAllowed && !j.anyActive() && result.response.Assignment == nil
			for id, expires := range readConsumed {
				if !time.Now().Before(expires) {
					delete(readConsumed, id)
				}
			}
			for _, item := range j.prepareResultReads(result.response.ReadRequests) {
				id := item.request.RequestID
				if j.draining() || readActive[id] || !readConsumed[id].IsZero() || len(readActive) >= 2 {
					continue
				}
				readActive[id] = true
				calls.Add(1)
				go func(item resultReadWork) {
					defer calls.Done()
					consumed, err := runResultRead(ctx, client, options, j.root, item)
					readPending <- resultReadDone{item.request.RequestID, item.request.ExpiresAt, consumed, err}
				}(item)
			}
			// Preparation gets a bounded observation; the image pull itself runs in the background.
			budget := 2 * time.Second
			if r := j.slotRecord(0); r != nil && r.Runtime != nil && r.Runtime.Phase == "preparing" {
				budget = 30 * time.Second
			}
			observeCtx, done := context.WithTimeout(ctx, budget)
			err = j.tickRecord(j.slotRecord(0), observeCtx, docker, options, result.response.Assignment, result.response.Enabled, &pulls)
			done()
			if err != nil {
				return err
			}
			pulls.launch(ctx, docker, &calls, time.Now())
		}
	}
}

func workerClient(options Options) (*connection.Client, error) {
	config, err := connection.LoadConfig(options.ConfigPath)
	if err != nil {
		return nil, err
	}
	token, err := connection.LoadToken(options.TokenPath)
	if err != nil {
		return nil, err
	}
	return connection.NewClient(config, token, options.Version)
}
