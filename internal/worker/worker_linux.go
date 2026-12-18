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
	err      error
}

const pullBudget = 5 * time.Minute

var pullRetryDelays = []time.Duration{2 * time.Second, 8 * time.Second}

type pullKey struct {
	attemptID  string
	generation string
	digest     string
}

type pullRequest struct {
	key      pullKey
	deadline time.Time
}

type pullOutcome struct {
	key pullKey
	err error
}

// imagePulls coordinates one background pull per attempt/generation/digest so a long pull
// never truncates a tick. The supervisor loop owns every field; the pull goroutine only
// receives copies and a buffered outcome channel, never the journal or a start permit.
type imagePulls struct {
	request     pullRequest
	hasRequest  bool
	active      bool
	activeKey   pullKey
	cancelPull  context.CancelFunc
	done        chan pullOutcome
	failedKey   pullKey
	hasFailed   bool
	retryDelays []time.Duration
}

func pullLimit(now time.Time, deadline time.Time) time.Duration {
	if remaining := deadline.Sub(now); remaining < pullBudget {
		return remaining
	}
	return pullBudget
}

func pullQualifies(r *record, key pullKey, allowed bool, now time.Time) bool {
	return r != nil && r.Runtime != nil && !terminalState(r.Report.Event.State) &&
		r.Runtime.Phase == "preparing" && r.Runtime.DesiredStop == "" && r.Runtime.StopReason == "" &&
		allowed && now.Before(r.Assignment.PrepareDeadlineAt) &&
		r.Assignment.AttemptID == key.attemptID && r.Assignment.WorkerGeneration == key.generation
}

func (p *imagePulls) stop() {
	if p.cancelPull != nil {
		p.cancelPull()
		p.cancelPull = nil
	}
	p.active = false
	p.done = nil
}

func (p *imagePulls) requestPull(key pullKey, deadline time.Time) {
	p.request = pullRequest{key: key, deadline: deadline}
	p.hasRequest = true
}

func (p *imagePulls) failFor(key pullKey) bool {
	if !p.hasFailed || p.failedKey != key {
		return false
	}
	p.hasFailed = false
	return true
}

// recheck cancels an in-flight pull once its assignment no longer qualifies: revocation,
// cancel, task change, shutdown or a passed prepare deadline. It never touches the journal.
func (p *imagePulls) recheck(r *record, allowed bool, now time.Time) {
	if p.active && !pullQualifies(r, p.activeKey, allowed, now) {
		p.stop()
	}
}

// settle consumes one pull result. A stale or disqualified result is discarded; a failure
// only arms the next tick to report IMAGE_UNAVAILABLE, never a reflected pull stream.
func (p *imagePulls) settle(outcome pullOutcome, r *record, allowed bool, now time.Time) {
	p.stop()
	if outcome.err != nil && pullQualifies(r, outcome.key, allowed, now) {
		p.failedKey = outcome.key
		p.hasFailed = true
	}
}

func (p *imagePulls) launch(ctx context.Context, d *dockerClient, calls *sync.WaitGroup, now time.Time) {
	if !p.hasRequest {
		return
	}
	request := p.request
	p.hasRequest = false
	if p.active {
		if p.activeKey == request.key {
			return
		}
		p.stop()
	}
	limit := pullLimit(now, request.deadline)
	if limit <= 0 {
		return
	}
	pullCtx, cancel := context.WithTimeout(ctx, limit)
	key := request.key
	delays := p.retryDelays
	client := d.pullClient(limit)
	out := make(chan pullOutcome, 1)
	p.active = true
	p.activeKey = key
	p.cancelPull = cancel
	p.done = out
	calls.Add(1)
	go func() {
		defer calls.Done()
		runImagePull(pullCtx, client, key, delays, out)
	}()
}

// runImagePull attempts the pull, retrying transient failures at most len(delays) times
// within the preparation window, then reporting IMAGE_UNAVAILABLE. It always sends exactly
// one buffered outcome and never blocks the caller.
func runImagePull(ctx context.Context, d *dockerClient, key pullKey, delays []time.Duration, out chan pullOutcome) {
	err := errImageUnavailable
	for attempt := 0; attempt <= len(delays); attempt++ {
		if ctx.Err() != nil {
			break
		}
		pullErr := d.pull(ctx, key.digest)
		if pullErr == nil {
			err = nil
			break
		}
		if errors.Is(pullErr, errImageUnavailable) || permanentImageError(pullErr) {
			break
		}
		if attempt == len(delays) {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(delays[attempt]):
		}
	}
	out <- pullOutcome{key: key, err: err}
}

// Only the supervisor reads the journal. A free slot still requires a successful
// runtime preflight in the outgoing sync task before advertising idle.
func (j *journal) prepareQueueSync(request *connection.JobsRequest, log io.Writer) bool {
	if !request.ExecuteAllowed || j.state.Current != nil {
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
		if err = j.noteStop("CONTROL_REJECTED"); err != nil {
			return err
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
	pulls := imagePulls{retryDelays: pullRetryDelays}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var pending <-chan syncResult
	readPending := make(chan resultReadDone, 2)
	readActive := map[string]bool{}
	readConsumed := map[string]time.Time{}
	var logPending <-chan logResult
	var logCancel context.CancelFunc
	nextLog := time.Time{}
	logBackoff := time.Second
	nextSync := time.Time{}
	notifiedDenied, sentAllowed, failed := false, false, false
	backendIdle := false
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
		observeCtx, done := context.WithTimeout(ctx, 2*time.Second)
		err = j.tick(observeCtx, docker, options, nil, false, &pulls)
		done()
		if err != nil {
			return err
		}
		if fatal != nil && logCancel != nil {
			logCancel()
		}
		if fatal != nil && j.stopped() {
			return fatal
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
		r := j.state.Current
		pulls.recheck(r, allowed, time.Now())
		settled := r == nil || (r.Runtime != nil && j.stopped() && r.Runtime.StopReason == "" && r.Acked && r.Report.Event.State == "finalizing")
		if !allowed && notifiedDenied && settled {
			if policyErr != nil {
				return policyErr
			}
			return fmt.Errorf("capability denied: jobs.execute")
		}
		if fatal == nil && pending == nil && !time.Now().Before(nextSync) {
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
				result <- syncResult{response, err}
			}()
		}
		if fatal == nil && allowed && logPending == nil && !time.Now().Before(nextLog) {
			record, logErr := j.nextLogRecord()
			if logErr != nil {
				return logErr
			}
			if record != nil {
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
		case outcome := <-pulls.done:
			pulls.settle(outcome, j.state.Current, allowed, time.Now())
		case read := <-readPending:
			delete(readActive, read.id)
			if read.consumed {
				readConsumed[read.id] = read.expires
			}
			if read.err != nil {
				fatal = read.err
				if err = j.noteStop("AGENT_REVOKED"); err != nil {
					return err
				}
			}
		case result := <-logPending:
			logPending = nil
			logCancel = nil
			nextLog = time.Now().Add(time.Second)
			if result.err != nil {
				logBackoff = min(logBackoff*2, 60*time.Second)
				var rejected *connection.JobLogsError
				if errors.As(result.err, &rejected) {
					logBackoff = max(logBackoff, rejected.RetryAfter)
					if rejected.Status == 401 || rejected.Status == 403 {
						fatal = result.err
						if err = j.noteStop("AGENT_REVOKED"); err != nil {
							return err
						}
					}
				}
				nextLog = time.Now().Add(logBackoff)
			} else {
				logBackoff = time.Second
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
				var delivery *connection.JobsError
				if !errors.As(result.err, &delivery) || delivery.Permanent() {
					fatal = result.err
					reason := "CONTROL_REJECTED"
					if delivery != nil && (delivery.Status == 401 || delivery.Status == 403) {
						reason = "AGENT_REVOKED"
					}
					if err = j.noteStop(reason); err != nil {
						return err
					}
				} else if !failed {
					fmt.Fprintln(log, "Worker sync unavailable; preserving local state")
					failed = true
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
				if err = j.noteStop("CONTROL_REJECTED"); err != nil {
					return err
				}
				continue
			}
			if err = j.control(result.response.Assignment, result.response.Enabled); err != nil {
				fatal = err
				if err = j.noteStop("CONTROL_REJECTED"); err != nil {
					return err
				}
				continue
			}
			// A control cancel/disable/stop must drop an in-flight pull without waiting on its channel.
			pulls.recheck(j.state.Current, allowed, time.Now())
			backendIdle = j.draining() && !sentAllowed && j.state.Current == nil && result.response.Assignment == nil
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
			if r := j.state.Current; r != nil && r.Runtime != nil && r.Runtime.Phase == "preparing" {
				budget = 30 * time.Second
			}
			observeCtx, done := context.WithTimeout(ctx, budget)
			err = j.tick(observeCtx, docker, options, result.response.Assignment, result.response.Enabled, &pulls)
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
