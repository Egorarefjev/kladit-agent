package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func TestDrainResumePreservesSlotCount(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	if err := j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	if err := j.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	j.logIndexed = true
	if err := j.finishDrain(true); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.slotCount() != 2 || j.state.Drain != "complete" || j.state.Generation != generation {
		t.Fatalf("completed drain lost slot_count/generation: %+v", j.state)
	}
	if err := j.setDrainMode(Options{Resume: true}); err != nil {
		t.Fatal(err)
	}
	if j.draining() || j.slotCount() != 2 || j.state.Generation != generation {
		t.Fatalf("resume changed slot_count/generation: %+v", j.state)
	}
}

func TestDrainModePersistsAndGatesResume(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { j.Close() }()
	generation := j.state.Generation
	if err := j.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	j.Close()
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Drain != "requested" || j.state.Generation != generation || j.stopResult() == nil {
		t.Fatal("drain latch lost or interrupted drain reported success")
	}
	if err := j.setDrainMode(Options{Resume: true}); err == nil {
		t.Fatal("incomplete drain resumed")
	}
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" {
		t.Fatal("unindexed logs skipped")
	}
	j.logIndexed = true
	if err := j.finishDrain(false); err != nil || j.state.Drain != "requested" {
		t.Fatal("backend receipt skipped")
	}
	j.drainLogBlocked = true
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" {
		t.Fatal("blocked logs discarded")
	}
	j.drainLogBlocked = false
	if err := j.finishDrain(true); err != nil {
		t.Fatal(err)
	}
	j.Close()
	j, err = openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Drain != "complete" || j.state.Generation != generation {
		t.Fatal("completion not durable")
	}
	if err := j.setDrainMode(Options{}); err != nil || !j.draining() {
		t.Fatal("restart implicitly resumed")
	}
	if err := j.setDrainMode(Options{Resume: true}); err != nil || j.draining() {
		t.Fatal("explicit resume failed")
	}
}

func TestDrainWaitsForTerminalAndLogACKs(t *testing.T) {
	j, _, _ := completionFixture(t)
	defer j.Close()
	if err := j.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	pending := j.state.Current.Report
	if err := j.completeOutput(context.Background()); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report != pending {
		t.Fatal("drain changed pending event")
	}
	for i := 0; i < 2; i++ {
		acknowledge(t, j)
		if _, err := j.advanceExitRecord(j.slotRecord(0)); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" {
		t.Fatal("terminal ACK skipped")
	}
	id := j.state.Current.Assignment.AttemptID
	acknowledge(t, j)
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" {
		t.Fatal("logs skipped")
	}
	if err := j.saveLogs(logResult{attempt: id, logs: logState{Done: true}}); err != nil {
		t.Fatal(err)
	}
	if record, err := j.nextLogRecord(); err != nil || record != nil {
		t.Fatal("acknowledged log tail still pending", err)
	}
	if err := j.finishDrain(true); err != nil || j.state.Drain != "complete" {
		t.Fatal("settled drain did not finish", err)
	}
}

func TestDrainBlockedTombstoneCannotCertifyCompletion(t *testing.T) {
	j, _, _ := completionFixture(t)
	defer j.Close()
	if err := j.completeOutput(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		acknowledge(t, j)
		if _, err := j.advanceExitRecord(j.slotRecord(0)); err != nil {
			t.Fatal(err)
		}
	}
	id := j.state.Current.Assignment.AttemptID
	acknowledge(t, j)
	if err := j.saveLogs(logResult{attempt: id, logs: logState{Blocked: true}}); err != nil {
		t.Fatal(err)
	}
	if err := j.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.nextLogRecord(); err != nil {
		t.Fatal(err)
	}
	if !j.drainLogBlocked {
		t.Fatal("blocked spool forgotten")
	}
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" {
		t.Fatal("blocked history certified idle")
	}
}

func TestDrainSyncDisablesDispatchAndRequiresExplicitResume(t *testing.T) {
	j, options, _ := runnerFixture(t, "registry.example/jobs@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	j.state.Current = nil
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	generation := j.state.Generation
	j.Close()
	resumeCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var resumed atomic.Bool
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request connection.JobsRequest
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.WorkerGeneration != generation {
			t.Error("invalid drain handshake")
		}
		if resumed.Load() {
			if !request.ExecuteAllowed {
				t.Error("resume did not restore execution")
			}
			for _, capability := range []string{"jobs.execute.v1", connection.ResultReadCapability,
				connection.ResultStreamCapability, connection.TelemetryCapability,
				connection.AMDExecutionCapability, connection.QueueCapability} {
				if !slices.Contains(request.Capabilities, capability) {
					t.Errorf("resume did not restore %s", capability)
				}
			}
		} else if request.ExecuteAllowed || request.PreflightOK || len(request.Capabilities) != 1 || request.Capabilities[0] != "jobs.execute.v1" {
			t.Error("drain advertised new work/read permission")
		}
		fmt.Fprintf(w, `{"version":1,"worker_generation":%q,"enabled":true,"ack":null,"assignment":null}`, generation)
		if resumed.Load() {
			cancel()
		}
	}))
	defer server.Close()
	options.ConfigPath, options.TokenPath = connectionFixture(t, options.StatePath, server)
	options.Drain = true
	drainCtx, stopDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopDrain()
	if err := Run(drainCtx, options); err != nil {
		t.Fatal(err)
	}
	saved, err := openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if saved.state.Drain != "complete" {
		t.Fatal("idle handshake not certified")
	}
	saved.Close()
	options.Drain = false
	bad := options
	bad.ConfigPath = "missing"
	if err := Run(context.Background(), bad); err != nil {
		t.Fatal("drained restart required credentials", err)
	}
	if calls.Load() != 1 {
		t.Fatal("drained worker contacted backend")
	}
	resumed.Store(true)
	options.Resume = true
	if err := Run(resumeCtx, options); err != nil {
		t.Fatal(err)
	}
	saved, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer saved.Close()
	if saved.draining() || saved.state.Generation != generation {
		t.Fatal("resume lost identity or retained latch")
	}
}

func TestDrainStopsRunningAndNeverStartsPreparing(t *testing.T) {
	j, options, _, d, engine := activeFixture(t)
	defer j.Close()
	defer d.close()
	if err := j.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	poll(t, j, d, options)
	if j.state.Current.Runtime.StopReason != "EXECUTION_DISABLED" {
		t.Fatal("drain did not stop workload")
	}
	engine.mu.Lock()
	starts, terms := engine.starts, engine.terms
	engine.mu.Unlock()
	if starts != 1 || terms != 1 {
		t.Fatal("drain repeated start or omitted stop")
	}
	engine.mu.Lock()
	engine.container = nil
	clear(engine.containers)
	engine.mu.Unlock()
	poll(t, j, d, options)
	j.logIndexed = true
	if err := j.finishDrain(true); err != nil || j.state.Drain != "requested" || j.state.Current.Report.Event.State != "unknown" {
		t.Fatal("unknown attempt released by drain")
	}
	j2, opts, a := runnerFixture(t, "registry.example/jobs@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	defer j2.Close()
	d2, socket, f := fakeRunnerDocker(t)
	defer d2.close()
	opts.DockerSocket = socket
	if err := j2.setDrainMode(Options{Drain: true}); err != nil {
		t.Fatal(err)
	}
	if err := j2.tickRecord(j2.slotRecord(0), context.Background(), d2, opts, &a, true, nil); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	created := f.creates + f.starts
	f.mu.Unlock()
	if created != 0 {
		t.Fatal("draining worker started newly delivered work")
	}
}
