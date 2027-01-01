package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func completionFixture(t *testing.T) (*journal, Options, string) {
	t.Helper()
	j, options, _ := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	r := j.state.Current
	started := time.Now().Add(-time.Second).UTC()
	r.Runtime = &execution{Phase: "exited", ContainerID: strings.Repeat("b", 64), ImageID: "sha256:" + strings.Repeat("a", 64), TimeoutSeconds: 30,
		StartedAt: started.Format(time.RFC3339Nano), Deadline: started.Add(30 * time.Second).Format(time.RFC3339Nano),
		Exit: &exitObservation{StartedAt: started.Format(time.RFC3339Nano), FinishedAt: time.Now().UTC().Format(time.RFC3339Nano)}}
	r.Report.Event = connection.JobEvent{Seq: 2, State: "running", ContainerID: r.Runtime.ContainerID, StartedAt: r.Runtime.StartedAt}
	r.Acked = false
	output := filepath.Join(options.StatePath, "jobs", r.Assignment.JobID, r.Assignment.AttemptID, "output")
	if err := os.MkdirAll(output, 0700); err != nil {
		t.Fatal(err)
	}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	return j, options, output
}

func TestCompletionPersistsOfflineAndReplaysTerminal(t *testing.T) {
	j, options, output := completionFixture(t)
	if err := os.Mkdir(filepath.Join(output, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(output, "nested", "result"), []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	pending := j.state.Current.Report
	if err := j.completeOutput(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := j.advanceExitRecord(j.slotRecord(0)); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report != pending || j.state.Current.Runtime.Completion == nil {
		t.Fatal("completion changed unacknowledged report")
	}
	j.Close()
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { j.Close() }()
	for _, state := range []string{"finalizing", "succeeded"} {
		acknowledge(t, j)
		if _, err := j.advanceExitRecord(j.slotRecord(0)); err != nil {
			t.Fatal(err)
		}
		if j.state.Current.Report.Event.State != state {
			t.Fatal("incorrect lifecycle order")
		}
	}
	terminal := j.state.Current.Report
	if terminal.Event.Result == nil || *terminal.Event.Result != (connection.JobResult{Status: "stored_on_worker", StorageID: "default"}) {
		t.Fatal("missing stored result")
	}
	j.Close()
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report.Event.FinishedAt != terminal.Event.FinishedAt || *j.state.Current.Report.Event.Result != *terminal.Event.Result {
		t.Fatal("terminal replay changed")
	}
	assignment := j.state.Current.Assignment
	acknowledge(t, j)
	if j.state.Current != nil {
		t.Fatal("terminal ACK did not free slot")
	}
	if err := j.accept(connection.JobsResponse{Assignment: &assignment}); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report.Event.State != "succeeded" || j.state.Current.Runtime.Completion == nil {
		t.Fatal("redelivery lost completion")
	}
	if data, err := os.ReadFile(filepath.Join(output, "nested", "result")); err != nil || string(data) != "retained" {
		t.Fatal("output lost")
	}
}

func TestCompletionRejectsUnsafeOutputAndPreservesStopOutcome(t *testing.T) {
	for _, kind := range []string{"symlink", "hardlink", "fifo", "missing"} {
		t.Run(kind, func(t *testing.T) {
			j, _, output := completionFixture(t)
			defer j.Close()
			outside := filepath.Join(t.TempDir(), "outside")
			if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(output, "entry")
			var err error
			switch kind {
			case "symlink":
				err = os.Symlink(outside, target)
			case "hardlink":
				err = os.Link(outside, target)
			case "fifo":
				err = syscall.Mkfifo(target, 0600)
			case "missing":
				err = os.Remove(output)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := j.completeOutput(context.Background()); err != nil {
				t.Fatal(err)
			}
			r := j.state.Current
			if r.Runtime.Completion.Result.Status != "failed" {
				t.Fatal("unsafe output marked stored")
			}
			if state, reason := completionOutcome(r); state != "failed" || reason != "RESULT_FAILED" {
				t.Fatal("storage failure reported as success")
			}
			r.Runtime.StopReason = "CANCEL_REQUESTED"
			if state, _ := completionOutcome(r); state != "cancelled" {
				t.Fatal("storage failure overwrote cancellation")
			}
			data, err := os.ReadFile(outside)
			if err != nil || string(data) != "private" {
				t.Fatal("outside file changed")
			}
		})
	}
}

func TestCompletionCancellationAndExitOutcomes(t *testing.T) {
	j, _, _ := completionFixture(t)
	defer j.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if j.completeOutput(ctx) == nil || j.state.Current.Runtime.Completion != nil {
		t.Fatal("interrupted sync committed completion")
	}
	if err := j.completeOutput(context.Background()); err != nil {
		t.Fatal(err)
	}
	r := j.state.Current
	for _, tc := range []struct {
		code                int
		oom                 bool
		stop, state, reason string
	}{
		{0, false, "", "succeeded", ""}, {1, false, "", "failed", "EXIT_NONZERO"}, {137, true, "", "failed", "OOM_KILLED"},
		{137, false, "TIMEOUT", "timed_out", "TIMEOUT"}, {143, false, "CANCEL_REQUESTED", "cancelled", "CANCEL_REQUESTED"},
	} {
		r.Runtime.Exit.ExitCode = tc.code
		r.Runtime.Exit.OOMKilled = tc.oom
		r.Runtime.StopReason = tc.stop
		state, reason := completionOutcome(r)
		if state != tc.state || reason != tc.reason {
			t.Fatalf("unexpected outcome %s %s", state, reason)
		}
	}
}

func TestCompletionTwoAttemptsSameFilename(t *testing.T) {
	j, options, _ := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	started := time.Now().Add(-time.Second).UTC()
	outputs := []string{}
	for _, r := range j.allRecords() {
		r.Runtime = &execution{Phase: "exited", ContainerID: strings.Repeat("b", 64), ImageID: "sha256:" + strings.Repeat("a", 64), TimeoutSeconds: 30, StartedAt: started.Format(time.RFC3339Nano), Deadline: started.Add(30 * time.Second).Format(time.RFC3339Nano), Exit: &exitObservation{StartedAt: started.Format(time.RFC3339Nano), FinishedAt: time.Now().UTC().Format(time.RFC3339Nano)}}
		r.Report.Event = connection.JobEvent{Seq: 2, State: "running", ContainerID: r.Runtime.ContainerID, StartedAt: r.Runtime.StartedAt}
		r.Acked = false
		output := filepath.Join(options.StatePath, "jobs", r.Assignment.JobID, r.Assignment.AttemptID, "output")
		if err := os.MkdirAll(output, 0700); err != nil {
			t.Fatal(err)
		}
		outputs = append(outputs, output)
	}
	if err := os.WriteFile(filepath.Join(outputs[0], "result"), []byte("A"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outputs[1], "result"), []byte("BB"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	if err := j.completeOutputRecord(j.slotRecord(0), context.Background()); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(0).Runtime.Completion == nil || j.slotRecord(1).Runtime.Completion != nil {
		t.Fatal("completing attempt A changed attempt B completion")
	}
	if j.slotRecord(1).Report.Event.Seq != 2 || j.slotRecord(1).Report.Event.State != "running" {
		t.Fatal("completing attempt A changed attempt B report")
	}
	if data, err := os.ReadFile(filepath.Join(outputs[0], "result")); err != nil || string(data) != "A" {
		t.Fatal("attempt A output changed", err)
	}
	if data, err := os.ReadFile(filepath.Join(outputs[1], "result")); err != nil || string(data) != "BB" {
		t.Fatal("attempt B output changed by attempt A completion", err)
	}
	if err := j.completeOutputRecord(j.slotRecord(1), context.Background()); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1).Runtime.Completion == nil {
		t.Fatal("attempt B completion missing after its own completion")
	}
}
