package worker

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

type completion struct {
	Result     connection.JobResult `json:"result"`
	FinishedAt string               `json:"finished_at"`
}

// Completion is persisted independently of network ACKs, before a terminal report.
// This runs only after durable, identity-checked Docker exit evidence; it never starts Docker.
func (j *journal) completeOutput(ctx context.Context) error {
	for _, r := range j.allRecords() {
		if err := j.completeOutputRecord(r, ctx); err != nil {
			return err
		}
	}
	return nil
}
func (j *journal) completeOutputRecord(r *record, ctx context.Context) error {
	if r == nil || r.Runtime == nil || r.Runtime.Exit == nil || r.Runtime.Completion != nil || terminalState(r.Report.Event.State) {
		return nil
	}
	result := connection.JobResult{Status: "stored_on_worker", StorageID: "default"}
	relative := filepath.Join("jobs", r.Assignment.JobID, r.Assignment.AttemptID, "output")
	err := syncOutput(ctx, j, relative)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		result = connection.JobResult{Status: "failed"}
	}
	finished := time.Now().UTC()
	observed, _ := time.Parse(time.RFC3339Nano, r.Runtime.Exit.FinishedAt)
	if finished.Before(observed) {
		finished = observed
	}
	r.Runtime.Completion = &completion{Result: result, FinishedAt: finished.Format(time.RFC3339Nano)}
	return j.save() // Atomic record and directory fsync are already provided by the journal.
}

func completionOutcome(r *record) (string, string) {
	run := r.Runtime
	if run.StopReason == "TIMEOUT" || run.StopReason == "PREPARATION_TIMEOUT" {
		return "timed_out", run.StopReason
	}
	if run.StopReason != "" {
		return "cancelled", run.StopReason
	}
	if run.Completion.Result.Status == "failed" {
		return "failed", "RESULT_FAILED"
	}
	if run.Exit.OOMKilled {
		return "failed", "OOM_KILLED"
	}
	if run.Exit.ExitCode != 0 {
		return "failed", "EXIT_NONZERO"
	}
	return "succeeded", ""
}

func validCompletion(r *record) bool {
	c := r.Runtime.Completion
	event := r.Report.Event
	if c == nil {
		return event.State != "succeeded" && event.Result == nil
	}
	if r.Runtime.Exit == nil {
		return false
	}
	switch c.Result.Status {
	case "stored_on_worker":
		if c.Result.StorageID != "default" {
			return false
		}
	case "failed":
		if c.Result.StorageID != "" {
			return false
		}
	default:
		return false
	}
	finished, e1 := time.Parse(time.RFC3339Nano, c.FinishedAt)
	observed, e2 := time.Parse(time.RFC3339Nano, r.Runtime.Exit.FinishedAt)
	if e1 != nil || e2 != nil || finished.Before(observed) {
		return false
	}
	if !terminalState(event.State) {
		return event.Result == nil
	}
	state, reason := completionOutcome(r)
	return event.State == state && event.Reason == reason && event.FinishedAt == c.FinishedAt && event.Result != nil && *event.Result == c.Result
}

func syncOutput(ctx context.Context, j *journal, relative string) error {
	if err := privateOutput(j.root, relative); err != nil {
		return err
	}
	root, err := j.root.OpenRoot(relative)
	if err != nil {
		return err
	}
	defer root.Close()
	if err := syncResultTree(ctx, root, ".", 0); err != nil {
		return err
	}
	// Persist the directory entries linking the output into the private worker tree.
	for parent := filepath.Dir(relative); parent != "."; parent = filepath.Dir(parent) {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir, err := j.root.OpenFile(parent, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return err
		}
		err = dir.Sync()
		dir.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

// Stream directory batches; never load file contents or follow output links/devices.
func syncResultTree(ctx context.Context, root *os.Root, name string, depth int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > 64 {
		return fmt.Errorf("result directory nesting exceeds limit")
	}
	f, after, err := openResultEntry(root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	if after.IsDir() {
		for {
			entries, err := f.ReadDir(128)
			if err != nil && err != io.EOF {
				return err
			}
			for _, entry := range entries {
				if err := syncResultTree(ctx, root, filepath.Join(name, entry.Name()), depth+1); err != nil {
					return err
				}
			}
			if err == io.EOF {
				break
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return f.Sync()
}

// All result readers use the same no-follow/inode/hardlink boundary.
func openResultEntry(root *os.Root, name string) (*os.File, os.FileInfo, error) {
	before, err := root.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !before.IsDir() && !before.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("unsupported result entry")
	}
	flags := os.O_RDONLY | syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	if before.IsDir() {
		flags |= syscall.O_DIRECTORY
	}
	f, err := root.OpenFile(name, flags, 0)
	if err != nil {
		return nil, nil, err
	}
	after, err := f.Stat()
	if err != nil || !os.SameFile(before, after) || (after.Mode().IsRegular() && after.Sys().(*syscall.Stat_t).Nlink != 1) {
		f.Close()
		return nil, nil, fmt.Errorf("result entry changed or linked")
	}
	return f, after, nil
}
