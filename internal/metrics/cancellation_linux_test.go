package metrics

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCollectCancelsCPUSampling(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	for _, phase := range []string{"before sampling", "during sampling"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if phase == "before sampling" {
				cancel()
			} else {
				timer := time.AfterFunc(50*time.Millisecond, cancel)
				defer timer.Stop()
			}
			start := time.Now()
			_, err := Collect(ctx)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Collect returned %v; want cancellation", err)
			}
			if time.Since(start) >= 750*time.Millisecond {
				t.Fatal("cancellation waited for the full CPU sampling interval")
			}
		})
	}
}

func TestCollectCancellationDuringNvidia(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	t.Setenv("PATH", dir)
	t.Setenv("NVIDIA_STARTED", started)
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte("#!/bin/sh\n: > \"$NVIDIA_STARTED\"\nexec /bin/sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var collectErr error
	go func() {
		_, collectErr = Collect(ctx)
		close(done)
	}()
	defer func() { cancel(); <-done }()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatal("NVIDIA query did not start")
		case <-poll.C:
			if _, err := os.Stat(started); err != nil {
				continue
			}
			cancel()
			<-done
			if !errors.Is(collectErr, context.Canceled) {
				t.Fatalf("cancelled NVIDIA collection returned %v; want cancellation", collectErr)
			}
			return
		}
	}
}
