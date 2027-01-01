package worker

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func TestPullRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var times []time.Duration
		d := dockerClient{http: &http.Client{Transport: telemetryTransport(func(*http.Request) (*http.Response, error) {
			times = append(times, time.Since(start))
			status := http.StatusTooManyRequests
			if len(times) == 2 {
				status = http.StatusServiceUnavailable
			}
			if len(times) == 3 {
				status = http.StatusOK
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(`{"status":"downloaded"}`))}, nil
		})}}
		if err := runImagePull(t.Context(), &d, "image", pullRetryDelays); err != nil {
			t.Fatal(err)
		}
		if len(times) != 3 || times[0] != 0 || times[1] != 2*time.Second || times[2] != 10*time.Second {
			t.Fatalf("unexpected POST times: %v", times)
		}
		times = nil
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := runImagePull(ctx, &d, "image", pullRetryDelays); err != errImageUnavailable || len(times) != 1 || ctx.Err() != context.DeadlineExceeded {
			t.Fatalf("retry exceeded deadline: %v %v", times, err)
		}
	})
}

func TestRecheckDropsPendingForCancelledAttemptOnly(t *testing.T) {
	pulls := newImagePulls(nil)
	now := time.Now()
	keyA := pullKey{attemptID: "12345678-1234-4234-8234-123456789bbb", generation: "gen", digest: "img"}
	keyB := pullKey{attemptID: "12345678-1234-4234-8234-123456789ccc", generation: "gen", digest: "img"}
	pulls.pending[keyA] = &pullRequest{key: keyA, deadline: now.Add(time.Minute)}
	pulls.pending[keyB] = &pullRequest{key: keyB, deadline: now.Add(time.Minute)}
	cancelled := &record{
		Assignment: connection.JobAssignment{AttemptID: keyA.attemptID, WorkerGeneration: "gen", PrepareDeadlineAt: now.Add(time.Minute)},
		Runtime:    &execution{Phase: "preparing", DesiredStop: "CANCEL_REQUESTED"},
	}
	pulls.recheck(cancelled, true, now)
	if _, ok := pulls.pending[keyA]; ok {
		t.Fatal("pending pull for cancelled attempt survived recheck")
	}
	if _, ok := pulls.pending[keyB]; !ok {
		t.Fatal("recheck dropped another attempt's pending pull")
	}
	pulls.recheck(nil, true, now)
	if len(pulls.pending) != 0 {
		t.Fatal("shutdown recheck did not drop all pending pulls")
	}
}

func TestSettleIgnoresStaleOutcomeAfterRequeue(t *testing.T) {
	pulls := newImagePulls(nil)
	now := time.Now()
	key := pullKey{attemptID: "12345678-1234-4234-8234-123456789bbb", generation: "gen", digest: "img"}
	qualifying := &record{
		Assignment: connection.JobAssignment{AttemptID: key.attemptID, WorkerGeneration: "gen", PrepareDeadlineAt: now.Add(time.Minute)},
		Runtime:    &execution{Phase: "preparing"},
	}
	// First launch (token 1) is cancelled, then a replacement launch
	// (token 2) for the same key starts.
	var firstCancelled, replacementCancelled bool
	pulls.active[key] = activePull{cancel: func() { firstCancelled = true }, token: 1}
	pulls.cancelKey(key)
	if !firstCancelled {
		t.Fatal("cancel did not cancel the first pull")
	}
	// A late outcome from the cancelled launch must not arm a completed
	// result when no pull is active.
	pulls.settle(pullOutcome{key: key, token: 1}, qualifying, true, now)
	if pulls.hasCompleted(key.attemptID) {
		t.Fatal("stale outcome stored a completed result")
	}
	pulls.active[key] = activePull{cancel: func() { replacementCancelled = true }, token: 2}
	// The same stale outcome must not cancel or overwrite the replacement.
	pulls.settle(pullOutcome{key: key, token: 1}, qualifying, true, now)
	if replacementCancelled {
		t.Fatal("stale outcome cancelled the replacement pull")
	}
	if _, ok := pulls.active[key]; !ok {
		t.Fatal("stale outcome removed the replacement pull")
	}
	if pulls.hasCompleted(key.attemptID) {
		t.Fatal("stale outcome stored a completed result for the replacement")
	}
	// The replacement's own outcome settles normally.
	pulls.settle(pullOutcome{key: key, token: 2}, qualifying, true, now)
	if !replacementCancelled {
		t.Fatal("current outcome did not settle the replacement pull")
	}
	if _, ok := pulls.active[key]; ok {
		t.Fatal("current outcome left the replacement pull active")
	}
	if !pulls.hasCompleted(key.attemptID) {
		t.Fatal("current outcome did not store a completed result")
	}
}

func TestPullStreamRetry(t *testing.T) {
	for _, first := range []string{
		`{"error":"registry: i/o timeout"}`,
		`{"errorDetail":{"message":"context deadline exceeded"}}`,
	} {
		t.Run(first, func(t *testing.T) {
			calls := 0
			d := dockerClient{http: &http.Client{Transport: telemetryTransport(func(*http.Request) (*http.Response, error) {
				calls++
				body := first
				if calls == 2 {
					body = `{"status":"downloaded"}`
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}
			if err := runImagePull(t.Context(), &d, "image", []time.Duration{0}); err != nil || calls != 2 {
				t.Fatalf("expected success on second pull, got %d calls, err %v", calls, err)
			}
		})
	}
}
