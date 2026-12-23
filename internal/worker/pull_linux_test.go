package worker

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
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
