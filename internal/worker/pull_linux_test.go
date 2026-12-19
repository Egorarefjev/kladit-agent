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
