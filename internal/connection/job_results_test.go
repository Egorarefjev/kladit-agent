package connection

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestResultUploadSeparateBudgetNoReplayAndEmptyBody(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		data, err := io.ReadAll(r.Body)
		if err != nil || len(data) != 0 || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
			t.Error("empty upload framing")
		}
		time.Sleep(60 * time.Millisecond)
		fmt.Fprint(w, `{"accepted":true}`)
	}))
	defer server.Close()
	c := trustedClient(t, server)
	c.http.Timeout = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.UploadResult(ctx, workerGeneration, strings.Repeat("a", 43), strings.NewReader(""), 0); err != nil {
		t.Fatal("control timeout cut transfer", err)
	}
	if c.http.Timeout != 10*time.Millisecond {
		t.Fatal("control timeout mutated")
	}
	expired, stop := context.WithCancel(ctx)
	stop()
	if err := c.UploadResult(expired, workerGeneration, strings.Repeat("a", 43), strings.NewReader(""), 0); err == nil {
		t.Fatal("cancelled upload accepted")
	}
	if calls.Load() != 1 {
		t.Fatal("upload replayed")
	}
}
