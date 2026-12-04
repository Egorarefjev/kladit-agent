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
		if r.URL.Path != "/api/v1/agent/jobs/result-requests/"+workerGeneration+"/content" || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+testToken || r.Header.Get("X-Result-Token") != testToken || r.Header.Get("Content-Type") != "application/octet-stream" || r.Header.Get("User-Agent") != "kladit-agent/test" {
			t.Error("wrong result upload route or headers")
		}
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

func TestResultReplyACKAndBounds(t *testing.T) {
	for _, body := range []string{`{"accepted":true,"upload_token":"` + testToken + `"}`, `{"accepted":false}`, `{"accepted":true,"upload_token":"invalid"}`, strings.Repeat("x", 1025)} {
		t.Run(fmt.Sprint(len(body), body[:8]), func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/agent/jobs/result-requests/"+workerGeneration || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer "+testToken || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("User-Agent") != "kladit-agent/test" {
					t.Error("wrong result reply route or headers")
				}
				fmt.Fprint(w, body)
			}))
			defer server.Close()
			c := trustedClient(t, server)
			grant, err := c.SendResultReply(context.Background(), workerGeneration, ResultReadReply{File: &ResultFile{}})
			if strings.Contains(body, testToken) {
				if err != nil || grant != testToken {
					t.Fatal("valid upload grant rejected", err)
				}
			} else if err == nil || grant != "" {
				t.Fatal("invalid upload grant accepted")
			}
		})
	}
}
