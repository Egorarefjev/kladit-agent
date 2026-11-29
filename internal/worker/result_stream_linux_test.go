package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func TestResultByteRanges(t *testing.T) {
	for _, tc := range []struct {
		raw                 string
		size, start, length int64
		ok                  bool
	}{
		{"", 0, 0, 0, true}, {"", 1 << 40, 0, 1 << 40, true}, {"bytes=2-4", 10, 2, 3, true},
		{"bytes=8-99", 10, 8, 2, true}, {"bytes=3-", 10, 3, 7, true}, {"bytes=-3", 10, 7, 3, true}, {"bytes=-20", 10, 0, 10, true},
		{"bytes=10-", 10, 0, 0, false}, {"bytes=-0", 10, 0, 0, false}, {"bytes=0-", 0, 0, 0, false},
		{"bytes=4-2", 10, 0, 0, false}, {"bytes=1-2,4-5", 10, 0, 0, false}, {"bytes=9007199254740992-", 10, 0, 0, false},
	} {
		var raw *string
		if tc.raw != "" {
			raw = &tc.raw
		}
		start, length, ok := resultByteRange(raw, tc.size)
		if ok != tc.ok || (ok && (start != tc.start || length != tc.length)) {
			t.Fatalf("range %q: %d %d %v", tc.raw, start, length, ok)
		}
	}
}

func TestResultStreamingBinaryRangeAndGuards(t *testing.T) {
	j, options, output := completionFixture(t)
	defer j.Close()
	payload := bytes.Repeat([]byte{0, 255, 3, 4, 5}, 1<<18)
	file := filepath.Join(output, "result")
	if err := os.WriteFile(file, payload, 0600); err != nil {
		t.Fatal(err)
	}
	q := listingRequest(j)
	q.Kind = "file"
	q.Path = "result"
	info, _ := os.Stat(file)
	q.FileVersion = resultVersion(info)
	var uploads atomic.Int32
	grant := strings.Repeat("b", 43)
	var wanted []byte
	var expectedError string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/content") {
			uploads.Add(1)
			if r.Header.Get("X-Result-Token") != grant || r.Header.Get("Content-Type") != "application/octet-stream" || r.ContentLength != int64(len(wanted)) || len(r.TransferEncoding) != 0 {
				t.Error("wrong upload grant/framing")
			}
			data, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Equal(data, wanted) {
				t.Error("incorrect binary range")
			}
			fmt.Fprint(w, `{"accepted":true}`)
			return
		}
		var reply connection.ResultReadReply
		if json.NewDecoder(r.Body).Decode(&reply) != nil || reply.RequestToken != q.RequestToken {
			t.Error("wrong metadata binding")
		}
		if expectedError != "" {
			if reply.Error != expectedError || reply.File != nil {
				t.Error("unsafe metadata", reply.Error)
			}
			fmt.Fprint(w, `{"accepted":true}`)
			return
		}
		if reply.File == nil || reply.File.SizeBytes != int64(len(payload)) || reply.File.Version != q.FileVersion {
			t.Error("incorrect file metadata")
		}
		fmt.Fprintf(w, `{"accepted":true,"upload_token":%q}`, grant)
	}))
	defer server.Close()
	options.ConfigPath, options.TokenPath = connectionFixture(t, options.StatePath, server)
	client, err := workerClient(options)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, raw := range []string{"", "bytes=2-4", "bytes=100-", "bytes=-7"} {
		q.Range = nil
		if raw != "" {
			q.Range = &raw
		}
		start, length, _ := resultByteRange(q.Range, int64(len(payload)))
		wanted = payload[start : start+length]
		consumed, err := runResultRead(context.Background(), client, options, j.root, j.prepareResultReads([]connection.ResultReadRequest{q})[0])
		if !consumed || err != nil {
			t.Fatal("stream did not complete", err)
		}
	}
	before := uploads.Load()
	expectedError = "RESULT_CHANGED"
	q.FileVersion = strings.Repeat("f", 64)
	if consumed, err := runResultRead(context.Background(), client, options, j.root, j.prepareResultReads([]connection.ResultReadRequest{q})[0]); consumed || err != nil {
		t.Fatal("changed version granted")
	}
	expectedError = "RESULT_READ_DENIED"
	q.FileVersion = resultVersion(info)
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc/passwd", file); err != nil {
		t.Fatal(err)
	}
	_, _ = runResultRead(context.Background(), client, options, j.root, j.prepareResultReads([]connection.ResultReadRequest{q})[0])
	if uploads.Load() != before {
		t.Fatal("unsafe output uploaded")
	}
}

func TestResultFileReaderDetectsChangeAndCancellation(t *testing.T) {
	name := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(name, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	info, _ := f.Stat()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &resultFileReader{file: f, section: io.NewSectionReader(f, 0, info.Size()), version: resultVersion(info), ctx: ctx}
	if err := os.WriteFile(name, []byte("changed-content"), 0600); err != nil {
		t.Fatal(err)
	}
	if n, err := r.Read(make([]byte, 8)); n != 0 || err == nil {
		t.Fatal("changed bytes were exposed")
	}
	cancel()
	if _, err := r.Read(make([]byte, 8)); err != context.Canceled {
		t.Fatal("cancel ignored", err)
	}
}

func TestResultStreamPolicyRevocationAbortsBlockedUpload(t *testing.T) {
	j, options, output := completionFixture(t)
	defer j.Close()
	path := filepath.Join(output, "large")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(128 << 20); err != nil {
		t.Fatal(err)
	}
	f.Close()
	q := listingRequest(j)
	q.Kind = "file"
	q.Path = "large"
	info, _ := os.Stat(path)
	q.FileVersion = resultVersion(info)
	entered := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/content") {
			close(entered)
			<-release
			_, _ = io.Copy(io.Discard, r.Body)
			return
		}
		fmt.Fprintf(w, `{"accepted":true,"upload_token":%q}`, strings.Repeat("b", 43))
	}))
	defer server.Close()
	defer close(release)
	options.ConfigPath, options.TokenPath = connectionFixture(t, options.StatePath, server)
	client, err := workerClient(options)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	done := make(chan bool, 1)
	work := j.prepareResultReads([]connection.ResultReadRequest{q})[0]
	go func() {
		consumed, _ := runResultRead(context.Background(), client, options, j.root, work)
		done <- consumed
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("upload did not start")
	}
	if err := os.WriteFile(options.PolicyPath, []byte(`{"version":99}`), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case consumed := <-done:
		if !consumed {
			t.Fatal("grant was not consumed")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("revocation did not abort blocked upload")
	}
}
