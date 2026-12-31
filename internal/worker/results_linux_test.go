package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func listingRequest(j *journal) connection.ResultReadRequest {
	a := j.state.Current.Assignment
	return connection.ResultReadRequest{RequestID: "12345678-1234-4234-8234-123456789abc", JobID: a.JobID, AttemptID: a.AttemptID, SpecHash: a.SpecHash, WorkerGeneration: a.WorkerGeneration, RequestToken: strings.Repeat("a", 43), Kind: "list", ExpiresAt: time.Now().Add(25 * time.Second)}
}

func TestResultListingPagesAreBoundedAndDetectChanges(t *testing.T) {
	j, _, output := completionFixture(t)
	defer j.Close()
	for i := 0; i < 100; i++ {
		// JSON escaping, rather than entry count, must also limit a page.
		name := fmt.Sprintf("%03d%s", i, strings.Repeat("<", 240))
		if err := os.WriteFile(filepath.Join(output, name), []byte("result"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	q := listingRequest(j)
	seen := map[string]bool{}
	for pages := 0; ; pages++ {
		listing, code := readResultListing(context.Background(), j.root, q)
		if code != "" || len(listing.Entries) == 0 || len(listing.Entries) > 64 {
			t.Fatal("invalid page", code)
		}
		body, _ := json.Marshal(connection.ResultReadReply{Version: 1, WorkerGeneration: q.WorkerGeneration, AttemptID: q.AttemptID, SpecHash: q.SpecHash, RequestToken: q.RequestToken, Listing: listing})
		if len(body) > 16384 {
			t.Fatal("reply exceeds backend limit")
		}
		for _, e := range listing.Entries {
			if seen[e.Name] || e.Kind != "file" || e.SizeBytes == nil || *e.SizeBytes != 6 || len(e.Version) != 64 {
				t.Fatal("duplicate or invalid metadata")
			}
			seen[e.Name] = true
		}
		if listing.NextCursor == nil {
			break
		}
		if pages > 100 {
			t.Fatal("cursor did not advance")
		}
		q.Cursor = listing.NextCursor
	}
	if len(seen) != 100 {
		t.Fatal("pagination lost entries")
	}
	if err := os.WriteFile(filepath.Join(output, "new"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, code := readResultListing(context.Background(), j.root, q); code != "RESULT_CHANGED" {
		t.Fatal("changed directory accepted", code)
	}
	q.Cursor = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, code := readResultListing(ctx, j.root, q); code != "RESULT_READ_FAILED" {
		t.Fatal("cancellation ignored")
	}
}

func TestResultListingRejectsUnsafePathsAndEntries(t *testing.T) {
	for _, kind := range []string{"traversal", "symlink", "hardlink", "fifo", "nested-link"} {
		t.Run(kind, func(t *testing.T) {
			j, _, output := completionFixture(t)
			defer j.Close()
			q := listingRequest(j)
			outside := filepath.Join(t.TempDir(), "secret")
			if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
				t.Fatal(err)
			}
			var err error
			target := filepath.Join(output, "entry")
			switch kind {
			case "traversal":
				q.Path = "../.."
			case "symlink":
				err = os.Symlink(outside, target)
			case "hardlink":
				err = os.Link(outside, target)
			case "fifo":
				err = syscall.Mkfifo(target, 0600)
			case "nested-link":
				err = os.Symlink(filepath.Dir(outside), target)
				q.Path = "entry/subdir"
			}
			if err != nil {
				t.Fatal(err)
			}
			if listing, code := readResultListing(context.Background(), j.root, q); code == "" || listing != nil {
				t.Fatal("unsafe entry accepted")
			}
		})
	}
}

func TestResultReadsBindHistoryRecheckPolicyAndScopeRejections(t *testing.T) {
	j, options, output := completionFixture(t)
	defer j.Close()
	q := listingRequest(j)
	if err := os.Mkdir(filepath.Join(output, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := j.completeOutput(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		acknowledge(t, j)
		if _, err := j.advanceExitRecord(j.slotRecord(0)); err != nil {
			t.Fatal(err)
		}
	}
	acknowledge(t, j) // History must remain readable without a current compute assignment.
	work := j.prepareResultReads([]connection.ResultReadRequest{q})
	if len(work) != 1 || work[0].denied != "" {
		t.Fatal("history inaccessible")
	}
	foreign := q
	foreign.SpecHash = strings.Repeat("f", 64)
	if got := j.prepareResultReads([]connection.ResultReadRequest{foreign}); len(got) != 1 || got[0].denied != "RESULT_READ_DENIED" {
		t.Fatal("foreign spec accepted")
	}
	expired := q
	expired.ExpiresAt = time.Now().Add(-time.Second)
	if len(j.prepareResultReads([]connection.ResultReadRequest{expired})) != 0 {
		t.Fatal("expired request accepted")
	}
	status := http.StatusOK
	wantDenied := false
	calls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/api/v1/agent/jobs/result-requests/"+q.RequestID || r.Header.Get("Authorization") == "" {
			t.Error("wrong listing destination/auth")
		}
		var reply connection.ResultReadReply
		if json.NewDecoder(r.Body).Decode(&reply) != nil || reply.RequestToken != q.RequestToken || reply.AttemptID != q.AttemptID {
			t.Error("wrong reply binding")
		}
		if wantDenied {
			if reply.Error != "RESULT_READ_DENIED" || reply.Listing != nil {
				t.Error("policy bypass")
			}
		} else if reply.Listing == nil || len(reply.Listing.Entries) != 1 || reply.Listing.Entries[0].Kind != "directory" {
			t.Error("missing directory listing")
		}
		w.WriteHeader(status)
		fmt.Fprint(w, `{"accepted":true}`)
	}))
	defer server.Close()
	options.ConfigPath, options.TokenPath = connectionFixture(t, options.StatePath, server)
	client, err := workerClient(options)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, code := range []int{200, 403, 409, 401} {
		status = code
		_, err := runResultRead(context.Background(), client, options, j.root, work[0])
		if (err != nil) != (code == 401) {
			t.Fatal("read rejection affected compute or revocation ignored", code, err)
		}
	}
	wantDenied = true
	status = 200
	if err := os.WriteFile(options.PolicyPath, []byte(`{"version":99}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := runResultRead(context.Background(), client, options, j.root, work[0]); err != nil {
		t.Fatal(err)
	}
	if calls != 5 {
		t.Fatal("reply was not delivered")
	}
}
