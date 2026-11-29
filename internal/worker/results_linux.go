package worker

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type resultReadWork struct {
	request connection.ResultReadRequest
	denied  string
}

// Only the supervisor reads journals; tasks receive immutable bindings, never active state.
func (j *journal) prepareResultReads(requests []connection.ResultReadRequest) []resultReadWork {
	work := make([]resultReadWork, 0, len(requests))
	for _, q := range requests {
		if !connection.ValidResultReadRequest(q, j.state.Generation) || !time.Now().Before(q.ExpiresAt) {
			continue
		}
		item := resultReadWork{request: q}
		r, err := j.attemptRecord(q.AttemptID)
		if err != nil || r.Assignment.JobID != q.JobID || r.Assignment.SpecHash != q.SpecHash || r.Assignment.WorkerGeneration != q.WorkerGeneration {
			item.denied = "RESULT_READ_DENIED"
		} else if r.Runtime == nil || r.Runtime.Exit == nil {
			item.denied = "RESULT_NOT_READY"
		}
		work = append(work, item)
	}
	return work
}

func runResultRead(ctx context.Context, client *connection.Client, options Options, root *os.Root, item resultReadWork) (bool, error) {
	q := item.request
	if !time.Now().Before(q.ExpiresAt) {
		return false, nil
	}
	if q.Kind == "file" {
		return streamResultFile(ctx, client, options, root, item)
	}
	task, cancel := context.WithDeadline(ctx, q.ExpiresAt)
	defer cancel()
	reply := resultReply(item)
	if !resultReadAllowed(options) {
		reply.Error = "RESULT_READ_DENIED"
	}
	if reply.Error == "" {
		readCtx, done := context.WithTimeout(task, 2*time.Second)
		reply.Listing, reply.Error = readResultListing(readCtx, root, q)
		done()
	}
	if !resultReadAllowed(options) {
		reply.Listing = nil
		reply.Error = "RESULT_READ_DENIED"
	}
	_, err := client.SendResultReply(task, q.RequestID, reply)
	return false, resultRevocation(err)
}

func resultReply(item resultReadWork) connection.ResultReadReply {
	q := item.request
	return connection.ResultReadReply{Version: 1, WorkerGeneration: q.WorkerGeneration, AttemptID: q.AttemptID, SpecHash: q.SpecHash, RequestToken: q.RequestToken, Error: item.denied}
}
func resultReadAllowed(options Options) bool {
	p, err := policy.LoadWorker(options.PolicyPath)
	return err == nil && p.ExecuteAllowed()
}
func resultRevocation(err error) error {
	var rejected *connection.JobsError
	if errors.As(err, &rejected) && rejected.Status == 401 {
		return err
	}
	return nil
}

func resultVersion(info os.FileInfo) string {
	s := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%d:%d:%d:%d:%d:%d:%d", s.Dev, s.Ino, s.Size, s.Mode, s.Nlink, s.Mtim.Sec, s.Mtim.Nsec, s.Ctim.Sec, s.Ctim.Nsec))))
}

func readResultListing(ctx context.Context, root *os.Root, q connection.ResultReadRequest) (*connection.ResultListing, string) {
	output, path, code := openResultOutput(root, q)
	if code != "" {
		return nil, code
	}
	defer output.Close()
	dir, info, err := openResultEntry(output, path)
	if err != nil {
		return nil, resultReadError(err)
	}
	defer dir.Close()
	if !info.IsDir() {
		return nil, "INVALID_RESULT_PATH"
	}
	identity := sha256.Sum256([]byte(q.JobID + q.AttemptID + q.SpecHash + q.Path + resultVersion(info)))
	var offset uint64
	if q.Cursor != nil {
		raw, err := base64.RawURLEncoding.DecodeString(*q.Cursor)
		if err != nil || len(raw) != 40 {
			return nil, "INVALID_RESULT_PATH"
		}
		if string(raw[8:]) != string(identity[:]) {
			return nil, "RESULT_CHANGED"
		}
		offset = binary.BigEndian.Uint64(raw[:8])
		if offset > 9007199254740991 {
			return nil, "INVALID_RESULT_PATH"
		}
	}
	listing := &connection.ResultListing{Entries: []connection.ResultEntry{}}
	bytesUsed := 0
	for index := uint64(0); ; index++ {
		if ctx.Err() != nil {
			return nil, "RESULT_READ_FAILED"
		}
		names, err := dir.Readdirnames(1)
		if err == io.EOF {
			if index < offset {
				return nil, "RESULT_CHANGED"
			}
			break
		}
		if err != nil {
			return nil, "RESULT_READ_FAILED"
		}
		if index < offset {
			continue
		}
		name := names[0]
		if !connection.ValidResultPath(name) || strings.Contains(name, "/") || len(name) > 255 {
			return nil, "INVALID_RESULT_PATH"
		}
		f, child, err := openResultEntry(output, filepath.Join(path, name))
		if err != nil {
			return nil, resultReadError(err)
		}
		f.Close()
		entry := connection.ResultEntry{Name: name, Kind: "directory"}
		if child.Mode().IsRegular() {
			size := child.Size()
			if size < 0 || size > 9007199254740991 {
				return nil, "RESULT_READ_FAILED"
			}
			entry.Kind = "file"
			entry.SizeBytes = &size
			entry.Version = resultVersion(child)
		}
		encoded, _ := json.Marshal(entry)
		if len(listing.Entries) == 64 || bytesUsed+len(encoded)+1 > 14000 {
			raw := make([]byte, 40)
			binary.BigEndian.PutUint64(raw[:8], index)
			copy(raw[8:], identity[:])
			cursor := base64.RawURLEncoding.EncodeToString(raw)
			listing.NextCursor = &cursor
			break
		}
		listing.Entries = append(listing.Entries, entry)
		bytesUsed += len(encoded) + 1
	}
	after, err := output.Lstat(path)
	if err != nil || resultVersion(after) != resultVersion(info) {
		return nil, "RESULT_CHANGED"
	}
	return listing, ""
}

func resultReadError(err error) string {
	if errors.Is(err, os.ErrNotExist) {
		return "RESULT_MISSING"
	}
	return "RESULT_READ_DENIED"
}

func openResultOutput(root *os.Root, q connection.ResultReadRequest) (*os.Root, string, string) {
	if !connection.ValidResultPath(q.Path) {
		return nil, "", "INVALID_RESULT_PATH"
	}
	relative := filepath.Join("jobs", q.JobID, q.AttemptID, "output")
	if err := privateOutput(root, relative); err != nil {
		return nil, "", "RESULT_MISSING"
	}
	output, err := root.OpenRoot(relative)
	if err != nil {
		return nil, "", "RESULT_MISSING"
	}
	// Reject every symlink component, even if its target remains inside this output.
	path := "."
	for _, part := range strings.Split(filepath.Dir(q.Path), "/") {
		if part == "" || part == "." {
			continue
		}
		path = filepath.Join(path, part)
		f, info, err := openResultEntry(output, path)
		if err != nil {
			output.Close()
			return nil, "", resultReadError(err)
		}
		f.Close()
		if !info.IsDir() {
			output.Close()
			return nil, "", "INVALID_RESULT_PATH"
		}
	}
	path = q.Path
	if path == "" {
		path = "."
	}
	return output, path, ""
}
