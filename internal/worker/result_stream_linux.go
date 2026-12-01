package worker

import (
	"context"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

type resultReadDone struct {
	id       string
	expires  time.Time
	consumed bool
	err      error
}

var singleResultRange = regexp.MustCompile(`^bytes=([0-9]*)-([0-9]*)$`)

func resultByteRange(raw *string, size int64) (start, length int64, ok bool) {
	if raw == nil {
		return 0, size, true
	}
	m := singleResultRange.FindStringSubmatch(*raw)
	if m == nil || (m[1] == "" && m[2] == "") {
		return 0, 0, false
	}
	parse := func(s string) (int64, bool) {
		if s == "" {
			return -1, true
		}
		n, e := strconv.ParseInt(s, 10, 64)
		return n, e == nil && n <= 9007199254740991
	}
	first, a := parse(m[1])
	last, b := parse(m[2])
	if !a || !b {
		return 0, 0, false
	}
	start = first
	if first < 0 {
		start = max(0, size-last)
	}
	end := size - 1
	if first >= 0 && last >= 0 {
		end = min(end, last)
	}
	return start, end - start + 1, start < size && end >= start
}

func streamResultFile(ctx context.Context, client *connection.Client, options Options, root *os.Root, item resultReadWork) (bool, error) {
	q := item.request
	reply := resultReply(item)
	var file *os.File
	if !resultReadAllowed(options) {
		reply.Error = "RESULT_READ_DENIED"
	}
	if reply.Error == "" {
		output, path, code := openResultOutput(root, q)
		reply.Error = code
		if code == "" {
			var err error
			var info os.FileInfo
			file, info, err = openResultEntry(output, path)
			output.Close()
			if err != nil {
				reply.Error = resultReadError(err)
			} else {
				defer file.Close()
				switch {
				case !info.Mode().IsRegular():
					reply.Error = "INVALID_RESULT_PATH"
				case info.Size() < 0 || info.Size() > 9007199254740991:
					reply.Error = "RESULT_READ_FAILED"
				case resultVersion(info) != q.FileVersion:
					reply.Error = "RESULT_CHANGED"
				default:
					reply.File = &connection.ResultFile{SizeBytes: info.Size(), Version: q.FileVersion}
				}
			}
		}
	}
	if !resultReadAllowed(options) {
		reply.File = nil
		reply.Error = "RESULT_READ_DENIED"
	}
	handshake, cancel := context.WithDeadline(ctx, q.ExpiresAt)
	grant, err := client.SendResultReply(handshake, q.RequestID, reply)
	cancel()
	if err != nil || reply.File == nil {
		return false, resultRevocation(err)
	}
	// Once granted, this command never replays an upload, even if the response is lost.
	start, length, valid := resultByteRange(q.Range, reply.File.SizeBytes)
	if !valid {
		return true, nil
	}
	transfer, stop := context.WithTimeout(ctx, time.Hour)
	defer stop()
	reader := &resultFileReader{section: io.NewSectionReader(file, start, length), file: file, version: q.FileVersion, ctx: transfer, started: time.Now()}
	reader.progress.Store(0)
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-transfer.Done():
				return
			case <-tick.C:
				if !resultReadAllowed(options) || !reader.unchanged() || time.Since(reader.started)-time.Duration(reader.progress.Load()) >= 30*time.Second {
					stop()
					return
				}
			}
		}
	}()
	// Recheck immediately before the first byte, not just on the watchdog interval.
	if !resultReadAllowed(options) || !reader.unchanged() {
		stop()
	}
	err = client.UploadResult(transfer, q.RequestID, grant, reader, length)
	stop()
	<-watched
	return true, resultRevocation(err)
}

// No WriterTo: net/http reads bounded buffers and backpressure reaches this descriptor.
type resultFileReader struct {
	section  *io.SectionReader
	file     *os.File
	version  string
	ctx      context.Context
	progress atomic.Int64
	started  time.Time
}

func (r *resultFileReader) unchanged() bool {
	info, err := r.file.Stat()
	return err == nil && resultVersion(info) == r.version
}
func (r *resultFileReader) Read(p []byte) (int, error) {
	if r.ctx.Err() != nil {
		return 0, r.ctx.Err()
	}
	if !r.unchanged() {
		return 0, fmt.Errorf("result changed")
	}
	n, err := r.section.Read(p)
	if !r.unchanged() {
		return 0, fmt.Errorf("result changed")
	}
	if n > 0 {
		r.progress.Store(time.Since(r.started).Nanoseconds())
	}
	return n, err
}
