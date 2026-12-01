package connection

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

const ResultReadCapability = "jobs.results.read.v1"
const ResultStreamCapability = "jobs.results.stream.v1"

type ResultReadRequest struct {
	RequestID        string    `json:"request_id"`
	JobID            string    `json:"job_id"`
	AttemptID        string    `json:"attempt_id"`
	SpecHash         string    `json:"spec_hash"`
	WorkerGeneration string    `json:"worker_generation"`
	RequestToken     string    `json:"request_token"`
	Kind             string    `json:"kind"`
	Path             string    `json:"path"`
	FileVersion      string    `json:"version,omitempty"`
	Range            *string   `json:"range,omitempty"`
	Cursor           *string   `json:"cursor"`
	ExpiresAt        time.Time `json:"expires_at"`
}

type ResultEntry struct {
	Name      string `json:"name"`
	Kind      string `json:"kind"`
	SizeBytes *int64 `json:"size_bytes,omitempty"`
	Version   string `json:"version,omitempty"`
}
type ResultListing struct {
	Entries    []ResultEntry `json:"entries"`
	NextCursor *string       `json:"next_cursor"`
}
type ResultFile struct {
	SizeBytes int64  `json:"size_bytes"`
	Version   string `json:"version"`
}
type ResultReadReply struct {
	File             *ResultFile    `json:"file,omitempty"`
	Version          int            `json:"version"`
	WorkerGeneration string         `json:"worker_generation"`
	AttemptID        string         `json:"attempt_id"`
	SpecHash         string         `json:"spec_hash"`
	RequestToken     string         `json:"request_token"`
	Listing          *ResultListing `json:"listing,omitempty"`
	Error            string         `json:"error,omitempty"`
}

func ValidResultPath(path string) bool {
	if !utf8.ValidString(path) || utf8.RuneCountInString(path) > 1024 || strings.ContainsAny(path, "\\\x00") {
		return false
	}
	for _, c := range path {
		if c < 32 || c == 127 {
			return false
		}
	}
	if path == "" {
		return true
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}
func ValidResultReadRequest(r ResultReadRequest, generation string) bool {
	return ValidJobIdentity(r.RequestID) && ValidJobIdentity(r.JobID) && ValidJobIdentity(r.AttemptID) && r.WorkerGeneration == generation && jobHash.MatchString(r.SpecHash) && jobToken.MatchString(r.RequestToken) && (r.Kind == "list" || (r.Kind == "file" && jobHash.MatchString(r.FileVersion) && r.Path != "" && r.Cursor == nil)) && !r.ExpiresAt.IsZero() && (r.Cursor == nil || (len(*r.Cursor) <= 256 && len(*r.Cursor) > 0))
}

// Replies share the existing verified transport; read-scoped rejections are not control rejections.
func (c *Client) SendResultReply(ctx context.Context, id string, reply ResultReadReply) (string, error) {
	endpoint, err := url.Parse(c.endpoint)
	if err != nil || endpoint.Path != "/api/v1/agent/metrics" || endpoint.RawPath != "" || !ValidJobIdentity(id) {
		return "", fmt.Errorf("invalid result endpoint")
	}
	endpoint.Path = "/api/v1/agent/jobs/result-requests/" + id
	body, err := json.Marshal(reply)
	if err != nil || len(body) > 16384 {
		return "", fmt.Errorf("result reply exceeds its bound")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("invalid result reply")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "kladit-agent/"+c.version)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", &JobsError{}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1025))
	if resp.StatusCode != http.StatusOK {
		return "", &JobsError{Status: resp.StatusCode}
	}
	var ack struct {
		Accepted    bool   `json:"accepted"`
		UploadToken string `json:"upload_token"`
	}
	if err != nil || len(data) > 1024 || json.Unmarshal(data, &ack) != nil || !ack.Accepted {
		return "", &JobsError{}
	}
	if reply.File != nil && !jobToken.MatchString(ack.UploadToken) {
		return "", &JobsError{}
	}
	return ack.UploadToken, nil
}

// UploadResult uses the same TLS/origin/proxy/redirect policy with a separate caller budget.
// The reader is deliberately non-replayable; neither a lost ACK nor a redirect retries bytes.
func (c *Client) UploadResult(ctx context.Context, id, grant string, body io.Reader, size int64) error {
	if !ValidJobIdentity(id) || !jobToken.MatchString(grant) || size < 0 || size > 9007199254740991 {
		return fmt.Errorf("invalid result upload")
	}
	endpoint, err := url.Parse(c.endpoint)
	if err != nil || endpoint.Path != "/api/v1/agent/metrics" || endpoint.RawPath != "" {
		return fmt.Errorf("invalid result endpoint")
	}
	endpoint.Path = "/api/v1/agent/jobs/result-requests/" + id + "/content"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), io.NopCloser(body))
	if err != nil {
		return fmt.Errorf("invalid result upload")
	}
	req.ContentLength = size
	if size == 0 {
		req.Body = http.NoBody
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Result-Token", grant)
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("User-Agent", "kladit-agent/"+c.version)
	streamClient := *c.http
	streamClient.Timeout = 0 // Control/metrics keep their existing ten-second timeout.
	resp, err := streamClient.Do(req)
	if err != nil {
		return &JobsError{}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1025))
	if resp.StatusCode != http.StatusOK {
		return &JobsError{Status: resp.StatusCode}
	}
	var ack struct {
		Accepted bool `json:"accepted"`
	}
	if err != nil || len(data) > 1024 || json.Unmarshal(data, &ack) != nil || !ack.Accepted {
		return &JobsError{}
	}
	return nil
}
