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

type ResultReadRequest struct {
	RequestID        string    `json:"request_id"`
	JobID            string    `json:"job_id"`
	AttemptID        string    `json:"attempt_id"`
	SpecHash         string    `json:"spec_hash"`
	WorkerGeneration string    `json:"worker_generation"`
	RequestToken     string    `json:"request_token"`
	Kind             string    `json:"kind"`
	Path             string    `json:"path"`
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
type ResultReadReply struct {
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
	return ValidJobIdentity(r.RequestID) && ValidJobIdentity(r.JobID) && ValidJobIdentity(r.AttemptID) && r.WorkerGeneration == generation && jobHash.MatchString(r.SpecHash) && jobToken.MatchString(r.RequestToken) && r.Kind == "list" && !r.ExpiresAt.IsZero() && (r.Cursor == nil || (len(*r.Cursor) <= 256 && len(*r.Cursor) > 0))
}

// Replies share the existing verified transport; read-scoped rejections are not control rejections.
func (c *Client) SendResultListing(ctx context.Context, id string, reply ResultReadReply) error {
	endpoint, err := url.Parse(c.endpoint)
	if err != nil || endpoint.Path != "/api/v1/agent/metrics" || endpoint.RawPath != "" || !ValidJobIdentity(id) {
		return fmt.Errorf("invalid result endpoint")
	}
	endpoint.Path = "/api/v1/agent/jobs/result-requests/" + id
	body, err := json.Marshal(reply)
	if err != nil || len(body) > 16384 {
		return fmt.Errorf("result reply exceeds its bound")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("invalid result reply")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "kladit-agent/"+c.version)
	resp, err := c.http.Do(req)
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
