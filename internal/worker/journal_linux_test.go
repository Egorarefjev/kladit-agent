package worker

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func TestJournalFitsValidWireSpecAndPendingLogs(t *testing.T) {
	for _, mode := range []string{"wire-escaping", "secret-bindings-with-logs"} {
		t.Run(mode, func(t *testing.T) {
			path := privateDir(t)
			j, err := openJournal(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if j != nil {
					j.Close()
				}
			}()
			a := runnerAssignment(t, j.state.Generation, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
			var spec jobSpec
			if err := json.Unmarshal(a.Spec, &spec); err != nil {
				t.Fatal(err)
			}
			p := policy.Worker{Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 1 << 30, TimeoutSeconds: 3600}, Secrets: map[string]string{}}
			if mode == "wire-escaping" {
				spec.Env = map[string]string{}
				for i := 0; i < 8; i++ {
					spec.Env[fmt.Sprintf("VALUE_%d", i)] = strings.Repeat("<", 1500)
				}
			} else {
				parent := datasetFixture(t)
				for i := 0; i < 7; i++ {
					parent = filepath.Join(parent, strings.Repeat("x", 240))
				}
				if err := os.MkdirAll(parent, 0700); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 32; i++ {
					id := fmt.Sprintf("key-%02d", i)
					spec.SecretRefs = append(spec.SecretRefs, id)
					p.Secrets[id] = filepath.Join(parent, id)
					if err := os.WriteFile(p.Secrets[id], []byte(secretCanary), 0600); err != nil {
						t.Fatal(err)
					}
				}
				encoded, err := json.Marshal(p)
				if err != nil || len(encoded) > 65536 {
					t.Fatal("fixture exceeds policy bound")
				}
			}
			// Backend JSON.stringify sends HTML characters literally in the bounded wire spec.
			var wire bytes.Buffer
			encoder := json.NewEncoder(&wire)
			encoder.SetEscapeHTML(false)
			if err := encoder.Encode(spec); err != nil {
				t.Fatal(err)
			}
			a.Spec = bytes.TrimSpace(wire.Bytes())
			canonical, err := canonicalSpec(a.Spec)
			if err != nil {
				t.Fatal(err)
			}
			a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
			if !connection.ValidJobAssignment(&a, j.state.Generation) {
				t.Fatal("fixture exceeds wire contract")
			}
			if _, err := parseSpec(a, p); err != nil {
				t.Fatal("fixture is not executable", err)
			}
			if err := j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
				t.Fatal("valid assignment cannot be journaled", err)
			}
			if mode == "secret-bindings-with-logs" {
				if err := j.selectSecretsRecord(j.slotRecord(0), Options{StatePath: path}, p, spec); err != nil {
					t.Fatal(err)
				}
				run := j.state.Current.Runtime
				run.Phase = "running"
				run.ContainerID = strings.Repeat("b", 64)
				run.ImageID = "sha256:" + strings.Repeat("a", 64)
				run.TimeoutSeconds = spec.TimeoutSeconds
				started := time.Now().UTC()
				run.StartedAt = started.Format(time.RFC3339Nano)
				run.Deadline = started.Add(time.Duration(spec.TimeoutSeconds) * time.Second).Format(time.RFC3339Nano)
				j.state.Current.Report.Event = connection.JobEvent{Seq: 2, State: "running", StartedAt: run.StartedAt, ContainerID: run.ContainerID}
				j.state.Current.Logs = &logState{Pending: &connection.JobLogChunk{Seq: 1, Stream: "stdout", Data: bytes.Repeat([]byte("x"), 8192)}, Bytes: 8192}
				if err := j.save(); err != nil {
					t.Fatal("bindings plus unacknowledged logs cannot be persisted", err)
				}
			}
			original, err := json.Marshal(j.state)
			if err != nil {
				t.Fatal(err)
			}
			j.Close()
			j, err = openJournal(path)
			if err != nil {
				t.Fatal("valid journal cannot resume", err)
			}
			restored, err := json.Marshal(j.state)
			if err != nil || !bytes.Equal(original, restored) {
				t.Fatal("pending state changed across restart")
			}
		})
	}
}

func TestJournalOversizeWritePreservesDurableState(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	generation := j.state.Generation
	if err := j.write("state.json", strings.Repeat("x", journalByteLimit)); err == nil {
		t.Fatal("oversized record was accepted")
	}
	var restored journalState
	if err := j.read("state.json", &restored); err != nil || restored.Generation != generation {
		t.Fatal("rejected write damaged durable state", err)
	}
}
