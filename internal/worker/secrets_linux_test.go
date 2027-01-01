package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

const secretCanary = "kladit-test-secret-canary"

func allowSecret(t *testing.T, options Options) (policy.Worker, string) {
	t.Helper()
	source := filepath.Join(datasetFixture(t), "secret")
	if err := os.WriteFile(source, []byte(secretCanary), 0600); err != nil {
		t.Fatal(err)
	}
	p, err := policy.LoadWorker(options.PolicyPath)
	if err != nil {
		t.Fatal(err)
	}
	p.Secrets = map[string]string{"api-key": source}
	data, _ := json.Marshal(p)
	if err := os.WriteFile(options.PolicyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	return p, source
}
func assignSecretRefs(t *testing.T, j *journal, a *connection.JobAssignment, refs ...string) jobSpec {
	t.Helper()
	var spec jobSpec
	if err := json.Unmarshal(a.Spec, &spec); err != nil {
		t.Fatal(err)
	}
	spec.SecretRefs = refs
	a.Spec, _ = json.Marshal(spec)
	canonical, err := canonicalSpec(a.Spec)
	if err != nil {
		t.Fatal(err)
	}
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	j.state.Current.Assignment.Spec = a.Spec
	j.state.Current.Assignment.SpecHash = a.SpecHash
	j.state.Current.Report.SpecHash = a.SpecHash
	return spec
}
func TestSecretBindingPrivateMountAndRestart(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer func() { j.Close() }()
	p, source := allowSecret(t, options)
	spec := assignSecretRefs(t, j, &a, "api-key")
	if _, err := parseSpec(a, p); err != nil {
		t.Fatal(err)
	}
	if err := j.selectSecretsRecord(j.slotRecord(0), options, p, spec); err != nil {
		t.Fatal(err)
	}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	config := buildContainer(j.state.Current, spec, "/output-dir")
	mounted := config.HostConfig.Mounts[1]
	if mounted.Source != source || mounted.Target != "/run/secrets/api-key" || !mounted.ReadOnly || !mounted.BindOptions.NonRecursive {
		t.Fatal("unsafe secret mount")
	}
	for _, value := range []any{j.state, config, j.state.Current.Report} {
		data, _ := json.Marshal(value)
		if strings.Contains(string(data), secretCanary) {
			t.Fatal("secret bytes serialized")
		}
	}
	selected := j.state.Current.Runtime.Secrets[0]
	j.Close()
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Runtime.Secrets[0] != selected {
		t.Fatal("secret identity lost")
	}
	if err := os.WriteFile(source, []byte("rotated-in-place"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.selectSecretsRecord(j.slotRecord(0), options, p, spec); err == nil || err.Error() != "SECRET_CHANGED" {
		t.Fatal("rotation silently adopted", err)
	}
	p.Secrets["api-key"] = source + "-replacement"
	if err := os.WriteFile(p.Secrets["api-key"], nil, 0600); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(p.Secrets["api-key"])
	if err := j.selectSecretsRecord(j.slotRecord(0), options, p, spec); err == nil {
		t.Fatal("remapping adopted")
	}
}

func TestSecretDeniedFilesAndInputOverlap(t *testing.T) {
	for _, kind := range []string{"permissions", "symlink", "hardlink", "fifo", "directory", "token"} {
		t.Run(kind, func(t *testing.T) {
			j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
			defer j.Close()
			p, source := allowSecret(t, options)
			spec := assignSecretRefs(t, j, &a, "api-key")
			var err error
			switch kind {
			case "permissions":
				err = os.Chmod(source, 0644)
			case "symlink":
				err = os.Symlink(source, source+"-alias")
				p.Secrets["api-key"] = source + "-alias"
			case "hardlink":
				err = os.Link(source, source+"-alias")
			case "fifo":
				os.Remove(source)
				err = syscall.Mkfifo(source, 0600)
			case "directory":
				os.Remove(source)
				err = os.Mkdir(source, 0700)
			case "token":
				options.TokenPath = source
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := j.selectSecretsRecord(j.slotRecord(0), options, p, spec); err == nil || strings.Contains(err.Error(), source) || strings.Contains(err.Error(), secretCanary) {
				t.Fatal("unsafe source accepted or reflected")
			}
		})
	}
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	p, source := allowSecret(t, options)
	spec := assignInput(t, j, &a, "dataset")
	p.Inputs = map[string]string{"dataset": filepath.Dir(source)}
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err == nil {
		t.Fatal("input exposed an allowlisted secret")
	}
	spec = assignSecretRefs(t, j, &a, "api-key", "api-key")
	if _, err := parseSpec(a, p); err == nil {
		t.Fatal("duplicate secret refs accepted")
	}
}

func TestSecretValidationRetainsMalformedRejection(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer func() { j.Close() }()
	a.Spec = []byte(strings.Replace(string(a.Spec), `"secret_refs":[]`, `"secret_refs":42`, 1))
	canonical, _ := canonicalSpec(a.Spec)
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	j.state.Current.Assignment.Spec = a.Spec
	j.state.Current.Assignment.SpecHash = a.SpecHash
	j.state.Current.Report.SpecHash = a.SpecHash
	if err := j.emitRecord(j.slotRecord(0), "failed", "INVALID_JOB_SPEC", nil); err != nil {
		t.Fatal(err)
	}
	j.Close()
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report.Event.Reason != "INVALID_JOB_SPEC" || j.state.Current.Acked {
		t.Fatal("rejection lost")
	}
}

func TestSecretRevocationStopsWithoutReportACK(t *testing.T) {
	d, socket, engine := fakeRunnerDocker(t)
	defer d.close()
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	assignSecretRefs(t, j, &a, "api-key")
	p, _ := allowSecret(t, options)
	for i := 0; i < 2; i++ {
		if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	if j.state.Current.Report.Event.State != "running" {
		t.Fatal("workload did not start")
	}
	pending := j.state.Current.Report
	p.Secrets = nil
	data, _ := json.Marshal(p)
	if err := os.WriteFile(options.PolicyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, nil, false, nil); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Runtime.StopReason != "EXECUTION_DISABLED" || j.state.Current.Report != pending {
		t.Fatal("revocation lost or pending report mutated")
	}
	engine.mu.Lock()
	starts, terms := engine.starts, engine.terms
	engine.mu.Unlock()
	if starts != 1 || terms != 1 {
		t.Fatal("revocation repeated compute or did not stop it")
	}
}

func TestSecretBindingIsPerRecord(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	p, source := allowSecret(t, options)
	spec := assignSecretRefs(t, j, &a, "api-key")
	if err := j.selectSecretsRecord(j.slotRecord(0), options, p, spec); err != nil {
		t.Fatal(err)
	}
	first := j.slotRecord(0).Runtime.Secrets
	// A second record using the same secret pins its own binding; the
	// first binding must not be mutated or shared by pointer.
	second := &record{Assignment: a, Runtime: &execution{Phase: "preparing"}}
	j.setSlotRecord(1, second)
	if err := j.selectSecretsRecord(second, options, p, spec); err != nil {
		t.Fatal(err)
	}
	if len(second.Runtime.Secrets) != len(first) || second.Runtime.Secrets[0] != first[0] {
		t.Fatal("second record did not pin the same secret identity")
	}
	// Rotating the file fails only the second record's re-check; the
	// first record's pinned binding is untouched.
	if err := os.WriteFile(source, []byte("rotated-in-place"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := j.selectSecretsRecord(second, options, p, spec); err == nil || err.Error() != "SECRET_CHANGED" {
		t.Fatal("rotation adopted by second record", err)
	}
	if len(j.slotRecord(0).Runtime.Secrets) != len(first) || j.slotRecord(0).Runtime.Secrets[0] != first[0] {
		t.Fatal("failed re-check of second record mutated first binding")
	}
}
