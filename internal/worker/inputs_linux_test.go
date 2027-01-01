package worker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func datasetFixture(t *testing.T) string {
	t.Helper()
	// Outside private /tmp: systemd's PrivateTmp and the Docker daemon see different trees.
	dir, err := os.MkdirTemp(".", "test-input-")
	if err != nil {
		t.Fatal(err)
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if err := os.WriteFile(filepath.Join(dir, "data"), []byte("dataset"), 0644); err != nil {
		t.Fatal(err)
	}
	return dir
}
func assignInput(t *testing.T, j *journal, a *connection.JobAssignment, id string) jobSpec {
	t.Helper()
	var spec jobSpec
	if err := json.Unmarshal(a.Spec, &spec); err != nil {
		t.Fatal(err)
	}
	spec.InputID = &id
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
func allowInput(t *testing.T, options Options, source string) policy.Worker {
	t.Helper()
	p, err := policy.LoadWorker(options.PolicyPath)
	if err != nil {
		t.Fatal(err)
	}
	p.Inputs = map[string]string{"dataset": source}
	data, _ := json.Marshal(p)
	if err := os.WriteFile(options.PolicyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	return p
}
func TestInputSelectionPinsIdentityAndRejectsUnsafeSources(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer func() { j.Close() }()
	source := datasetFixture(t)
	p := allowInput(t, options, source)
	spec := assignInput(t, j, &a, "dataset")
	if _, err := parseSpec(a, p); err != nil {
		t.Fatal("allowed input spec denied", err)
	}
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err != nil {
		t.Fatal(err)
	}
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	selected := *j.state.Current.Runtime.Input
	j.Close()
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if *j.state.Current.Runtime.Input != selected {
		t.Fatal("input binding lost on restart")
	}
	config := buildContainer(j.state.Current, spec, "/output-dir")
	c := containerFixture(config)
	if !matchesProfile(c, config) || len(config.HostConfig.Mounts) != 2 {
		t.Fatal("input profile invalid")
	}
	c.HostConfig.Mounts = append([]mount{}, config.HostConfig.Mounts...)
	c.HostConfig.Mounts[1].ReadOnly = false
	if matchesProfile(c, config) {
		t.Fatal("writable input adopted")
	}
	c.HostConfig.Mounts[1] = config.HostConfig.Mounts[1]
	c.HostConfig.Mounts[1].BindOptions.NonRecursive = false
	if matchesProfile(c, config) {
		t.Fatal("recursive input adopted")
	}
	p.Inputs["dataset"] = datasetFixture(t)
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err == nil {
		t.Fatal("remapped input adopted")
	}
	p.Inputs["dataset"] = source
	if err := os.Rename(source, source+"-old"); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(source + "-old")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err == nil {
		t.Fatal("replacement inode adopted")
	}
	for _, path := range []string{"/etc/ssh", "/run/credentials", "/", options.StatePath, filepath.Dir(options.StatePath), "/tmp/data"} {
		if resourceSourceAllowed(path, options) {
			t.Fatal("protected source permitted")
		}
	}
	p.Inputs["dataset"] = source + "-link"
	if err := os.Symlink(source, p.Inputs["dataset"]); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(p.Inputs["dataset"])
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err == nil {
		t.Fatal("symlink input accepted")
	}
}

func TestInputLostCreateRecoveryAndPolicyRevocation(t *testing.T) {
	d, socket, engine := fakeRunnerDocker(t)
	defer d.close()
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer func() { j.Close() }()
	options.DockerSocket = socket
	assignInput(t, j, &a, "dataset")
	allowInput(t, options, datasetFixture(t))
	engine.fault = "create-response"
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, nil); err != nil {
		t.Fatal(err)
	}
	j.Close()
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	// One tick starts the adopted created container; the next inspects its start.
	for i := 0; i < 2; i++ {
		if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	if j.state.Current.Report.Event.State != "running" {
		t.Fatal("lost create did not recover", j.state.Current.Report.Event.State, j.state.Current.Report.Event.Reason)
	}
	engine.mu.Lock()
	starts := engine.starts
	engine.mu.Unlock()
	if starts != 1 {
		t.Fatal("compute repeated")
	}
	allowInput(t, options, datasetFixture(t))
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, nil, false, nil); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Runtime.StopReason != "EXECUTION_DISABLED" {
		t.Fatal("remap did not stop workload")
	}
}

func TestInputValidationPreservesRejectedSpecReplay(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer func() { j.Close() }()
	a.Spec = []byte(strings.Replace(string(a.Spec), `"input_id":null`, `"input_id":42`, 1))
	canonical, _ := canonicalSpec(a.Spec)
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	j.state.Current.Assignment.Spec = a.Spec
	j.state.Current.Assignment.SpecHash = a.SpecHash
	j.state.Current.Report.SpecHash = a.SpecHash
	p, err := policy.LoadWorker(options.PolicyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parseSpec(a, p); err == nil {
		t.Fatal("malformed spec accepted")
	}
	if err := j.emitRecord(j.slotRecord(0), "failed", "INVALID_JOB_SPEC", nil); err != nil {
		t.Fatal(err)
	}
	pending := j.state.Current.Report
	j.Close()
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal("rejected spec cannot replay", err)
	}
	if j.state.Current.Report != pending || j.state.Current.Acked {
		t.Fatal("pending rejection changed")
	}
	acknowledge(t, j)
	if j.state.Current != nil {
		t.Fatal("rejection ACK did not free slot")
	}
}

func TestInputBindingIsPerRecord(t *testing.T) {
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	source := datasetFixture(t)
	p := allowInput(t, options, source)
	spec := assignInput(t, j, &a, "dataset")
	if err := j.selectInputRecord(j.slotRecord(0), options, p, spec); err != nil {
		t.Fatal(err)
	}
	first := *j.slotRecord(0).Runtime.Input
	// A second record using the same read-only input pins its own binding;
	// the first binding must not be mutated or shared by pointer.
	second := &record{Assignment: a, Runtime: &execution{Phase: "preparing"}}
	j.setSlotRecord(1, second)
	if err := j.selectInputRecord(second, options, p, spec); err != nil {
		t.Fatal(err)
	}
	if *j.slotRecord(0).Runtime.Input != first || *second.Runtime.Input != first {
		t.Fatal("second pinning changed the first record binding")
	}
	if j.slotRecord(0).Runtime.Input == second.Runtime.Input {
		t.Fatal("records share the same input binding pointer")
	}
	// Replacing the directory fails only the second record's re-check;
	// the first record's pinned binding is untouched.
	if err := os.Rename(source, source+"-old"); err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(source + "-old")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := j.selectInputRecord(second, options, p, spec); err == nil {
		t.Fatal("replacement adopted by second record")
	}
	if *j.slotRecord(0).Runtime.Input != first {
		t.Fatal("failed re-check of second record mutated first binding")
	}
}
