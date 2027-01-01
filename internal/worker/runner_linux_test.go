package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

func runnerAssignment(t *testing.T, generation, image string, argv ...string) connection.JobAssignment {
	t.Helper()
	a := assignmentFixture(generation)
	s := jobSpec{ServerID: a.JobID, Image: image, Argv: []string{"/bin/sh", "-c", "echo done > /output/done"}, CPUMillis: 100, MemoryBytes: 32 << 20, TimeoutSeconds: 30, Env: map[string]string{}, SecretRefs: []string{}, Network: "none"}
	if len(argv) > 0 {
		s.Argv = argv
	}
	s.ResultDestination.ServerID = s.ServerID
	s.ResultDestination.StorageID = "default"
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	a.Spec = data
	canonical, err := canonicalSpec(data)
	if err != nil {
		t.Fatal(err)
	}
	a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	return a
}
func runnerFixture(t *testing.T, image string, argv ...string) (*journal, Options, connection.JobAssignment) {
	t.Helper()
	path := privateDir(t)
	options := Options{StatePath: path, PolicyPath: filepath.Join(path, "policy.json")}
	p := policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": true}, Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 1 << 30, TimeoutSeconds: 3600}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(options.PolicyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	a := runnerAssignment(t, j.state.Generation, image, argv...)
	if err = j.accept(connection.JobsResponse{Assignment: &a}); err != nil {
		t.Fatal(err)
	}
	if err = j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: 1}}); err != nil {
		t.Fatal(err)
	}
	permit := time.Now().Add(20 * time.Second)
	a.StartPermitExpiresAt = &permit
	a.State = "preparing"
	a.AcknowledgedSeq = 1
	return j, options, a
}

// parallelFixture builds a two-slot journal with GPU assignments for
// distinct attempts on distinct GPUs, ready for preparing ticks.
func parallelFixture(t *testing.T, image string) (*journal, Options, []connection.JobAssignment) {
	t.Helper()
	installSyntheticNVIDIA(t)
	path := privateDir(t)
	options := Options{StatePath: path, PolicyPath: filepath.Join(path, "policy.json")}
	p := policy.Worker{Version: 1, Capabilities: map[string]bool{"jobs.execute": true}, Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 1 << 30, TimeoutSeconds: 3600}, MinFreeDiskBytes: 1, MinFreeMemoryBytes: 1, GPUs: []string{"GPU-a", "GPU-b"}, GPUIdleMemoryBytes: 16 << 20, MaxParallelGPUJobs: 2}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(options.PolicyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.setSlotCount(2); err != nil {
		t.Fatal(err)
	}
	var controls []connection.JobAssignment
	for slot, pair := range []struct{ attempt, gpu string }{
		{"12345678-1234-4234-8234-123456789bbb", "GPU-a"},
		{"12345678-1234-4234-8234-123456789ccc", "GPU-b"},
	} {
		a := connection.JobAssignment{JobID: "12345678-1234-4234-8234-123456789aaa", AttemptID: pair.attempt, WorkerGeneration: j.state.Generation, State: "assigned", PrepareDeadlineAt: time.Now().Add(10 * time.Minute)}
		gpu := pair.gpu
		minVRAM := uint64(1)
		spec := jobSpec{ServerID: a.JobID, Image: image, Argv: []string{"/bin/sh", "-c", "echo done > /output/done"}, CPUMillis: 100, MemoryBytes: 32 << 20, TimeoutSeconds: 30, Env: map[string]string{}, SecretRefs: []string{}, Network: "none", GPUUUID: &gpu, MinVRAMBytes: &minVRAM}
		spec.ResultDestination.ServerID = spec.ServerID
		spec.ResultDestination.StorageID = "default"
		data, err := json.Marshal(spec)
		if err != nil {
			t.Fatal(err)
		}
		a.Spec = data
		canonical, err := canonicalSpec(data)
		if err != nil {
			t.Fatal(err)
		}
		a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
		a.AssignmentToken = strings.Repeat("b", 43)
		if err = j.acceptSlot(slot, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: slot, SlotCount: 2, Assignment: &a}); err != nil {
			t.Fatal(err)
		}
		if err = j.acceptSlot(slot, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: slot, SlotCount: 2, ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: 1}}); err != nil {
			t.Fatal(err)
		}
		control := a
		control.State = "preparing"
		control.AcknowledgedSeq = 1
		permit := time.Now().Add(20 * time.Second)
		control.StartPermitExpiresAt = &permit
		controls = append(controls, control)
	}
	return j, options, controls
}

type fakeEngine struct {
	signals         chan string
	infoStarted     chan struct{}
	infoRelease     chan struct{}
	pullStarted     chan struct{}
	mu              sync.Mutex
	container       *containerInfo
	containers      map[string]*containerInfo
	createsByName   map[string]int
	startsByName    map[string]int
	termsByName     map[string]int
	killsByName     map[string]int
	creates, starts int
	pulls           int
	terms, kills    int
	fault           string
	config          containerConfig
	imageMissing    bool
	pullOK          bool
	pullBody        []byte
	pullBlock       bool
	arch            string
}

// exitContainer simulates a natural container exit with the given exit code.
func (f *fakeEngine) exitContainer(name string, exitCode int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[name]
	if !ok {
		return
	}
	c.State.Status = "exited"
	c.State.Running = false
	c.State.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	c.State.ExitCode = exitCode
	c.State.OOMKilled = false
}

// containerStatus returns the fake container state for name, or "" if absent.
func (f *fakeEngine) containerStatus(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[name]
	if !ok {
		return ""
	}
	return c.State.Status
}

func containerFixtureFor(name string, config containerConfig) *containerInfo {
	c := containerFixture(config)
	c.ID = fmt.Sprintf("%x", sha256.Sum256([]byte(name)))
	return c
}

func (f *fakeEngine) findContainerByID(id string) *containerInfo {
	for _, c := range f.containers {
		if c.ID == id {
			return c
		}
	}
	return nil
}

func containerFixture(config containerConfig) *containerInfo {
	c := &containerInfo{ID: strings.Repeat("b", 64), Image: config.Image, HostConfig: config.HostConfig}
	c.Config.Labels = config.Labels
	c.Config.User = config.User
	c.Config.WorkingDir = config.WorkingDir
	c.Config.Entrypoint = config.Entrypoint
	c.Config.Cmd = config.Cmd
	c.Config.Env = config.Env
	c.State.Status = "created"
	return c
}

func fakeRunnerDocker(t *testing.T) (*dockerClient, string, *fakeEngine) {
	t.Helper()
	f := &fakeEngine{signals: make(chan string, 2), containers: make(map[string]*containerInfo), createsByName: make(map[string]int), startsByName: make(map[string]int), termsByName: make(map[string]int), killsByName: make(map[string]int)}
	socket := filepath.Join(privateDir(t), "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		if r.URL.Path == "/info" && f.infoRelease != nil {
			started, release := f.infoStarted, f.infoRelease
			f.mu.Unlock()
			select {
			case started <- struct{}{}:
			case <-r.Context().Done():
				return
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			f.mu.Lock()
		}
		defer f.mu.Unlock()
		switch {
		case r.Method == "GET" && r.URL.Path == "/info":
			json.NewEncoder(w).Encode(engineInfo())
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/images/"):
			if f.imageMissing {
				w.WriteHeader(404)
				return
			}
			image := imageInfo{ID: "sha256:" + strings.Repeat("a", 64), OS: "linux", Architecture: runtime.GOARCH}
			if f.arch != "" {
				image.Architecture = f.arch
			}
			if f.fault == "image-profile" {
				image.Config.Volumes = map[string]json.RawMessage{"/unexpected": json.RawMessage(`{}`)}
			}
			json.NewEncoder(w).Encode(image)
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/containers/") && strings.HasSuffix(r.URL.Path, "/json"):
			name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/containers/"), "/json")
			if c, ok := f.containers[name]; ok {
				json.NewEncoder(w).Encode(c)
				return
			}
			if f.container == nil || len(f.containers) > 0 {
				w.WriteHeader(404)
				return
			}
			json.NewEncoder(w).Encode(f.container)
		case r.Method == "POST" && r.URL.Path == "/images/create":
			f.pulls++
			if f.pullBlock {
				if f.pullStarted != nil {
					select {
					case f.pullStarted <- struct{}{}:
					default:
					}
				}
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				f.mu.Unlock()
				<-r.Context().Done()
				f.mu.Lock()
				return
			}
			if f.fault == "missing-image" {
				w.WriteHeader(404)
				return
			}
			if f.pullOK {
				f.imageMissing = false
			}
			w.Write(f.pullBody)
		case r.Method == "POST" && r.URL.Path == "/containers/create":
			name := r.URL.Query().Get("name")
			f.creates++
			if name != "" {
				f.createsByName[name]++
			}
			if name != "" {
				if _, exists := f.containers[name]; exists {
					w.WriteHeader(409)
					return
				}
			} else if f.container != nil {
				w.WriteHeader(409)
				return
			}
			f.config = containerConfig{}
			if json.NewDecoder(r.Body).Decode(&f.config) != nil {
				t.Error("invalid config")
			}
			var c *containerInfo
			if name != "" {
				c = containerFixtureFor(name, f.config)
				f.containers[name] = c
				if len(f.containers) == 1 {
					f.container = c
				}
			} else {
				c = containerFixture(f.config)
				f.container = c
			}
			if f.fault == "create-response" {
				w.WriteHeader(500)
				return
			}
			json.NewEncoder(w).Encode(map[string]string{"Id": c.ID})
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/start"):
			f.starts++
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/containers/"), "/start")
			target := f.findContainerByID(id)
			if target != nil {
				for name, c := range f.containers {
					if c == target {
						f.startsByName[name]++
					}
				}
				target.State.Status = "running"
				target.State.Running = true
				target.State.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
			} else if f.container != nil {
				f.container.State.Status = "running"
				f.container.State.Running = true
				f.container.State.StartedAt = time.Now().UTC().Format(time.RFC3339Nano)
			}
			if f.fault == "start-response" {
				w.WriteHeader(500)
				return
			}
			w.WriteHeader(204)
		case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/logs"):
			w.WriteHeader(200)
		case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/kill"):
			signal := r.URL.Query().Get("signal")
			select {
			case f.signals <- signal:
			default:
			}
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/containers/"), "/kill")
			target := f.findContainerByID(id)
			if target != nil {
				for name, c := range f.containers {
					if c == target {
						if signal == "TERM" {
							f.termsByName[name]++
						} else if signal == "KILL" {
							f.killsByName[name]++
						}
					}
				}
			} else {
				target = f.container
			}
			if signal == "TERM" {
				f.terms++
			} else if signal == "KILL" {
				f.kills++
			} else {
				t.Error("unexpected signal")
			}
			if signal == "KILL" || f.fault != "ignore-term" {
				if target != nil {
					target.State.Status = "exited"
					target.State.Running = false
					target.State.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
					target.State.ExitCode = 143
					if signal == "KILL" {
						target.State.ExitCode = 137
					}
				}
			}
			w.WriteHeader(204)
		default:
			t.Errorf("unexpected Docker operation %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
		}
	})}
	go server.Serve(listener)
	d := newDocker(socket)
	t.Cleanup(func() { d.close(); server.Close() })
	return d, socket, f
}

// pullDriver emulates one supervisor loop iteration: recheck, tick, launch the background
// pull and settle its result, using the real coordinator with short injected retry delays.
func pullDriver(t *testing.T, j *journal, d *dockerClient, options Options, a *connection.JobAssignment, enabled bool, pulls *imagePulls) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pulls.recheck(j.slotRecord(0), true, time.Now())
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, a, enabled, pulls); err != nil {
		t.Fatal(err)
	}
	var calls sync.WaitGroup
	pulls.launch(ctx, d, &calls, time.Now())
	if !pulls.isActive(a.AttemptID) {
		return
	}
	select {
	case outcome := <-pulls.outcomes:
		calls.Wait()
		pulls.settle(outcome, j.slotRecord(0), true, time.Now())
	case <-time.After(15 * time.Second):
		t.Fatal("image pull did not finish")
	}
}

func TestRunnerCreateStartFaultsAndRestart(t *testing.T) {
	for _, fault := range []string{"missing-image", "image-profile", "none", "create-response", "start-response", "before-start", "missing-after-intent", "foreign-container"} {
		t.Run(fault, func(t *testing.T) {
			d, socket, f := fakeRunnerDocker(t)
			j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
			options.DockerSocket = socket
			f.mu.Lock()
			f.fault = fault
			f.imageMissing = fault == "missing-image"
			if fault == "before-start" || fault == "missing-after-intent" || fault == "foreign-container" {
				r := j.state.Current
				r.Runtime.ImageID = "sha256:" + strings.Repeat("a", 64)
				r.Runtime.ContainerID = strings.Repeat("b", 64)
				r.Runtime.TimeoutSeconds = 30
				r.Runtime.Phase = "start_intent"
				config := buildContainer(r, jobSpec{Argv: []string{"/bin/sh", "-c", "echo done > /output/done"}, CPUMillis: 100, MemoryBytes: 32 << 20, Network: "none"}, filepath.Join(options.StatePath, "jobs", a.JobID, a.AttemptID, "output"))
				c := containerFixture(config)
				f.container = c
				if fault == "missing-after-intent" {
					f.container = nil
				}
				if fault == "foreign-container" {
					c.Config.Labels = map[string]string{}
				}
				if err := j.save(); err != nil {
					t.Fatal(err)
				}
			}
			f.mu.Unlock()
			pulls := newImagePulls([]time.Duration{10 * time.Millisecond, 10 * time.Millisecond})
			for i := 0; i < 4; i++ {
				pullDriver(t, j, d, options, &a, true, &pulls)
				if err := j.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				j, err = openJournal(options.StatePath)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer j.Close()
			f.mu.Lock()
			if fault == "image-profile" || fault == "missing-image" {
				reason := "IMAGE_PROFILE_UNSUPPORTED"
				if fault == "missing-image" {
					reason = "IMAGE_UNAVAILABLE"
				}
				creates, starts := f.creates, f.starts
				f.mu.Unlock()
				if creates != 0 || starts != 0 || j.state.Current.Report.Event.State != "failed" || j.state.Current.Report.Event.Reason != reason {
					t.Fatal("unsupported image did not fail durably")
				}
				return
			}
			if fault == "before-start" || fault == "missing-after-intent" || fault == "foreign-container" {
				if f.starts != 0 || j.state.Current.Report.Event.State != "unknown" {
					f.mu.Unlock()
					t.Fatal("ambiguous start was retried")
				}
				f.mu.Unlock()
				return
			}
			creates, starts, pullCount := f.creates, f.starts, f.pulls
			h := f.config.HostConfig
			f.mu.Unlock()
			if creates != 1 || starts != 1 || pullCount != 0 || j.state.Current.Report.Event.State != "running" {
				t.Fatalf("duplicate/lost start or unnecessary pull: creates=%d starts=%d pulls=%d state=%s", creates, starts, pullCount, j.state.Current.Report.Event.State)
			}
			if h.RestartPolicy.Name != "no" || h.AutoRemove || h.Privileged || !h.ReadonlyRootfs || h.MemorySwap != h.Memory || h.PidsLimit != 128 || h.CPUQuota != 10000 || h.NetworkMode != "none" || len(h.CapDrop) != 1 || h.CapDrop[0] != "ALL" || len(h.Mounts) != 1 || h.Mounts[0].Target != "/output" {
				t.Fatal("unsafe container profile")
			}
			report := j.state.Current.Report
			if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, &pulls); err != nil || j.state.Current.Report != report {
				t.Fatal("unacknowledged event changed")
			}
			if err := j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: report.Event.Seq}}); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			f.container.State.Status = "exited"
			f.container.State.Running = false
			f.container.State.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
			f.mu.Unlock()
			if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, &pulls); err != nil {
				t.Fatal(err)
			}
			f.mu.Lock()
			starts = f.starts
			f.mu.Unlock()
			if j.state.Current.Report.Event.State != "finalizing" || starts != 1 {
				t.Fatal("exited container restarted or reported success before results")
			}
		})
	}
}

func TestRunnerPullStream(t *testing.T) {
	bigLine := []byte(`{"status":"` + strings.Repeat("x", 20*1024) + `","id":"` + strings.Repeat("a", 64) + `"}` + "\n")
	stream := bytes.Repeat(bigLine, 60)
	stream = stream[:len(stream)-1]
	longLine := []byte(`{"status":"` + strings.Repeat("x", pullLineLimit-11) + `"}` + "\n")
	totalLine := []byte(`{"status":"` + strings.Repeat("y", 40*1024) + `"}` + "\n")
	overTotal := bytes.Repeat(totalLine, pullTotalLimit/len(totalLine)+2)
	for _, test := range []struct {
		name        string
		setup       func(f *fakeEngine)
		wantState   string
		wantReason  string
		wantCreates int
		wantPulls   int
	}{
		{"stream", func(f *fakeEngine) {
			f.imageMissing, f.pullOK, f.pullBody = true, true, stream
		}, "running", "", 1, 1},
		{"error-200", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = []byte(`{"error":"boom","errorDetail":{"message":"PULL-SECRET-MARKER"}}` + "\n")
		}, "failed", "IMAGE_UNAVAILABLE", 0, 3},
		{"access-denied", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = []byte(`{"error":"pull access denied","errorDetail":{"message":"PULL-SECRET-MARKER"}}` + "\n")
		}, "failed", "IMAGE_UNAVAILABLE", 0, 1},
		{"detail-only", func(f *fakeEngine) {
			f.imageMissing, f.pullOK = true, true
			f.pullBody = []byte(`{"errorDetail":{"message":"denied"}}`)
		}, "failed", "IMAGE_UNAVAILABLE", 0, 1},
		{"invalid-progress", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = []byte("null")
		}, "failed", "IMAGE_UNAVAILABLE", 0, 3},
		{"missing-after-success", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = []byte(`{"status":"downloaded"}`)
		}, "failed", "IMAGE_UNAVAILABLE", 0, 1},
		{"line-limit", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = longLine
		}, "failed", "IMAGE_UNAVAILABLE", 0, 3},
		{"total-limit", func(f *fakeEngine) {
			f.imageMissing = true
			f.pullBody = overTotal
		}, "failed", "IMAGE_UNAVAILABLE", 0, 3},
		{"empty", func(f *fakeEngine) {
			f.imageMissing = true
		}, "failed", "IMAGE_UNAVAILABLE", 0, 3},
		{"wrong-arch", func(f *fakeEngine) {
			f.imageMissing, f.pullOK, f.pullBody, f.arch = true, true, stream, "s390x"
		}, "failed", "IMAGE_PROFILE_UNSUPPORTED", 0, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, socket, f := fakeRunnerDocker(t)
			j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
			options.DockerSocket = socket
			f.mu.Lock()
			test.setup(f)
			f.mu.Unlock()
			pulls := newImagePulls([]time.Duration{10 * time.Millisecond, 10 * time.Millisecond})
			for i := 0; i < 4; i++ {
				pullDriver(t, j, d, options, &a, true, &pulls)
				if err := j.Close(); err != nil {
					t.Fatal(err)
				}
				var err error
				j, err = openJournal(options.StatePath)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer j.Close()
			f.mu.Lock()
			creates, pullCount := f.creates, f.pulls
			f.mu.Unlock()
			event := j.state.Current.Report.Event
			if event.State != test.wantState || event.Reason != test.wantReason || creates != test.wantCreates || pullCount != test.wantPulls {
				t.Fatalf("state=%s reason=%s creates=%d pulls=%d", event.State, event.Reason, creates, pullCount)
			}
			if test.name == "error-200" && (strings.Contains(event.Reason, "PULL-SECRET-MARKER") || strings.Contains(event.Reason, "boom")) {
				t.Fatal("pull error text leaked into the report")
			}
		})
	}
}

func TestRunnerPullCancel(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	f.mu.Lock()
	f.imageMissing = true
	f.pullBlock = true
	f.pullStarted = make(chan struct{}, 1)
	f.mu.Unlock()
	pulls := newImagePulls([]time.Duration{time.Millisecond})
	var calls sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &a, true, &pulls); err != nil {
		t.Fatal(err)
	}
	pulls.launch(ctx, d, &calls, time.Now())
	select {
	case <-f.pullStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("pull did not start")
	}
	// Docker may expose the image before the final stream message.
	f.mu.Lock()
	f.imageMissing = false
	f.mu.Unlock()
	// Many ticks while the pull is blocked must not block and must not start a second POST.
	for i := 0; i < 3; i++ {
		if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &a, true, &pulls); err != nil {
			t.Fatal(err)
		}
		pulls.launch(ctx, d, &calls, time.Now())
	}
	f.mu.Lock()
	repeated := f.pulls
	f.mu.Unlock()
	if repeated != 1 {
		t.Fatalf("blocked pull was repeated: pulls=%d", repeated)
	}
	// A control cancel drops the in-flight pull without waiting on its result channel.
	a.CancelRequested = true
	if err := j.controlRecord(j.slotRecord(0), &a, true); err != nil {
		t.Fatal(err)
	}
	pulls.recheck(j.slotRecord(0), true, time.Now())
	calls.Wait()
	f.mu.Lock()
	creates, starts, pullCount := f.creates, f.starts, f.pulls
	f.mu.Unlock()
	if j.state.Current.Report.Event.State != "preparing" || creates != 0 || starts != 0 || pullCount != 1 {
		t.Fatalf("cancelled pull continued: state=%s creates=%d starts=%d pulls=%d", j.state.Current.Report.Event.State, creates, starts, pullCount)
	}
}

func TestRunnerPullPermitExpiryGatesStart(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	f.mu.Lock()
	f.imageMissing, f.pullOK, f.pullBody = true, true, []byte(`{"status":"pulled"}`+"\n")
	f.mu.Unlock()
	pulls := newImagePulls([]time.Duration{10 * time.Millisecond})
	pullDriver(t, j, d, options, &a, true, &pulls)
	past := time.Now().Add(-time.Second)
	a.StartPermitExpiresAt = &past
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, &pulls); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	creates, starts := f.creates, f.starts
	f.mu.Unlock()
	if creates != 0 || starts != 0 || j.state.Current.Report.Event.State != "preparing" {
		t.Fatal("an expired permit started work")
	}
	permit := time.Now().Add(20 * time.Second)
	a.StartPermitExpiresAt = &permit
	for i := 0; i < 3; i++ {
		pullDriver(t, j, d, options, &a, true, &pulls)
	}
	f.mu.Lock()
	creates, starts, pullCount := f.creates, f.starts, f.pulls
	f.mu.Unlock()
	if creates != 1 || starts != 1 || pullCount != 1 || j.state.Current.Report.Event.State != "running" {
		t.Fatalf("a fresh permit did not start exactly once: creates=%d starts=%d pulls=%d state=%s", creates, starts, pullCount, j.state.Current.Report.Event.State)
	}
}

func TestRunnerPullLateOutcomeDiscardedAfterAssignmentChange(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	f.mu.Lock()
	f.imageMissing = true
	f.pullBlock = true
	f.pullStarted = make(chan struct{}, 1)
	f.mu.Unlock()
	pulls := newImagePulls([]time.Duration{time.Millisecond})
	var calls sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &a, true, &pulls); err != nil {
		t.Fatal(err)
	}
	pulls.launch(ctx, d, &calls, time.Now())
	select {
	case <-f.pullStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("pull did not start")
	}
	// The attempt is reported failed, acknowledged into a tombstone and replaced while its pull runs.
	if err := j.emitRecord(j.slotRecord(0), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	if err := j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: j.state.Current.Report.Event.Seq}}); err != nil {
		t.Fatal(err)
	}
	next := a
	next.AttemptID = "12345678-1234-4234-8234-123456789ccc"
	next.State = "assigned"
	next.AcknowledgedSeq = 0
	next.StartPermitExpiresAt = nil
	if err := j.accept(connection.JobsResponse{Assignment: &next}); err != nil {
		t.Fatal(err)
	}
	// The assignment change cancels the stale pull; its late result must be discarded.
	done := pulls.outcomes
	pulls.recheck(j.slotRecord(0), true, time.Now())
	calls.Wait()
	pulls.settle(<-done, j.slotRecord(0), true, time.Now())
	if pulls.hasCompleted(a.AttemptID) {
		t.Fatal("a stale pull result armed a failure")
	}
	// The replacement attempt is intact and can request its own pull.
	control := next
	control.State = "preparing"
	control.AcknowledgedSeq = 1
	permit := time.Now().Add(20 * time.Second)
	control.StartPermitExpiresAt = &permit
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &control, true, &pulls); err != nil {
		t.Fatal(err)
	}
	if pulls.requestFor(next.AttemptID) != nil {
		t.Fatal("pull requested before the backend acknowledged preparation")
	}
	if err := j.accept(connection.JobsResponse{
		ACK:        &connection.JobACK{AttemptID: next.AttemptID, Seq: control.AcknowledgedSeq},
		Assignment: &control,
	}); err != nil {
		t.Fatal(err)
	}
	if err := j.tickRecord(j.slotRecord(0), ctx, d, options, &control, true, &pulls); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	creates, starts := f.creates, f.starts
	f.mu.Unlock()
	r := j.state.Current
	if creates != 0 || starts != 0 || r == nil || r.Assignment.AttemptID != next.AttemptID || r.Report.Event.State != "preparing" {
		t.Fatal("a stale pull result corrupted the replacement attempt")
	}
	if pulls.requestFor(next.AttemptID) == nil {
		t.Fatal("the replacement attempt did not request its own pull")
	}
}

func TestRunnerRestartInspectsBeforePull(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	options.DockerSocket = socket
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	j, err = openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	pulls := newImagePulls([]time.Duration{10 * time.Millisecond})
	for i := 0; i < 3; i++ {
		pullDriver(t, j, d, options, &a, true, &pulls)
	}
	f.mu.Lock()
	creates, starts, pullCount := f.creates, f.starts, f.pulls
	f.mu.Unlock()
	if pullCount != 0 {
		t.Fatalf("a restart pulled despite a cached image: pulls=%d", pullCount)
	}
	if creates != 1 || starts != 1 || j.state.Current.Report.Event.State != "running" {
		t.Fatalf("a restart did not adopt the cached image: creates=%d starts=%d state=%s", creates, starts, j.state.Current.Report.Event.State)
	}
}

func TestPullLimitBounds(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := pullLimit(now, now.Add(10*time.Minute)); got != pullBudget {
		t.Fatalf("distant deadline limit: %v", got)
	}
	if got := pullLimit(now, now.Add(30*time.Second)); got != 30*time.Second {
		t.Fatalf("near deadline limit: %v", got)
	}
	if got := pullLimit(now, now.Add(-time.Second)); got >= 0 {
		t.Fatal("an expired deadline must not launch a pull")
	}
}

func TestRunnerRejectsSpecAndRuntimeOverrides(t *testing.T) {
	p := policy.Worker{Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 1 << 30, TimeoutSeconds: 3600}}
	a := runnerAssignment(t, "12345678-1234-4234-8234-123456789abc", "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	if _, err := parseSpec(a, p); err != nil {
		t.Fatal(err)
	}
	for _, replacement := range []struct{ old, new string }{
		{`"network":"none"`, `"network":"host"`},
		{`"env":{}`, `"env":{"ROCR_VISIBLE_DEVICES":"all"}`},
		{`"env":{}`, `"env":{"HIP_VISIBLE_DEVICES":"all"}`},
		{`"env":{}`, `"env":{"GPU_DEVICE_ORDINAL":"all"}`},
		{`"env":{}`, `"env":{"AMD_VISIBLE_DEVICES":"all"}`},
		{`"env":{}`, `"env":{"HSA_OVERRIDE_GFX_VERSION":"11.0.0"}`}, {`"env":{}`, `"env":{"NVIDIA_VISIBLE_DEVICES":"all"}`}, {`"input_id":null`, `"input_id":"arbitrary"`}, {`"secret_refs":[]`, `"secret_refs":["machine-token"]`},
	} {
		bad := a
		bad.Spec = json.RawMessage(strings.Replace(string(a.Spec), replacement.old, replacement.new, 1))
		canonical, _ := canonicalSpec(bad.Spec)
		bad.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
		if _, err := parseSpec(bad, p); err == nil {
			t.Fatal("unsafe spec accepted")
		}
	}
	a.SpecHash = strings.Repeat("f", 64)
	if _, err := parseSpec(a, p); err == nil {
		t.Fatal("hash mismatch accepted")
	}
}

func TestDockerNativeRunner(t *testing.T) {
	image := os.Getenv("KLADIT_DOCKER_TEST_IMAGE")
	if image == "" {
		t.Skip("native Docker integration is run explicitly in CI")
	}
	j, options, a := runnerFixture(t, image, "/bin/sh", "-c", "cat /run/secrets/api-key >/dev/null || exit 91; if (printf nope >/run/secrets/api-key) 2>/dev/null; then exit 92; fi; cat /input/data >/output/dataset; if touch /input/forbidden 2>/dev/null; then exit 90; fi; printf 'out\\000\\377'; printf 'err\\342\\202\\254' >&2; echo done > /output/done")
	source := datasetFixture(t)
	assignInput(t, j, &a, "dataset")
	allowInput(t, options, source)
	assignSecretRefs(t, j, &a, "api-key")
	allowSecret(t, options)
	defer j.Close()
	options.DockerSocket = "/run/docker.sock"
	d := newDocker(options.DockerSocket)
	defer d.close()
	t.Cleanup(func() {
		if c, err := d.inspect(context.Background(), containerName(j.state.Current)); err == nil && ownsContainer(j.state.Current, c) {
			_ = d.request(context.Background(), "POST", "/containers/"+c.ID+"/stop?t=1", nil, nil)
			_ = d.request(context.Background(), "DELETE", "/containers/"+c.ID, nil, nil)
		}
	})
	for i := 0; i < 40; i++ {
		if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, nil); err != nil {
			t.Fatal(err)
		}
		r := j.state.Current
		if r.Report.Event.State == "unknown" || r.Report.Event.State == "failed" {
			c, inspectErr := d.inspect(context.Background(), containerName(r))
			if inspectErr == nil {
				t.Fatalf("native execution failed %s %s: Docker status=%s error=%s", r.Report.Event.State, r.Report.Event.Reason, c.State.Status, c.State.Error)
			}
			t.Fatal("native execution failed", r.Report.Event.State, r.Report.Event.Reason, inspectErr)
		}
		if r.Report.Event.State == "finalizing" {
			if r.Report.Event.ExitCode == nil || *r.Report.Event.ExitCode != 0 {
				t.Fatal("native exit failed")
			}
			data, err := os.ReadFile(filepath.Join(options.StatePath, "jobs", a.JobID, a.AttemptID, "output", "done"))
			if err != nil || string(data) != "done\n" {
				t.Fatal("native output missing", err)
			}
			copied, readErr := os.ReadFile(filepath.Join(options.StatePath, "jobs", a.JobID, a.AttemptID, "output", "dataset"))
			if readErr != nil || string(copied) != "dataset" {
				t.Fatal("native input unavailable", readErr)
			}
			if _, statErr := os.Stat(filepath.Join(source, "forbidden")); !os.IsNotExist(statErr) {
				t.Fatal("input was writable")
			}
			verifyNativeLogs(t, d, j.state.Current)
			acknowledge(t, j)
			poll(t, j, d, options)
			if j.state.Current.Report.Event.State != "succeeded" || j.state.Current.Report.Event.Result == nil || j.state.Current.Report.Event.Result.Status != "stored_on_worker" {
				t.Fatal("native output completion missing")
			}
			return
		}
		if !r.Acked {
			if err := j.accept(connection.JobsResponse{ACK: &connection.JobACK{AttemptID: a.AttemptID, Seq: r.Report.Event.Seq}}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatal("native runner did not reach finalizing")
}

func TestCanonicalSpecMatchesBackend(t *testing.T) {
	// Golden produced by Kladit job-spec.js canonicalJson/jobHash, including JSON
	// characters Go's default encoder escapes differently from JSON.stringify.
	raw := []byte("{\"z\":\"<>&\u2028\u2029\\\\u2028\",\"env\":{\"A\":\"quote\\\"\\\\\\n\",\"B\":\"é😀\"},\"n\":9007199254740991}")
	canonical, err := canonicalSpec(raw)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(canonical)) != "9327126faf6e8ab4c6108d0419267d3806cb9fc35f0f723e664e1c5d7d94d630" {
		t.Fatal("backend hash differs")
	}
}

func TestRunnerRequiresFreshStartPermission(t *testing.T) {
	for _, mode := range []string{"missing", "expired", "cancelled", "owner-disabled", "unknown", "unacknowledged"} {
		t.Run(mode, func(t *testing.T) {
			d, socket, engine := fakeRunnerDocker(t)
			j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
			defer j.Close()
			options.DockerSocket = socket
			control := &a
			enabled := true
			switch mode {
			case "missing":
				control = nil
			case "expired":
				past := time.Now().Add(-time.Second)
				a.StartPermitExpiresAt = &past
			case "cancelled":
				a.CancelRequested = true
			case "owner-disabled":
				enabled = false
			case "unknown":
				a.State = "unknown"
			case "unacknowledged":
				j.state.Current.Acked = false
			}
			if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, control, enabled, nil); err != nil {
				t.Fatal(err)
			}
			engine.mu.Lock()
			defer engine.mu.Unlock()
			if engine.creates != 0 || engine.starts != 0 {
				t.Fatal("started without permission")
			}
		})
	}
}

func TestEffectiveContainerProfileRejectsOverrides(t *testing.T) {
	id := "GPU-fixture"
	r := &record{Assignment: assignmentFixture("12345678-1234-4234-8234-123456789abc"), Runtime: &execution{ImageID: "sha256:" + strings.Repeat("a", 64)}}
	spec := jobSpec{Argv: []string{"/bin/true"}, CPUMillis: 100, MemoryBytes: 32 << 20, Network: "none", GPUUUID: &id}
	for _, test := range []struct {
		name   string
		mutate func(*containerInfo)
	}{
		{"duplicate-gpu-env", func(c *containerInfo) { c.Config.Env = append(c.Config.Env, "NVIDIA_VISIBLE_DEVICES=all") }},
		{"duplicate-mig-env", func(c *containerInfo) { c.Config.Env = append(c.Config.Env, "NVIDIA_MIG_CONFIG_DEVICES=all") }},
		{"extra-capability", func(c *containerInfo) { c.HostConfig.CapAdd = []string{"SYS_ADMIN"} }},
		{"device-rules", func(c *containerInfo) { c.HostConfig.DeviceCgroupRules = []string{"c *:* rwm"} }},
		{"all-gpus", func(c *containerInfo) { c.HostConfig.DeviceRequests[0].Count = -1 }},
		{"driver-capabilities", func(c *containerInfo) { c.HostConfig.DeviceRequests[0].Capabilities = [][]string{{"gpu", "graphics"}} }},
		{"blocking-logs", func(c *containerInfo) { c.HostConfig.LogConfig.Config["mode"] = "blocking" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			want := buildContainer(r, spec, "/private/output")
			// Separate allocations so a mutated Docker response cannot mutate the expectation.
			c := containerFixture(buildContainer(r, spec, "/private/output"))
			if !matchesProfile(c, want) {
				t.Fatal("valid profile rejected")
			}
			test.mutate(c)
			if matchesProfile(c, want) {
				t.Fatal("unsafe effective profile accepted")
			}
		})
	}
}

func TestPendingTerminalReportDoesNotReconcileDocker(t *testing.T) {
	d, socket, engine := fakeRunnerDocker(t)
	j, options, a := runnerFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	if err := j.emitRecord(j.slotRecord(0), "failed", "PREPARATION_FAILED", nil); err != nil {
		t.Fatal(err)
	}
	report := j.state.Current.Report
	engine.mu.Lock()
	engine.container = &containerInfo{ID: strings.Repeat("f", 64), Image: "foreign"}
	engine.mu.Unlock()
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &a, true, nil); err != nil {
		t.Fatal(err)
	}
	if j.state.Current.Report != report || j.state.Current.Runtime.Phase != "preparing" {
		t.Fatal("terminal observation was changed")
	}
}

func TestRunnerTwoContainersDifferentGPUsSameImage(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	if len(f.containers) != 2 || f.creates != 2 || f.starts != 2 {
		t.Fatalf("two containers not created exactly once: containers=%d creates=%d starts=%d", len(f.containers), f.creates, f.starts)
	}
	for _, control := range controls {
		name := containerName(&record{Assignment: control})
		c := f.containers[name]
		if c == nil {
			t.Fatalf("missing container %s", name)
		}
		// Each container must bind only its own attempt and GPU.
		if c.Config.Labels["kladit.attempt"] != control.AttemptID {
			t.Fatalf("container %s bound to wrong attempt", name)
		}
		if len(c.HostConfig.DeviceRequests) != 1 || len(c.HostConfig.DeviceRequests[0].DeviceIDs) != 1 {
			t.Fatalf("container %s does not bind exactly one GPU", name)
		}
		gpu := c.HostConfig.DeviceRequests[0].DeviceIDs[0]
		// Distinct GPUs per attempt.
		if control.AttemptID == controls[0].AttemptID && gpu != "GPU-a" {
			t.Fatalf("slot 0 bound to %s, want GPU-a", gpu)
		}
		if control.AttemptID == controls[1].AttemptID && gpu != "GPU-b" {
			t.Fatalf("slot 1 bound to %s, want GPU-b", gpu)
		}
		if f.createsByName[name] != 1 || f.startsByName[name] != 1 {
			t.Fatalf("container %s created/started %d/%d times", name, f.createsByName[name], f.startsByName[name])
		}
	}
	f.mu.Unlock()
	// A second tick observes the start and must not create or restart either container.
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	if j.slotRecord(0).Report.Event.State != "running" || j.slotRecord(1).Report.Event.State != "running" {
		t.Fatal("parallel slots did not both reach running")
	}
	f.mu.Lock()
	if f.creates != 2 || f.starts != 2 {
		t.Fatalf("duplicate create/start on re-tick: creates=%d starts=%d", f.creates, f.starts)
	}
	f.mu.Unlock()
}

func TestRunnerAddressedCancelStopsOnlySlot(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), context.Background(), d, options, &control, true, nil); err != nil {
			t.Fatal(err)
		}
	}
	cancel := controls[1]
	cancel.CancelRequested = true
	if err := j.controlRecord(j.slotRecord(1), &cancel, true); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1).Runtime.DesiredStop != "CANCEL_REQUESTED" || j.slotRecord(0).Runtime.DesiredStop != "" {
		t.Fatal("cancel was not addressed to slot 1 only")
	}
	// Enforce slot 1 only; slot 0 must remain running and un-signalled.
	name1 := containerName(j.slotRecord(1))
	c1, err := d.inspect(context.Background(), name1)
	if err != nil || !ownsContainer(j.slotRecord(1), c1) {
		t.Fatal("slot 1 container not owned")
	}
	if err := j.enforceRecord(j.slotRecord(1), context.Background(), d, c1, true); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	if f.termsByName[name1] != 1 || f.termsByName[containerName(j.slotRecord(0))] != 0 {
		t.Fatalf("signal leaked to other slot: %+v", f.termsByName)
	}
	f.mu.Unlock()
	if j.slotRecord(0).Runtime.DesiredStop != "" {
		t.Fatal("slot 0 was stopped by slot 1 cancel")
	}
}

func TestAcceptSlotPathConflictDuplicateAttempt(t *testing.T) {
	j, _, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	// Same attempt in a different slot must be rejected (path/name collision).
	dup := controls[0]
	if err := j.acceptSlot(1, connection.JobsResponseV2{Version: 2, WorkerGeneration: j.state.Generation, Slot: 1, SlotCount: 2, Assignment: &dup}); err == nil {
		t.Fatal("duplicate attempt accepted in another slot")
	}
	if j.slotRecord(1).Assignment.AttemptID != controls[1].AttemptID {
		t.Fatal("duplicate attempt overwrote slot 1 record")
	}
}

func TestRunnerPullIsolationTwoAttempts(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	f.mu.Lock()
	f.imageMissing = true
	f.pullBlock = true
	f.mu.Unlock()
	pulls := newImagePulls([]time.Duration{time.Millisecond})
	var calls sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Queue a pull for each attempt (same digest, different attempts).
	for slot, control := range controls {
		if err := j.tickRecord(j.slotRecord(slot), ctx, d, options, &control, true, &pulls); err != nil {
			t.Fatal(err)
		}
	}
	pulls.launch(ctx, d, &calls, time.Now())
	if !pulls.isActive(controls[0].AttemptID) || !pulls.isActive(controls[1].AttemptID) {
		t.Fatal("both attempts should have independent active pulls")
	}
	// Cancel only slot 0; slot 1 pull must survive.
	cancel0 := controls[0]
	cancel0.CancelRequested = true
	if err := j.controlRecord(j.slotRecord(0), &cancel0, true); err != nil {
		t.Fatal(err)
	}
	pulls.recheck(j.slotRecord(0), true, time.Now())
	if pulls.isActive(controls[0].AttemptID) {
		t.Fatal("cancelled attempt pull still active")
	}
	if !pulls.isActive(controls[1].AttemptID) {
		t.Fatal("cancelling one attempt cancelled the other pull")
	}
}

func TestEnforceSignalIdentityMismatch(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &controls[0], true, nil); err != nil {
		t.Fatal(err)
	}
	r := j.slotRecord(0)
	foreign := &containerInfo{ID: r.Runtime.ContainerID, Image: "sha256:" + strings.Repeat("c", 64)}
	foreign.Config.Labels = map[string]string{}
	foreign.State.Status = "running"
	// A stop request must never signal a mismatched container.
	r.Runtime.DesiredStop = "CANCEL_REQUESTED"
	r.Runtime.StopReason = "CANCEL_REQUESTED"
	r.Runtime.StopRequestedAt = time.Now().UTC().Format(time.RFC3339Nano)
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	if err := j.enforceRecord(r, context.Background(), d, foreign, true); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	if f.terms != 0 || f.kills != 0 {
		t.Fatal("mismatched container was signalled")
	}
	f.mu.Unlock()
	if r.Runtime.Phase != "unknown" {
		t.Fatal("identity mismatch did not mark unknown")
	}
}

func gpuReservedRecord(t *testing.T, attempt string, gpu *string) *record {
	t.Helper()
	spec := jobSpec{Argv: []string{"/bin/true"}, Network: "none", GPUUUID: gpu}
	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	return &record{Assignment: connection.JobAssignment{AttemptID: attempt, Spec: data}, Runtime: &execution{Phase: "preparing"}}
}

func TestGPUReservedByOtherExcludesSelfOnce(t *testing.T) {
	selfAttempt := "12345678-1234-4234-8234-123456789bbb"
	otherAttempt := "12345678-1234-4234-8234-123456789ccc"
	for _, test := range []struct {
		name   string
		self   *string
		other  *string
		broken bool
		want   bool
	}{
		{"own GPU only", ptrGPU("GPU-a"), nil, false, false},
		{"other same GPU", ptrGPU("GPU-a"), ptrGPU("GPU-a"), false, true},
		{"other different GPU", ptrGPU("GPU-a"), ptrGPU("GPU-b"), false, false},
		{"other non-GPU", ptrGPU("GPU-a"), nil, false, false},
		{"other unparseable spec fails closed", ptrGPU("GPU-a"), nil, true, true},
		{"self non-GPU ignores other GPU", nil, ptrGPU("GPU-a"), false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			j, err := openJournal(privateDir(t))
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			self := gpuReservedRecord(t, selfAttempt, test.self)
			j.setSlotRecord(0, self)
			if test.other != nil || test.broken {
				other := gpuReservedRecord(t, otherAttempt, test.other)
				if test.broken {
					other.Assignment.Spec = []byte(`{invalid`)
				}
				j.setSlotRecord(1, other)
			}
			spec := jobSpec{GPUUUID: test.self}
			if gpuReservedByOther(j, self, spec) != test.want {
				t.Fatalf("gpuReservedByOther=%v want %v", gpuReservedByOther(j, self, spec), test.want)
			}
		})
	}
}

func ptrGPU(gpu string) *string { return &gpu }

func TestTickPreStartGPUReserveBlocksStart(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	// Slot 0 starts on GPU-a.
	if err := j.tickRecord(j.slotRecord(0), context.Background(), d, options, &controls[0], true, nil); err != nil {
		t.Fatal(err)
	}
	// Slot 1 was created before slot 0 reserved GPU-a; change its spec to
	// GPU-a and pre-create its container, then tick must block before start.
	var spec jobSpec
	if err := json.Unmarshal(controls[1].Spec, &spec); err != nil {
		t.Fatal(err)
	}
	gpu := "GPU-a"
	spec.GPUUUID = &gpu
	data, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	canonical, err := canonicalSpec(data)
	if err != nil {
		t.Fatal(err)
	}
	controls[1].Spec = data
	controls[1].SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	r1 := j.slotRecord(1)
	r1.Assignment.Spec = data
	r1.Assignment.SpecHash = controls[1].SpecHash
	r1.Report.SpecHash = controls[1].SpecHash
	r1.Runtime.ImageID = "sha256:" + strings.Repeat("a", 64)
	r1.Runtime.TimeoutSeconds = 30
	config := buildContainer(r1, spec, filepath.Join(options.StatePath, "jobs", controls[1].JobID, controls[1].AttemptID, "output"))
	c := containerFixtureFor(containerName(r1), config)
	f.mu.Lock()
	f.containers[containerName(r1)] = c
	f.mu.Unlock()
	r1.Runtime.ContainerID = c.ID
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	if err := j.tickRecord(r1, context.Background(), d, options, &controls[1], true, nil); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	blocked := f.startsByName[containerName(r1)] == 0 && f.starts == 1
	f.mu.Unlock()
	if !blocked {
		t.Fatalf("start spent despite GPU reserve: starts=%d byName=%v", f.starts, f.startsByName)
	}
	if r1.Report.Event.State != "failed" || r1.Report.Event.Reason != "GPU_NOT_ALLOWED" || r1.Runtime.Phase == "start_intent" {
		t.Fatalf("pre-start reserve did not fail the attempt: state=%s reason=%s phase=%s", r1.Report.Event.State, r1.Report.Event.Reason, r1.Runtime.Phase)
	}
}

func TestRunnerParallelUnacknowledgedTickIsByteStable(t *testing.T) {
	d, socket, f := fakeRunnerDocker(t)
	j, options, controls := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	options.DockerSocket = socket
	for i := 0; i < 2; i++ {
		if err := j.tickRecord(j.slotRecord(1), context.Background(), d, options, &controls[1], true, nil); err != nil {
			t.Fatal(err)
		}
	}
	report := j.slotRecord(1).Report
	if report.Event.State != "running" {
		t.Fatalf("slot 1 did not reach running: %+v", report.Event)
	}
	if err := j.tickRecord(j.slotRecord(1), context.Background(), d, options, &controls[1], true, nil); err != nil {
		t.Fatal(err)
	}
	if j.slotRecord(1).Report != report {
		t.Fatal("unacknowledged tick changed the report")
	}
	f.mu.Lock()
	if f.startsByName[containerName(j.slotRecord(1))] != 1 {
		t.Fatalf("redelivery restarted slot 1: %+v", f.startsByName)
	}
	f.mu.Unlock()
}

func TestParallelStartRechecksCombinedLimits(t *testing.T) {
	j, options, _ := parallelFixture(t, "registry.example/jobs@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	p, err := policy.LoadWorker(options.PolicyPath)
	if err != nil {
		t.Fatal(err)
	}
	p.Limits.CPUMillis = 200
	p.Limits.MemoryBytes = 64 << 20
	if !j.withinParallelLimits(p) {
		t.Fatal("two jobs at the exact limit must fit")
	}
	p.Limits.CPUMillis--
	if j.withinParallelLimits(p) {
		t.Fatal("combined CPU exceeded the local ceiling")
	}
	p.Limits.CPUMillis++
	p.Limits.MemoryBytes--
	if j.withinParallelLimits(p) {
		t.Fatal("combined memory exceeded the local ceiling")
	}
	p.Limits.MemoryBytes++
	p.MaxParallelGPUJobs = 1
	if j.withinParallelLimits(p) {
		t.Fatal("parallel permission was revoked")
	}
}
