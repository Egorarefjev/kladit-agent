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

	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

const intelID = "INTEL-PCI-0000-03-00-0-56a0-8086-1020-08"

func TestIntelPolicySpecProfileAndDurableBinding(t *testing.T) {
	j, _, a := runnerFixture(t, "docker.io/library/alpine@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	var s jobSpec
	if err := json.Unmarshal(a.Spec, &s); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	s.GPUUUID = func() *string { v := intelID; return &v }()
	s.MinVRAMBytes = &zero
	p := policy.Worker{GPUs: []string{intelID}, Limits: policy.WorkerLimits{CPUMillis: 1000, MemoryBytes: 1 << 30, TimeoutSeconds: 3600}}
	set := func() {
		a.Spec, _ = json.Marshal(s)
		b, _ := canonicalSpec(a.Spec)
		a.SpecHash = fmt.Sprintf("%x", sha256.Sum256(b))
	}
	set()
	if _, err := parseSpec(a, p); err == nil {
		t.Fatal("Intel shared execution silently opted in")
	}
	p.AllowIntelSharedGPU = true
	if _, err := parseSpec(a, p); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"ZE_AFFINITY_MASK", "ONEAPI_DEVICE_SELECTOR", "SYCL_DEVICE_FILTER", "OCL_ICD_VENDORS"} {
		s.Env = map[string]string{key: "all"}
		set()
		if _, err := parseSpec(a, p); err == nil {
			t.Fatal("reserved env", key)
		}
	}
	s.Env = map[string]string{}
	set()
	r := j.state.Current
	r.Assignment = a
	r.Runtime.ContainerID = strings.Repeat("b", 64)
	if validIntelSelection(r) {
		t.Fatal("created Intel container has no persisted device binding")
	}
	r.Runtime.Intel = &intelBinding{ID: intelID, Driver: "xe", RenderNode: "/dev/dri/renderD128", Render: deviceNode{1, 2, 226<<8 | 128, 109}}
	if !validIntelSelection(r) || !validAMDSelection(r) {
		t.Fatal("valid Intel binding")
	}
	config := buildContainer(r, s, "/output")
	c := containerFixture(config)
	if !matchesProfile(c, config) || len(config.HostConfig.Devices) != 1 || len(config.HostConfig.DeviceRequests) != 0 || config.HostConfig.Devices[0].PathOnHost != "/dev/dri/renderD128" || config.HostConfig.Privileged {
		t.Fatal("Intel device profile")
	}
	c.HostConfig.Devices = append([]deviceMapping{}, config.HostConfig.Devices...)
	c.HostConfig.Devices[0].PathOnHost = "/dev/dri/renderD129"
	if matchesProfile(c, config) {
		t.Fatal("substituted card")
	}
	c = containerFixture(config)
	c.HostConfig.Devices = append(append([]deviceMapping{}, config.HostConfig.Devices...), deviceMapping{"/dev/dri", "/dev/dri", "rwm"})
	if matchesProfile(c, config) {
		t.Fatal("blanket DRM access")
	}
	r.Runtime.Intel.Render.Rdev = 226<<8 | 129
	if validIntelSelection(r) {
		t.Fatal("wrong dev_t")
	}
	r.Runtime.Intel.Render.Rdev = 226<<8 | 128
	r.Runtime.Intel.RenderNode = "/dev/dri/../renderD128"
	if validIntelSelection(r) {
		t.Fatal("path substitution")
	}
	if intelAllowed(policy.Worker{AllowIntelSharedGPU: true}, intelID) {
		t.Fatal("allowlist missing")
	}
}

func TestIntelResolutionRequiresCurrentDRMAndCharacterDeviceMapping(t *testing.T) {
	root := t.TempDir()
	physical := filepath.Join(root, "pci", "0000:03:00.0")
	render := filepath.Join(physical, "drm", "renderD128")
	chars := filepath.Join(root, "char")
	for _, dir := range []string{render, filepath.Join(root, "card5"), filepath.Join(chars, "226:128")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for n, v := range map[string]string{"vendor": "0x8086", "device": "0x56a0", "subsystem_vendor": "0x8086", "subsystem_device": "0x1020", "revision": "0x08", "drm/renderD128/dev": "226:128"} {
		if err := os.WriteFile(filepath.Join(physical, n), []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, l := range []struct{ target, path string }{{"/sys/bus/pci/drivers/xe", filepath.Join(physical, "driver")}, {physical, filepath.Join(root, "card5", "device")}, {physical, filepath.Join(render, "device")}, {render, filepath.Join(root, "renderD128")}, {physical, filepath.Join(chars, "226:128", "device")}} {
		if err := os.Symlink(l.target, l.path); err != nil {
			t.Fatal(err)
		}
	}
	node := deviceNode{1, 2, 226<<8 | 128, 109}
	stat := func(path string) (deviceNode, error) {
		if path != "/dev/dri/renderD128" {
			t.Fatal("wrong node", path)
		}
		return node, nil
	}
	a, err := resolveIntelAt(context.Background(), intelID, root, chars, "/dev/dri", stat)
	if err != nil || !a.valid() {
		t.Fatal(a, err)
	}
	node.Rdev = 226<<8 | 129
	if _, err := resolveIntelAt(context.Background(), intelID, root, chars, "/dev/dri", stat); err == nil {
		t.Fatal("wrong dev_t accepted")
	}
	node.Rdev = 226<<8 | 128
	connector := filepath.Join(root, "card5-DP-1")
	if err := os.Mkdir(connector, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(connector, "enabled"), []byte("enabled"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveIntelAt(context.Background(), intelID, root, chars, "/dev/dri", stat); err == nil {
		t.Fatal("active display accepted")
	}
	if err := os.RemoveAll(connector); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(chars, "226:128", "device")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root, filepath.Join(chars, "226:128", "device")); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveIntelAt(context.Background(), intelID, root, chars, "/dev/dri", stat); err == nil {
		t.Fatal("stale mapping accepted")
	}
}

func TestIntelBindingSurvivesJournalRestart(t *testing.T) {
	j, options, _ := runnerFixture(t, "docker.io/library/alpine@sha256:"+strings.Repeat("a", 64))
	r := j.state.Current
	var s jobSpec
	if err := json.Unmarshal(r.Assignment.Spec, &s); err != nil {
		t.Fatal(err)
	}
	id := intelID
	zero := uint64(0)
	s.GPUUUID = &id
	s.MinVRAMBytes = &zero
	r.Assignment.Spec, _ = json.Marshal(s)
	canonical, err := canonicalSpec(r.Assignment.Spec)
	if err != nil {
		t.Fatal(err)
	}
	r.Assignment.SpecHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	r.Report.SpecHash = r.Assignment.SpecHash
	want := intelBinding{ID: intelID, Driver: "i915", RenderNode: "/dev/dri/renderD128", Render: deviceNode{1, 2, 226<<8 | 128, 109}}
	r.Runtime.Intel = &want
	if err := j.save(); err != nil {
		t.Fatal(err)
	}
	j.Close()
	resumed, err := openJournal(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Close()
	got := resumed.state.Current.Runtime.Intel
	if got == nil || *got != want || !validRecord(resumed.state.Current, resumed.state.Generation) {
		t.Fatal("Intel device binding lost or changed after restart", got)
	}
	resumed.state.Current.Runtime.ContainerID = strings.Repeat("b", 64)
	resumed.state.Current.Runtime.Intel = nil
	if validRecord(resumed.state.Current, resumed.state.Generation) {
		t.Fatal("container restored without required Intel binding")
	}
}
