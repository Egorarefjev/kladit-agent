package worker

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestAMDProcessState(t *testing.T) {
	for _, tt := range []struct{ data, want string }{
		{`[{"gpu":0,"process_list":[{"process_info":"No running processes detected"}]}]`, ""},
		{`[{"gpu":0,"process_list":[{"process_info":{"pid":123,"name":"N/A"}}]}]`, "GPU_BUSY"},
		{`[{"gpu":0,"process_list":[]}]`, "GPU_STATE_UNKNOWN"},
		{`[{"gpu":0,"process_list":[{"process_info":"N/A"}]}]`, "GPU_STATE_UNKNOWN"},
		{`[{"gpu":1,"process_list":[{"process_info":"No running processes detected"}]}]`, "GPU_STATE_UNKNOWN"},
		{`[{"process_list":[{"process_info":"No running processes detected"}]}]`, "GPU_STATE_UNKNOWN"},
		{`[{"gpu":0,"process_list":[{"process_info":{"pid":0}}]}]`, "GPU_STATE_UNKNOWN"},
		{`[{"gpu":0,"process_list":[{"process_info":"No running processes detected"},{"process_info":{"pid":1}}]}]`, "GPU_STATE_UNKNOWN"},
	} {
		err := amdProcessState([]byte(tt.data), 0)
		got := ""
		if err != nil {
			got = err.Error()
		}
		if got != tt.want {
			t.Fatalf("%s: %s", tt.data, got)
		}
	}
	for _, v := range []string{"26.2.0", "N/A", "27.0", "27.0.0-extra", ""} {
		if supportedAMDVersion([]byte(`[{"amdsmi_library_version":"` + v + `"}]`)) {
			t.Fatal(v)
		}
	}
	if !supportedAMDVersion([]byte(`[{"amdsmi_library_version":"27.0.0"}]`)) {
		t.Fatal("supported version")
	}
}
func TestAMDContainerProfileAndJournalBinding(t *testing.T) {
	j, _, _ := runnerFixture(t, "docker.io/library/alpine@sha256:"+strings.Repeat("a", 64))
	defer j.Close()
	r := j.state.Current
	uuid := "AMD-0123456789abcdef"
	var s jobSpec
	json.Unmarshal(r.Assignment.Spec, &s)
	s.GPUUUID = &uuid
	r.Assignment.Spec, _ = json.Marshal(s)
	if !validAMDSelection(r) {
		t.Fatal("unselected preparation")
	}
	r.Runtime.ContainerID = strings.Repeat("b", 64)
	if validAMDSelection(r) {
		t.Fatal("unbound created container")
	}
	a := amdBinding{UUID: uuid, BDF: "0000:03:00.0", RenderNode: "/dev/dri/renderD128", Render: deviceNode{1, 2, 226<<8 | 128, 109}, KFD: deviceNode{1, 3, 234 << 8, 110}}
	r.Runtime.AMD = &a
	if !validAMDSelection(r) {
		t.Fatal("valid binding")
	}
	config := buildContainer(r, s, "/output")
	c := containerFixture(config)
	if len(config.HostConfig.DeviceRequests) != 0 || len(config.HostConfig.Devices) != 2 || !matchesProfile(c, config) {
		t.Fatal("invalid AMD profile")
	}
	for _, env := range config.Env {
		if strings.HasPrefix(env, "NVIDIA_VISIBLE_DEVICES=") && env != "NVIDIA_VISIBLE_DEVICES=void" {
			t.Fatal("NVIDIA exposed")
		}
	}
	c.HostConfig.Devices = append([]deviceMapping(nil), config.HostConfig.Devices...)
	c.HostConfig.Devices[1].PathOnHost = "/dev/dri/renderD129"
	if matchesProfile(c, config) {
		t.Fatal("another device accepted")
	}
	c = containerFixture(config)
	c.HostConfig.GroupAdd = append(c.HostConfig.GroupAdd, "0")
	if matchesProfile(c, config) {
		t.Fatal("extra group accepted")
	}
	a.KFD.GID = 0
	rootConfig := buildContainer(r, s, "/output")
	for _, group := range rootConfig.HostConfig.GroupAdd {
		if group == "0" {
			t.Fatal("root group granted")
		}
	}
	a.RenderNode = "/dev/dri/../kfd"
	if validAMDSelection(r) {
		t.Fatal("path escape accepted")
	}
}
