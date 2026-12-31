package policy

import (
	"strings"
	"testing"
)

const validWorker = `{"version":1,"capabilities":{"jobs.execute":true},"limits":{"cpu_millis":1000,"memory_bytes":1073741824,"timeout_seconds":3600},"min_free_disk_bytes":1,"min_free_memory_bytes":1}`

func TestWorkerPolicy(t *testing.T) {
	p, err := parseWorker([]byte(validWorker))
	if err != nil || !p.ExecuteAllowed() {
		t.Fatal("valid profile rejected", err)
	}
	for _, capabilities := range []string{`{}`, `{"jobs.execute":false}`} {
		input := strings.Replace(validWorker, `{"jobs.execute":true}`, capabilities, 1)
		p, err := parseWorker([]byte(input))
		if err != nil || p.ExecuteAllowed() {
			t.Fatal("missing/false permission allowed", err)
		}
	}
	for _, input := range []string{
		strings.Replace(validWorker, `"version":1`, `"version":2`, 1),
		strings.Replace(validWorker, `"version":1`, `"version":1,"version":1`, 1),
		strings.Replace(validWorker, `"jobs.execute":true`, `"jobs.execute":true,"jobs.execute":false`, 1),
		strings.Replace(validWorker, `"cpu_millis":1000`, `"cpu_millis":1000,"cpu_millis":2000`, 1),
		strings.Replace(validWorker, `"jobs.execute":true`, `"jobs.execute":"true"`, 1),
		strings.Replace(validWorker, `"cpu_millis":1000`, `"cpu_millis":0`, 1),
		strings.Replace(validWorker, `"timeout_seconds":3600`, `"timeout_seconds":86401`, 1),
		strings.Replace(validWorker, `"cpu_millis":1000`, `"mounts":[],"cpu_millis":1000`, 1),
		strings.Replace(validWorker, `"memory_bytes":1073741824`, `"memory_bytes":9007199254740992`, 1),
	} {
		if _, err := parseWorker([]byte(input)); err == nil {
			t.Fatal("accepted invalid worker policy")
		}
	}
	// Opt-in execution is not silently accepted by the existing metrics-only parser.
	if _, err := parse([]byte(validWorker)); err == nil {
		t.Fatal("metrics policy accepted worker privileges")
	}
}

func TestWorkerResourceProfiles(t *testing.T) {
	for _, field := range []string{"inputs", "secrets"} {
		for _, raw := range []string{`{"dataset":"/srv/data"}`, `{}`} {
			p, err := parseWorker([]byte(strings.Replace(validWorker, `"version":1`, `"`+field+`":`+raw+`,"version":1`, 1)))
			if err != nil || (field == "inputs" && p.Inputs == nil) || (field == "secrets" && p.Secrets == nil) {
				t.Fatal("resource policy rejected", err)
			}
		}
		for _, raw := range []string{`null`, `[]`, `{"../escape":"/srv/data"}`, `{"data":"/"}`, `{"data":"relative"}`, `{"data":"/srv/../etc"}`, `{"data":"/srv/data","data":"/srv/other"}`} {
			if _, err := parseWorker([]byte(strings.Replace(validWorker, `"version":1`, `"`+field+`":`+raw+`,"version":1`, 1))); err == nil {
				t.Fatal("invalid resource policy accepted")
			}
		}
	}
}

func TestWorkerGPUIdentities(t *testing.T) {
	for _, id := range []string{"GPU-fixture", "AMD-0123456789abcdef", "INTEL-PCI-0000-03-00-0-56a0-8086-1020-08"} {
		raw := strings.Replace(validWorker, `"version":1`, `"gpus":["`+id+`"],"version":1`, 1)
		if _, err := parseWorker([]byte(raw)); err != nil {
			t.Fatal(id, err)
		}
	}
	for _, id := range []string{"AMD-0000000000000000", "AMD-0123456789ABCDEF", "AMD-1234", "/dev/dri/renderD128", "GPU-"} {
		raw := strings.Replace(validWorker, `"version":1`, `"gpus":["`+id+`"],"version":1`, 1)
		if _, err := parseWorker([]byte(raw)); err == nil {
			t.Fatal("unsafe identity", id)
		}
	}
}

func TestWorkerMaxParallelGPUJobs(t *testing.T) {
	p, err := parseWorker([]byte(validWorker))
	if err != nil || p.MaxParallelGPUJobs != 1 || p.EffectiveMaxParallelGPUJobs() != 1 {
		t.Fatal("absent max_parallel_gpu_jobs must default to 1", err, p.MaxParallelGPUJobs)
	}
	for _, want := range []int{1, 2, 16} {
		raw := strings.Replace(validWorker, `"version":1`, `"max_parallel_gpu_jobs":`+itoa(want)+`,"version":1`, 1)
		p, err := parseWorker([]byte(raw))
		if err != nil || p.MaxParallelGPUJobs != want || p.EffectiveMaxParallelGPUJobs() != want {
			t.Fatal("valid max_parallel_gpu_jobs rejected", want, err)
		}
	}
	for _, raw := range []string{"0", "null", "17", "1.5", `"2"`, "true", "-1"} {
		input := strings.Replace(validWorker, `"version":1`, `"max_parallel_gpu_jobs":`+raw+`,"version":1`, 1)
		if _, err := parseWorker([]byte(input)); err == nil {
			t.Fatal("invalid max_parallel_gpu_jobs accepted", raw)
		}
	}
	if _, err := parseWorker([]byte(strings.Replace(validWorker, `"version":1`, `"max_parallel_gpu_jobs":2,"max_parallel_gpu_jobs":3,"version":1`, 1))); err == nil {
		t.Fatal("duplicate max_parallel_gpu_jobs accepted")
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	s := ""
	for v > 0 {
		s = string(rune('0' + v%10)) + s
		v /= 10
	}
	return s
}

func TestIntelSharingPolicyDefaultsToDenied(t *testing.T) {
	for _, field := range []string{"", `,"allow_intel_shared_gpu":false`} {
		p, err := parseWorker([]byte(strings.TrimSuffix(validWorker, "}") + field + "}"))
		if err != nil || p.AllowIntelSharedGPU {
			t.Fatal("Intel sharing enabled by default", err)
		}
	}
	p, err := parseWorker([]byte(strings.TrimSuffix(validWorker, "}") + `,"allow_intel_shared_gpu":true}`))
	if err != nil || !p.AllowIntelSharedGPU {
		t.Fatal("explicit sharing denied", err)
	}
}
