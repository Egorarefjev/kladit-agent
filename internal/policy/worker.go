package policy

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Egorarefjev/kladit-agent/internal/inteldrm"
)

// Worker is a separate local opt-in profile. The metrics policy is unchanged.
type Worker struct {
	AllowIntelSharedGPU bool              `json:"allow_intel_shared_gpu,omitempty"`
	Secrets             map[string]string `json:"secrets,omitempty"`
	Inputs              map[string]string `json:"inputs,omitempty"`
	GPUs                []string          `json:"gpus,omitempty"`
	GPUIdleMemoryBytes  uint64            `json:"gpu_idle_memory_bytes,omitempty"`
	Version             int               `json:"version"`
	Capabilities        map[string]bool   `json:"capabilities"`
	Limits              WorkerLimits      `json:"limits"`
	MinFreeDiskBytes    uint64            `json:"min_free_disk_bytes"`
	MinFreeMemoryBytes  uint64            `json:"min_free_memory_bytes"`
}

// WorkerLimits bounds later per-job resource requests; it never reserves resources.
type WorkerLimits struct {
	CPUMillis      uint64 `json:"cpu_millis"`
	MemoryBytes    uint64 `json:"memory_bytes"`
	TimeoutSeconds uint64 `json:"timeout_seconds"`
}

// LoadWorker rejects unknown fields, duplicate keys and invalid/missing limits.
func LoadWorker(path string) (Worker, error) {
	f, err := os.Open(path)
	if err != nil {
		return Worker{}, fmt.Errorf("read worker policy")
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(data) > 65536 {
		return Worker{}, fmt.Errorf("invalid worker policy size")
	}
	return parseWorker(data)
}

func parseWorker(data []byte) (Worker, error) {
	fields, err := object(data)
	if err != nil {
		return Worker{}, fmt.Errorf("invalid worker policy")
	}
	for key := range fields {
		if key != "allow_intel_shared_gpu" && key != "inputs" && key != "secrets" && key != "gpus" && key != "gpu_idle_memory_bytes" && key != "version" && key != "capabilities" && key != "limits" && key != "min_free_disk_bytes" && key != "min_free_memory_bytes" {
			return Worker{}, fmt.Errorf("unknown worker policy field")
		}
	}
	caps, err := object(fields["capabilities"])
	if err != nil {
		return Worker{}, fmt.Errorf("invalid worker capabilities")
	}
	for key, raw := range caps {
		if key != "jobs.execute" || (string(raw) != "true" && string(raw) != "false") {
			return Worker{}, fmt.Errorf("unsupported worker capability")
		}
	}
	limits, err := object(fields["limits"])
	if err != nil {
		return Worker{}, fmt.Errorf("invalid worker limits")
	}
	for key := range limits {
		if key != "cpu_millis" && key != "memory_bytes" && key != "timeout_seconds" {
			return Worker{}, fmt.Errorf("unknown worker limit")
		}
	}
	for _, name := range []string{"inputs", "secrets"} {
		if raw, ok := fields[name]; ok {
			if _, err := object(raw); err != nil {
				return Worker{}, fmt.Errorf("invalid local resource policy")
			}
		}
	}
	var p Worker
	if json.Unmarshal(data, &p) != nil || p.Version != 1 || p.Limits.CPUMillis == 0 || p.Limits.CPUMillis > 9007199254740991 || p.Limits.MemoryBytes == 0 || p.Limits.MemoryBytes > 9007199254740991 || p.Limits.TimeoutSeconds == 0 || p.Limits.TimeoutSeconds > 86400 || p.MinFreeDiskBytes == 0 || p.MinFreeDiskBytes > 9007199254740991 || p.MinFreeMemoryBytes == 0 || p.MinFreeMemoryBytes > 9007199254740991 {
		return Worker{}, fmt.Errorf("invalid worker policy or limits")
	}
	for _, profiles := range []map[string]string{p.Inputs, p.Secrets} {
		if len(profiles) > 32 {
			return Worker{}, fmt.Errorf("too many local resource profiles")
		}
		for id, path := range profiles {
			if !ValidResourceID(id) || !ValidInputPath(path) {
				return Worker{}, fmt.Errorf("invalid local resource profile")
			}
		}
	}
	if len(p.GPUs) > 16 || p.GPUIdleMemoryBytes > 1073741824 {
		return Worker{}, fmt.Errorf("invalid GPU policy")
	}
	seen := make(map[string]bool)
	for _, id := range p.GPUs {
		if !ValidGPUIdentity(id) || seen[id] {
			return Worker{}, fmt.Errorf("invalid GPU policy")
		}
		seen[id] = true
	}
	return p, nil
}

// ExecuteAllowed is false for missing or explicitly disabled local permission.
func (p Worker) ExecuteAllowed() bool { return p.Capabilities["jobs.execute"] }

var resourceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

func ValidResourceID(id string) bool { return resourceID.MatchString(id) }
func ValidInputPath(path string) bool {
	return len(path) <= 4096 && filepath.IsAbs(path) && filepath.Clean(path) == path && path != "/" && !strings.ContainsRune(path, 0)
}

// ValidGPUIdentity accepts NVIDIA/AMD hardware identities and explicit Intel PCI identities.
func ValidGPUIdentity(id string) bool {
	if strings.HasPrefix(id, "INTEL-") {
		return inteldrm.ValidIdentity(id)
	}
	if strings.HasPrefix(id, "AMD-") {
		if len(id) != 20 || id == "AMD-0000000000000000" {
			return false
		}
		for _, c := range id[4:] {
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
				return false
			}
		}
		return true
	}
	if len(id) < 5 || len(id) > 96 || !strings.HasPrefix(id, "GPU-") {
		return false
	}
	for _, c := range id {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}
