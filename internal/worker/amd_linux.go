package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/drm"
	"github.com/Egorarefjev/kladit-agent/internal/metrics"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
	"github.com/Egorarefjev/kladit-agent/internal/sysfs"
)

type amdBinding struct {
	UUID       string     `json:"uuid"`
	BDF        string     `json:"bdf"`
	RenderNode string     `json:"render_node"`
	Render     deviceNode `json:"render"`
	KFD        deviceNode `json:"kfd"`
}

var amdCardName = regexp.MustCompile(`^card[0-9]+$`)
var pciBDF = regexp.MustCompile(`^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$`)

func (a amdBinding) valid() bool {
	if !policy.ValidGPUIdentity(a.UUID) || !strings.HasPrefix(a.UUID, "AMD-") || !pciBDF.MatchString(a.BDF) {
		return false
	}
	return validRenderNode(a.RenderNode, a.Render) && a.KFD.Inode != 0 && a.KFD.Rdev != 0
}
func (a amdBinding) current() bool {
	b, err := resolveAMD(a.UUID, "/sys/class/drm")
	return err == nil && a == b
}
func resolveAMD(uuid, root string) (amdBinding, error) {
	return resolveAMDAt(uuid, root, statDeviceNode)
}

func resolveAMDAt(uuid, root string, statNode func(string) (deviceNode, error)) (amdBinding, error) {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	entries, err := os.ReadDir(root)
	if err != nil {
		return amdBinding{}, unknown
	}
	var selected amdBinding
	found := false
	for _, e := range entries {
		if !amdCardName.MatchString(e.Name()) {
			continue
		}
		device := filepath.Join(root, e.Name(), "device")
		id, err := strconv.ParseUint(strings.TrimPrefix(sysfs.ReadAttribute(filepath.Join(device, "unique_id")), "0x"), 16, 64)
		if err != nil || id == 0 || fmt.Sprintf("AMD-%016x", id) != uuid {
			continue
		}
		if found {
			return amdBinding{}, unknown
		}
		found = true
		driver, err := os.Readlink(filepath.Join(device, "driver"))
		if err != nil || filepath.Base(driver) != "amdgpu" || sysfs.ReadAttribute(filepath.Join(device, "vendor")) != "0x1002" {
			return amdBinding{}, unknown
		}
		physical, err := filepath.EvalSymlinks(device)
		if err != nil {
			return amdBinding{}, unknown
		}
		selected.UUID = uuid
		selected.BDF = filepath.Base(physical)
		nodes, err := os.ReadDir(filepath.Join(device, "drm"))
		if err != nil {
			return amdBinding{}, unknown
		}
		for _, n := range nodes {
			if drm.IsRenderName(n.Name()) {
				if selected.RenderNode != "" {
					return amdBinding{}, unknown
				}
				selected.RenderNode = filepath.Join("/dev/dri", n.Name())
			}
		}
		// A display-enabled card is not a dedicated compute resource.
		if !displaysDisabled(root, e.Name(), entries) {
			return amdBinding{}, unknown
		}
	}
	if !found {
		return amdBinding{}, unknown
	}
	selected.Render, err = statNode(selected.RenderNode)
	if err != nil {
		return amdBinding{}, unknown
	}
	selected.KFD, err = statNode("/dev/kfd")
	if err != nil || !selected.valid() {
		return amdBinding{}, unknown
	}
	return selected, nil
}
func validAMDSelection(r *record) bool {
	a := r.Runtime.AMD
	// Rejected specifications must remain replayable before any container exists.
	if a == nil && r.Runtime.ContainerID == "" {
		return true
	}
	var s struct {
		GPUUUID *string `json:"gpu_uuid"`
	}
	if json.Unmarshal(r.Assignment.Spec, &s) != nil {
		return false
	}
	amd := s.GPUUUID != nil && strings.HasPrefix(*s.GPUUUID, "AMD-")
	if a != nil {
		return amd && a.UUID == *s.GPUUUID && a.valid()
	}
	return !amd
}

func (j *journal) selectAMD(ctx context.Context, s jobSpec) error {
	return j.selectAMDRecord(j.state.Current, ctx, s)
}
func (j *journal) selectAMDRecord(r *record, ctx context.Context, s jobSpec) error {
	if s.GPUUUID == nil || !strings.HasPrefix(*s.GPUUUID, "AMD-") {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	a, err := resolveAMD(*s.GPUUUID, "/sys/class/drm")
	if err != nil {
		return err
	}
	if r != nil && r.Runtime != nil && r.Runtime.AMD != nil {
		if *r.Runtime.AMD != a {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		return nil
	}
	if r == nil || r.Runtime == nil {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	r.Runtime.AMD = &a
	return j.save()
}

// AMD-SMI output is untrusted and bounded. Never retain stderr/process details.
type amdQueryOutput struct{ buffer bytes.Buffer }

func (b *amdQueryOutput) Write(p []byte) (int, error) {
	if len(p) > (64<<10)-b.buffer.Len() {
		return 0, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return b.buffer.Write(p)
}
func amdQuery(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "amd-smi", append(args, "--json")...)
	cmd.WaitDelay = 250 * time.Millisecond
	var out amdQueryOutput
	cmd.Stdout = &out
	if cmd.Run() != nil || ctx.Err() != nil {
		return nil, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return out.buffer.Bytes(), nil
}
func supportedAMDVersion(data []byte) bool {
	var rows []struct {
		Version string `json:"amdsmi_library_version"`
	}
	if json.Unmarshal(data, &rows) != nil || len(rows) != 1 {
		return false
	}
	parts := strings.Split(rows[0].Version, ".")
	if len(parts) != 3 {
		return false
	}
	nums := make([]uint64, 3)
	for i, p := range parts {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil {
			return false
		}
		nums[i] = n
	}
	// 27.0.0 fixes processes of other users incorrectly reported as absent.
	return nums[0] >= 27
}
func amdProcessState(data []byte, index int) error {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	var rows []struct {
		GPU       *int `json:"gpu"`
		Processes []struct {
			Info json.RawMessage `json:"process_info"`
		} `json:"process_list"`
	}
	if json.Unmarshal(data, &rows) != nil || len(rows) != 1 || rows[0].GPU == nil || *rows[0].GPU != index || len(rows[0].Processes) == 0 {
		return unknown
	}
	for _, p := range rows[0].Processes {
		var text string
		if json.Unmarshal(p.Info, &text) == nil {
			if len(rows[0].Processes) != 1 || text != "No running processes detected" {
				return unknown
			}
			return nil
		}
		var process struct {
			PID uint64 `json:"pid"`
		}
		if json.Unmarshal(p.Info, &process) != nil || process.PID == 0 {
			return unknown
		}
	}
	return fmt.Errorf("GPU_BUSY")
}

// amdCardProcesses runs the runner's per-card ROCm verification: a bounded list
// query that must map the BDF to exactly one partition-0 GPU, then the process
// query for that index. It reports GPU_BUSY or GPU_STATE_UNKNOWN, never details.
func amdCardProcesses(ctx context.Context, bdf string) error {
	list, err := amdQuery(ctx, "list", "--gpu", bdf)
	if err != nil {
		return err
	}
	var devices []struct {
		GPU       *int   `json:"gpu"`
		BDF       string `json:"bdf"`
		Partition *int   `json:"partition_id"`
	}
	if json.Unmarshal(list, &devices) != nil || len(devices) != 1 || devices[0].GPU == nil || *devices[0].GPU < 0 || devices[0].BDF != bdf || devices[0].Partition == nil || *devices[0].Partition != 0 {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	processes, err := amdQuery(ctx, "process", "--gpu", bdf)
	if err != nil {
		return err
	}
	return amdProcessState(processes, *devices[0].GPU)
}

func amdFreeVRAM(g metrics.GPU, idleLimit uint64) (uint64, error) {
	if g.UtilizationPercent == nil || g.VRAMTotalBytes == nil || g.VRAMUsedBytes == nil || *g.VRAMUsedBytes > *g.VRAMTotalBytes {
		return 0, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	if *g.UtilizationPercent != 0 || *g.VRAMUsedBytes > idleLimit {
		return 0, fmt.Errorf("GPU_BUSY")
	}
	return *g.VRAMTotalBytes - *g.VRAMUsedBytes, nil
}

// Check the ROCm version once, only if a candidate passes local checks.
// Distinct UUIDs resolving to the same physical BDF are ambiguous:
// none of them is reported, so one physical device is never
// listed twice under different aliases.
func amdCapacityCards(ctx context.Context, p policy.Worker, ids []string, drmRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	if len(ids) == 0 || ctx.Err() != nil {
		return nil
	}
	readings := make(map[string]metrics.GPU)
	for _, g := range metrics.AMDGPUs(ctx, drmRoot) {
		if g.UUID != "" {
			readings[g.UUID] = g
		}
	}
	resolved := make(map[string]amdBinding, len(ids))
	physicalCount := make(map[string]int, len(ids))
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		a, err := resolveAMDAt(id, drmRoot, statNode)
		if err != nil {
			continue
		}
		resolved[id] = a
		physicalCount[a.BDF]++
	}
	var gpus []connection.JobCapacityGPU
	versionChecked := false
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		a, ok := resolved[id]
		if !ok || physicalCount[a.BDF] != 1 {
			continue
		}
		free, err := amdFreeVRAM(readings[id], p.GPUIdleMemoryBytes)
		if err != nil {
			continue
		}
		if !versionChecked {
			version, err := amdQuery(ctx, "version")
			if err != nil || !supportedAMDVersion(version) {
				return nil
			}
			versionChecked = true
		}
		if amdCardProcesses(ctx, a.BDF) != nil {
			continue
		}
		current, err := resolveAMDAt(id, drmRoot, statNode)
		if err != nil || current != a || ctx.Err() != nil {
			continue
		}
		gpus = append(gpus, connection.JobCapacityGPU{UUID: id, Vendor: "amd", FreeVRAMBytes: &free})
	}
	return gpus
}

func amdPreflight(ctx context.Context, s jobSpec, p policy.Worker) error {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	a, err := resolveAMD(*s.GPUUUID, "/sys/class/drm")
	if err != nil {
		return unknown
	}
	found := false
	for _, g := range metrics.AMDGPUs(ctx, "/sys/class/drm") {
		if g.UUID != a.UUID {
			continue
		}
		found = true
		free, err := amdFreeVRAM(g, p.GPUIdleMemoryBytes)
		if err != nil {
			return err
		}
		if free < *s.MinVRAMBytes {
			return fmt.Errorf("GPU_BUSY")
		}
	}
	if !found {
		return unknown
	}
	version, err := amdQuery(ctx, "version")
	if err != nil || !supportedAMDVersion(version) {
		return unknown
	}
	if err = amdCardProcesses(ctx, a.BDF); err != nil {
		return err
	}
	if ctx.Err() != nil || !a.current() {
		return unknown
	}
	return nil
}
