package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Egorarefjev/kladit-agent/internal/metrics"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

// Persist the host device identity, not merely its reusable /dev name.
type amdNode struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	Rdev   uint64 `json:"rdev"`
	GID    uint32 `json:"gid"`
}
type amdBinding struct {
	UUID       string  `json:"uuid"`
	BDF        string  `json:"bdf"`
	RenderNode string  `json:"render_node"`
	Render     amdNode `json:"render"`
	KFD        amdNode `json:"kfd"`
}

var amdCardName = regexp.MustCompile(`^card[0-9]+$`)
var renderName = regexp.MustCompile(`^renderD[0-9]+$`)
var pciBDF = regexp.MustCompile(`^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$`)

func readAMDHostAttribute(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 4097))
	if err != nil || len(b) > 4096 {
		return ""
	}
	return strings.TrimSpace(string(b))
}
func statAMDNode(path string) (amdNode, error) {
	f, err := os.Lstat(path)
	if err != nil || f.Mode()&os.ModeCharDevice == 0 || f.Mode()&os.ModeSymlink != 0 {
		return amdNode{}, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	s, ok := f.Sys().(*syscall.Stat_t)
	if !ok || s.Uid != 0 || s.Nlink != 1 || (f.Mode().Perm()&0060 != 0060 && f.Mode().Perm()&0006 != 0006) || (s.Gid == 0 && f.Mode().Perm()&0006 != 0006) {
		return amdNode{}, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return amdNode{uint64(s.Dev), s.Ino, uint64(s.Rdev), s.Gid}, nil
}
func (a amdBinding) valid() bool {
	if !policy.ValidGPUIdentity(a.UUID) || !strings.HasPrefix(a.UUID, "AMD-") || !pciBDF.MatchString(a.BDF) || filepath.Dir(a.RenderNode) != "/dev/dri" || !renderName.MatchString(filepath.Base(a.RenderNode)) {
		return false
	}
	minor, err := strconv.ParseUint(strings.TrimPrefix(filepath.Base(a.RenderNode), "renderD"), 10, 32)
	major := (a.Render.Rdev>>8)&0xfff | (a.Render.Rdev>>32)&0xfffff000
	actualMinor := a.Render.Rdev&0xff | (a.Render.Rdev>>12)&0xffffff00
	return err == nil && minor >= 128 && major == 226 && actualMinor == minor && a.Render.Inode != 0 && a.KFD.Inode != 0 && a.KFD.Rdev != 0
}
func (a amdBinding) current() bool {
	b, err := resolveAMD(a.UUID, "/sys/class/drm")
	return err == nil && a == b
}
func resolveAMD(uuid, root string) (amdBinding, error) {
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
		id, err := strconv.ParseUint(strings.TrimPrefix(readAMDHostAttribute(filepath.Join(device, "unique_id")), "0x"), 16, 64)
		if err != nil || id == 0 || fmt.Sprintf("AMD-%016x", id) != uuid {
			continue
		}
		if found {
			return amdBinding{}, unknown
		}
		found = true
		driver, err := os.Readlink(filepath.Join(device, "driver"))
		if err != nil || filepath.Base(driver) != "amdgpu" || readAMDHostAttribute(filepath.Join(device, "vendor")) != "0x1002" {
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
			if renderName.MatchString(n.Name()) {
				if selected.RenderNode != "" {
					return amdBinding{}, unknown
				}
				selected.RenderNode = filepath.Join("/dev/dri", n.Name())
			}
		}
		// A display-enabled card is not a dedicated compute resource.
		for _, c := range entries {
			if strings.HasPrefix(c.Name(), e.Name()+"-") && readAMDHostAttribute(filepath.Join(root, c.Name(), "enabled")) != "disabled" {
				return amdBinding{}, unknown
			}
		}
	}
	if !found {
		return amdBinding{}, unknown
	}
	selected.Render, err = statAMDNode(selected.RenderNode)
	if err != nil {
		return amdBinding{}, unknown
	}
	selected.KFD, err = statAMDNode("/dev/kfd")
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
	if old := j.state.Current.Runtime.AMD; old != nil {
		if *old != a {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		return nil
	}
	j.state.Current.Runtime.AMD = &a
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
		if g.UtilizationPercent == nil || g.VRAMTotalBytes == nil || g.VRAMUsedBytes == nil {
			return unknown
		}
		if *g.UtilizationPercent != 0 || *g.VRAMUsedBytes > p.GPUIdleMemoryBytes || *g.VRAMTotalBytes-*g.VRAMUsedBytes < *s.MinVRAMBytes {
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
	list, err := amdQuery(ctx, "list", "--gpu", a.BDF)
	if err != nil {
		return unknown
	}
	var devices []struct {
		GPU       *int   `json:"gpu"`
		BDF       string `json:"bdf"`
		Partition *int   `json:"partition_id"`
	}
	if json.Unmarshal(list, &devices) != nil || len(devices) != 1 || devices[0].GPU == nil || *devices[0].GPU < 0 || devices[0].BDF != a.BDF || devices[0].Partition == nil || *devices[0].Partition != 0 {
		return unknown
	}
	processes, err := amdQuery(ctx, "process", "--gpu", a.BDF)
	if err != nil {
		return unknown
	}
	if err = amdProcessState(processes, *devices[0].GPU); err != nil {
		return err
	}
	if ctx.Err() != nil || !a.current() {
		return unknown
	}
	return nil
}
