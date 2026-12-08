package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/Egorarefjev/kladit-agent/internal/inteldrm"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type intelBinding struct {
	ID         string  `json:"id"`
	Driver     string  `json:"driver"`
	RenderNode string  `json:"render_node"`
	Render     amdNode `json:"render"`
}

func (a intelBinding) valid() bool {
	if !inteldrm.ValidIdentity(a.ID) || (a.Driver != "i915" && a.Driver != "xe") || filepath.Dir(a.RenderNode) != "/dev/dri" || !renderName.MatchString(filepath.Base(a.RenderNode)) {
		return false
	}
	minor, err := strconv.ParseUint(strings.TrimPrefix(filepath.Base(a.RenderNode), "renderD"), 10, 32)
	major := a.Render.Rdev>>8&0xfff | a.Render.Rdev>>32&0xfffff000
	actualMinor := a.Render.Rdev&0xff | a.Render.Rdev>>12&0xffffff00
	return err == nil && minor >= 128 && major == 226 && actualMinor == minor && a.Render.Inode != 0
}

func resolveIntel(ctx context.Context, id string) (intelBinding, error) {
	return resolveIntelAt(ctx, id, "/sys/class/drm", "/sys/dev/char", "/dev/dri", statAMDNode)
}

func resolveIntelAt(ctx context.Context, id, root, charRoot, devRoot string, statNode func(string) (amdNode, error)) (intelBinding, error) {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	for _, d := range inteldrm.Discover(ctx, root) {
		if d.ID == "" || d.ID != id {
			continue
		}
		// No display sharing is enabled implicitly, even with Intel shared mode.
		entries, err := filepath.Glob(filepath.Join(root, d.Card+"-*", "enabled"))
		if err != nil {
			return intelBinding{}, unknown
		}
		for _, path := range entries {
			if inteldrm.Attribute(filepath.Dir(path), "enabled") != "disabled" {
				return intelBinding{}, unknown
			}
		}
		path, err := d.RenderPath(root, charRoot, devRoot)
		if err != nil {
			return intelBinding{}, unknown
		}
		node, err := statNode(path)
		if err != nil || ctx.Err() != nil {
			return intelBinding{}, unknown
		}
		a := intelBinding{ID: id, Driver: d.Driver, RenderNode: path, Render: node}
		if !a.valid() {
			return intelBinding{}, unknown
		}
		return a, nil
	}
	return intelBinding{}, unknown
}

func (a intelBinding) current(ctx context.Context) bool {
	b, err := resolveIntel(ctx, a.ID)
	return err == nil && a == b
}

func validIntelSelection(r *record) bool {
	a := r.Runtime.Intel
	if a == nil && r.Runtime.ContainerID == "" {
		return true
	}
	var s struct {
		GPUUUID *string `json:"gpu_uuid"`
	}
	if json.Unmarshal(r.Assignment.Spec, &s) != nil {
		return false
	}
	intel := s.GPUUUID != nil && strings.HasPrefix(*s.GPUUUID, "INTEL-")
	if a != nil {
		return intel && r.Runtime.AMD == nil && a.ID == *s.GPUUUID && a.valid()
	}
	return !intel
}

func (j *journal) selectIntel(ctx context.Context, s jobSpec) error {
	if s.GPUUUID == nil || !strings.HasPrefix(*s.GPUUUID, "INTEL-") {
		return nil
	}
	a, err := resolveIntel(ctx, *s.GPUUUID)
	if err != nil {
		return err
	}
	if old := j.state.Current.Runtime.Intel; old != nil {
		if *old != a {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		return nil
	}
	j.state.Current.Runtime.Intel = &a
	return j.save()
}

func intelPreflight(ctx context.Context, s jobSpec, p policy.Worker) error {
	if !p.AllowIntelSharedGPU {
		return fmt.Errorf("GPU_NOT_ALLOWED")
	}
	a, err := resolveIntel(ctx, *s.GPUUUID)
	if err != nil {
		return err
	}
	if *s.MinVRAMBytes != 0 {
		m := inteldrm.ReadMemory(a.RenderNode, a.Driver)
		if m.Kind != "dedicated" || m.Total == nil || m.Used == nil {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		if *m.Total-*m.Used < *s.MinVRAMBytes {
			return fmt.Errorf("GPU_BUSY")
		}
	}
	if ctx.Err() != nil || !a.current(ctx) {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return nil
}

func intelAllowed(p policy.Worker, id string) bool {
	return p.AllowIntelSharedGPU && slices.Contains(p.GPUs, id)
}
