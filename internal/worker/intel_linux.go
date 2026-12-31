package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
	"github.com/Egorarefjev/kladit-agent/internal/inteldrm"
	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type intelBinding struct {
	ID         string     `json:"id"`
	Driver     string     `json:"driver"`
	RenderNode string     `json:"render_node"`
	Render     deviceNode `json:"render"`
}

func (a intelBinding) valid() bool {
	if !inteldrm.ValidIdentity(a.ID) || (a.Driver != "i915" && a.Driver != "xe") {
		return false
	}
	return validRenderNode(a.RenderNode, a.Render)
}

func resolveIntel(ctx context.Context, id string) (intelBinding, error) {
	return resolveIntelAt(ctx, id, "/sys/class/drm", "/sys/dev/char", "/dev/dri", statDeviceNode)
}

func resolveIntelAt(ctx context.Context, id, root, charRoot, devRoot string, statNode func(string) (deviceNode, error)) (intelBinding, error) {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	for _, d := range inteldrm.Discover(ctx, root) {
		if d.ID == "" || d.ID != id {
			continue
		}
		return bindIntel(ctx, d, root, charRoot, devRoot, statNode)
	}
	return intelBinding{}, unknown
}

func bindIntel(ctx context.Context, d inteldrm.Device, root, charRoot, devRoot string, statNode func(string) (deviceNode, error)) (intelBinding, error) {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	entries, err := os.ReadDir(root)
	if err != nil || !displaysDisabled(root, d.Card, entries) {
		return intelBinding{}, unknown
	}
	path, err := d.RenderPath(root, charRoot, devRoot)
	if err != nil {
		return intelBinding{}, unknown
	}
	node, err := statNode(path)
	if err != nil || ctx.Err() != nil {
		return intelBinding{}, unknown
	}
	a := intelBinding{ID: d.ID, Driver: d.Driver, RenderNode: path, Render: node}
	if !a.valid() {
		return intelBinding{}, unknown
	}
	return a, nil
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
	return j.selectIntelRecord(j.state.Current, ctx, s)
}
func (j *journal) selectIntelRecord(r *record, ctx context.Context, s jobSpec) error {
	if s.GPUUUID == nil || !strings.HasPrefix(*s.GPUUUID, "INTEL-") {
		return nil
	}
	a, err := resolveIntel(ctx, *s.GPUUUID)
	if err != nil {
		return err
	}
	if r != nil && r.Runtime != nil && r.Runtime.Intel != nil {
		if *r.Runtime.Intel != a {
			return fmt.Errorf("GPU_STATE_UNKNOWN")
		}
		return nil
	}
	if r == nil || r.Runtime == nil {
		return fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	r.Runtime.Intel = &a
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

// intelCapacityCards reports allowlisted Intel shared cards only under the
// explicit local opt-in. Each card must pass the runner's own resolution: a
// unique INTEL-PCI identity, disabled display connectors and verified DRM and
// character-device mappings; anything else is skipped alone inside the shared
// probe deadline. Shared devices expose no trustworthy dedicated VRAM
// measurement, so free VRAM stays null: it never becomes a measured zero,
// never promises exclusivity and is never read as available bytes.
func intelCapacityCards(ctx context.Context, p policy.Worker, ids []string, drmRoot, charRoot string, statNode func(string) (deviceNode, error)) []connection.JobCapacityGPU {
	if !p.AllowIntelSharedGPU || len(ids) == 0 || ctx.Err() != nil {
		return nil
	}
	discovered := inteldrm.Discover(ctx, drmRoot)
	physicalCount := make(map[string]int, len(discovered))
	for _, d := range discovered {
		if d.Physical != "" {
			physicalCount[d.Physical]++
		}
	}
	var gpus []connection.JobCapacityGPU
	for _, d := range discovered {
		if ctx.Err() != nil {
			break
		}
		if !slices.Contains(ids, d.ID) {
			continue
		}
		// Different identities resolving to the same physical device
		// are ambiguous: report none of them.
		if d.Physical == "" || physicalCount[d.Physical] != 1 {
			continue
		}
		if _, err := bindIntel(ctx, d, drmRoot, charRoot, "/dev/dri", statNode); err != nil {
			continue
		}
		gpus = append(gpus, connection.JobCapacityGPU{UUID: d.ID, Vendor: "intel", FreeVRAMBytes: nil})
	}
	return gpus
}
