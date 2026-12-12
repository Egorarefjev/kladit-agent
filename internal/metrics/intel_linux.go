package metrics

import (
	"context"
	"github.com/Egorarefjev/kladit-agent/internal/inteldrm"
)

func IntelGPUs(ctx context.Context, root string) []GPU {
	gpus := []GPU{}
	for _, d := range inteldrm.Discover(ctx, root) {
		g := GPU{UUID: d.ID, Index: uint64(len(gpus)), Name: d.Name, Driver: d.Driver, IdentityKind: "pci", MemoryKind: "unknown", TemperatureCelsius: d.Temperature}
		if path, err := d.RenderPath(root, "/sys/dev/char", "/dev/dri"); err == nil && ctx.Err() == nil {
			m := inteldrm.ReadMemory(path, d.Driver)
			g.MemoryKind, g.VRAMTotalBytes, g.VRAMUsedBytes = m.Kind, m.Total, m.Used
		}
		// Engine activity needs PMU/perf privileges or a vendor runtime. A
		// frequency, RC6 residency or one process's fdinfo is not card utilization.
		gpus = append(gpus, g)
	}
	return gpus
}
