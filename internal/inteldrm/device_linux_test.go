package inteldrm

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func intelFixture(t *testing.T, root, card, bdf, driver string) string {
	t.Helper()
	physical := filepath.Join(root, "pci", bdf)
	if err := os.MkdirAll(filepath.Join(physical, "hwmon", "hwmon0"), 0700); err != nil {
		t.Fatal(err)
	}
	for n, v := range map[string]string{"vendor": "0x8086", "device": "0x56a0", "subsystem_vendor": "0x8086", "subsystem_device": "0x1020", "revision": "0x08", "hwmon/hwmon0/name": driver, "hwmon/hwmon0/temp1_input": "39000", "hwmon/hwmon0/temp2_input": "41000"} {
		if err := os.WriteFile(filepath.Join(physical, n), []byte(v), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("/sys/bus/pci/drivers/"+driver, filepath.Join(physical, "driver")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, card), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(physical, filepath.Join(root, card, "device")); err != nil {
		t.Fatal(err)
	}
	return physical
}

func TestDiscoverStableIdentityAndPartialSensors(t *testing.T) {
	root := t.TempDir()
	p := intelFixture(t, root, "card9", "0000:03:00.0", "i915")
	intelFixture(t, root, "card2", "0000:04:00.0", "xe")
	g := Discover(context.Background(), root)
	if len(g) != 2 || g[0].ID == g[1].ID || !ValidIdentity(g[1].ID) || *g[0].Temperature != 41 || *g[1].Temperature != 39 {
		t.Fatalf("%+v", g)
	}
	id := g[1].ID
	if err := os.Rename(filepath.Join(root, "card9"), filepath.Join(root, "card1")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(p, "hwmon/hwmon0/temp1_input"), []byte("N/A"), 0600); err != nil {
		t.Fatal(err)
	}
	g = Discover(context.Background(), root)
	if g[0].ID != id || g[0].Temperature != nil {
		t.Fatal("identity depends on DRM index or missing temperature fabricated")
	}
	if err := os.WriteFile(filepath.Join(p, "device"), []byte("0x56a1"), 0600); err != nil {
		t.Fatal(err)
	}
	if Discover(context.Background(), root)[0].ID == id {
		t.Fatal("changed PCI product retained identity")
	}
	if err := os.Remove(filepath.Join(p, "revision")); err != nil {
		t.Fatal(err)
	}
	if Discover(context.Background(), root)[0].ID != "" {
		t.Fatal("incomplete identity accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if len(Discover(ctx, root)) != 0 || len(Discover(context.Background(), filepath.Join(root, "missing"))) != 0 {
		t.Fatal("cancellation/absence")
	}
}

func TestRenderMappingRejectsWrongPhysicalDevice(t *testing.T) {
	root := t.TempDir()
	p := intelFixture(t, root, "card0", "0000:03:00.0", "xe")
	render := filepath.Join(p, "drm", "renderD128")
	for _, dir := range []string{render, filepath.Join(root, "char", "226:128")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, link := range []struct{ target, path string }{{p, filepath.Join(render, "device")}, {render, filepath.Join(root, "renderD128")}, {p, filepath.Join(root, "char", "226:128", "device")}} {
		if err := os.Symlink(link.target, link.path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(render, "dev"), []byte("226:128"), 0600); err != nil {
		t.Fatal(err)
	}
	d := Discover(context.Background(), root)[0]
	if path, err := d.RenderPath(root, filepath.Join(root, "char"), "/dev/dri"); err != nil || path != "/dev/dri/renderD128" {
		t.Fatal(path, err)
	}
	if err := os.Remove(filepath.Join(root, "char", "226:128", "device")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root, filepath.Join(root, "char", "226:128", "device")); err != nil {
		t.Fatal(err)
	}
	if _, err := d.RenderPath(root, filepath.Join(root, "char"), "/dev/dri"); err == nil {
		t.Fatal("wrong char-device mapping accepted")
	}
}

func TestMemoryRegionsNeverExposeSystemRAMAsVRAM(t *testing.T) {
	for _, driver := range []string{"i915", "xe"} {
		header := 8
		if driver == "i915" {
			header = 16
		}
		data := make([]byte, header+2*88)
		binary.NativeEndian.PutUint32(data, 2)
		// System memory must not contribute, regardless of its reported size.
		binary.NativeEndian.PutUint64(data[header+8:], 64<<30)
		r := data[header+88:]
		binary.NativeEndian.PutUint16(r, 1)
		binary.NativeEndian.PutUint64(r[8:], 8<<30)
		binary.NativeEndian.PutUint64(r[16:], 2<<30)
		m := parseMemory(data, driver)
		if m.Kind != "dedicated" || *m.Total != 8<<30 || m.Used != nil {
			t.Fatalf("%s: %+v", driver, m)
		}
		binary.NativeEndian.PutUint32(data, 1)
		m = parseMemory(data[:header+88], driver)
		if m.Kind != "shared" || m.Total != nil || m.Used != nil {
			t.Fatal("shared RAM advertised as VRAM")
		}
		binary.NativeEndian.PutUint32(data, 2)
		binary.NativeEndian.PutUint64(r[16:], 9<<30)
		if parseMemory(data, driver).Kind != "unknown" {
			t.Fatal("inconsistent counters")
		}
		if parseMemory(data[:header+20], driver).Kind != "unknown" {
			t.Fatal("truncated reply")
		}
	}
	if ReadMemory("/dev/null", "xe").Kind != "unknown" || ReadMemory("/missing", "i915").Total != nil {
		t.Fatal("missing/wrong node")
	}
}

// Xe returns a successful query with used=0 when the kernel hides usage from
// unprivileged callers. That must never become evidence of free VRAM.
func TestXeMemoryUsageDoesNotTreatHiddenZeroAsFreeVRAM(t *testing.T) {
	data := make([]byte, 8+88)
	binary.NativeEndian.PutUint32(data, 1)
	region := data[8:]
	binary.NativeEndian.PutUint16(region, 1)
	binary.NativeEndian.PutUint64(region[8:], 8<<30)
	m := parseMemory(data, "xe")
	if m.Kind != "dedicated" || m.Total == nil || *m.Total != 8<<30 || m.Used != nil {
		t.Fatalf("hidden usage must remain unavailable with known total: %+v", m)
	}
}
