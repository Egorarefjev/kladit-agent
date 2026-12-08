// Package inteldrm reads Intel DRM topology and read-only memory queries.
package inteldrm

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

var cardName = regexp.MustCompile(`^card[0-9]+$`)
var renderName = regexp.MustCompile(`^renderD[0-9]+$`)
var bdfName = regexp.MustCompile(`^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$`)

// Device identity denotes a server-local PCI function and PCI product tuple,
// not a silicon serial number. Replacing identical hardware in the same slot
// requires operator review; cardN/renderDN never form part of this identity.
type Device struct {
	ID, Name, BDF, Driver, Physical, Card, Render string
	Temperature                                   *uint64
}

func Attribute(root, name string) string {
	f, err := os.Open(filepath.Join(root, name))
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

func pciValue(root, name string, digits int) string {
	s := Attribute(root, name)
	if len(s) != digits+2 || !strings.HasPrefix(s, "0x") {
		return ""
	}
	n, err := strconv.ParseUint(s[2:], 16, digits*4)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%0*x", digits, n)
}

// Discover requires only readable sysfs, never an external utility or GPU node.
func Discover(ctx context.Context, root string) []Device {
	entries, _ := os.ReadDir(root)
	devices := []Device{}
	for _, entry := range entries {
		if ctx.Err() != nil || len(devices) >= 64 {
			break
		}
		if !cardName.MatchString(entry.Name()) {
			continue
		}
		path := filepath.Join(root, entry.Name(), "device")
		if Attribute(path, "vendor") != "0x8086" {
			continue
		}
		driver, err := os.Readlink(filepath.Join(path, "driver"))
		driver = filepath.Base(driver)
		if err != nil || (driver != "i915" && driver != "xe") {
			continue
		}
		d := Device{Name: "Intel GPU", Driver: driver, Card: entry.Name()}
		device := pciValue(path, "device", 4)
		if device != "" {
			d.Name += " (8086:" + device + ")"
		}
		d.Physical, _ = filepath.EvalSymlinks(path)
		d.BDF = filepath.Base(d.Physical)
		subvendor, subdevice, revision := pciValue(path, "subsystem_vendor", 4), pciValue(path, "subsystem_device", 4), pciValue(path, "revision", 2)
		if bdfName.MatchString(d.BDF) && device != "" && subvendor != "" && subdevice != "" && revision != "" {
			d.ID = "INTEL-PCI-" + strings.NewReplacer(":", "-", ".", "-").Replace(d.BDF) + "-" + device + "-" + subvendor + "-" + subdevice + "-" + revision
		}
		nodes, _ := os.ReadDir(filepath.Join(path, "drm"))
		for _, n := range nodes {
			if renderName.MatchString(n.Name()) {
				if d.Render != "" {
					d.Render = ""
					break
				}
				d.Render = n.Name()
			}
		}
		monitors, _ := os.ReadDir(filepath.Join(path, "hwmon"))
		for _, monitor := range monitors {
			m := filepath.Join(path, "hwmon", monitor.Name())
			if Attribute(m, "name") != driver {
				continue
			}
			// Xe temp2 is package temperature; temp3 is VRAM, not GPU core.
			field := "temp1_input"
			if driver == "xe" {
				field = "temp2_input"
			}
			v, err := strconv.ParseUint(Attribute(m, field), 10, 64)
			if err == nil && v <= 150000 {
				v /= 1000
				d.Temperature = &v
			}
			break
		}
		devices = append(devices, d)
	}
	counts := map[string]int{}
	for _, d := range devices {
		counts[d.ID]++
	}
	for i := range devices {
		if counts[devices[i].ID] != 1 {
			devices[i].ID = ""
		}
	}
	return devices
}

// RenderPath verifies both DRM directions and the kernel dev_t mapping. A
// filename, a symlink target or a PCI address alone is insufficient authority.
func (d Device) RenderPath(root, charRoot, devRoot string) (string, error) {
	unknown := fmt.Errorf("GPU_STATE_UNKNOWN")
	if !ValidIdentity(d.ID) || !renderName.MatchString(d.Render) || !bdfName.MatchString(d.BDF) {
		return "", unknown
	}
	for _, path := range []string{filepath.Join(root, d.Render, "device"), filepath.Join(d.Physical, "drm", d.Render, "device")} {
		p, err := filepath.EvalSymlinks(path)
		if err != nil || p != d.Physical {
			return "", unknown
		}
	}
	minor, err := strconv.ParseUint(strings.TrimPrefix(d.Render, "renderD"), 10, 32)
	if err != nil || minor < 128 || Attribute(filepath.Join(root, d.Render), "dev") != fmt.Sprintf("226:%d", minor) {
		return "", unknown
	}
	p, err := filepath.EvalSymlinks(filepath.Join(charRoot, fmt.Sprintf("226:%d", minor), "device"))
	if err != nil || p != d.Physical {
		return "", unknown
	}
	return filepath.Join(devRoot, d.Render), nil
}
