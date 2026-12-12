// Package drm validates common DRM render-node names and device numbers.
package drm

import (
	"regexp"
	"strconv"
	"strings"
)

var renderName = regexp.MustCompile(`^renderD[0-9]+$`)

// IsRenderName checks the DRM render-node naming convention, without imposing
// the numeric range required when authorizing device access.
func IsRenderName(name string) bool { return renderName.MatchString(name) }

// RenderMinor parses a render-node name and requires a DRM render minor.
func RenderMinor(name string) (uint64, bool) {
	if !IsRenderName(name) {
		return 0, false
	}
	minor, err := strconv.ParseUint(strings.TrimPrefix(name, "renderD"), 10, 32)
	return minor, err == nil && minor >= 128
}

// MatchesRenderDevice checks the name against the Linux dev_t major/minor.
// Ownership, permissions and physical-device binding are checked by callers.
func MatchesRenderDevice(name string, rdev uint64) bool {
	minor, ok := RenderMinor(name)
	major := rdev>>8&0xfff | rdev>>32&0xfffff000
	actualMinor := rdev&0xff | rdev>>12&0xffffff00
	return ok && major == 226 && actualMinor == minor
}
