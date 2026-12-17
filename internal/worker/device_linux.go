package worker

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Egorarefjev/kladit-agent/internal/drm"
	"github.com/Egorarefjev/kladit-agent/internal/sysfs"
)

// Persist the host device identity, not merely its reusable /dev name.
type deviceNode struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
	Rdev   uint64 `json:"rdev"`
	GID    uint32 `json:"gid"`
}

func statDeviceNode(path string) (deviceNode, error) {
	f, err := os.Lstat(path)
	if err != nil || f.Mode()&os.ModeCharDevice == 0 || f.Mode()&os.ModeSymlink != 0 {
		return deviceNode{}, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	s, ok := f.Sys().(*syscall.Stat_t)
	if !ok || s.Uid != 0 || s.Nlink != 1 || (f.Mode().Perm()&0060 != 0060 && f.Mode().Perm()&0006 != 0006) || (s.Gid == 0 && f.Mode().Perm()&0006 != 0006) {
		return deviceNode{}, fmt.Errorf("GPU_STATE_UNKNOWN")
	}
	return deviceNode{uint64(s.Dev), s.Ino, uint64(s.Rdev), s.Gid}, nil
}

func validRenderNode(path string, node deviceNode) bool {
	return filepath.Dir(path) == "/dev/dri" && node.Inode != 0 && drm.MatchesRenderDevice(filepath.Base(path), node.Rdev)
}

// Check each connector even when its enabled attribute is missing.
func displaysDisabled(root, card string, entries []os.DirEntry) bool {
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), card+"-") && sysfs.ReadAttribute(filepath.Join(root, e.Name(), "enabled")) != "disabled" {
			return false
		}
	}
	return true
}
