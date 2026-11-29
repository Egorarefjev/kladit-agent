package worker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type inputSelection struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func validInputSelection(r *record) bool {
	selected := r.Runtime.Input
	// A rejected spec with no created container needs no input binding. Preserve its replay.
	if selected == nil && r.Runtime.ContainerID == "" {
		return true
	}
	var spec struct {
		InputID *string `json:"input_id"`
	}
	if json.Unmarshal(r.Assignment.Spec, &spec) != nil {
		return false
	}
	if selected == nil {
		return spec.InputID == nil
	}
	return spec.InputID != nil && *spec.InputID == selected.ID && policy.ValidResourceID(selected.ID) && policy.ValidInputPath(selected.Source) && selected.Inode != 0
}

func inputContains(root, path string) bool {
	return root == path || strings.HasPrefix(path, root+string(os.PathSeparator))
}

func inputSourceAllowed(source string, options Options) bool {
	if !policy.ValidInputPath(source) {
		return false
	}
	// Datasets cannot expose system credentials/runtime or the private worker journal.
	for _, reserved := range []string{"/etc", "/proc", "/sys", "/dev", "/run", "/root", "/var/lib/docker", "/tmp", "/var/tmp", options.StatePath, options.TokenPath, options.ConfigPath, options.PolicyPath} {
		if reserved != "" && (inputContains(source, reserved) || inputContains(reserved, source)) {
			return false
		}
	}
	for _, part := range strings.Split(source, "/") {
		if part == ".ssh" {
			return false
		}
	}
	return true
}

// Resolve only local policy paths. The dataset owner must keep paths/content immutable.
func (j *journal) selectInput(options Options, p policy.Worker, spec jobSpec) error {
	if spec.InputID == nil {
		return nil
	}
	source := p.Inputs[*spec.InputID]
	if !inputSourceAllowed(source, options) {
		return fmt.Errorf("INPUT_NOT_ALLOWED")
	}
	root, err := os.OpenRoot("/")
	if err != nil {
		return fmt.Errorf("INPUT_UNAVAILABLE")
	}
	defer root.Close()
	// Reject symlinks in every ancestor; os.Root confines all lookups to the host root.
	current := ""
	var expected os.FileInfo
	for _, part := range strings.Split(strings.TrimPrefix(source, "/"), "/") {
		current = filepath.Join(current, part)
		info, err := root.Lstat(current)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("INPUT_UNAVAILABLE")
		}
		expected = info
	}
	dir, err := root.OpenFile(current, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return fmt.Errorf("INPUT_UNAVAILABLE")
	}
	defer dir.Close()
	info, err := dir.Stat()
	if err != nil || !os.SameFile(expected, info) {
		return fmt.Errorf("INPUT_UNAVAILABLE")
	}
	st := info.Sys().(*syscall.Stat_t)
	selected := inputSelection{ID: *spec.InputID, Source: source, Device: uint64(st.Dev), Inode: st.Ino}
	if old := j.state.Current.Runtime.Input; old != nil {
		if *old != selected {
			return fmt.Errorf("INPUT_CHANGED")
		}
		return nil
	}
	j.state.Current.Runtime.Input = &selected
	return nil // The existing journal save persists this before Docker create.
}
