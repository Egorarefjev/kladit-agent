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

type localResource struct {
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

func resourceSourceAllowed(source string, options Options) bool {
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
	return j.selectInputRecord(j.state.Current, options, p, spec)
}
func (j *journal) selectInputRecord(r *record, options Options, p policy.Worker, spec jobSpec) error {
	if spec.InputID == nil {
		return nil
	}
	source := p.Inputs[*spec.InputID]
	if !inputPolicyAllowed(localResource{ID: *spec.InputID, Source: source}, p) {
		return fmt.Errorf("INPUT_NOT_ALLOWED")
	}
	if !resourceSourceAllowed(source, options) {
		return fmt.Errorf("INPUT_NOT_ALLOWED")
	}
	dir, info, err := openLocalResource(source, true)
	if err != nil {
		return fmt.Errorf("INPUT_UNAVAILABLE")
	}
	defer dir.Close()
	st := info.Sys().(*syscall.Stat_t)
	selected := localResource{ID: *spec.InputID, Source: source, Device: uint64(st.Dev), Inode: st.Ino}
	if r != nil && r.Runtime != nil && r.Runtime.Input != nil {
		if *r.Runtime.Input != selected {
			return fmt.Errorf("INPUT_CHANGED")
		}
		return nil
	}
	if r == nil || r.Runtime == nil {
		return fmt.Errorf("INPUT_UNAVAILABLE")
	}
	r.Runtime.Input = &selected
	return nil // The existing journal save persists this before Docker create.
}

func openLocalResource(source string, directory bool) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot("/")
	if err != nil {
		return nil, nil, err
	}
	defer func() { root.Close() }()
	// Walk pinned directories one component at a time; never re-resolve a checked prefix.
	for _, part := range strings.Split(strings.TrimPrefix(filepath.Dir(source), "/"), "/") {
		if part == "" {
			continue
		}
		file, info, err := openResultEntry(root, part)
		if err != nil {
			return nil, nil, err
		}
		file.Close()
		if !info.IsDir() {
			return nil, nil, fmt.Errorf("unsafe local resource parent")
		}
		next, err := root.OpenRoot(part)
		if err != nil {
			return nil, nil, err
		}
		pinned, err := next.Stat(".")
		if err != nil || !os.SameFile(info, pinned) {
			next.Close()
			return nil, nil, fmt.Errorf("local resource parent changed")
		}
		root.Close()
		root = next
	}
	file, info, err := openResultEntry(root, filepath.Base(source))
	if err != nil {
		return nil, nil, err
	}
	if directory != info.IsDir() {
		file.Close()
		return nil, nil, fmt.Errorf("unsupported local resource type")
	}
	return file, info, nil
}

func inputPolicyAllowed(input localResource, p policy.Worker) bool {
	if p.Inputs[input.ID] != input.Source {
		return false
	}
	for _, secret := range p.Secrets {
		if inputContains(input.Source, secret) {
			return false
		}
	}
	return true
}
