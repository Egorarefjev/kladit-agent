package worker

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"syscall"

	"github.com/Egorarefjev/kladit-agent/internal/policy"
)

type secretBinding struct {
	localResource
	Version string `json:"version"` // File metadata identity, never a digest of secret bytes.
}

func validSecretSelections(r *record) bool {
	selected := r.Runtime.Secrets
	if len(selected) == 0 && r.Runtime.ContainerID == "" {
		return true
	} // Rejected malformed specs still replay.
	var spec struct {
		SecretRefs []string `json:"secret_refs"`
	}
	if json.Unmarshal(r.Assignment.Spec, &spec) != nil || len(selected) != len(spec.SecretRefs) || len(selected) > 32 {
		return false
	}
	sort.Strings(spec.SecretRefs)
	for i, item := range selected {
		hash, err := hex.DecodeString(item.Version)
		if item.ID != spec.SecretRefs[i] || !policy.ValidResourceID(item.ID) || !policy.ValidInputPath(item.Source) || item.Inode == 0 || err != nil || len(hash) != 32 || (i > 0 && selected[i-1].ID >= item.ID) {
			return false
		}
	}
	return true
}

// The agent never reads, copies, hashes or serializes secret contents.
func (j *journal) selectSecrets(options Options, p policy.Worker, spec jobSpec) error {
	return j.selectSecretsRecord(j.state.Current, options, p, spec)
}
func (j *journal) selectSecretsRecord(r *record, options Options, p policy.Worker, spec jobSpec) error {
	if len(spec.SecretRefs) == 0 {
		return nil
	}
	ids := slices.Clone(spec.SecretRefs)
	sort.Strings(ids)
	selected := make([]secretBinding, 0, len(ids))
	for _, id := range ids {
		source := p.Secrets[id]
		if !resourceSourceAllowed(source, options) {
			return fmt.Errorf("SECRET_NOT_ALLOWED")
		}
		file, info, err := openLocalResource(source, false)
		if err != nil {
			return fmt.Errorf("SECRET_UNAVAILABLE")
		}
		file.Close()
		st := info.Sys().(*syscall.Stat_t)
		if st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || (info.Mode().Perm() != 0400 && info.Mode().Perm() != 0600) {
			return fmt.Errorf("SECRET_NOT_PRIVATE")
		}
		selected = append(selected, secretBinding{localResource: localResource{ID: id, Source: source, Device: uint64(st.Dev), Inode: st.Ino}, Version: resultVersion(info)})
	}
	if r != nil && r.Runtime != nil && len(r.Runtime.Secrets) > 0 {
		if !slices.Equal(r.Runtime.Secrets, selected) {
			return fmt.Errorf("SECRET_CHANGED")
		}
		return nil
	}
	if r == nil || r.Runtime == nil {
		return fmt.Errorf("SECRET_UNAVAILABLE")
	}
	r.Runtime.Secrets = selected
	return nil // Existing journal save pins all bindings before Docker create.
}
