package worker

import (
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/Egorarefjev/kladit-agent/internal/connection"
)

func checkMaintenance(path string) error {
	if os.Geteuid() != 0 {
		return fmt.Errorf("worker maintenance check requires root")
	}
	account, err := user.Lookup("kladit-worker")
	if err != nil {
		return fmt.Errorf("worker account unavailable")
	}
	uid, err := strconv.ParseUint(account.Uid, 10, 32)
	if err != nil || uid == 0 {
		return fmt.Errorf("invalid worker account")
	}
	lease := os.NewFile(8, "worker-maintenance-lease")
	if lease == nil {
		return fmt.Errorf("worker maintenance lease missing")
	}
	defer lease.Close() // Never LOCK_UN: the root caller retains this shared description.
	return verifyMaintenance(path, lease, uint32(uid))
}

// No state creation/write, credentials, network call or generation reset. The caller retains the lock.
func verifyMaintenance(path string, lease *os.File, uid uint32) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || path == "/" {
		return fmt.Errorf("invalid maintenance state path")
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 || info.Sys().(*syscall.Stat_t).Uid != uid {
		return fmt.Errorf("unsafe worker state directory")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return fmt.Errorf("worker state unavailable")
	}
	defer root.Close()
	expected, err := root.Lstat(".lock")
	if err != nil {
		return fmt.Errorf("worker journal lock missing")
	}
	actual, err := lease.Stat()
	if err != nil || !os.SameFile(expected, actual) || privateFileOwned(lease, uid) != nil {
		return fmt.Errorf("invalid worker maintenance lease")
	}
	if syscall.Flock(int(lease.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return fmt.Errorf("worker journal busy")
	}
	j := &journal{root: root}
	if j.readOwned("state.json", &j.state, uid) != nil || (j.state.Version != 1 && j.state.Version != 2) || !connection.ValidJobIdentity(j.state.Generation) || !validDrainState(j.state) || j.state.Drain != "complete" || (j.state.SlotCount != 0 && !connection.ValidSlotRange(0, j.state.SlotCount)) {
		return fmt.Errorf("worker requires a completed durable drain")
	}
	return nil
}
