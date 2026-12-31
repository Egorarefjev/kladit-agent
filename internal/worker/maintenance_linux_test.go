package worker

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestMaintenanceLeaseRequiresDurableDrainAndFencesResume(t *testing.T) {
	for _, complete := range []bool{false, true} {
		path := privateDir(t)
		j, err := openJournal(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.setDrainMode(Options{Drain: true}); err != nil {
			t.Fatal(err)
		}
		if complete {
			j.logIndexed = true
			if err := j.finishDrain(true); err != nil {
				t.Fatal(err)
			}
		}
		j.Close()
		before, err := os.ReadFile(filepath.Join(path, "state.json"))
		if err != nil {
			t.Fatal(err)
		}
		lease, err := os.Open(filepath.Join(path, ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		err = verifyMaintenance(path, lease, uint32(os.Geteuid()))
		if (err == nil) != complete {
			t.Fatal("incorrect drain check", err)
		}
		if other, err := openJournal(path); err == nil {
			other.Close()
			t.Fatal("checker released caller lease")
		}
		after, err := os.ReadFile(filepath.Join(path, "state.json"))
		if err != nil || !bytes.Equal(before, after) {
			t.Fatal("maintenance mutated journal")
		}
		lease.Close()
		resumed, err := openJournal(path)
		if err != nil {
			t.Fatal("lease leaked after caller close", err)
		}
		resumed.Close()
	}
}

func TestMaintenanceSlotCountRange(t *testing.T) {
	for _, count := range []int{2, 17} {
		path := privateDir(t)
		j, err := openJournal(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := j.setDrainMode(Options{Drain: true}); err != nil {
			t.Fatal(err)
		}
		j.logIndexed = true
		if err := j.finishDrain(true); err != nil {
			t.Fatal(err)
		}
		j.state.SlotCount = count
		if err := j.save(); err != nil {
			t.Fatal(err)
		}
		j.Close()
		lease, err := os.Open(filepath.Join(path, ".lock"))
		if err != nil {
			t.Fatal(err)
		}
		err = verifyMaintenance(path, lease, uint32(os.Geteuid()))
		lease.Close()
		if (err == nil) != (count <= 16) {
			t.Fatalf("slot_count %d maintenance result wrong: %v", count, err)
		}
	}
}

func TestMaintenanceRejectsWrongLeaseOwnerAndMissingState(t *testing.T) {
	path := privateDir(t)
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	j.Close()
	lease, err := os.Open(filepath.Join(path, ".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if err := verifyMaintenance(path, lease, uint32(os.Geteuid()+1)); err == nil {
		t.Fatal("wrong owner accepted")
	}
	wrong, err := os.CreateTemp(t.TempDir(), "lease")
	if err != nil {
		t.Fatal(err)
	}
	defer wrong.Close()
	if err := verifyMaintenance(path, wrong, uint32(os.Geteuid())); err == nil {
		t.Fatal("wrong lock inode accepted")
	}
	if err := os.Remove(filepath.Join(path, "state.json")); err != nil {
		t.Fatal(err)
	}
	if err := verifyMaintenance(path, lease, uint32(os.Geteuid())); err == nil {
		t.Fatal("missing state accepted")
	}
	if _, err := os.Stat(filepath.Join(path, "state.json")); !os.IsNotExist(err) {
		t.Fatal("maintenance recreated state")
	}
}
