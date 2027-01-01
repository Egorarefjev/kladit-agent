package worker

import "fmt"

func validDrainState(state journalState) bool {
	switch state.Drain {
	case "", "requested":
		return true
	case "complete":
		return state.Current == nil && len(state.Slots) == 0
	default:
		return false
	}
}
func (j *journal) draining() bool { return j.state.Drain != "" }

func (j *journal) setDrainMode(options Options) error {
	if options.Resume {
		if j.state.Drain == "" {
			return nil
		}
		if j.state.Drain != "complete" || j.anyActive() {
			return fmt.Errorf("resume requires a completed worker drain")
		}
		j.state.Drain = ""
		return j.save()
	}
	if options.Drain && j.state.Drain == "" {
		j.state.Drain = "requested"
		return j.save()
	}
	return nil
}

// Caller also requires no sync/log/read operation in flight. Nothing force-releases a slot.
func (j *journal) finishDrain(backendIdle bool) error {
	if j.state.Drain != "requested" || !backendIdle || j.anyActive() || !j.logIndexed || len(j.logQueue) != 0 || j.drainLogBlocked {
		return nil
	}
	j.state.Drain = "complete"
	return j.save()
}

func (j *journal) stopResult() error {
	if j.state.Drain == "requested" {
		return fmt.Errorf("worker drain interrupted; state preserved")
	}
	return nil
}
