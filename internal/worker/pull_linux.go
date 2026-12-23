package worker

import (
	"context"
	"errors"
	"sync"
	"time"
)

const pullBudget = 5 * time.Minute

var pullRetryDelays = []time.Duration{2 * time.Second, 8 * time.Second}

type pullKey struct {
	attemptID  string
	generation string
	digest     string
}

type pullRequest struct {
	key      pullKey
	deadline time.Time
}

type pullOutcome struct {
	key pullKey
	err error
}

// imagePulls coordinates one background pull per attempt/generation/digest so a long pull
// never truncates a tick. The supervisor loop owns every field; the pull goroutine only
// receives copies and a buffered outcome channel, never the journal or a start permit.
type imagePulls struct {
	request     *pullRequest
	activeKey   pullKey
	cancelPull  context.CancelFunc
	done        <-chan pullOutcome
	completed   *pullOutcome
	retryDelays []time.Duration
}

// Docker can expose a cache entry before the stream ends. Wait for the
// outcome, then require a fresh inspect without restarting the retry budget.
func (p *imagePulls) prepareImage(ctx context.Context, d *dockerClient, key pullKey, deadline time.Time) (imageInfo, error) {
	if p == nil {
		return d.imageInspect(ctx, key.digest)
	}
	if p.done != nil && p.activeKey == key {
		return imageInfo{}, errImageMissing
	}
	completed := p.completed != nil && p.completed.key == key
	if completed && p.completed.err != nil {
		return imageInfo{}, errImageUnavailable
	}
	image, err := d.imageInspect(ctx, key.digest)
	if errors.Is(err, errImageMissing) {
		if completed {
			return imageInfo{}, errImageUnavailable
		}
		p.request = &pullRequest{key: key, deadline: deadline}
	}
	return image, err
}

func pullLimit(now, deadline time.Time) time.Duration {
	return min(deadline.Sub(now), pullBudget)
}

func pullQualifies(r *record, key pullKey, allowed bool, now time.Time) bool {
	return r != nil && r.Runtime != nil && !terminalState(r.Report.Event.State) &&
		r.Runtime.Phase == "preparing" && r.Runtime.DesiredStop == "" && r.Runtime.StopReason == "" &&
		allowed && now.Before(r.Assignment.PrepareDeadlineAt) &&
		r.Assignment.AttemptID == key.attemptID && r.Assignment.WorkerGeneration == key.generation
}

func (p *imagePulls) stop() {
	if p.cancelPull != nil {
		p.cancelPull()
		p.cancelPull = nil
	}
	p.activeKey = pullKey{}
	p.done = nil
}

// recheck cancels an in-flight pull once its assignment no longer qualifies: revocation,
// cancel, task change, shutdown or a passed prepare deadline. It never touches the journal.
func (p *imagePulls) recheck(r *record, allowed bool, now time.Time) {
	if p.done != nil && !pullQualifies(r, p.activeKey, allowed, now) {
		p.stop()
	}
}

// Even a successful pull needs a fresh inspect before create.
func (p *imagePulls) settle(outcome pullOutcome, r *record, allowed bool, now time.Time) {
	if p.activeKey != outcome.key {
		return
	}
	p.stop()
	if pullQualifies(r, outcome.key, allowed, now) {
		p.completed = &outcome
	}
}

func (p *imagePulls) launch(ctx context.Context, d *dockerClient, calls *sync.WaitGroup, now time.Time) {
	if p.request == nil {
		return
	}
	request := p.request
	p.request = nil
	if p.done != nil {
		if p.activeKey == request.key {
			return
		}
		p.stop()
	}
	limit := pullLimit(now, request.deadline)
	if limit <= 0 {
		return
	}
	pullCtx, cancel := context.WithTimeout(ctx, limit)
	key := request.key
	delays := p.retryDelays
	client := d.pullClient(limit)
	out := make(chan pullOutcome, 1)
	p.completed = nil
	p.activeKey = key
	p.cancelPull = cancel
	p.done = out
	calls.Go(func() {
		out <- pullOutcome{key: key, err: runImagePull(pullCtx, client, key.digest, delays)}
	})
}

func runImagePull(ctx context.Context, d *dockerClient, digest string, delays []time.Duration) error {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		err := d.pull(ctx, digest)
		if err == nil {
			return nil
		}
		if attempt == len(delays) || errors.Is(err, errImageUnavailable) || permanentImageError(err) {
			break
		}
		select {
		case <-ctx.Done():
			return errImageUnavailable
		case <-time.After(delays[attempt]):
		}
	}
	return errImageUnavailable
}
