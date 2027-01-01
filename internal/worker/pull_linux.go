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
	key   pullKey
	token uint64
	err   error
}

type activePull struct {
	cancel context.CancelFunc
	token  uint64
}

// imagePulls coordinates one background pull per attempt/generation/digest
// so a long pull never truncates a tick. Each attempt has its own pending
// request, cancel function, outcome and completed result; cancelling or
// settling one attempt never affects another. The supervisor loop owns
// every field; a pull goroutine only sends its outcome to the shared
// buffered channel, never touching the journal or a start permit.
type imagePulls struct {
	pending     map[pullKey]*pullRequest
	active      map[pullKey]activePull
	completed   map[pullKey]*pullOutcome
	outcomes    chan pullOutcome
	retryDelays []time.Duration
	nextToken   uint64
}

func newImagePulls(retryDelays []time.Duration) imagePulls {
	return imagePulls{
		pending:     make(map[pullKey]*pullRequest),
		active:      make(map[pullKey]activePull),
		completed:   make(map[pullKey]*pullOutcome),
		outcomes:    make(chan pullOutcome, 16),
		retryDelays: retryDelays,
	}
}

// Docker can expose a cache entry before the stream ends. Wait for the
// outcome for this key, then require a fresh inspect without restarting
// the retry budget.
func (p *imagePulls) prepareImage(ctx context.Context, d *dockerClient, key pullKey, deadline time.Time) (imageInfo, error) {
	if p == nil {
		return d.imageInspect(ctx, key.digest)
	}
	p.ensureMaps()
	if _, active := p.active[key]; active {
		return imageInfo{}, errImageMissing
	}
	completed, done := p.completed[key]
	if done && completed.err != nil {
		return imageInfo{}, errImageUnavailable
	}
	image, err := d.imageInspect(ctx, key.digest)
	if errors.Is(err, errImageMissing) {
		if done {
			return imageInfo{}, errImageUnavailable
		}
		p.pending[key] = &pullRequest{key: key, deadline: deadline}
	}
	return image, err
}

// ensureMaps initialises the maps for a zero-value imagePulls constructed
// directly in tests.
func (p *imagePulls) ensureMaps() {
	if p.pending == nil {
		p.pending = make(map[pullKey]*pullRequest)
	}
	if p.active == nil {
		p.active = make(map[pullKey]activePull)
	}
	if p.completed == nil {
		p.completed = make(map[pullKey]*pullOutcome)
	}
	if p.outcomes == nil {
		p.outcomes = make(chan pullOutcome, 16)
	}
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

func (p *imagePulls) cancelKey(key pullKey) {
	if entry, ok := p.active[key]; ok {
		entry.cancel()
		delete(p.active, key)
	}
}

// recheck cancels only the in-flight pulls belonging to this record once
// its assignment no longer qualifies: revocation, cancel, task change,
// shutdown or a passed prepare deadline. It also drops queued (not yet
// launched) requests for that record, so a later launch cannot start a
// pull for a cancelled attempt. It never touches the journal and never
// cancels or drops another attempt's pull.
func (p *imagePulls) recheck(r *record, allowed bool, now time.Time) {
	if p == nil {
		return
	}
	p.ensureMaps()
	if r == nil {
		for key := range p.active {
			p.cancelKey(key)
		}
		p.pending = make(map[pullKey]*pullRequest)
		return
	}
	for key := range p.active {
		if key.attemptID != r.Assignment.AttemptID || key.generation != r.Assignment.WorkerGeneration {
			continue
		}
		if !pullQualifies(r, key, allowed, now) {
			p.cancelKey(key)
		}
	}
	for key := range p.pending {
		if key.attemptID != r.Assignment.AttemptID || key.generation != r.Assignment.WorkerGeneration {
			continue
		}
		if !pullQualifies(r, key, allowed, now) {
			delete(p.pending, key)
		}
	}
}

// Even a successful pull needs a fresh inspect before create.
// Only the outcome of the currently active launch for this key may settle
// it. A late outcome from a cancelled or replaced launch carries a stale
// token and must neither cancel nor overwrite the replacement pull.
func (p *imagePulls) settle(outcome pullOutcome, r *record, allowed bool, now time.Time) {
	if p == nil {
		return
	}
	p.ensureMaps()
	entry, ok := p.active[outcome.key]
	if !ok || entry.token != outcome.token {
		return
	}
	entry.cancel()
	delete(p.active, outcome.key)
	if pullQualifies(r, outcome.key, allowed, now) {
		cp := outcome
		p.completed[outcome.key] = &cp
	}
}

func (p *imagePulls) launch(ctx context.Context, d *dockerClient, calls *sync.WaitGroup, now time.Time) {
	if p == nil {
		return
	}
	p.ensureMaps()
	for key, request := range p.pending {
		delete(p.pending, key)
		if _, active := p.active[key]; active {
			continue
		}
		limit := pullLimit(now, request.deadline)
		if limit <= 0 {
			continue
		}
		pullCtx, cancel := context.WithTimeout(ctx, limit)
		p.nextToken++
		token := p.nextToken
		p.active[key] = activePull{cancel: cancel, token: token}
		delete(p.completed, key)
		delays := p.retryDelays
		client := d.pullClient(limit)
		outcomes := p.outcomes
		calls.Go(func() {
			outcomes <- pullOutcome{key: key, token: token, err: runImagePull(pullCtx, client, key.digest, delays)}
		})
	}
}

// requestFor returns the pending request for an attempt, if any. Used by
// tests to assert per-attempt isolation.
func (p *imagePulls) requestFor(attemptID string) *pullRequest {
	if p == nil {
		return nil
	}
	for key, request := range p.pending {
		if key.attemptID == attemptID {
			return request
		}
	}
	return nil
}

// isActive reports whether a pull is currently running for an attempt.
func (p *imagePulls) isActive(attemptID string) bool {
	if p == nil {
		return false
	}
	for key := range p.active {
		if key.attemptID == attemptID {
			return true
		}
	}
	return false
}

// hasCompleted reports whether a completed outcome was recorded for an attempt.
func (p *imagePulls) hasCompleted(attemptID string) bool {
	if p == nil {
		return false
	}
	for key := range p.completed {
		if key.attemptID == attemptID {
			return true
		}
	}
	return false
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
