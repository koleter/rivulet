package rivulet

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// CommitEvidence proves the committed prefix a promotion must not lose. It is
// consulted after the old primary is fenced.
type CommitEvidence interface {
	Required(context.Context, string, uint64) (uint64, error)
}

// EvidenceFunc adapts a function to the CommitEvidence interface.
type EvidenceFunc func(context.Context, string, uint64) (uint64, error)

// Required calls f to obtain the committed-prefix proof.
func (f EvidenceFunc) Required(c context.Context, s string, e uint64) (uint64, error) {
	return f(c, s, e)
}

// AllSurvivors is conservative: every possible acknowledging follower must be
// inspected after the primary is fenced. It refuses promotion if one is absent.
// Applications may supply stronger external commit certificates instead.
type AllSurvivors struct {
	Followers map[string]func(context.Context) (Status, error) // per-follower status probes
}

// Required returns the maximum committed position across every follower that
// can still acknowledge, refusing the whole proof when any is unavailable.
func (e AllSurvivors) Required(ctx context.Context, group string, epoch uint64) (uint64, error) {
	if len(e.Followers) == 0 {
		return 0, fmt.Errorf("commit evidence unavailable")
	}
	var required uint64
	for id, source := range e.Followers {
		if source == nil {
			return 0, fmt.Errorf("missing source")
		}
		s, err := source(ctx)
		if err != nil {
			return 0, err
		}
		if !s.Available || s.ID != id || s.Group != group || s.Epoch != epoch || s.Role != Follower {
			return 0, fmt.Errorf("incomplete survivor evidence")
		}
		if s.Committed > required {
			required = s.Committed
		}
	}
	return required, nil
}

// DurableAuthority persists monotonically increasing epochs per group in a
// StateStore that survives restarts.
type DurableAuthority struct {
	mu    sync.Mutex
	Store StateStore
}

// Acquire issues the next epoch for the group when previous is still current,
// persisting the new state before returning.
func (a *DurableAuthority) Acquire(ctx context.Context, group string, previous uint64) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if a.Store == nil || !a.Store.Persistent() {
		return 0, fmt.Errorf("durable authority needs persistent engine")
	}

	b, err := a.Store.Load()
	if err != nil {
		return 0, err
	}
	state := authorityState{Version: 1, Epochs: map[string]uint64{}}
	if b != nil {
		if err = json.Unmarshal(b, &state); err != nil {
			return 0, err
		}
		if state.Version != 1 || state.Epochs == nil {
			return 0, fmt.Errorf("incompatible authority state")
		}
	}
	if state.Epochs[group] > previous {
		return 0, fmt.Errorf("stale epoch")
	}
	next := previous + 1
	if next == 0 {
		return 0, fmt.Errorf("epoch overflow")
	}
	state.Epochs[group] = next
	b, err = json.Marshal(state)
	if err != nil {
		return 0, err
	}
	if err = a.Store.Save(b); err != nil {
		return 0, err
	}

	return next, nil
}

// Heartbeat is a FailureDetector built from a probe with bounded retries.
type Heartbeat struct {
	Probe             func(context.Context, string) error // per-node liveness probe
	Attempts          int                                 // required consecutive failures
	Interval, Timeout time.Duration                       // retry interval and per-attempt timeout
}

// Failed reports true only after the probe fails Attempts times in a row. A
// single success clears the failure verdict.
func (h Heartbeat) Failed(ctx context.Context, id string) (bool, error) {
	if h.Probe == nil || h.Attempts < 1 || h.Timeout <= 0 {
		return false, fmt.Errorf("probe, attempts and timeout required")
	}
	for i := 0; i < h.Attempts; i++ {
		attempt, cancel := context.WithTimeout(ctx, h.Timeout)
		err := h.Probe(attempt, id)
		cancel()
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err == nil {
			return false, nil
		}
		if i+1 < h.Attempts {
			timer := time.NewTimer(h.Interval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return false, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return true, nil
}

// authorityState is the persisted form of DurableAuthority.
type authorityState struct {
	Version int
	Epochs  map[string]uint64
}
