// Package cluster changes group ownership only through explicit fencing and an
// externally supplied committed-prefix requirement. It never elects by timeout.
package cluster

import (
	"context"
	"fmt"
	"sync"
)

type Candidate struct {
	ID        string
	Committed uint64
	Priority  int
	Healthy   bool
}
type PromotionPolicy interface {
	Select([]Candidate, uint64) (Candidate, error)
}
type CommittedPrefix struct{}

func (CommittedPrefix) Select(candidates []Candidate, required uint64) (Candidate, error) {
	var best Candidate
	ok := false
	for _, c := range candidates {
		if c.Healthy && c.Committed >= required && (!ok || c.Committed > best.Committed) {
			best = c
			ok = true
		}
	}
	if !ok {
		return best, fmt.Errorf("no candidate proves required committed prefix")
	}
	return best, nil
}

type Priority struct{}

func (Priority) Select(candidates []Candidate, required uint64) (Candidate, error) {
	var best Candidate
	ok := false
	for _, c := range candidates {
		if c.Healthy && c.Committed >= required && (!ok || c.Priority < best.Priority) {
			best = c
			ok = true
		}
	}
	if !ok {
		return best, fmt.Errorf("no eligible candidate")
	}
	return best, nil
}

type Fencer interface {
	Fence(context.Context, string, uint64) error
}
type FenceFunc func(context.Context, string, uint64) error

func (f FenceFunc) Fence(c context.Context, id string, e uint64) error { return f(c, id, e) }

// Authority is a single-writer ownership service, not a majority election. Its
// implementation must persist monotonically increasing epochs. In-memory is a
// development implementation; callers may supply a durable external authority.
type Authority interface {
	Acquire(context.Context, string, uint64) (uint64, error)
}
type MemoryAuthority struct {
	mu     sync.Mutex
	epochs map[string]uint64
}

func (a *MemoryAuthority) Acquire(ctx context.Context, group string, previous uint64) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if a.epochs == nil {
		a.epochs = map[string]uint64{}
	}
	if a.epochs[group] > previous {
		return 0, fmt.Errorf("stale transition")
	}
	if group == "" || previous == ^uint64(0) {
		return 0, fmt.Errorf("invalid group or exhausted epoch")
	}
	a.epochs[group] = previous + 1
	return previous + 1, nil
}

type Target interface {
	Status() Status
	ChangeRole(uint64, Role, uint64) error
}
type Switch struct {
	Group, OldPrimary     string
	Epoch, RequiredCommit uint64
	Candidates            []Candidate
	Targets               map[string]Target
}
type FailoverController interface {
	Switch(context.Context, Switch) (string, error)
}
type ManualFenced struct {
	Fencer    Fencer
	Authority Authority
	Promotion PromotionPolicy
	Evidence  CommitEvidence
}

func (c ManualFenced) Switch(ctx context.Context, s Switch) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.Group == "" || s.OldPrimary == "" || s.Epoch == 0 || len(s.Candidates) == 0 {
		return "", fmt.Errorf("group, old primary, epoch and candidates required")
	}
	if c.Fencer == nil || c.Authority == nil || c.Promotion == nil || c.Evidence == nil {
		return "", fmt.Errorf("fencer, authority, evidence and promotion policy required")
	}
	if err := c.Fencer.Fence(ctx, s.OldPrimary, s.Epoch); err != nil {
		return "", err
	}
	proven, err := c.Evidence.Required(ctx, s.Group, s.Epoch)
	if err != nil {
		return "", err
	}
	if proven > s.RequiredCommit {
		s.RequiredCommit = proven
	}
	candidate, err := c.Promotion.Select(s.Candidates, s.RequiredCommit)
	if err != nil {
		return "", err
	}
	target := s.Targets[candidate.ID]
	if target == nil || candidate.ID == s.OldPrimary {
		return "", fmt.Errorf("invalid promotion target")
	}
	actual := target.Status()
	if !actual.Available || actual.ID != candidate.ID || actual.Group != s.Group || actual.Role != Follower || actual.Epoch != s.Epoch || actual.Committed < s.RequiredCommit {
		return "", fmt.Errorf("candidate state changed")
	}
	epoch, err := c.Authority.Acquire(ctx, s.Group, s.Epoch)
	if err != nil {
		return "", err
	}
	for id, other := range s.Targets {
		if id == s.OldPrimary || id == candidate.ID {
			continue
		}
		status := other.Status()
		if !status.Available {
			continue
		}
		if status.ID != id || status.Group != s.Group || status.Epoch != s.Epoch || status.Role != Follower {
			return "", fmt.Errorf("replica topology changed")
		}
		if err = other.ChangeRole(epoch, Follower, 0); err != nil {
			return "", err
		}
	}
	if err = target.ChangeRole(epoch, Primary, s.RequiredCommit); err != nil {
		return "", err
	}
	return candidate.ID, nil
}

type Planned struct {
	ManualFenced
	Drain   func(context.Context, string) error
	CatchUp func(context.Context, Switch) (Switch, error)
}

func (c Planned) Switch(ctx context.Context, s Switch) (string, error) {
	if c.Drain == nil || c.CatchUp == nil {
		return "", fmt.Errorf("drain and catchup required")
	}
	if err := c.Drain(ctx, s.OldPrimary); err != nil {
		return "", err
	}
	updated, err := c.CatchUp(ctx, s)
	if err != nil {
		return "", err
	}
	return c.ManualFenced.Switch(ctx, updated)
}

type FailureDetector interface {
	Failed(context.Context, string) (bool, error)
}
type AutomaticFenced struct {
	ManualFenced
	Detector FailureDetector
}

func (c AutomaticFenced) Switch(ctx context.Context, s Switch) (string, error) {
	if c.Detector == nil {
		return "", fmt.Errorf("failure detector required")
	}
	failed, err := c.Detector.Failed(ctx, s.OldPrimary)
	if err != nil {
		return "", err
	}
	if !failed {
		return "", fmt.Errorf("primary not declared failed")
	}
	return c.ManualFenced.Switch(ctx, s)
}
