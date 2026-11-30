// Package rivulet changes group ownership only through explicit fencing and an
// externally supplied committed-prefix requirement. It never elects by timeout.
package rivulet

import (
	"context"
	"fmt"
	"sync"
)

// Candidate describes one follower eligible for promotion during a switch.
type Candidate struct {
	ID        string // node ID of the candidate
	Committed uint64 // committed log position the candidate can prove
	Priority  int    // lower wins under the Priority promotion policy
	Healthy   bool   // controller-level health verdict
}

// PromotionPolicy selects the promotion candidate from the survivors of a
// fenced primary, given the required committed position.
type PromotionPolicy interface {
	Select([]Candidate, uint64) (Candidate, error)
}

// CommittedPrefix promotes the healthy follower with the highest provable
// committed position.
type CommittedPrefix struct{}

// Select returns the healthy candidate with the greatest Committed value that
// still reaches the required committed prefix.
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

// Priority promotes the healthy follower with the lowest priority value that
// still proves the required committed prefix.
type Priority struct{}

// Select returns the healthy candidate with the smallest Priority value.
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

// Fencer must actually block the old primary from writing. Changing routing
// or heartbeat state is not fencing.
type Fencer interface {
	Fence(context.Context, string, uint64) error
}

// FenceFunc adapts a function to the Fencer interface.
type FenceFunc func(context.Context, string, uint64) error

// Fence calls f with the node ID and epoch to fence.
func (f FenceFunc) Fence(c context.Context, id string, e uint64) error { return f(c, id, e) }

// Authority is a single-writer ownership service, not a majority election. Its
// implementation must persist monotonically increasing epochs. In-memory is a
// development implementation; callers may supply a durable external authority.
type Authority interface {
	Acquire(context.Context, string, uint64) (uint64, error)
}

// MemoryAuthority issues monotonically increasing epochs per group in process
// memory. Use it only for development; epochs are lost on restart.
type MemoryAuthority struct {
	mu     sync.Mutex
	epochs map[string]uint64
}

// Acquire grants the next epoch for a group when previous is still current,
// rejecting stale transitions, empty groups and epoch exhaustion.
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

// Target is a controllable member of a replication group: a replication Node
// or an application service adapted via TargetFuncs.
type Target interface {
	Status() Status
	ChangeRole(uint64, Role, uint64) error
}

// Switch describes one controlled ownership change of a group.
type Switch struct {
	Group, OldPrimary     string            // group ID and the primary being replaced
	Epoch, RequiredCommit uint64            // epoch of the old primary and commit floor for promotion
	Candidates            []Candidate       // eligible survivors
	Targets               map[string]Target // controllable members by node ID
}

// FailoverController executes a Switch and returns the promoted node ID.
type FailoverController interface {
	Switch(context.Context, Switch) (string, error)
}

// ManualFenced performs an operator-initiated switch: fence, evidence,
// selection, authority and role changes, in that order.
type ManualFenced struct {
	Fencer    Fencer          // must isolate the old primary for real
	Authority Authority       // single-writer epoch issuer
	Promotion PromotionPolicy // candidate selection
	Evidence  CommitEvidence  // committed-prefix proof source
}

// Switch fences the old primary, raises the required commit floor from
// evidence, re-checks every reachable replica, acquires a fresh epoch and
// promotes the selected candidate. It fails closed on any inconsistency.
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

// Planned performs a maintenance-window switch: drain writes on the old
// primary, let the candidate catch up, then run the fenced manual switch.
type Planned struct {
	ManualFenced
	Drain   func(context.Context, string) error           // stops new writes on the old primary
	CatchUp func(context.Context, Switch) (Switch, error) // advances candidates to the frozen prefix
}

// Switch drains the old primary, catches candidates up to the frozen commit
// position, and delegates to the embedded ManualFenced controller.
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

// FailureDetector decides whether a primary has actually failed. It must
// prove real isolation, not just a routing change.
type FailureDetector interface {
	Failed(context.Context, string) (bool, error)
}

// AutomaticFenced gates the manual switch on a failure verdict for the old
// primary; the remaining safety checks are unchanged.
type AutomaticFenced struct {
	ManualFenced
	Detector FailureDetector
}

// Switch first requires the detector to declare the old primary failed, then
// runs the embedded ManualFenced switch.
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
