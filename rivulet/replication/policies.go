package replication

import (
	"context"
	"fmt"
	"github.com/koleter/rivulet"
	"time"
)

// AckPolicy counts FOLLOWERS only, from a frozen membership. Missing peers do
// not reduce All's requirement. Policy evaluation never elects a primary.
type AckPolicy interface {
	Validate([]string) error
	Satisfied([]string, map[string]Receipt, Condition, uint64) bool
	Name() string
}

// Count requires acknowledgements from at least N followers.
type Count int

// Quorum counts a strict majority of the frozen voting membership, including
// the locally persisted primary once. All running groups already enforce quorum
// commitment; this policy selects the default return confirmations.
type Quorum struct{}

func (Quorum) Name() string            { return "quorum" }
func (Quorum) Validate([]string) error { return nil }
func (Quorum) Satisfied(ids []string, a map[string]Receipt, c Condition, l uint64) bool {
	return Count((len(ids)+1)/2).Satisfied(ids, a, c, l)
}

// Fixed waits for any Required nodes from an explicit set. Zero requires all
// Nodes. It controls confirmation only; use ReplicationTargets to restrict sends.
type Fixed struct {
	Nodes    []string
	Required int
}

func (p Fixed) required() int {
	if p.Required == 0 {
		return len(p.Nodes)
	}
	return p.Required
}
func (p Fixed) Name() string { return fmt.Sprintf("fixed:%v:%d", p.Nodes, p.required()) }
func (p Fixed) Validate(ids []string) error {
	if len(p.Nodes) == 0 || p.required() < 1 || p.required() > len(p.Nodes) {
		return fmt.Errorf("invalid fixed ACK requirement")
	}
	seen := map[string]bool{}
	for _, id := range p.Nodes {
		if !rivulet.Contains(ids, id) || seen[id] {
			return fmt.Errorf("invalid fixed ACK node %q", id)
		}
		seen[id] = true
	}
	return nil
}
func (p Fixed) Satisfied(_ []string, a map[string]Receipt, c Condition, l uint64) bool {
	return Count(p.required()).Satisfied(p.Nodes, a, c, l)
}

// Name identifies the policy.
func (n Count) Name() string { return fmt.Sprintf("count:%d", n) }

// Validate checks that the count fits the membership.
func (n Count) Validate(ids []string) error {
	if n < 0 || int(n) > len(ids) {
		return fmt.Errorf("invalid follower ACK count %d", n)
	}
	return nil
}

// Satisfied reports whether at least N members meet the condition.
func (n Count) Satisfied(ids []string, acks map[string]Receipt, c Condition, lsn uint64) bool {
	count := 0
	for _, id := range ids {
		if c.Met(acks[id], lsn) {
			count++
		}
	}
	return count >= int(n)
}

// All requires acknowledgements from every configured follower.
type All struct{}

// Name identifies the policy.
func (All) Name() string { return "all" }

// Validate accepts any membership.
func (All) Validate([]string) error { return nil }

// Satisfied reports whether every member meets the condition.
func (All) Satisfied(ids []string, a map[string]Receipt, c Condition, l uint64) bool {
	return Count(len(ids)).Satisfied(ids, a, c, l)
}

// Priority waits for the first N configured candidates. Promotion/replacement
// of candidates is an explicit membership change, never inferred from timeout.
type Priority struct {
	Candidates []string
	Required   int
}

// Name identifies the policy.
func (p Priority) Name() string { return "priority" }

// Validate checks that candidates are unique members and Required fits them.
func (p Priority) Validate(ids []string) error {
	if p.Required < 1 || p.Required > len(p.Candidates) {
		return fmt.Errorf("invalid priority requirement")
	}
	members := map[string]bool{}
	for _, id := range ids {
		members[id] = true
	}
	seen := map[string]bool{}
	for _, id := range p.Candidates {
		if !members[id] || seen[id] {
			return fmt.Errorf("invalid priority candidate")
		}
		seen[id] = true
	}
	return nil
}

// Satisfied reports whether the first Required candidates meet the condition.
func (p Priority) Satisfied(_ []string, a map[string]Receipt, c Condition, l uint64) bool {
	ids := p.Candidates[:p.Required]
	return Count(p.Required).Satisfied(ids, a, c, l)
}

// Receipt is a replica's reported log positions at one replication exchange.
type Receipt struct {
	Streaming                             bool `json:",omitempty"` // receiver supports streamed checkpoints
	ID                                    string
	Group                                 string
	Epoch, Base                           uint64
	LastDigest                            string
	Received, Durable, Applied, Committed uint64
}

// Condition is a follower acknowledgement requirement tested against
// receipts.
type Condition interface {
	Met(Receipt, uint64) bool
	Name() string
	NeedsDisk() bool
}

// Received requires the entry to be received.
type Received struct{}

// Met reports whether the receipt proves receipt of LSN l.
func (Received) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Received >= l }

// Name identifies the condition.
func (Received) Name() string { return "received" }

// NeedsDisk reports that no durable engine is required.
func (Received) NeedsDisk() bool { return false }

// Durable requires the entry to be durably stored and committed on the
// follower.
type Durable struct{}

// Met reports whether the receipt proves durable storage of LSN l.
func (Durable) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Durable >= l && a.Committed >= l }

// Name identifies the condition.
func (Durable) Name() string { return "durable" }

// NeedsDisk reports that a durable engine is required.
func (Durable) NeedsDisk() bool { return true }

// Applied requires the entry to be applied on the follower's state machine.
type Applied struct{}

// Met reports whether the receipt proves application of LSN l.
func (Applied) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Applied >= l }

// Name identifies the condition.
func (Applied) Name() string { return "applied" }

// NeedsDisk reports that no durable engine is required.
func (Applied) NeedsDisk() bool { return false }

// TimeoutAction selects what to do when replication confirmation times out.
type TimeoutAction int

const (
	ReturnUnknownAction TimeoutAction = iota // fail with an in-doubt outcome
	RetryAction                              // keep retrying until satisfied or canceled
	FallbackAction                           // switch to the policy's fallback policy
)

// TimeoutPolicy governs behavior on replication timeout.
type TimeoutPolicy interface {
	Action() TimeoutAction
	Fallback() AckPolicy
}

// ReturnUnknown fails with an in-doubt result on timeout.
type ReturnUnknown struct{}

// Action returns the timeout action.
func (ReturnUnknown) Action() TimeoutAction { return ReturnUnknownAction }

// Fallback returns nil; there is no fallback.
func (ReturnUnknown) Fallback() AckPolicy { return nil }

// Wait retries indefinitely on timeout.
type Wait struct{}

// Action returns the retry action.
func (Wait) Action() TimeoutAction { return RetryAction }

// Fallback returns nil; there is no fallback.
func (Wait) Fallback() AckPolicy { return nil }

// Degrade is opt-in and its result is explicitly marked Degraded.
type Degrade struct{ To AckPolicy }

// Action returns the fallback action.
func (Degrade) Action() TimeoutAction { return FallbackAction }

// Fallback returns the degraded policy.
func (d Degrade) Fallback() AckPolicy { return d.To }

// Topology assigns each follower its direct upstream replication link.
type Topology interface {
	Links(primary string, followers []string) (map[string][]string, error)
}

// Direct links the primary to every follower.
type Direct struct{}

// Links maps the primary to all followers.
func (Direct) Links(p string, f []string) (map[string][]string, error) {
	return map[string][]string{p: append([]string(nil), f...)}, nil
}

// Cascading chains every follower in sequence, primary through the last leaf.
type Cascading struct{}

// Links chains each node to the next in the follower list.
func (Cascading) Links(p string, f []string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, id := range f {
		out[p] = []string{id}
		p = id
	}
	return out, nil
}

// pause waits briefly between retry attempts, aborting on cancellation.
func pause(ctx context.Context) error {
	timer := time.NewTimer(10 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
