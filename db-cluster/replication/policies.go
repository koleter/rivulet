package replication

import (
	"context"
	"fmt"
	"time"
)

// AckPolicy counts FOLLOWERS only, from a frozen membership. Missing peers do
// not reduce All's requirement. Policy evaluation never elects a primary.
type AckPolicy interface {
	Validate([]string) error
	Satisfied([]string, map[string]Receipt, Condition, uint64) bool
	Name() string
}
type Count int

func (n Count) Name() string { return fmt.Sprintf("count:%d", n) }
func (n Count) Validate(ids []string) error {
	if n < 0 || int(n) > len(ids) {
		return fmt.Errorf("invalid follower ACK count %d", n)
	}
	return nil
}
func (n Count) Satisfied(ids []string, acks map[string]Receipt, c Condition, lsn uint64) bool {
	count := 0
	for _, id := range ids {
		if c.Met(acks[id], lsn) {
			count++
		}
	}
	return count >= int(n)
}

type All struct{}

func (All) Name() string            { return "all" }
func (All) Validate([]string) error { return nil }
func (All) Satisfied(ids []string, a map[string]Receipt, c Condition, l uint64) bool {
	return Count(len(ids)).Satisfied(ids, a, c, l)
}

// Priority waits for the first N configured candidates. Promotion/replacement
// of candidates is an explicit membership change, never inferred from timeout.
type Priority struct {
	Candidates []string
	Required   int
}

func (p Priority) Name() string { return "priority" }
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
func (p Priority) Satisfied(_ []string, a map[string]Receipt, c Condition, l uint64) bool {
	ids := p.Candidates[:p.Required]
	return Count(p.Required).Satisfied(ids, a, c, l)
}

type Receipt struct {
	Streaming                             bool `json:",omitempty"`
	ID                                    string
	Group                                 string
	Epoch, Base                           uint64
	LastDigest                            string
	Received, Durable, Applied, Committed uint64
}
type Condition interface {
	Met(Receipt, uint64) bool
	Name() string
	NeedsDisk() bool
}
type Received struct{}

func (Received) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Received >= l }
func (Received) Name() string                 { return "received" }
func (Received) NeedsDisk() bool              { return false }

type Durable struct{}

func (Durable) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Durable >= l && a.Committed >= l }
func (Durable) Name() string                 { return "durable" }
func (Durable) NeedsDisk() bool              { return true }

type Applied struct{}

func (Applied) Met(a Receipt, l uint64) bool { return a.ID != "" && a.Applied >= l }
func (Applied) Name() string                 { return "applied" }
func (Applied) NeedsDisk() bool              { return false }

type TimeoutAction int

const (
	ReturnUnknownAction TimeoutAction = iota
	RetryAction
	FallbackAction
)

type TimeoutPolicy interface {
	Action() TimeoutAction
	Fallback() AckPolicy
}
type ReturnUnknown struct{}

func (ReturnUnknown) Action() TimeoutAction { return ReturnUnknownAction }
func (ReturnUnknown) Fallback() AckPolicy   { return nil }

type Wait struct{}

func (Wait) Action() TimeoutAction { return RetryAction }
func (Wait) Fallback() AckPolicy   { return nil }

// Degrade is opt-in and its result is explicitly marked Degraded.
type Degrade struct{ To AckPolicy }

func (Degrade) Action() TimeoutAction { return FallbackAction }
func (d Degrade) Fallback() AckPolicy { return d.To }

type Topology interface {
	Links(primary string, followers []string) (map[string][]string, error)
}
type Direct struct{}

func (Direct) Links(p string, f []string) (map[string][]string, error) {
	return map[string][]string{p: append([]string(nil), f...)}, nil
}

type Cascading struct{}

func (Cascading) Links(p string, f []string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, id := range f {
		out[p] = []string{id}
		p = id
	}
	return out, nil
}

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
