package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

type MemberState string

const (
	Ready    MemberState = "ready"
	Suspect  MemberState = "suspect"
	Draining MemberState = "draining"
	Left     MemberState = "left"
)

type Member struct {
	ID, Address, Session string
	Generation           uint64
	Labels               map[string]string
	State                MemberState
	LastSeen             time.Time
}
type Registration struct {
	ID, Address, Session string
	Labels               map[string]string
}
type MembershipOptions struct {
	Store            StateStore
	HeartbeatTimeout time.Duration
	Now              func() time.Time
}
type membershipImage struct {
	Version int
	Members map[string]Member
}

// Membership is a single-writer registry with persisted incarnations. It may be
// hosted in an application control service. It does not elect or fence leaders.
type Membership struct {
	mu      sync.Mutex
	options MembershipOptions
	image   membershipImage
	failed  error
}

func NewMembership(o MembershipOptions) (*Membership, error) {
	if o.Store == nil {
		return nil, fmt.Errorf("membership store required")
	}
	if o.HeartbeatTimeout < 0 {
		return nil, fmt.Errorf("negative heartbeat timeout")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	m := &Membership{options: o, image: membershipImage{Version: 1, Members: map[string]Member{}}}
	b, err := o.Store.Load()
	if err != nil {
		return nil, err
	}
	if b != nil {
		if err = json.Unmarshal(b, &m.image); err != nil {
			return nil, err
		}
		if m.image.Version != 1 || m.image.Members == nil {
			return nil, fmt.Errorf("incompatible membership state")
		}
	}
	return m, nil
}
func cloneMember(n Member) Member {
	labels := map[string]string{}
	for k, v := range n.Labels {
		labels[k] = v
	}
	n.Labels = labels
	return n
}
func (m *Membership) save(next membershipImage) error {
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err = m.options.Store.Save(b); err != nil {
		m.failed = fmt.Errorf("membership persistence outcome unknown; reopen: %w", err)
		return m.failed
	}
	m.image = next
	return nil
}
func (m *Membership) copy() membershipImage {
	next := membershipImage{Version: 1, Members: map[string]Member{}}
	for id, n := range m.image.Members {
		next.Members[id] = cloneMember(n)
	}
	return next
}
func (m *Membership) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.failed
}

// Session identifies a process incarnation. Retry Register with the same
// session; start a replacement process with a new session to fence old heartbeats.
func (m *Membership) Register(ctx context.Context, r Registration) (Member, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(ctx); err != nil {
		return Member{}, err
	}
	if r.ID == "" || r.Address == "" || r.Session == "" {
		return Member{}, fmt.Errorf("id, address and session required")
	}
	old := m.image.Members[r.ID]
	if old.Session == r.Session {
		if old.State == Left {
			return Member{}, fmt.Errorf("departed session cannot rejoin")
		}
		if old.Address != r.Address {
			return Member{}, fmt.Errorf("session address changed")
		}
		return cloneMember(old), nil
	}
	generation := old.Generation + 1
	if generation == 0 {
		return Member{}, fmt.Errorf("generation overflow")
	}
	n := cloneMember(Member{ID: r.ID, Address: r.Address, Session: r.Session, Generation: generation, Labels: r.Labels, State: Ready, LastSeen: m.options.Now()})
	next := m.copy()
	next.Members[r.ID] = n
	if err := m.save(next); err != nil {
		return Member{}, err
	}
	return cloneMember(n), nil
}
func (m *Membership) Heartbeat(ctx context.Context, id, session string, generation uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(ctx); err != nil {
		return err
	}
	n, ok := m.image.Members[id]
	if !ok || n.Session != session || n.Generation != generation || n.State == Left {
		return fmt.Errorf("stale or unknown member incarnation")
	}
	n.LastSeen = m.options.Now()
	if n.State != Draining {
		n.State = Ready
	}
	next := m.copy()
	next.Members[id] = n
	return m.save(next)
}
func (m *Membership) transition(ctx context.Context, id string, generation uint64, state MemberState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(ctx); err != nil {
		return err
	}
	n, ok := m.image.Members[id]
	if !ok || n.Generation != generation {
		return fmt.Errorf("stale or unknown member")
	}
	if n.State == Left && state != Left {
		return fmt.Errorf("departed member needs new session")
	}
	n.State = state
	next := m.copy()
	next.Members[id] = n
	return m.save(next)
}
func (m *Membership) Drain(ctx context.Context, id string, generation uint64) error {
	return m.transition(ctx, id, generation, Draining)
}
func (m *Membership) Leave(ctx context.Context, id string, generation uint64) error {
	return m.transition(ctx, id, generation, Left)
}

// Expire marks missed heartbeats Suspect. That observation grants no authority
// to promote another primary or resume the member's work elsewhere.
func (m *Membership) Expire(ctx context.Context) ([]Member, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(ctx); err != nil {
		return nil, err
	}
	if m.options.HeartbeatTimeout == 0 {
		return nil, nil
	}
	next := m.copy()
	var changed []Member
	now := m.options.Now()
	for id, n := range next.Members {
		if n.State == Ready && now.Sub(n.LastSeen) >= m.options.HeartbeatTimeout {
			n.State = Suspect
			next.Members[id] = n
			changed = append(changed, cloneMember(n))
		}
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i].ID < changed[j].ID })
	if len(changed) > 0 {
		if err := m.save(next); err != nil {
			return nil, err
		}
	}
	return changed, nil
}
func (m *Membership) List(ctx context.Context) ([]Member, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.check(ctx); err != nil {
		return nil, err
	}
	var nodes []Member
	for _, n := range m.image.Members {
		nodes = append(nodes, cloneMember(n))
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	return nodes, nil
}
