package rivulet

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"
)

// MemberState is the lifecycle state of a registered member.
type MemberState string

// Membership lifecycle states.
const (
	Ready    MemberState = "ready"    // serving traffic
	Suspect  MemberState = "suspect"  // missed heartbeats; observation only
	Draining MemberState = "draining" // stopped taking new work; heartbeats keep it draining
	Left     MemberState = "left"     // departed; rejoin requires a new session
)

// Member is one registered incarnation of a node in the registry.
type Member struct {
	ID, Address, Session string // node ID, contact address, process incarnation
	Generation           uint64 // incarnation counter, bumped on each new session
	Labels               map[string]string
	State                MemberState
	LastSeen             time.Time
}

// Registration is the request to register a member incarnation.
type Registration struct {
	ID, Address, Session string
	Labels               map[string]string
}

// MembershipOptions configures the registry.
type MembershipOptions struct {
	Store            StateStore       // persisted registry image
	HeartbeatTimeout time.Duration    // readiness expires after this window; 0 disables expiry
	Now              func() time.Time // injectable clock, defaults to time.Now
}

// membershipImage is the persisted form of the registry.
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

// NewMembership opens the registry from its StateStore, rejecting
// incompatible persisted state and negative timeouts.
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

// cloneMember deep-copies a member's labels.
func cloneMember(n Member) Member {
	labels := map[string]string{}
	for k, v := range n.Labels {
		labels[k] = v
	}
	n.Labels = labels
	return n
}

// save persists the next image and installs it; a save error poisons the
// registry because the persistence outcome is unknown.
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

// copy clones the current image for an in-place transition.
func (m *Membership) copy() membershipImage {
	next := membershipImage{Version: 1, Members: map[string]Member{}}
	for id, n := range m.image.Members {
		next.Members[id] = cloneMember(n)
	}
	return next
}

// check validates the context and the persisted-error latch.
func (m *Membership) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.failed
}

// Session identifies a process incarnation. Retry Register with the same
// session; start a replacement process with a new session to fence old heartbeats.
// Register is idempotent for the same session and address, rejects departed
// sessions, and assigns the next generation to new sessions.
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

// Heartbeat refreshes the incarnation's liveness. It rejects stale or unknown
// incarnations and never clears the draining state.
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

// transition persists a lifecycle state change for the current generation.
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

// Drain moves a member of the current generation into Draining.
func (m *Membership) Drain(ctx context.Context, id string, generation uint64) error {
	return m.transition(ctx, id, generation, Draining)
}

// Leave moves a member of the current generation into Left.
func (m *Membership) Leave(ctx context.Context, id string, generation uint64) error {
	return m.transition(ctx, id, generation, Left)
}

// Expire marks missed heartbeats Suspect. That observation grants no authority
// to promote another primary or resume the member's work elsewhere.
// It returns the members that transitioned to Suspect.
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

// List returns all members sorted by ID.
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
