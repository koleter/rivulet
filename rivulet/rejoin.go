package rivulet

import (
	"context"
	"fmt"
)

// Backend owns application-specific process startup and data transfer. Every
// method must be idempotent for the same plan and honor context cancellation.
type RejoinBackend interface {
	Quarantine(context.Context, RejoinPlan) error
	Synchronize(context.Context, RejoinPlan) (RejoinEvidence, error)
	Activate(context.Context, RejoinPlan, RejoinEvidence) error
}

// RejoinController runs a member of the Recovering map through isolation,
// recovery startup, synchronization and authorized activation. Each stage is
// persisted before the next runs, so the operation survives crashes.
type RejoinController struct {
	Store   TopologyStore
	Fencer  Fencer
	Backend RejoinBackend
}

// Begin registers a new rejoin operation for a recovering member (or resumes
// the existing one) and starts executing it. Rejoin never changes the member
// set, the primary, or the group's ACK requirements.
func (c RejoinController) Begin(ctx context.Context, id, group, node string) (RejoinOperation, error) {
	if c.Store == nil || c.Fencer == nil || c.Backend == nil || id == "" {
		return RejoinOperation{}, fmt.Errorf("store and operation ID required")
	}
	t, err := c.Store.Snapshot(ctx)
	if err != nil {
		return RejoinOperation{}, err
	}
	if op, ok := t.Rejoins[id]; ok {
		if op.Plan.Group != group || op.Plan.Node != node {
			return op, fmt.Errorf("operation ID reused")
		}
		return c.Resume(ctx, id)
	}
	g, ok := t.Groups[group]
	old := g.Recovering[node]
	if !ok || g.Switch != nil || old == 0 {
		return RejoinOperation{}, fmt.Errorf("member is not eligible for rejoin")
	}
	for _, op := range t.Rejoins {
		if op.Plan.Group == group && op.Plan.Node == node && op.Stage != RejoinDone {
			return op, fmt.Errorf("member already has an unfinished rejoin")
		}
	}
	op := RejoinOperation{Plan: RejoinPlan{ID: id, Group: group, Node: node, Source: g.Primary, Epoch: g.Epoch, OldEpoch: old, RequireDurable: g.RequireDurable}, Stage: RejoinPlanned}
	if t.Rejoins == nil {
		t.Rejoins = map[string]RejoinOperation{}
	}
	t.Rejoins[id] = op
	t.Revision++
	if err = c.Store.CompareAndSwap(ctx, t.Revision-1, t); err != nil {
		return op, err
	}
	return c.Resume(ctx, id)
}

// Resume advances the persisted rejoin operation through its stages:
// fence at the old epoch, quarantine, synchronize, then durable authorization
// BEFORE the follower is exposed as active again.
func (c RejoinController) Resume(ctx context.Context, id string) (RejoinOperation, error) {
	if c.Store == nil || c.Fencer == nil || c.Backend == nil {
		return RejoinOperation{}, fmt.Errorf("store, real fencer and rejoin backend required")
	}
	for {
		if err := ctx.Err(); err != nil {
			return RejoinOperation{}, err
		}
		t, err := c.Store.Snapshot(ctx)
		if err != nil {
			return RejoinOperation{}, err
		}
		op, ok := t.Rejoins[id]
		if !ok {
			return op, fmt.Errorf("rejoin operation missing")
		}
		if op.Stage == RejoinDone {
			return op, nil
		}
		g := t.Groups[op.Plan.Group]
		if g.Switch != nil || g.Primary != op.Plan.Source || g.Epoch != op.Plan.Epoch || g.Recovering[op.Plan.Node] != op.Plan.OldEpoch {
			return op, fmt.Errorf("rejoin topology changed")
		}
		switch op.Stage {
		case RejoinPlanned:
			err = c.Fencer.Fence(ctx, op.Plan.Node, op.Plan.OldEpoch)
			op.Stage = RejoinFenced
		case RejoinFenced:
			err = c.Backend.Quarantine(ctx, op.Plan)
			op.Stage = RejoinQuarantined
		case RejoinQuarantined:
			op.Evidence, err = c.Backend.Synchronize(ctx, op.Plan)
			if err == nil && op.Plan.RequireDurable && !op.Evidence.Persistent {
				err = fmt.Errorf("rejoin does not satisfy durable replication")
			}
			op.Stage = RejoinSynced
		case RejoinSynced:
			op.Stage = RejoinActivating // durable authorization BEFORE exposing the follower
		case RejoinActivating:
			err = c.Backend.Activate(ctx, op.Plan, op.Evidence)
			op.Stage = RejoinDone
			if err == nil {
				delete(g.Recovering, op.Plan.Node)
				t.Groups[g.ID] = g
			}
		default:
			return op, fmt.Errorf("invalid rejoin stage")
		}
		if err != nil {
			return t.Rejoins[id], err
		}
		t.Rejoins[id] = op
		t.Revision++
		if err = c.Store.CompareAndSwap(ctx, t.Revision-1, t); err != nil {
			return op, err
		}
	}
}

// ManagedFailover persists a resumable intent before changing any survivor's
// epoch. A completed topology publication marks the fenced old primary recovering.
type ManagedFailover struct {
	Store     TopologyStore
	Fencer    Fencer
	Promotion PromotionPolicy
	Evidence  CommitEvidence
}

// Switch performs a durable, resumable failover: fence the old primary, prove
// the committed prefix, select the candidate, then atomically reserve the new
// epoch and switch intent in the topology before changing any survivor's role.
// It resumes an in-flight intent instead of failing when one already exists.
func (c ManagedFailover) Switch(ctx context.Context, s Switch) (string, error) {
	if c.Store == nil || c.Fencer == nil || c.Promotion == nil || c.Evidence == nil {
		return "", fmt.Errorf("complete managed failover dependencies required")
	}
	t, err := c.Store.Snapshot(ctx)
	if err != nil {
		return "", err
	}
	g, ok := t.Groups[s.Group]
	if !ok {
		return "", fmt.Errorf("unknown group")
	}
	if g.Switch != nil {
		return c.Resume(ctx, s.Group, s.Targets)
	}
	if g.Primary != s.OldPrimary || g.Epoch != s.Epoch {
		if s.Epoch != ^uint64(0) && g.Epoch == s.Epoch+1 && g.Primary != s.OldPrimary && g.Recovering[s.OldPrimary] == s.Epoch {
			if g.LastSwitch != nil {
				return c.Resume(ctx, s.Group, s.Targets)
			}
			return g.Primary, nil
		}
		return "", fmt.Errorf("stale failover topology")
	}
	if err = c.Fencer.Fence(ctx, s.OldPrimary, s.Epoch); err != nil {
		return "", err
	}
	required, err := c.Evidence.Required(ctx, s.Group, s.Epoch)
	if err != nil {
		return "", err
	}
	if s.RequiredCommit > required {
		required = s.RequiredCommit
	}
	chosen, err := c.Promotion.Select(s.Candidates, required)
	if err != nil {
		return "", err
	}
	member := false
	for _, id := range g.Followers {
		if id == chosen.ID {
			member = true
		}
	}
	if !member || g.Recovering[chosen.ID] != 0 {
		return "", fmt.Errorf("candidate is not an active follower")
	}
	target := s.Targets[chosen.ID]
	if target == nil || chosen.ID == s.OldPrimary {
		return "", fmt.Errorf("invalid candidate")
	}
	actual := target.Status()
	if !actual.Available || actual.ID != chosen.ID || actual.Group != s.Group || actual.Epoch != s.Epoch || actual.Role != Follower || actual.Committed < required || (g.RequireDurable && !actual.Persistent) {
		return "", fmt.Errorf("candidate changed")
	}
	epoch := g.Epoch + 1
	if epoch == 0 {
		return "", fmt.Errorf("epoch exhausted")
	}
	var followers []string
	for _, id := range append([]string{g.Primary}, g.Followers...) {
		if id != chosen.ID {
			followers = append(followers, id)
		}
	}
	g.Primary = chosen.ID
	g.Followers = followers
	g.Epoch = epoch
	if g.Recovering == nil {
		g.Recovering = map[string]uint64{}
	}
	g.Recovering[s.OldPrimary] = s.Epoch
	g.LastSwitch = nil
	g.Switch = &SwitchIntent{OldPrimary: s.OldPrimary, NewPrimary: chosen.ID, PreviousEpoch: s.Epoch, RequiredCommit: required}
	t.Groups[g.ID] = g
	t.Revision++
	if err = c.Store.CompareAndSwap(ctx, t.Revision-1, t); err != nil {
		return "", err
	}
	return c.Resume(ctx, s.Group, s.Targets)
}

// Resume finishes a persisted switch intent: it drives every surviving member
// to the reserved epoch and role, publishes the receipt, and then releases
// maintenance state through the optional SwitchRecoveryTarget adapters.
func (c ManagedFailover) Resume(ctx context.Context, group string, targets map[string]Target) (string, error) {
	if c.Store == nil {
		return "", fmt.Errorf("topology store required")
	}
	t, err := c.Store.Snapshot(ctx)
	if err != nil {
		return "", err
	}
	g, ok := t.Groups[group]
	if !ok {
		return "", fmt.Errorf("no pending switch")
	}
	if g.Switch == nil {
		if g.LastSwitch != nil {
			return g.Primary, releaseSwitch(ctx, g, targets)
		}
		return g.Primary, nil
	}
	p := g.Switch
	for _, id := range append(append([]string(nil), g.Followers...), g.Primary) {
		if err = ctx.Err(); err != nil {
			return "", err
		}
		if g.Recovering[id] != 0 {
			continue
		}
		n := targets[id]
		if n == nil {
			return "", fmt.Errorf("missing switch target %s", id)
		}
		s := n.Status()
		role := Follower
		required := uint64(0)
		if id == g.Primary {
			role = Primary
			required = p.RequiredCommit
		}
		actualRole := s.Role
		if s.Role == Maintenance {
			ticket, e := g.Ticket(id)
			if e != nil || !s.ControlReady || s.SwitchID != ticket.ID() {
				return "", fmt.Errorf("maintenance ticket mismatch")
			}
			actualRole = s.ControlRole
		}
		if (!s.Available && s.Role != Maintenance) || s.ID != id || s.Group != group || s.Committed < required || (g.RequireDurable && !s.Persistent) {
			return "", fmt.Errorf("target unavailable or insufficient commit evidence")
		}
		if s.Epoch == g.Epoch && actualRole == role {
			continue
		}
		if s.Epoch != p.PreviousEpoch || actualRole != Follower {
			return "", fmt.Errorf("unexpected role or epoch")
		}
		if err = n.ChangeRole(g.Epoch, role, required); err != nil {
			return "", err
		}
	}
	g.LastSwitch = g.Switch
	g.Switch = nil
	t.Groups[group] = g
	t.Revision++
	if err = c.Store.CompareAndSwap(ctx, t.Revision-1, t); err != nil {
		return "", err
	}
	return g.Primary, releaseSwitch(ctx, g, targets)
}
