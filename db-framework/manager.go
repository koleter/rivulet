package framework

import (
	"context"
	"fmt"
	"github.com/koleter/rivulet"
	"time"
)

// ManagerOptions is application-owned configuration; no configuration file is read.
type ManagerOptions struct {
	ControlTimeout time.Duration // administration status/role calls; zero uses 3s
	Store          rivulet.TopologyStore
	Ownership      rivulet.ManagementOwnership
	Transport      Transport
	Fencer         rivulet.Fencer
	Promotion      rivulet.PromotionPolicy
	Evidence       rivulet.CommitEvidence
	Rejoin         rivulet.RejoinBackend
	Start          func(context.Context, string) error // optional idempotent platform startup; maintenance enabled by application
	Placement      rivulet.PlacementBackend
	NodeHealth     func(context.Context, string) error
}
type Manager struct{ options ManagerOptions }

func NewManager(o ManagerOptions) (*Manager, error) {
	if o.Store == nil || o.Ownership == nil || (o.Transport == nil && o.Placement == nil) {
		return nil, fmt.Errorf("topology store, ownership and transport required")
	}
	return &Manager{options: o}, nil
}
func (m *Manager) Place(ctx context.Context, p rivulet.PlacementPlan) (rivulet.PlacementOperation, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return rivulet.PlacementOperation{}, err
	}
	defer release()
	return (rivulet.PlacementController{Store: m.options.Store, Backend: m.options.Placement}).Begin(ctx, rivulet.NormalizePlacement(p))
}
func (m *Manager) ResumePlacement(ctx context.Context, id string) (rivulet.PlacementOperation, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return rivulet.PlacementOperation{}, err
	}
	defer release()
	return (rivulet.PlacementController{Store: m.options.Store, Backend: m.options.Placement}).Resume(ctx, id)
}
func (m *Manager) Balance(ctx context.Context, o rivulet.BalanceOptions) ([]rivulet.PlacementOperation, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return nil, err
	}
	defer release()
	controller := rivulet.PlacementController{Store: m.options.Store, Backend: m.options.Placement}
	topology, err := m.options.Store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	for id, op := range topology.Placements {
		if op.Stage != rivulet.PlacementDone {
			if _, err = controller.Resume(ctx, id); err != nil {
				return nil, err
			}
		}
	}
	topology, err = m.options.Store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	if m.options.NodeHealth != nil {
		eligible := map[string]bool{}
		for id := range topology.Nodes {
			if o.Eligible != nil && !o.Eligible[id] {
				continue
			}
			probe, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := m.options.NodeHealth(probe, id)
			cancel()
			eligible[id] = err == nil
		}
		o.Eligible = eligible
	}
	plans, err := rivulet.PlanBalance(topology, o)
	if err != nil {
		return nil, err
	}
	var out []rivulet.PlacementOperation
	for _, plan := range plans {
		op, err := controller.Begin(ctx, plan)
		out = append(out, op)
		if err != nil {
			return out, err
		}
	}
	return out, nil
}
func (m *Manager) targets(ctx context.Context, group string, start bool) (rivulet.GroupInfo, map[string]rivulet.Target, error) {
	t, err := snapshotTopology(ctx, m.options.Store)
	if err != nil {
		return rivulet.GroupInfo{}, nil, err
	}
	g, ok := t.Groups[group]
	if !ok {
		return g, nil, fmt.Errorf("unknown group")
	}
	targets := map[string]rivulet.Target{}
	for _, id := range append([]string{g.Primary}, g.Followers...) {
		if g.Recovering[id] != 0 {
			continue
		}
		n := RemoteTarget{Replica: m.options.Transport.Replica(Endpoint{ID: id, URL: t.Nodes[id].Endpoint}, group), Context: ctx, Timeout: m.options.ControlTimeout}
		if start && m.options.Start != nil {
			s := n.Status()
			if !s.Available && !s.ControlReady {
				if err = m.options.Start(ctx, id); err != nil {
					return g, nil, err
				}
			}
		}
		targets[id] = n
	}
	return g, targets, nil
}
func (m *Manager) controller() rivulet.ManagedFailover {
	o := m.options
	return rivulet.ManagedFailover{Store: o.Store, Fencer: o.Fencer, Promotion: o.Promotion, Evidence: o.Evidence}
}

// Switch requires the observed epoch; repeating it resumes the original switch.
func (m *Manager) Switch(ctx context.Context, group string, expectedEpoch, required uint64) (string, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return "", err
	}
	defer release()
	g, targets, err := m.targets(ctx, group, false)
	if err != nil {
		return "", err
	}
	if g.Switch != nil {
		if g.Switch.PreviousEpoch != expectedEpoch {
			return "", fmt.Errorf("stale expected switch epoch")
		}
		return m.controller().Resume(ctx, group, targets)
	}
	if expectedEpoch == 0 || expectedEpoch != g.Epoch {
		if g.LastSwitch != nil && g.LastSwitch.PreviousEpoch == expectedEpoch {
			return m.controller().Resume(ctx, group, targets)
		}
		return "", fmt.Errorf("stale expected switch epoch")
	}
	var candidates []rivulet.Candidate
	for _, id := range g.Followers {
		if n := targets[id]; n != nil {
			s := n.Status()
			candidates = append(candidates, rivulet.Candidate{ID: id, Committed: s.Committed, Healthy: s.Available})
		}
	}
	return m.controller().Switch(ctx, rivulet.Switch{Group: group, OldPrimary: g.Primary, Epoch: g.Epoch, RequiredCommit: required, Candidates: candidates, Targets: targets})
}
func (m *Manager) ResumeSwitch(ctx context.Context, group string) (string, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return "", err
	}
	defer release()
	_, targets, err := m.targets(ctx, group, true)
	if err != nil {
		return "", err
	}
	return m.controller().Resume(ctx, group, targets)
}
func (m *Manager) Rejoin(ctx context.Context, id, group, node string) (rivulet.RejoinOperation, error) {
	ctx, release, err := rivulet.AcquireManagement(ctx, m.options.Ownership)
	if err != nil {
		return rivulet.RejoinOperation{}, err
	}
	defer release()
	c := rivulet.RejoinController{Store: m.options.Store, Fencer: m.options.Fencer, Backend: m.options.Rejoin}
	return c.Begin(ctx, id, group, node)
}
