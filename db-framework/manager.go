package framework

import (
	"context"
	"dbplan/cluster"
	"fmt"
)

// ManagerOptions is application-owned configuration; no configuration file is read.
type ManagerOptions struct {
	Store     cluster.TopologyStore
	Ownership cluster.ManagementOwnership
	Transport Transport
	Fencer    cluster.Fencer
	Promotion cluster.PromotionPolicy
	Evidence  cluster.CommitEvidence
	Rejoin    cluster.RejoinBackend
	Start     func(context.Context, string) error // optional idempotent platform startup; maintenance enabled by application
}
type Manager struct{ options ManagerOptions }

func NewManager(o ManagerOptions) (*Manager, error) {
	if o.Store == nil || o.Ownership == nil || o.Transport == nil {
		return nil, fmt.Errorf("topology store, ownership and transport required")
	}
	return &Manager{options: o}, nil
}
func (m *Manager) targets(ctx context.Context, group string, start bool) (cluster.GroupInfo, map[string]cluster.Target, error) {
	t, err := snapshotTopology(ctx, m.options.Store)
	if err != nil {
		return cluster.GroupInfo{}, nil, err
	}
	g, ok := t.Groups[group]
	if !ok {
		return g, nil, fmt.Errorf("unknown group")
	}
	targets := map[string]cluster.Target{}
	for _, id := range append([]string{g.Primary}, g.Followers...) {
		if g.Recovering[id] != 0 {
			continue
		}
		n := RemoteTarget{Replica: m.options.Transport.Replica(Endpoint{ID: id, URL: t.Nodes[id].Endpoint}, group)}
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
func (m *Manager) controller() cluster.ManagedFailover {
	o := m.options
	return cluster.ManagedFailover{Store: o.Store, Fencer: o.Fencer, Promotion: o.Promotion, Evidence: o.Evidence}
}

// Switch requires the observed epoch; repeating it resumes the original switch.
func (m *Manager) Switch(ctx context.Context, group string, expectedEpoch, required uint64) (string, error) {
	release, err := m.options.Ownership.Acquire(ctx)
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
	var candidates []cluster.Candidate
	for _, id := range g.Followers {
		if n := targets[id]; n != nil {
			s := n.Status()
			candidates = append(candidates, cluster.Candidate{ID: id, Committed: s.Committed, Healthy: s.Available})
		}
	}
	return m.controller().Switch(ctx, cluster.Switch{Group: group, OldPrimary: g.Primary, Epoch: g.Epoch, RequiredCommit: required, Candidates: candidates, Targets: targets})
}
func (m *Manager) ResumeSwitch(ctx context.Context, group string) (string, error) {
	release, err := m.options.Ownership.Acquire(ctx)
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
func (m *Manager) Rejoin(ctx context.Context, id, group, node string) (cluster.RejoinOperation, error) {
	release, err := m.options.Ownership.Acquire(ctx)
	if err != nil {
		return cluster.RejoinOperation{}, err
	}
	defer release()
	c := cluster.RejoinController{Store: m.options.Store, Fencer: m.options.Fencer, Backend: m.options.Rejoin}
	return c.Begin(ctx, id, group, node)
}
