package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
)

var ErrTopologyConflict = errors.New("topology revision conflict")

type NodeInfo struct{ ID, Endpoint string }
type GroupInfo struct {
	ID, Primary    string
	Epoch          uint64
	Followers      []string
	RequireDurable bool
	Recovering     map[string]uint64 // node -> fenced previous epoch; still an ACK member
	Switch         *SwitchIntent     `json:",omitempty"`
	LastSwitch     *SwitchIntent     `json:",omitempty"` // publication receipt for the current epoch
}
type SwitchIntent struct {
	OldPrimary, NewPrimary        string
	PreviousEpoch, RequiredCommit uint64
}
type RejoinStage string

const (
	RejoinPlanned     RejoinStage = "planned"
	RejoinFenced      RejoinStage = "fenced"
	RejoinQuarantined RejoinStage = "quarantined"
	RejoinSynced      RejoinStage = "synced"
	RejoinActivating  RejoinStage = "activating"
	RejoinDone        RejoinStage = "done"
)

type RejoinPlan struct {
	ID, Group, Node, Source string
	Epoch, OldEpoch         uint64
	RequireDurable          bool
}
type RejoinEvidence struct {
	Committed  uint64
	Digest     string
	Persistent bool
}
type RejoinOperation struct {
	Plan     RejoinPlan
	Stage    RejoinStage
	Evidence RejoinEvidence
}
type Topology struct {
	Format   int
	Revision uint64
	Nodes    map[string]NodeInfo
	Groups   map[string]GroupInfo
	Rejoins  map[string]RejoinOperation
}
type TopologyProvider interface {
	Snapshot(context.Context) (Topology, error)
}

// A writable provider has ONE active management owner. CAS is not distributed
// consensus and sharing a FileStore between active writers is unsupported.
type TopologyStore interface {
	TopologyProvider
	CompareAndSwap(context.Context, uint64, Topology) error
	Persistent() bool
}

func CloneTopology(t Topology) Topology {
	b, _ := json.Marshal(t)
	var copy Topology
	_ = json.Unmarshal(b, &copy)
	return copy
}
func stageNumber(s RejoinStage) int {
	switch s {
	case RejoinPlanned:
		return 1
	case RejoinFenced:
		return 2
	case RejoinQuarantined:
		return 3
	case RejoinSynced:
		return 4
	case RejoinActivating:
		return 5
	case RejoinDone:
		return 6
	}
	return 0
}
func sameGroupMembers(a, b GroupInfo) bool {
	set := map[string]bool{a.Primary: true}
	for _, id := range a.Followers {
		set[id] = true
	}
	if len(set) != len(b.Followers)+1 || !set[b.Primary] {
		return false
	}
	for _, id := range b.Followers {
		if !set[id] {
			return false
		}
	}
	return true
}
func ValidateTopology(t Topology) error {
	if t.Format != 1 || t.Revision == 0 || len(t.Nodes) == 0 || len(t.Groups) == 0 {
		return fmt.Errorf("invalid topology header")
	}
	for id, n := range t.Nodes {
		if id == "" || n.ID != id || n.Endpoint == "" {
			return fmt.Errorf("invalid topology node")
		}
	}
	for id, g := range t.Groups {
		if id == "" || id != g.ID || g.Epoch == 0 || t.Nodes[g.Primary].ID == "" {
			return fmt.Errorf("invalid topology group")
		}
		seen := map[string]bool{g.Primary: true}
		for _, n := range g.Followers {
			if seen[n] || t.Nodes[n].ID == "" {
				return fmt.Errorf("invalid topology membership")
			}
			seen[n] = true
		}
		for n, old := range g.Recovering {
			if n == g.Primary || !seen[n] || old == 0 || old > g.Epoch {
				return fmt.Errorf("invalid recovering member")
			}
		}
		if p := g.Switch; p != nil {
			if p.NewPrimary != g.Primary || p.PreviousEpoch+1 != g.Epoch || p.PreviousEpoch == 0 || !seen[p.OldPrimary] || g.Recovering[p.OldPrimary] != p.PreviousEpoch {
				return fmt.Errorf("invalid switch intent")
			}
		}
		if p := g.LastSwitch; p != nil {
			if g.Switch != nil || p.NewPrimary != g.Primary || p.PreviousEpoch == 0 || p.PreviousEpoch+1 != g.Epoch || !seen[p.OldPrimary] || p.OldPrimary == p.NewPrimary {
				return fmt.Errorf("invalid completed switch receipt")
			}
		}
	}
	for id, op := range t.Rejoins {
		p := op.Plan
		g, ok := t.Groups[p.Group]
		if id == "" || id != p.ID || !ok || t.Nodes[p.Node].ID == "" || t.Nodes[p.Source].ID == "" || p.Node == p.Source || p.Epoch == 0 || p.OldEpoch == 0 || p.OldEpoch > p.Epoch || p.Epoch > g.Epoch || stageNumber(op.Stage) == 0 {
			return fmt.Errorf("invalid rejoin operation")
		}
	}
	return nil
}

type StaticTopology struct{ data Topology }

func NewStaticTopology(t Topology) (*StaticTopology, error) {
	if err := ValidateTopology(t); err != nil {
		return nil, err
	}
	return &StaticTopology{data: CloneTopology(t)}, nil
}
func (s *StaticTopology) Snapshot(ctx context.Context) (Topology, error) {
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	return CloneTopology(s.data), nil
}

type TopologyOptions struct {
	Store    StateStore
	ReadOnly bool
}
type StoredTopology struct {
	mu      sync.Mutex
	options TopologyOptions
	failed  error
}

func NewStoredTopology(o TopologyOptions) (*StoredTopology, error) {
	if o.Store == nil {
		return nil, fmt.Errorf("topology state store required")
	}
	return &StoredTopology{options: o}, nil
}
func (s *StoredTopology) load() (Topology, error) {
	b, err := s.options.Store.Load()
	if err != nil {
		return Topology{}, err
	}
	if b == nil {
		return Topology{}, nil
	}
	var t Topology
	if err = json.Unmarshal(b, &t); err != nil {
		return t, err
	}
	return t, ValidateTopology(t)
}
func (s *StoredTopology) Snapshot(ctx context.Context) (Topology, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	return s.load()
}
func (s *StoredTopology) Persistent() bool { return s.options.Store.Persistent() }
func (s *StoredTopology) CompareAndSwap(ctx context.Context, expected uint64, next Topology) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.options.ReadOnly {
		return fmt.Errorf("read-only topology")
	}
	if s.failed != nil {
		return fmt.Errorf("topology writer requires reopen: %w", s.failed)
	}
	old, err := s.load()
	if err != nil {
		return err
	}
	if old.Revision != expected {
		return ErrTopologyConflict
	}
	if expected == ^uint64(0) || next.Revision != expected+1 {
		return fmt.Errorf("invalid next topology revision")
	}
	if err = ValidateTopology(next); err != nil {
		return err
	}
	for id, g := range old.Groups {
		n, ok := next.Groups[id]
		if ok && !sameGroupMembers(g, n) {
			return fmt.Errorf("online membership changes are not supported by this topology controller")
		}
		if !ok || n.Epoch < g.Epoch || (n.Epoch == g.Epoch && (n.Primary != g.Primary || !reflect.DeepEqual(n.Followers, g.Followers) || (g.RequireDurable && !n.RequireDurable))) {
			return fmt.Errorf("topology change requires a new epoch")
		}
		if n.Epoch == g.Epoch {
			if g.Switch != nil && ((n.Switch != nil && *n.Switch != *g.Switch) || (n.Switch == nil && (n.LastSwitch == nil || *n.LastSwitch != *g.Switch))) {
				return fmt.Errorf("switch intent must be retained or published unchanged")
			}
			if g.LastSwitch != nil && (n.LastSwitch == nil || *n.LastSwitch != *g.LastSwitch) {
				return fmt.Errorf("completed switch receipt cannot change within its epoch")
			}
		}
	}
	for id, op := range old.Rejoins {
		n, ok := next.Rejoins[id]
		if !ok || n.Plan != op.Plan || stageNumber(n.Stage) < stageNumber(op.Stage) || (stageNumber(op.Stage) >= stageNumber(RejoinSynced) && n.Evidence != op.Evidence) {
			return fmt.Errorf("rejoin operation cannot be replaced or regress")
		}
	}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	s.failed = s.options.Store.Save(b)
	return s.failed
}
