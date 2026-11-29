package rivulet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
)

// ErrTopologyConflict is returned by CAS writers when the expected revision no
// longer matches the stored topology.
var ErrTopologyConflict = errors.New("topology revision conflict")

// NodeInfo describes one physical node's contact endpoint.
type NodeInfo struct{ ID, Endpoint string }

// GroupInfo is the authoritative placement of one replication group: its
// members, epoch, durability flag, in-flight switch and reconfiguration state.
type GroupInfo struct {
	ID, Primary            string
	Epoch                  uint64
	Followers              []string
	RequireDurable         bool
	Recovering             map[string]uint64  // node -> fenced previous epoch; still an ACK member
	Switch                 *SwitchIntent      `json:",omitempty"`
	LastSwitch             *SwitchIntent      `json:",omitempty"` // publication receipt for the current epoch
	Policy                 *ReplicationPolicy `json:",omitempty"`
	ChangeID, LastChangeID string             `json:",omitempty"` // active and last placement operation IDs
}

// SwitchIntent records one reserved failover: the fenced old primary, the
// promoted successor, and the committed prefix that must survive.
type SwitchIntent struct {
	OldPrimary, NewPrimary        string
	PreviousEpoch, RequiredCommit uint64
}

// RejoinStage is the resumable stage of a rejoin operation.
type RejoinStage string

// Rejoin stages, in execution order.
const (
	RejoinPlanned     RejoinStage = "planned"     // persisted, no effects yet
	RejoinFenced      RejoinStage = "fenced"      // old incarnation fenced
	RejoinQuarantined RejoinStage = "quarantined" // recovery process started, isolated
	RejoinSynced      RejoinStage = "synced"      // data synchronized, evidence recorded
	RejoinActivating  RejoinStage = "activating"  // durable authorization, not yet exposed
	RejoinDone        RejoinStage = "done"        // back to active follower
)

// RejoinPlan anchors one rejoin to a specific group, member and epochs.
type RejoinPlan struct {
	ID, Group, Node, Source string // operation ID, group, member, and sync source
	Epoch, OldEpoch         uint64 // current group epoch and the member's fenced epoch
	RequireDurable          bool
}

// RejoinEvidence records the synchronization outcome used for activation.
type RejoinEvidence struct {
	Committed  uint64 // committed position the member recovered to
	Digest     string // state digest for diagnostics
	Persistent bool   // whether the recovered state is durable
}

// RejoinOperation is the persisted, resumable state of one rejoin plan.
type RejoinOperation struct {
	Plan     RejoinPlan
	Stage    RejoinStage
	Evidence RejoinEvidence
}

// Topology is the immutable snapshot of nodes, groups, and in-flight
// rejoin/placement operations, versioned by an increasing revision.
type Topology struct {
	Format     int
	Revision   uint64
	Nodes      map[string]NodeInfo
	Groups     map[string]GroupInfo
	Rejoins    map[string]RejoinOperation
	Placements map[string]PlacementOperation `json:",omitempty"`
}

// TopologyProvider serves read-only topology snapshots.
type TopologyProvider interface {
	Snapshot(context.Context) (Topology, error)
}

// A writable provider has ONE active management owner. CAS is not distributed
// consensus and sharing a FileStore between active writers is unsupported.
type TopologyStore interface {
	TopologyProvider
	// CompareAndSwap persists next only when the stored revision still
	// equals expected and the transition passes validation.
	CompareAndSwap(context.Context, uint64, Topology) error
	// Persistent reports whether stored topology survives restarts.
	Persistent() bool
}

// CloneTopology deep-copies a topology through JSON round-tripping.
func CloneTopology(t Topology) Topology {
	b, _ := json.Marshal(t)
	var copy Topology
	_ = json.Unmarshal(b, &copy)
	return copy
}

// stageNumber orders rejoin stages; 0 means unknown.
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

// sameGroupMembers reports whether both groups cover the same member set.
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

// ValidateTopology checks the full internal consistency of a snapshot: node
// and group references, membership uniqueness, recovering members, switch
// intents and receipts, and the coupling between placements and groups.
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
	for id, op := range t.Placements {
		if id != op.Plan.ID {
			return fmt.Errorf("placement ID mismatch")
		}
		if err := ValidatePlacement(t, op); err != nil {
			return err
		}
		g, ok := t.Groups[op.Plan.Group]
		if !ok {
			return fmt.Errorf("placement group missing")
		}
		if PlacementStageNumber(op.Stage) < PlacementStageNumber(PlacementPublished) && g.ChangeID != id {
			return fmt.Errorf("orphaned active placement")
		}
		if op.Stage == PlacementPublished && g.LastChangeID != id {
			return fmt.Errorf("orphaned placement publication")
		}
	}
	for _, g := range t.Groups {
		if g.ChangeID != "" {
			op, ok := t.Placements[g.ChangeID]
			if !ok || op.Plan.Group != g.ID || op.Stage == PlacementPublished || op.Stage == PlacementDone {
				return fmt.Errorf("invalid active placement")
			}
			if op.Stage == PlacementCutover && !SameDesiredGroup(g, op) {
				return fmt.Errorf("placement cutover differs from plan")
			}
			if PlacementStageNumber(op.Stage) < PlacementStageNumber(PlacementCutover) && (g.Epoch != op.Before.Epoch || !sameGroupMembers(g, op.Before) || g.Primary != op.Before.Primary) {
				return fmt.Errorf("placement changed before cutover")
			}
		}
		if g.LastChangeID != "" {
			op, ok := t.Placements[g.LastChangeID]
			if !ok || PlacementStageNumber(op.Stage) < PlacementStageNumber(PlacementPublished) || op.Plan.ExpectedEpoch+1 > g.Epoch {
				return fmt.Errorf("invalid placement publication receipt")
			}
		}
	}
	return nil
}

// StaticTopology serves an in-memory topology that never changes. It is built
// from Go structs instead of a store.
type StaticTopology struct{ data Topology }

// NewStaticTopology validates and freezes a snapshot for serving.
func NewStaticTopology(t Topology) (*StaticTopology, error) {
	if err := ValidateTopology(t); err != nil {
		return nil, err
	}
	return &StaticTopology{data: CloneTopology(t)}, nil
}

// Snapshot returns a validated clone of the static topology.
func (s *StaticTopology) Snapshot(ctx context.Context) (Topology, error) {
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	return CloneTopology(s.data), nil
}

// TopologyOptions configures a store-backed topology.
type TopologyOptions struct {
	Store    StateStore // persisted topology image
	ReadOnly bool       // rejects all CAS writes when true
}

// StoredTopology serves and updates topology images through a StateStore,
// validating every snapshot and transition.
type StoredTopology struct {
	mu      sync.Mutex
	options TopologyOptions
	failed  error
}

// NewStoredTopology opens the topology view over its state store.
func NewStoredTopology(o TopologyOptions) (*StoredTopology, error) {
	if o.Store == nil {
		return nil, fmt.Errorf("topology state store required")
	}
	return &StoredTopology{options: o}, nil
}

// load reads, unmarshals and validates the stored image; empty state yields
// an empty (invalid) topology that writers replace with a first revision.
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

// Snapshot returns a validated clone of the currently stored topology.
func (s *StoredTopology) Snapshot(ctx context.Context) (Topology, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	return s.load()
}

// Persistent delegates to the underlying state store.
func (s *StoredTopology) Persistent() bool { return s.options.Store.Persistent() }

// CompareAndSwap validates and persists the transition when the stored
// revision still matches expected. A failed save poisons the writer because
// the persistence outcome is unknown.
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
	if err = ValidateTopologyTransition(old, expected, next); err != nil {
		return err
	}
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	s.failed = s.options.Store.Save(b)
	return s.failed
}

// ValidateTopologyTransition is shared by durable local and remote CAS stores.
// It enforces revision arithmetic, full re-validation of next, and that group
// membership, epoch, switch and operation state only ever move forward.
func ValidateTopologyTransition(old Topology, expected uint64, next Topology) error {
	if old.Revision != expected {
		return ErrTopologyConflict
	}
	if expected == ^uint64(0) || next.Revision != expected+1 {
		return fmt.Errorf("invalid next topology revision")
	}
	if err := ValidateTopology(next); err != nil {
		return err
	}
	for id, g := range old.Groups {
		n, ok := next.Groups[id]
		if ok && (!sameGroupMembers(g, n) || g.Primary != n.Primary) && n.ChangeID != "" {
			op, found := next.Placements[n.ChangeID]
			if !found || op.Stage != PlacementCutover || !SameDesiredGroup(n, op) || g.Epoch != op.Before.Epoch {
				return fmt.Errorf("membership change lacks verified placement intent")
			}
		} else if ok && !sameGroupMembers(g, n) {
			return fmt.Errorf("membership change requires a placement operation")
		}
		if !ok || n.Epoch < g.Epoch || (n.Epoch == g.Epoch && (n.Primary != g.Primary || !reflect.DeepEqual(n.Followers, g.Followers) || !reflect.DeepEqual(n.Policy, g.Policy) || (g.RequireDurable && !n.RequireDurable))) {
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
	for id, op := range old.Placements {
		n, ok := next.Placements[id]
		if !ok || !samePlacementPlan(op, n) || PlacementStageNumber(n.Stage) < PlacementStageNumber(op.Stage) || n.RequiredCommit < op.RequiredCommit || (PlacementStageNumber(op.Stage) >= PlacementStageNumber(PlacementCutover) && op.RequiredCommit != n.RequiredCommit) {
			return fmt.Errorf("placement operation cannot regress or change")
		}
	}
	return nil
}
