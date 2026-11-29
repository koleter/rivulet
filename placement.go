package rivulet

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
)

// ReplicationPolicy declares the ACK strategy of a placement plan.
type ReplicationPolicy struct {
	Kind      string // "count" (N ACKs) or "all" (every follower)
	Count     int    // follower ACKs required when Kind is "count"
	Condition string // "received", "durable" or "applied"
}

// Validate checks the policy shape against the follower set.
func (p ReplicationPolicy) Validate(followers []string) error {
	if p.Kind != "count" && p.Kind != "all" {
		return fmt.Errorf("placement supports count/all ACK policies")
	}
	if p.Kind == "count" && (p.Count < 0 || p.Count > len(followers)) {
		return fmt.Errorf("placement ACK count exceeds replicas")
	}
	if p.Condition != "received" && p.Condition != "applied" && p.Condition != "durable" {
		return fmt.Errorf("unsupported placement ACK condition")
	}
	return nil
}

// PlacementPlan is one whole-group relocation: the desired primary, follower
// set, and ACK policy, anchored to the current group epoch.
type PlacementPlan struct {
	ID, Group, Primary string
	Followers          []string
	ExpectedEpoch      uint64            // epoch the plan was built against
	Policy             ReplicationPolicy // ACK policy after the change
	AllowWeaken        bool              // explicitly permits lowering ACK strength
}

// PlacementStage is the resumable stage of a placement operation.
type PlacementStage string

// Placement stages, in execution order.
const (
	PlacementCopying   PlacementStage = "copying"   // build new replicas while old set keeps acknowledging
	PlacementFreezing  PlacementStage = "freezing"  // fix the final committed position and catch up targets
	PlacementCutover   PlacementStage = "cutover"   // configure new roles on each node
	PlacementPublished PlacementStage = "published" // publication receipt persisted
	PlacementDone      PlacementStage = "done"      // finished and reclaimable
)

// PlacementOperation is the persisted, resumable state of one plan.
type PlacementOperation struct {
	Plan           PlacementPlan
	Before         GroupInfo // group snapshot the plan was validated against
	Stage          PlacementStage
	RequiredCommit uint64 // frozen committed position from the freeze stage
}

// ConfigurationTicket describes one node's role in an active placement.
type ConfigurationTicket struct {
	Operation PlacementOperation
	Node      string
	Published bool
}

// Role returns the role the node is supposed to hold under the operation.
func (t ConfigurationTicket) Role() Role { return t.Operation.TargetRole(t.Node) }

// ID returns the placement operation ID.
func (t ConfigurationTicket) ID() string { return t.Operation.Plan.OperationID() }

// PlacementStageNumber orders stages; 0 means unknown.
func PlacementStageNumber(s PlacementStage) int {
	switch s {
	case PlacementCopying:
		return 1
	case PlacementFreezing:
		return 2
	case PlacementCutover:
		return 3
	case PlacementPublished:
		return 4
	case PlacementDone:
		return 5
	}
	return 0
}

// OperationID returns the topology-facing identifier of the plan.
func (p PlacementPlan) OperationID() string { return "placement:" + p.ID }

// Members returns primary and followers of the desired set.
func (p PlacementPlan) Members() []string { return append([]string{p.Primary}, p.Followers...) }

// OldMembers returns primary and followers of the pre-operation set.
func (o PlacementOperation) OldMembers() []string {
	return append([]string{o.Before.Primary}, o.Before.Followers...)
}

// TargetRole returns the role the node should hold after the change; nodes
// outside the desired set are Recovering.
func (o PlacementOperation) TargetRole(node string) Role {
	if node == o.Plan.Primary {
		return Primary
	}
	for _, id := range o.Plan.Followers {
		if id == node {
			return Follower
		}
	}
	return Recovering
}

// Contains reports whether id appears in ids.
func Contains(ids []string, id string) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

// ValidatePlacement checks that the operation is self-consistent with the
// topology: known nodes, distinct replica set, declared policy, a quiet group,
// and no silent weakening of ACK requirements.
func ValidatePlacement(t Topology, o PlacementOperation) error {
	p := o.Plan
	if p.ID == "" || len(p.ID) > 96 || p.Group == "" || p.ExpectedEpoch == 0 || p.ExpectedEpoch == ^uint64(0) || o.Before.ID != p.Group || o.Before.Epoch != p.ExpectedEpoch || t.Nodes[p.Primary].ID == "" || PlacementStageNumber(o.Stage) == 0 || o.Before.Switch != nil || len(o.Before.Recovering) > 0 || o.Before.ChangeID != "" {
		return fmt.Errorf("invalid placement operation")
	}
	seen := map[string]bool{p.Primary: true}
	for _, id := range p.Followers {
		if seen[id] || t.Nodes[id].ID == "" {
			return fmt.Errorf("invalid desired replica set")
		}
		seen[id] = true
	}
	if err := p.Policy.Validate(p.Followers); err != nil {
		return err
	}
	if o.Before.Policy == nil {
		return fmt.Errorf("placement requires declared replication policy")
	}
	old := *o.Before.Policy
	weaken := (old.Condition == "durable" && p.Policy.Condition != "durable") || (old.Condition == "applied" && p.Policy.Condition == "received")
	oldCount := old.Count
	if old.Kind == "all" {
		oldCount = len(o.Before.Followers)
	}
	count := p.Policy.Count
	if p.Policy.Kind == "all" {
		count = len(p.Followers)
	}
	weaken = weaken || count < oldCount
	if weaken && !p.AllowWeaken {
		return fmt.Errorf("placement would weaken ACK requirements; explicit AllowWeaken required")
	}
	return nil
}

// samePlacementPlan reports whether two operations share plan and before-state.
func samePlacementPlan(a, b PlacementOperation) bool {
	return reflect.DeepEqual(a.Plan, b.Plan) && reflect.DeepEqual(a.Before, b.Before)
}

// DesiredGroup materializes the group info the operation aims to produce.
func DesiredGroup(o PlacementOperation) GroupInfo {
	g := o.Before
	g.Primary = o.Plan.Primary
	g.Followers = append([]string(nil), o.Plan.Followers...)
	g.Epoch = o.Plan.ExpectedEpoch + 1
	policy := o.Plan.Policy
	g.Policy = &policy
	g.RequireDurable = policy.Condition == "durable"
	g.Switch = nil
	g.LastSwitch = nil
	g.ChangeID = o.Plan.ID
	return g
}

// SameDesiredGroup reports whether g already equals the operation's target.
func SameDesiredGroup(g GroupInfo, o PlacementOperation) bool {
	want := DesiredGroup(o)
	return g.ID == want.ID && g.Primary == want.Primary && g.Epoch == want.Epoch && reflect.DeepEqual(g.Followers, want.Followers) && reflect.DeepEqual(g.Policy, want.Policy) && g.RequireDurable == want.RequireDurable
}

// PlacementBackend copies before freezing, then performs bounded catch-up and
// role/configuration publication. Effects must be idempotent under OperationID.
type PlacementBackend interface {
	// Prepare provisions the new replica set while the old set still serves.
	Prepare(context.Context, PlacementOperation) error
	// Quiesce waits for queued effects of the operation to settle.
	Quiesce(context.Context, string) error
	// Freeze fixes the final committed position and catches targets up.
	Freeze(context.Context, PlacementOperation) (uint64, error)
	// Configure installs new roles on each node of the desired set.
	Configure(context.Context, PlacementOperation) error
	// Publish makes the new authoritative topology visible to the nodes.
	Publish(context.Context, PlacementOperation) error
	// Finish releases remaining quarantines and write barriers.
	Finish(context.Context, PlacementOperation) error
}

// PlacementController drives placement plans through the topology store and
// the application backend, one resumable stage at a time.
type PlacementController struct {
	Store   TopologyStore
	Backend PlacementBackend
}

// Begin registers a new placement (or resumes the existing one for the same
// ID) and starts executing it. It rejects parallel placements and reused IDs
// with different plans.
func (c PlacementController) Begin(ctx context.Context, p PlacementPlan) (PlacementOperation, error) {
	if c.Store == nil || c.Backend == nil {
		return PlacementOperation{}, fmt.Errorf("placement store and backend required")
	}
	if err := CheckOwnership(ctx); err != nil {
		return PlacementOperation{}, err
	}
	t, err := c.Store.Snapshot(ctx)
	if err != nil {
		return PlacementOperation{}, err
	}
	if op, ok := t.Placements[p.ID]; ok {
		if !reflect.DeepEqual(op.Plan, p) {
			return op, fmt.Errorf("placement ID reused with different plan")
		}
		return c.Resume(ctx, p.ID)
	}
	for _, op := range t.Placements {
		if op.Stage != PlacementDone {
			return PlacementOperation{}, fmt.Errorf("resume unfinished placement %q first", op.Plan.ID)
		}
	}
	g, ok := t.Groups[p.Group]
	if !ok || g.Epoch != p.ExpectedEpoch {
		return PlacementOperation{}, fmt.Errorf("stale placement group/epoch")
	}
	op := PlacementOperation{Plan: p, Before: g, Stage: PlacementCopying}
	if err = ValidatePlacement(t, op); err != nil {
		return op, err
	}
	if g.Primary == p.Primary && reflect.DeepEqual(g.Followers, p.Followers) && reflect.DeepEqual(g.Policy, &p.Policy) {
		return op, fmt.Errorf("placement is unchanged")
	}
	if t.Placements == nil {
		t.Placements = map[string]PlacementOperation{}
	}
	t.Placements[p.ID] = op
	g.ChangeID = p.ID
	t.Groups[g.ID] = g
	revision := t.Revision
	t.Revision++
	if err = c.Store.CompareAndSwap(ctx, revision, t); err != nil {
		return op, err
	}
	return c.Resume(ctx, p.ID)
}

// Resume advances the placement through its remaining stages. Each stage runs
// backend effects first and persists the stage transition afterwards, so a
// crash between effect and persist only replays an idempotent step.
func (c PlacementController) Resume(ctx context.Context, id string) (PlacementOperation, error) {
	for {
		if err := CheckOwnership(ctx); err != nil {
			return PlacementOperation{}, err
		}
		t, err := c.Store.Snapshot(ctx)
		if err != nil {
			return PlacementOperation{}, err
		}
		op, ok := t.Placements[id]
		if !ok {
			return op, fmt.Errorf("placement missing")
		}
		next := op
		switch op.Stage {
		// Copy new replicas first; writes still acknowledge on the old set.
		// The durable write barrier is established last.
		case PlacementCopying:
			if err = c.Backend.Prepare(ctx, op); err == nil {
				err = c.Backend.Quiesce(ctx, op.Plan.OperationID())
			}
			next.Stage = PlacementFreezing
		// Fix the final committed position and catch every target up, then
		// CAS the new epoch and intent together.
		case PlacementFreezing:
			next.RequiredCommit, err = c.Backend.Freeze(ctx, op)
			next.Stage = PlacementCutover
			if err == nil {
				t.Groups[op.Plan.Group] = DesiredGroup(next)
			}
		// Role configuration can be retried per node; nodes stay fenced
		// until the authoritative topology is published.
		case PlacementCutover:
			err = c.Backend.Configure(ctx, op)
			next.Stage = PlacementPublished
			if err == nil {
				g := t.Groups[op.Plan.Group]
				g.ChangeID = ""
				g.LastChangeID = id
				t.Groups[g.ID] = g
			}
		// Only after the publication receipt is persisted may replicas
		// drop their quarantines and domain write barriers.
		case PlacementPublished:
			if err = c.Backend.Publish(ctx, op); err == nil {
				err = c.Backend.Finish(ctx, op)
			}
			next.Stage = PlacementDone
		case PlacementDone:
			return op, nil
		default:
			return op, fmt.Errorf("invalid placement stage")
		}
		if err != nil {
			return op, err
		}
		revision := t.Revision
		t.Placements[id] = next
		t.Revision++
		if err = c.Store.CompareAndSwap(ctx, revision, t); err != nil {
			return op, err
		}
	}
}

// NormalizePlacement takes ownership of caller slices for long-lived plans.
func NormalizePlacement(p PlacementPlan) PlacementPlan {
	b, _ := json.Marshal(p)
	var copy PlacementPlan
	_ = json.Unmarshal(b, &copy)
	return copy
}
