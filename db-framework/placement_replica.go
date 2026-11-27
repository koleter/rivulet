package framework

import (
	"context"
	"fmt"
	"strings"
	"time"

	"dbplan/cluster"
	r "dbplan/cluster/replication"
	"dbplan/framework/internal/replica"
)

func conditionFromPolicy(p cluster.ReplicationPolicy) (r.AckPolicy, r.Condition, error) {
	var policy r.AckPolicy
	switch p.Kind {
	case "count":
		policy = r.Count(p.Count)
	case "all":
		policy = r.All{}
	default:
		return nil, nil, fmt.Errorf("unsupported dynamic ACK policy")
	}
	var condition r.Condition
	switch p.Condition {
	case "received":
		condition = r.Received{}
	case "applied":
		condition = r.Applied{}
	case "durable":
		condition = r.Durable{}
	default:
		return nil, nil, fmt.Errorf("unsupported dynamic ACK condition")
	}
	return policy, condition, nil
}
func (rp *publishedReplica) placement(ctx context.Context, id string) (cluster.Topology, cluster.PlacementOperation, error) {
	if rp.provider == nil {
		return cluster.Topology{}, cluster.PlacementOperation{}, fmt.Errorf("placement needs authoritative topology")
	}
	topology, err := snapshotTopology(ctx, rp.provider)
	if err != nil {
		return topology, cluster.PlacementOperation{}, err
	}
	key := strings.TrimPrefix(id, "placement:")
	op, ok := topology.Placements[key]
	if !ok || op.Plan.OperationID() != id {
		return topology, op, fmt.Errorf("placement operation missing")
	}
	status := rp.Replica.Status()
	if status.Group != op.Plan.Group || !cluster.Contains(append(op.OldMembers(), op.Plan.Members()...), status.ID) {
		return topology, op, fmt.Errorf("replica outside placement")
	}
	return topology, op, nil
}
func (rp *publishedReplica) configurationTarget() (r.ConfigurationReplica, error) {
	target, ok := rp.Replica.(r.ConfigurationReplica)
	if !ok {
		return nil, fmt.Errorf("configuration extension unsupported")
	}
	return target, nil
}
func (rp *publishedReplica) ProtectLog(ctx context.Context, id string, epoch uint64) error {
	_, op, err := rp.placement(ctx, id)
	if err != nil {
		return err
	}
	if rp.Replica.Status().ID != op.Before.Primary || epoch != op.Before.Epoch || cluster.PlacementStageNumber(op.Stage) > cluster.PlacementStageNumber(cluster.PlacementFreezing) {
		return fmt.Errorf("invalid retention intent")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return err
	}
	return target.ProtectLog(ctx, id, epoch)
}
func (rp *publishedReplica) ReleaseLog(ctx context.Context, id string) error {
	_, op, err := rp.placement(ctx, id)
	if err != nil {
		return err
	}
	if rp.Replica.Status().ID != op.Before.Primary || cluster.PlacementStageNumber(op.Stage) < cluster.PlacementStageNumber(cluster.PlacementPublished) {
		return fmt.Errorf("retention release needs publication")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return err
	}
	return target.ReleaseLog(ctx, id)
}
func (rp *publishedReplica) FreezeConfiguration(ctx context.Context, id string, epoch uint64) (r.RecoveryAnchor, error) {
	_, op, err := rp.placement(ctx, id)
	if err != nil {
		return r.RecoveryAnchor{}, err
	}
	if op.Stage != cluster.PlacementFreezing || epoch != op.Before.Epoch {
		return r.RecoveryAnchor{}, fmt.Errorf("configuration freeze needs freezing intent")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return r.RecoveryAnchor{}, err
	}
	return target.FreezeConfiguration(ctx, id, epoch)
}
func (rp *publishedReplica) RecoveryPosition(ctx context.Context) (r.RecoveryAnchor, error) {
	target, err := rp.configurationTarget()
	if err != nil {
		return r.RecoveryAnchor{}, err
	}
	return target.RecoveryPosition(ctx)
}
func (rp *publishedReplica) ExportCommittedDelta(ctx context.Context, a r.RecoveryAnchor, limit, bytes int) (r.Frame, error) {
	_, op, err := rp.placement(ctx, a.Operation)
	if err != nil {
		return r.Frame{}, err
	}
	if rp.Replica.Status().ID != op.Before.Primary || a.Epoch != op.Before.Epoch || cluster.PlacementStageNumber(op.Stage) > cluster.PlacementStageNumber(cluster.PlacementFreezing) {
		return r.Frame{}, fmt.Errorf("invalid delta source/phase")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return r.Frame{}, err
	}
	return target.ExportCommittedDelta(ctx, a, limit, bytes)
}
func (rp *publishedReplica) SyncConfiguration(ctx context.Context, id string, frame r.Frame) ([]r.Receipt, error) {
	_, op, err := rp.placement(ctx, id)
	if err != nil {
		return nil, err
	}
	if op.Stage != cluster.PlacementFreezing || rp.Replica.Status().ID == op.Before.Primary || frame.Group != op.Plan.Group || frame.Epoch != op.Before.Epoch {
		return nil, fmt.Errorf("invalid configuration synchronization")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return nil, err
	}
	return target.SyncConfiguration(ctx, id, frame)
}
func (rp *publishedReplica) Configure(ctx context.Context, input cluster.ConfigurationTicket, _ *r.PrimaryOptions) error {
	_, op, err := rp.placement(ctx, input.ID())
	if err != nil {
		return err
	}
	if op.Stage != cluster.PlacementCutover || input.Node != rp.Replica.Status().ID {
		return fmt.Errorf("configuration application needs cutover intent")
	}
	ticket := cluster.ConfigurationTicket{Operation: op, Node: input.Node}
	policy, condition, err := conditionFromPolicy(op.Plan.Policy)
	if err != nil {
		return err
	}
	var members []string
	var peers []r.Peer
	for _, id := range op.Plan.Members() {
		if id != input.Node {
			members = append(members, id)
			peers = append(peers, metadataPeer{provider: rp.provider, transport: rp.transport, node: id, group: op.Plan.Group})
		}
	}
	options := &r.PrimaryOptions{Members: members, Downstream: peers, AckPolicy: policy, AckCondition: condition, TimeoutPolicy: r.ReturnUnknown{}}
	target, err := rp.configurationTarget()
	if err != nil {
		return err
	}
	return target.Configure(ctx, ticket, options)
}
func (rp *publishedReplica) ReleaseConfiguration(ctx context.Context, input cluster.ConfigurationTicket) error {
	topology, op, err := rp.placement(ctx, input.ID())
	if err != nil {
		return err
	}
	g := topology.Groups[op.Plan.Group]
	if cluster.PlacementStageNumber(op.Stage) < cluster.PlacementStageNumber(cluster.PlacementPublished) || g.LastChangeID != op.Plan.ID || g.ChangeID != "" || input.Node != rp.Replica.Status().ID {
		return fmt.Errorf("configuration publication receipt missing")
	}
	target, err := rp.configurationTarget()
	if err != nil {
		return err
	}
	return target.ReleaseConfiguration(ctx, cluster.ConfigurationTicket{Operation: op, Node: input.Node, Published: true})
}
func (f *Framework) replicaResolver(node string) func(string) Replica {
	return func(shard string) Replica {
		f.mu.Lock()
		defer f.mu.Unlock()
		n := f.replicas[shard][node]
		if n == nil {
			return nil
		}
		return &publishedReplica{Replica: n, provider: f.options.Topology, transport: f.options.Transport}
	}
}

type LearnerService interface {
	AttachLearner(context.Context, string, string) error
}

func (f *Framework) AttachLearner(ctx context.Context, group, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.started || f.closed || f.options.LocalNodeID == "" || f.options.Topology == nil {
		return fmt.Errorf("learner attachment requires a running distributed node")
	}
	topology, err := snapshotTopology(ctx, f.options.Topology)
	if err != nil {
		return err
	}
	op, ok := topology.Placements[id]
	node := f.options.LocalNodeID
	if !ok || op.Plan.Group != group || cluster.PlacementStageNumber(op.Stage) > cluster.PlacementStageNumber(cluster.PlacementFreezing) || !cluster.Contains(op.Plan.Members(), node) || cluster.Contains(op.OldMembers(), node) {
		return fmt.Errorf("node is not a learner in this placement")
	}
	if existing := f.replicas[group][node]; existing != nil {
		s := existing.Status()
		if s.Role == r.Recovering && s.RejoinID == op.Plan.OperationID() && s.Epoch == op.Before.Epoch {
			return nil
		}
		return fmt.Errorf("existing replica must be fenced/restarted before learner attachment")
	}
	var factory NodeOptions
	for _, value := range f.options.Nodes {
		if value.ID == node {
			factory = value
		}
	}
	engine, err := factory.OpenEngine(group)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success {
			_ = engine.Close()
		}
	}()
	var log r.LogStore
	if factory.OpenLog != nil {
		log, err = factory.OpenLog(group)
		if err != nil {
			return err
		}
		defer func() {
			if !success && log != nil {
				_ = log.Close()
			}
		}()
	}
	n, err := replica.New(replica.Options{ID: node, Shard: group, Epoch: op.Before.Epoch, Role: r.Recovering, RejoinID: op.Plan.OperationID(), Engine: engine, LogStore: log, AckPolicy: r.Count(0), AckCondition: r.Received{}, Timeout: time.Second})
	if err != nil {
		return err
	}
	f.engines = append(f.engines, engine)
	f.replicas[group][node] = n
	success = true
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		ticker := time.NewTicker(f.options.ReplicationInterval)
		defer ticker.Stop()
		for {
			select {
			case <-f.background.Done():
				return
			case <-ticker.C:
				if n.Status().Available {
					attempt, cancel := context.WithTimeout(f.background, 200*time.Millisecond)
					_ = n.Maintain(attempt)
					cancel()
				}
			}
		}
	}()
	return nil
}

var _ r.ConfigurationReplica = (*publishedReplica)(nil)
