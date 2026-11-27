package framework

import (
	"context"
	"fmt"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

type PlacementBackendOptions struct {
	Client   *Client
	Start    func(context.Context, string) error
	Transfer r.TransferOptions
}
type PlacementBackend struct {
	options PlacementBackendOptions
	slots   chan struct{}
}

func NewPlacementBackend(o PlacementBackendOptions) (*PlacementBackend, error) {
	if o.Client == nil || o.Client.options.Topology == nil {
		return nil, fmt.Errorf("placement client with authoritative topology required")
	}
	if err := o.Transfer.Validate(); err != nil {
		return nil, err
	}
	limit := o.Transfer.Concurrency
	if limit == 0 {
		limit = 1
	}
	if limit > 64 {
		return nil, fmt.Errorf("placement concurrency exceeds 64")
	}
	return &PlacementBackend{options: o, slots: make(chan struct{}, limit)}, nil
}
func (b *PlacementBackend) remote(ctx context.Context, group, node string) (RemoteReplica, error) {
	t, err := snapshotTopology(ctx, b.options.Client.options.Topology)
	if err != nil {
		return nil, err
	}
	n, ok := t.Nodes[node]
	if !ok {
		return nil, fmt.Errorf("placement node missing")
	}
	return b.options.Client.options.Transport.Replica(Endpoint{ID: node, URL: n.Endpoint}, group), nil
}
func configurationRemote(node RemoteReplica) (r.ConfigurationReplica, error) {
	target, ok := node.(r.ConfigurationReplica)
	if !ok {
		return nil, fmt.Errorf("transport lacks configuration operations")
	}
	return target, nil
}
func (b *PlacementBackend) source(ctx context.Context, op rivulet.PlacementOperation) (RemoteReplica, r.ConfigurationReplica, error) {
	source, err := b.remote(ctx, op.Plan.Group, op.Before.Primary)
	if err != nil {
		return nil, nil, err
	}
	configuration, err := configurationRemote(source)
	return source, configuration, err
}
func (b *PlacementBackend) attach(ctx context.Context, op rivulet.PlacementOperation, node string) error {
	t, err := snapshotTopology(ctx, b.options.Client.options.Topology)
	if err != nil {
		return err
	}
	n := t.Nodes[node]
	coordinator := b.options.Client.options.Transport.Coordinator(Endpoint{ID: node, URL: n.Endpoint})
	service, ok := coordinator.(LearnerService)
	if !ok {
		return fmt.Errorf("transport lacks learner attachment")
	}
	if err = service.AttachLearner(ctx, op.Plan.Group, op.Plan.ID); err == nil {
		return nil
	}
	if b.options.Start == nil {
		return err
	}
	if err = b.options.Start(ctx, node); err != nil {
		return err
	}
	for {
		if err = service.AttachLearner(ctx, op.Plan.Group, op.Plan.ID); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
func (b *PlacementBackend) Prepare(ctx context.Context, op rivulet.PlacementOperation) error {
	select {
	case b.slots <- struct{}{}:
		defer func() { <-b.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	source, configuration, err := b.source(ctx, op)
	if err != nil {
		return err
	}
	if err = configuration.ProtectLog(ctx, op.Plan.OperationID(), op.Before.Epoch); err != nil {
		return err
	}
	// 复制阶段保持原有主从及 ACK 集合，业务写入继续使用旧拓扑。
	for _, node := range op.Plan.Members() {
		if rivulet.Contains(op.OldMembers(), node) {
			continue
		}
		if err = b.attach(ctx, op, node); err != nil {
			return err
		}
		target, err := b.remote(ctx, op.Plan.Group, node)
		if err != nil {
			return err
		}
		anchor, err := target.RejoinAnchor(ctx)
		if err != nil {
			return err
		}
		export, ok := source.(r.RecoveryArchiver)
		if !ok {
			return fmt.Errorf("source lacks streaming archives")
		}
		importer, ok := target.(r.RecoveryArchiver)
		if !ok {
			return fmt.Errorf("target lacks streaming archives")
		}
		archive, reader, err := export.OpenRecoveryArchive(ctx, &anchor, b.options.Transfer)
		if err != nil {
			return err
		}
		err = importer.InstallRecoveryArchive(ctx, archive, reader, b.options.Transfer)
		_ = reader.Close()
		if err != nil {
			return err
		}
	}
	return nil
}
func (b *PlacementBackend) Quiesce(ctx context.Context, id string) error {
	return b.options.Client.BeginMaintenance(ctx, id)
}
func (b *PlacementBackend) Freeze(ctx context.Context, op rivulet.PlacementOperation) (uint64, error) {
	_, source, err := b.source(ctx, op)
	if err != nil {
		return 0, err
	}
	cut, err := source.FreezeConfiguration(ctx, op.Plan.OperationID(), op.Before.Epoch)
	if err != nil {
		return 0, err
	}
	// 写屏障已经持久化；冻结原主后再追赶最后一段日志，不移动提交边界。
	for _, node := range op.Plan.Members() {
		if node == op.Before.Primary {
			continue
		}
		target, err := b.remote(ctx, op.Plan.Group, node)
		if err != nil {
			return 0, err
		}
		configuration, err := configurationRemote(target)
		if err != nil {
			return 0, err
		}
		position, err := configuration.FreezeConfiguration(ctx, op.Plan.OperationID(), op.Before.Epoch)
		if err != nil {
			return 0, err
		}
		if position.Committed > cut.Committed {
			return 0, fmt.Errorf("target is ahead of source committed boundary")
		}
		for position.Committed < cut.Committed {
			position.Operation = op.Plan.OperationID()
			frame, err := source.ExportCommittedDelta(ctx, position, 128, 1<<20)
			if err != nil {
				return 0, err
			}
			if frame.Commit <= position.Committed {
				return 0, fmt.Errorf("configuration catch-up made no progress")
			}
			if _, err = configuration.SyncConfiguration(ctx, op.Plan.OperationID(), frame); err != nil {
				return 0, err
			}
			position, err = configuration.RecoveryPosition(ctx)
			if err != nil {
				return 0, err
			}
		}
		if position.Digest != cut.Digest {
			return 0, fmt.Errorf("target does not prove final committed prefix")
		}
	}
	for _, node := range op.OldMembers() {
		if rivulet.Contains(op.Plan.Members(), node) || node == op.Before.Primary {
			continue
		}
		target, err := b.remote(ctx, op.Plan.Group, node)
		if err != nil {
			return 0, err
		}
		configuration, err := configurationRemote(target)
		if err != nil {
			return 0, err
		}
		position, e := configuration.FreezeConfiguration(ctx, op.Plan.OperationID(), op.Before.Epoch)
		err = e
		if err != nil {
			return 0, err
		}
		if position.Committed > cut.Committed {
			return 0, fmt.Errorf("removed replica is ahead of source committed boundary")
		}
	}
	return cut.Committed, nil
}
func (b *PlacementBackend) Configure(ctx context.Context, op rivulet.PlacementOperation) error {
	// 先让旧主失去写入资格，最后配置新主；整个阶段仍由持久屏障隔离。
	var nodes []string
	for _, node := range append(op.OldMembers(), op.Plan.Members()...) {
		if node != op.Plan.Primary && !rivulet.Contains(nodes, node) {
			nodes = append(nodes, node)
		}
	}
	nodes = append(nodes, op.Plan.Primary)
	for _, node := range nodes {
		remote, err := b.remote(ctx, op.Plan.Group, node)
		if err != nil {
			return err
		}
		configuration, err := configurationRemote(remote)
		if err != nil {
			return err
		}
		if err = configuration.Configure(ctx, rivulet.ConfigurationTicket{Operation: op, Node: node}, nil); err != nil {
			return err
		}
	}
	return nil
}
func (b *PlacementBackend) Publish(ctx context.Context, op rivulet.PlacementOperation) error {
	var nodes []string
	for _, node := range append(op.OldMembers(), op.Plan.Members()...) {
		if !rivulet.Contains(nodes, node) {
			nodes = append(nodes, node)
		}
	}
	for _, node := range nodes {
		remote, err := b.remote(ctx, op.Plan.Group, node)
		if err != nil {
			return err
		}
		configuration, err := configurationRemote(remote)
		if err != nil {
			return err
		}
		if err = configuration.ReleaseConfiguration(ctx, rivulet.ConfigurationTicket{Operation: op, Node: node, Published: true}); err != nil {
			return err
		}
	}
	return nil
}
func (b *PlacementBackend) Finish(ctx context.Context, op rivulet.PlacementOperation) error {
	if err := b.options.Client.EndMaintenance(ctx, op.Plan.OperationID()); err != nil {
		return err
	}
	_, source, err := b.source(ctx, op)
	if err != nil {
		return err
	}
	return source.ReleaseLog(ctx, op.Plan.OperationID())
}
