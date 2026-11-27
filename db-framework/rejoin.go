package framework

import (
	"context"
	"fmt"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type RejoinBackendOptions struct {
	Client   *Client
	Start    func(context.Context, rivulet.RejoinPlan) error // idempotent platform/application process startup
	Transfer replication.TransferOptions
}
type RejoinBackend struct {
	options RejoinBackendOptions
	slots   chan struct{}
}

func NewRejoinBackend(o RejoinBackendOptions) (*RejoinBackend, error) {
	if o.Client == nil {
		return nil, fmt.Errorf("management client required")
	}
	if err := o.Transfer.Validate(); err != nil {
		return nil, err
	}
	limit := o.Transfer.Concurrency
	if limit == 0 {
		limit = 1
	}
	if limit > 64 {
		return nil, fmt.Errorf("recovery concurrency must be at most 64")
	}
	return &RejoinBackend{options: o, slots: make(chan struct{}, limit)}, nil
}
func (b *RejoinBackend) replicas(ctx context.Context, p rivulet.RejoinPlan) (RemoteReplica, RemoteReplica, error) {
	c, err := b.options.Client.Refresh(ctx)
	if err != nil {
		return nil, nil, err
	}
	s, err := c.Replica(p.Group, p.Source)
	if err != nil {
		return nil, nil, err
	}
	t, err := c.Replica(p.Group, p.Node)
	return s, t, err
}
func (b *RejoinBackend) Quarantine(ctx context.Context, p rivulet.RejoinPlan) error {
	if b.options.Start != nil {
		if err := b.options.Start(ctx, p); err != nil {
			return err
		}
	}
	_, t, err := b.replicas(ctx, p)
	if err != nil {
		return err
	}
	s, err := t.Status(ctx)
	if err != nil {
		return err
	}
	if s.ID != p.Node || s.Group != p.Group || s.Epoch != p.Epoch || s.Role != replication.Recovering || s.Available || s.RejoinID != p.ID {
		return fmt.Errorf("target is not quarantined for this operation")
	}
	return nil
}
func (b *RejoinBackend) Synchronize(ctx context.Context, p rivulet.RejoinPlan) (rivulet.RejoinEvidence, error) {
	select {
	case b.slots <- struct{}{}:
		defer func() { <-b.slots }()
	case <-ctx.Done():
		return rivulet.RejoinEvidence{}, ctx.Err()
	}
	s, t, err := b.replicas(ctx, p)
	if err != nil {
		return rivulet.RejoinEvidence{}, err
	}
	source, err := s.Status(ctx)
	if err != nil {
		return rivulet.RejoinEvidence{}, err
	}
	if source.ID != p.Source || source.Group != p.Group || source.Epoch != p.Epoch || source.Role != replication.Primary || !source.Available || (p.RequireDurable && !source.Persistent) {
		return rivulet.RejoinEvidence{}, fmt.Errorf("source no longer satisfies recovery authority/durability")
	}
	a, err := t.RejoinAnchor(ctx)
	if err != nil {
		return rivulet.RejoinEvidence{}, err
	}
	if a.Node != p.Node || a.Group != p.Group || a.Epoch != p.Epoch || a.Operation != p.ID {
		return rivulet.RejoinEvidence{}, fmt.Errorf("unexpected target anchor")
	}
	sourceStream, streamed := s.(replication.RecoveryArchiver)
	targetStream, targetOK := t.(replication.RecoveryArchiver)
	if streamed && targetOK {
		archive, reader, e := sourceStream.OpenRecoveryArchive(ctx, &a, b.options.Transfer)
		if e != nil {
			return rivulet.RejoinEvidence{}, e
		}
		defer reader.Close()
		if archive.Source != p.Source || archive.Group != p.Group || archive.Epoch != p.Epoch {
			return rivulet.RejoinEvidence{}, fmt.Errorf("unexpected archive source")
		}
		if err = targetStream.InstallRecoveryArchive(ctx, archive, reader, b.options.Transfer); err != nil {
			return rivulet.RejoinEvidence{}, err
		}
	} else {
		image, e := s.RecoverySnapshot(ctx, a)
		if e != nil {
			return rivulet.RejoinEvidence{}, e
		}
		if b.options.Transfer.MaxBytes > 0 && int64(len(image)) > b.options.Transfer.MaxBytes {
			return rivulet.RejoinEvidence{}, replication.ErrTransferBudget
		}
		if err = t.InstallRejoin(ctx, a, p.Source, image); err != nil {
			return rivulet.RejoinEvidence{}, err
		}
	}
	a, err = t.RejoinAnchor(ctx)
	if err != nil {
		return rivulet.RejoinEvidence{}, err
	}
	status, err := t.Status(ctx)
	if err != nil {
		return rivulet.RejoinEvidence{}, err
	}
	return rivulet.RejoinEvidence{Committed: a.Committed, Digest: a.Digest, Persistent: status.Persistent}, nil
}
func (b *RejoinBackend) Activate(ctx context.Context, p rivulet.RejoinPlan, e rivulet.RejoinEvidence) error {
	s, t, err := b.replicas(ctx, p)
	if err != nil {
		return err
	}
	source, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if source.ID != p.Source || source.Group != p.Group || source.Epoch != p.Epoch || source.Role != replication.Primary || !source.Available || (p.RequireDurable && !source.Persistent) {
		return fmt.Errorf("source changed before activation")
	}
	if p.RequireDurable && !e.Persistent {
		return fmt.Errorf("durable follower required")
	}
	before, err := t.Status(ctx)
	if err != nil {
		return err
	}
	if before.ID != p.Node || before.Group != p.Group || before.Epoch != p.Epoch || before.RejoinID != p.ID || (p.RequireDurable && !before.Persistent) {
		return fmt.Errorf("target identity or durability changed before activation")
	}
	if err = t.ActivateRejoin(ctx, p.ID, p.Epoch, e.Committed, e.Digest); err != nil {
		return err
	}
	status, err := t.Status(ctx)
	if err != nil {
		return err
	}
	if !status.Available || status.Role != replication.Follower || status.Epoch != p.Epoch || status.RejoinID != p.ID || status.Committed < e.Committed {
		return fmt.Errorf("follower activation was not confirmed")
	}
	return nil
}
