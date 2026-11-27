package framework

import (
	"context"
	"fmt"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
	"io"
)

// StartupPolicy controls how durable topology transitions affect process startup.
// Neither policy elects a primary or infers a new commit decision.
type StartupPolicy interface {
	Validate(rivulet.GroupInfo) error
	ParkRecovering() bool
}
type StrictStartup struct{}

func (StrictStartup) Validate(g rivulet.GroupInfo) error {
	if g.Switch != nil || g.ChangeID != "" {
		return fmt.Errorf("shard switch pending; maintenance startup required")
	}
	return nil
}
func (StrictStartup) ParkRecovering() bool { return false }

// MaintenanceStartup permits control-only recovery of a persisted switch and
// parks fenced members until a separately fenced rejoin operation exists.
type MaintenanceStartup struct{}

func (MaintenanceStartup) Validate(rivulet.GroupInfo) error { return nil }
func (MaintenanceStartup) ParkRecovering() bool             { return true }

type publishedReplica struct {
	Replica
	provider  rivulet.TopologyProvider
	transport Transport
}

func (r *publishedReplica) OpenRecoveryArchive(ctx context.Context, a *replication.RecoveryAnchor, o replication.TransferOptions) (replication.Archive, io.ReadCloser, error) {
	source, ok := r.Replica.(replication.RecoveryArchiver)
	if !ok {
		return replication.Archive{}, nil, fmt.Errorf("archive streaming unsupported")
	}
	return source.OpenRecoveryArchive(ctx, a, o)
}
func (r *publishedReplica) InstallRecoveryArchive(ctx context.Context, a replication.Archive, reader io.Reader, o replication.TransferOptions) error {
	if r.provider != nil {
		topology, err := snapshotTopology(ctx, r.provider)
		if err != nil {
			return err
		}
		g := topology.Groups[a.Group]
		if g.Primary != a.Source || g.Epoch != a.Epoch || g.Switch != nil {
			return fmt.Errorf("archive source no longer owns group")
		}
	}
	target, ok := r.Replica.(replication.RecoveryArchiver)
	if !ok {
		return fmt.Errorf("archive streaming unsupported")
	}
	return target.InstallRecoveryArchive(ctx, a, reader, o)
}

func (r *publishedReplica) SyncCheckpoint(ctx context.Context, f replication.CheckpointFrame, reader io.Reader) ([]replication.Receipt, error) {
	target, ok := r.Replica.(replication.CheckpointPeer)
	if !ok {
		return nil, fmt.Errorf("checkpoint streaming unsupported")
	}
	return target.SyncCheckpoint(ctx, f, reader)
}

func (r *publishedReplica) ReleaseSwitch(ctx context.Context, ticket rivulet.SwitchTicket) error {
	if r.provider == nil {
		return fmt.Errorf("authoritative topology required to release switch")
	}
	t, err := snapshotTopology(ctx, r.provider)
	if err != nil {
		return err
	}
	g, ok := t.Groups[ticket.Group]
	if !ok || g.Switch != nil || g.LastSwitch == nil {
		return fmt.Errorf("switch publication receipt missing")
	}
	want, err := g.Ticket(ticket.Node)
	if err != nil || want != ticket {
		return fmt.Errorf("stale switch release ticket")
	}
	if g.RequireDurable && !r.Replica.Status().Persistent {
		return fmt.Errorf("switch release requires persistent replica evidence")
	}
	return r.Replica.ReleaseSwitch(ctx, ticket)
}
