package framework

import (
	"context"
	"time"

	"dbplan/cluster"
	"dbplan/cluster/replication"
)

// RemoteTarget adapts administration RPC to the cluster control contract.
// The server must explicitly allow administration. The controller still fences
// the former writer and obtains commit evidence before invoking ChangeRole.
type RemoteTarget struct {
	Replica RemoteReplica
	Timeout time.Duration
	Context context.Context
}

func (t RemoteTarget) context() (context.Context, context.CancelFunc) {
	d := t.Timeout
	if d <= 0 {
		d = 3 * time.Second
	}
	base := t.Context
	if base == nil {
		base = context.Background()
	}
	return context.WithTimeout(base, d)
}
func (t RemoteTarget) Status() cluster.Status {
	ctx, cancel := t.context()
	defer cancel()
	s, err := t.Replica.Status(ctx)
	if err != nil {
		return cluster.Status{Available: false}
	}
	return s
}
func (t RemoteTarget) ChangeRole(epoch uint64, role replication.Role, commit uint64) error {
	ctx, cancel := t.context()
	defer cancel()
	return t.Replica.ChangeRole(ctx, epoch, role, commit)
}

func (t RemoteTarget) ReleaseSwitch(ctx context.Context, ticket cluster.SwitchTicket) error {
	return t.Replica.ReleaseSwitch(ctx, ticket)
}
