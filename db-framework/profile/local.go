package profile

import (
	"context"
	"dbplan/framework"
	"github.com/koleter/rivulet/replication"
)

// The embedded profile has no externally accessible framework RPC listener.
// Replicas and snapshot/coordinator services are reached in process only.
type localTransport struct {
	replicas    map[string]framework.Replica
	coordinator framework.CoordinatorService
}

func (t *localTransport) Replica(_ framework.Endpoint, shard string) framework.RemoteReplica {
	return localReplica{t.replicas[shard]}
}
func (t *localTransport) Coordinator(framework.Endpoint) framework.CoordinatorService {
	return t.coordinator
}
func (t *localTransport) Serve(o framework.RPCServerOptions) (framework.RPCServer, error) {
	if err := o.Listener.Close(); err != nil {
		return nil, err
	}
	t.replicas = o.Replicas
	t.coordinator = o.Coordinator
	return localServer{}, nil
}

type localServer struct{}

func (localServer) URL() string                 { return "inproc://local" }
func (localServer) Close(context.Context) error { return nil }

type localReplica struct{ framework.Replica }

func (r localReplica) Status(ctx context.Context) (replication.Status, error) {
	if err := ctx.Err(); err != nil {
		return replication.Status{}, err
	}
	return r.Replica.Status(), nil
}
func (r localReplica) Snapshot(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.Replica.Snapshot()
}
func (r localReplica) ChangeRole(ctx context.Context, epoch uint64, role replication.Role, min uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.Replica.ChangeRole(epoch, role, min)
}
