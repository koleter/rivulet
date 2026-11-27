package framework

import (
	"context"
	"net"
	"net/http"

	core "dbplan/framework/api"
	"dbplan/framework/internal/transport"
	"dbplan/framework/model"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

// Database is the common application boundary for embedded and remote use.
type Database interface {
	Execute(context.Context, core.Request) (core.Record, error)
	Write(context.Context, string, []model.Write) (core.Record, error)
	Read(context.Context, string, string, uint64) (core.Result, error)
	Get(context.Context, string, string) (core.Result, error)
	Recover(context.Context) ([]core.Record, error)
	Transaction(context.Context, string) (core.Record, error)
}

// ModelDatabase extends the application API with named model point reads.
// Write selects models using model.Write.Model; an empty selector uses the default.
type ModelDatabase interface {
	Database
	GetModel(context.Context, string, string, string) (core.Result, error)
}

type CoordinatorService interface {
	Execute(context.Context, core.Request) (core.Record, error)
	Recover(context.Context) ([]core.Record, error)
	Transaction(context.Context, string) (core.Record, error)
}
type Endpoint struct{ ID, URL string }

// RemoteReplica is an RPC handle, not the lifecycle owner of a remote node.
type RemoteReplica interface {
	core.Executor
	replication.Peer
	Status(context.Context) (replication.Status, error)
	Read(context.Context, core.Command, uint64) (core.Result, error)
	Snapshot(context.Context) ([]byte, error)
	Install(context.Context, []byte) error
	Checkpoint(context.Context) error
	Flush(context.Context) error
	ChangeRole(context.Context, uint64, replication.Role, uint64) error
	RejoinAnchor(context.Context) (replication.RecoveryAnchor, error)
	RecoverySnapshot(context.Context, replication.RecoveryAnchor) ([]byte, error)
	InstallRejoin(context.Context, replication.RecoveryAnchor, string, []byte) error
	ActivateRejoin(context.Context, string, uint64, uint64, string) error
	ReleaseSwitch(context.Context, rivulet.SwitchTicket) error
}
type RPCServer interface {
	URL() string
	Close(context.Context) error
}
type RPCServerOptions struct {
	Listener       net.Listener
	Replicas       map[string]Replica
	Coordinator    CoordinatorService
	ResolveReplica func(string) Replica
}

// Transport permits custom RPC implementations without framework/internal imports.
type Transport interface {
	Replica(Endpoint, string) RemoteReplica
	Coordinator(Endpoint) CoordinatorService
	Serve(RPCServerOptions) (RPCServer, error)
}
type HTTPOptions struct {
	Client              *http.Client
	Middleware          func(http.Handler) http.Handler
	AllowAdministration bool
}
type httpTransport struct{ options HTTPOptions }

func NewHTTPTransport(o HTTPOptions) Transport { return &httpTransport{options: o} }
func (t *httpTransport) Replica(e Endpoint, shard string) RemoteReplica {
	return transport.NewClient(transport.ClientOptions{URLs: []string{e.URL}, Shard: shard, HTTP: t.options.Client})
}
func (t *httpTransport) Coordinator(e Endpoint) CoordinatorService {
	return transport.NewCoordinatorClient(transport.CoordinatorClientOptions{URL: e.URL, HTTP: t.options.Client})
}
func (t *httpTransport) Serve(o RPCServerOptions) (RPCServer, error) {
	shards := map[string]transport.Replica{}
	for id, n := range o.Replicas {
		shards[id] = n
	}
	var resolve func(string) transport.Replica
	if o.ResolveReplica != nil {
		resolve = func(shard string) transport.Replica { return o.ResolveReplica(shard) }
	}
	return transport.Start(transport.ServerOptions{Listener: o.Listener, Shards: shards, Coordinator: o.Coordinator, Middleware: t.options.Middleware, AllowAdministration: t.options.AllowAdministration, ResolveReplica: resolve})
}

// Server owns one physical node; Framework with no LocalNodeID remains embedded.
type Server struct{ *Framework }
type ServerOptions struct {
	NodeID  string
	Options Options
}

func NewServer(o ServerOptions) (*Server, error) {
	if o.NodeID == "" {
		return nil, core.E(core.Invalid, "local node ID required")
	}
	o.Options.LocalNodeID = o.NodeID
	f, err := New(o.Options)
	if err != nil {
		return nil, err
	}
	return &Server{Framework: f}, nil
}

var _ Database = (*Framework)(nil)
var _ Database = (*Client)(nil)

var _ ModelDatabase = (*Framework)(nil)
var _ ModelDatabase = (*Client)(nil)
