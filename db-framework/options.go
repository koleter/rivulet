package framework

import (
	"context"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/policy/placement"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
	"io"
	"net"
	"time"
)

type NodeOptions struct {
	// OpenArchive is a verified bootstrap source; replicas enforce newer epochs and an idempotent restore receipt.
	OpenArchive                 func(shard string) (replication.Archive, io.ReadCloser, error)
	ID, Address                 string
	Endpoint                    string       // advertised RPC URL; remote nodes require it
	Listener                    net.Listener // optional, ownership transfers on Start
	Host, Zone                  string
	Capacity, Load, PrimaryLoad float64
	OpenEngine                  func(shard string) (storage.Engine, error)
	OpenLog                     func(shard string) (replication.LogStore, error) // nil reuses OpenEngine for incremental logs
}
type ShardOptions struct {
	ID, Primary              string
	Followers                []string
	FollowerCount            int
	Epoch                    uint64
	Topology                 replication.Topology
	AckPolicy                replication.AckPolicy
	AckCondition             replication.Condition
	Timeout                  time.Duration
	TimeoutPolicy            replication.TimeoutPolicy
	ReadPolicy               routing.ReadPolicy
	BatchEntries, BatchBytes int
	CacheEntries, CacheBytes int
	Recovery                 replication.RecoveryBudget
	CheckpointEntries        uint64
	MaxLogEntries            uint64
}
type Options struct {
	LocalNodeID         string // empty embeds all nodes; otherwise only this node opens storage/listens
	Nodes               []NodeOptions
	Shards              []ShardOptions
	JournalShard        string
	Model               model.Plugin // single model or model.Catalog sharing this runtime's native transaction journal
	Router              model.Router
	Transactions        txn.Options
	ReplicationInterval time.Duration
	ControlTimeout      time.Duration // metadata/administration discovery budget; zero uses 3s
	BackupIdentity      string        // application schema/codec identity; optional for embedded callers
	Placement           placement.Policy
	Failover            rivulet.FailoverController
	Transport           Transport
	CoordinatorGate     txn.Gate
	Topology            rivulet.TopologyProvider
	Startup             StartupPolicy // nil selects StrictStartup
}

// Replica is the public administration boundary. Database applications do not
// import framework/internal packages to read status, recover or integrate fencing.
type Replica interface {
	core.Executor
	replication.Peer
	Read(context.Context, core.Command, uint64) (core.Result, error)
	Status() replication.Status
	Flush(context.Context) error
	Snapshot() ([]byte, error)
	Install(context.Context, []byte) error
	Checkpoint(context.Context) error
	ChangeRole(uint64, replication.Role, uint64) error
	Close() error
	RejoinAnchor(context.Context) (replication.RecoveryAnchor, error)
	RecoverySnapshot(context.Context, replication.RecoveryAnchor) ([]byte, error)
	InstallRejoin(context.Context, replication.RecoveryAnchor, string, []byte) error
	ActivateRejoin(context.Context, string, uint64, uint64, string) error
	ReleaseSwitch(context.Context, rivulet.SwitchTicket) error
}
