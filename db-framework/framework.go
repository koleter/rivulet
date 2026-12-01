// Package framework assembles injected modules using Go Options exclusively.
// New performs local validation; Start does not probe external participants.
package framework

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/internal/replica"
	"dbplan/framework/internal/txcoord"
	"dbplan/framework/internal/txcoord/native"
	"dbplan/framework/model"
	"dbplan/framework/policy/placement"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type Framework struct {
	mu              sync.Mutex
	options         Options
	replicas        map[string]map[string]*replica.Node
	clients         map[string]core.Executor
	servers         map[string]RPCServer
	engines         []storage.Engine
	urls            map[string]string
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	started, closed bool
	rejoins         map[string]map[string]string
	switches        map[string]map[string]rivulet.SwitchTicket
	pendingSwitch   map[string]bool
	configurations  map[string]map[string]rivulet.ConfigurationTicket
	background      context.Context
}

func New(o Options) (*Framework, error) {
	if len(o.Nodes) == 0 || len(o.Shards) == 0 || o.Router == nil || o.Model == nil {
		return nil, fmt.Errorf("nodes, shards, router and model required")
	}
	if o.Transport == nil {
		o.Transport = NewHTTPTransport(HTTPOptions{})
	}
	if o.CoordinatorGate == nil {
		o.CoordinatorGate = &txn.RecoveryGate{}
	}
	if o.ReplicationInterval <= 0 {
		o.ReplicationInterval = 30 * time.Millisecond
	}
	o.Nodes = append([]NodeOptions(nil), o.Nodes...)
	o.Shards = append([]ShardOptions(nil), o.Shards...)
	nodes := map[string]bool{}
	for _, n := range o.Nodes {
		if n.ID == "" || nodes[n.ID] || ((o.LocalNodeID == "" || n.ID == o.LocalNodeID) && n.OpenEngine == nil) {
			return nil, fmt.Errorf("unique node and engine factory required")
		}
		if n.Endpoint != "" {
			if err := validateEndpoint(n.Endpoint); err != nil {
				return nil, err
			}
		}
		if o.LocalNodeID != "" && n.ID != o.LocalNodeID && n.Endpoint == "" {
			return nil, fmt.Errorf("remote node %s endpoint required", n.ID)
		}
		if o.LocalNodeID != "" && n.ID != o.LocalNodeID && n.Listener != nil {
			return nil, fmt.Errorf("only the local node may supply a listener")
		}
		nodes[n.ID] = true
	}
	if o.LocalNodeID != "" && !nodes[o.LocalNodeID] {
		return nil, fmt.Errorf("local node not in topology")
	}
	shards := map[string]bool{}
	var locations []placement.Node
	for _, n := range o.Nodes {
		locations = append(locations, placement.Node{ID: n.ID, Host: n.Host, Zone: n.Zone, Capacity: n.Capacity, Load: n.Load, PrimaryLoad: n.PrimaryLoad})
	}
	for i := range o.Shards {
		s := &o.Shards[i]
		if s.Primary == "" {
			if o.Placement == nil {
				return nil, fmt.Errorf("explicit placement or placement policy required")
			}
			a, err := o.Placement.Place(placement.Options{Shard: s.ID, Followers: s.FollowerCount, Nodes: locations, Seed: i})
			if err != nil {
				return nil, err
			}
			s.Primary = a.Primary
			s.Followers = a.Followers
			for j := range locations {
				if locations[j].ID == a.Primary {
					locations[j].PrimaryLoad++
					locations[j].Load++
				}
				for _, id := range a.Followers {
					if locations[j].ID == id {
						locations[j].Load++
					}
				}
			}
		}
		s.Followers = append([]string(nil), s.Followers...)
		if s.ID == "" || shards[s.ID] || !nodes[s.Primary] || s.Epoch == 0 || s.AckPolicy == nil || s.AckCondition == nil {
			return nil, fmt.Errorf("invalid shard options")
		}
		shards[s.ID] = true
		seen := map[string]bool{s.Primary: true}
		for _, id := range s.Followers {
			if !nodes[id] || seen[id] {
				return nil, fmt.Errorf("invalid replica placement")
			}
			seen[id] = true
		}
		if err := s.AckPolicy.Validate(s.Followers); err != nil {
			return nil, err
		}
		if s.Topology == nil {
			s.Topology = replication.Direct{}
		}
		if s.ReadPolicy == nil {
			s.ReadPolicy = routing.PrimaryRead{}
		}
	}
	if !shards[o.JournalShard] {
		return nil, fmt.Errorf("journal shard required")
	}
	external := o.Transactions.Heterogeneous
	external.Participants = append([]txn.Participant(nil), external.Participants...)
	o.Transactions.Heterogeneous = external
	if external.Enabled {
		if external.Protocol == nil {
			return nil, fmt.Errorf("heterogeneous protocol required")
		}
		seen := map[string]bool{}
		for _, p := range external.Participants {
			if p == nil || p.ID() == "" || seen[p.ID()] || shards[p.ID()] {
				return nil, fmt.Errorf("invalid external participant registration")
			}
			seen[p.ID()] = true
		}
	}
	return &Framework{options: o, replicas: map[string]map[string]*replica.Node{}, clients: map[string]core.Executor{}, servers: map[string]RPCServer{}, urls: map[string]string{}}, nil
}
func (f *Framework) Start(ctx context.Context) (err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.started || f.closed {
		return fmt.Errorf("framework already started/closed")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = f.loadTopology(ctx); err != nil {
		return err
	}
	listeners := map[string]net.Listener{}
	defer func() {
		if err != nil {
			f.closed = true
			for _, l := range listeners {
				_ = l.Close()
			}
			f.cleanup()
		}
	}()
	for _, o := range f.options.Nodes {
		if f.options.LocalNodeID != "" && o.ID != f.options.LocalNodeID {
			f.urls[o.ID] = o.Endpoint
			continue
		}
		address := o.Address
		if address == "" {
			address = "127.0.0.1:0"
		}
		l := o.Listener
		var e error
		if l == nil {
			l, e = net.Listen("tcp", address)
		}
		if e != nil {
			return e
		}
		listeners[o.ID] = l
		f.urls[o.ID] = o.Endpoint
		if f.urls[o.ID] == "" {
			f.urls[o.ID] = "http://" + l.Addr().String()
		}
	}
	byNode := map[string]map[string]Replica{}
	for _, o := range f.options.Nodes {
		if _, local := listeners[o.ID]; local {
			byNode[o.ID] = map[string]Replica{}
		}
	}
	for _, s := range f.options.Shards {
		links, e := s.Topology.Links(s.Primary, s.Followers)
		if e != nil {
			return e
		}
		if err = validateLinks(s, links); err != nil {
			return err
		}
		f.replicas[s.ID] = map[string]*replica.Node{}
		members := append([]string{s.Primary}, s.Followers...)
		for id := range f.rejoins[s.ID] {
			if !rivulet.Contains(members, id) {
				members = append(members, id)
			}
		}
		for id := range f.configurations[s.ID] {
			if !rivulet.Contains(members, id) {
				members = append(members, id)
			}
		}
		for _, id := range members {
			if _, local := listeners[id]; !local {
				continue
			}
			var factory func(string) (storage.Engine, error)
			var logFactory func(string) (replication.LogStore, error)
			var boot NodeOptions
			for _, o := range f.options.Nodes {
				if o.ID == id {
					boot = o
					factory = o.OpenEngine
					logFactory = o.OpenLog
				}
			}
			engine, e := factory(s.ID)
			if e != nil {
				return e
			}
			if engine == nil {
				return fmt.Errorf("engine factory returned nil")
			}
			f.engines = append(f.engines, engine)
			role := replication.Follower
			policy := replication.AckPolicy(replication.Count(0))
			condition := replication.Condition(replication.Received{})
			var members []string
			if id == s.Primary {
				role = replication.Primary
				policy = s.AckPolicy
				condition = s.AckCondition
				members = s.Followers
			}
			var peers []replication.Peer
			for _, child := range links[id] {
				peers = append(peers, f.replicationPeer(child, s.ID))
			}
			var others []string
			for _, other := range append([]string{s.Primary}, s.Followers...) {
				if other != id {
					others = append(others, other)
				}
			}
			futureLinks, e := s.Topology.Links(id, others)
			if e != nil {
				return e
			}
			var futurePeers []replication.Peer
			for _, child := range futureLinks[id] {
				futurePeers = append(futurePeers, f.replicationPeer(child, s.ID))
			}
			promotion := &replication.PrimaryOptions{Members: others, Downstream: futurePeers, AckPolicy: s.AckPolicy, AckCondition: s.AckCondition, TimeoutPolicy: s.TimeoutPolicy}
			var log replication.LogStore
			if logFactory != nil {
				log, e = logFactory(s.ID)
				if e != nil {
					return e
				}
				if log == nil {
					return fmt.Errorf("log factory returned nil")
				}
			}
			rejoinID := f.rejoins[s.ID][id]
			if rejoinID != "" {
				role = replication.Recovering
			}
			var configuration *rivulet.ConfigurationTicket
			if value, ok := f.configurations[s.ID][id]; ok {
				configuration = &value
				role = value.Role()
			}
			var ticket *rivulet.SwitchTicket
			if v, ok := f.switches[s.ID][id]; ok {
				ticket = &v
				if f.pendingSwitch[s.ID] {
					role = replication.Maintenance
				}
			}
			n, e := replica.New(replica.Options{
				Options: replication.Options{
					ID:                id,
					Group:             s.ID,
					Epoch:             s.Epoch,
					Role:              role,
					RejoinID:          rejoinID,
					SwitchRecovery:    ticket,
					Configuration:     configuration,
					LogStore:          log,
					BatchEntries:      s.BatchEntries,
					BatchBytes:        s.BatchBytes,
					CacheEntries:      s.CacheEntries,
					CacheBytes:        s.CacheBytes,
					Recovery:          s.Recovery,
					CheckpointEntries: s.CheckpointEntries,
					MaxLogEntries:     s.MaxLogEntries,
					Members:           members,
					Downstream:        peers,
					AckPolicy:         policy,
					AckCondition:      condition,
					Timeout:           s.Timeout,
					TimeoutPolicy:     s.TimeoutPolicy,
					Promotion:         promotion,
				},
				Engine: engine,
			})
			if e != nil {
				return e
			}
			f.replicas[s.ID][id] = n
			if source := boot.OpenArchive; source != nil {
				a, reader, restoreErr := source(s.ID)
				if restoreErr != nil {
					return restoreErr
				}
				restoreErr = n.RestoreArchive(ctx, a, reader, replication.TransferOptions{})
				_ = reader.Close()
				if restoreErr != nil {
					return restoreErr
				}
			}
			byNode[id][s.ID] = &publishedReplica{Replica: n, provider: f.options.Topology, transport: f.options.Transport}
			if ticket != nil && !f.pendingSwitch[s.ID] {
				if e = byNode[id][s.ID].ReleaseSwitch(ctx, *ticket); e != nil {
					return e
				}
			}
		}
		var endpoints []Endpoint
		for _, id := range append([]string{s.Primary}, s.Followers...) {
			endpoints = append(endpoints, Endpoint{ID: id, URL: f.urls[id]})
		}
		f.clients[s.ID] = &shardExecutor{transport: f.options.Transport, endpoints: endpoints, shard: s.ID, provider: f.options.Topology}
	}
	for id, shards := range byNode {
		server, e := f.options.Transport.Serve(RPCServerOptions{Listener: listeners[id], Replicas: shards, Coordinator: f, ResolveReplica: f.replicaResolver(id)})
		if e != nil {
			return e
		}
		f.servers[id] = server
	}
	background, cancel := context.WithCancel(ctx)
	f.background = background
	f.cancel = cancel
	f.started = true
	for _, nodes := range f.replicas {
		for _, n := range nodes {
			f.wg.Add(1)
			go func(n *replica.Node) {
				defer f.wg.Done()
				ticker := time.NewTicker(f.options.ReplicationInterval)
				defer ticker.Stop()
				for {
					select {
					case <-background.Done():
						return
					case <-ticker.C:
						if status := n.Status(); status.Available {
							attempt, cancel := context.WithTimeout(background, 200*time.Millisecond)
							_ = n.Maintain(attempt)
							cancel()
						}
					}
				}
			}(n)
		}
	}
	return nil
}
func validateLinks(s ShardOptions, links map[string][]string) error {
	members := map[string]bool{s.Primary: true}
	for _, id := range s.Followers {
		members[id] = true
	}
	seen := map[string]bool{}
	var walk func(string) error
	walk = func(id string) error {
		if !members[id] || seen[id] {
			return fmt.Errorf("invalid/cyclic replication topology")
		}
		seen[id] = true
		for _, child := range links[id] {
			if err := walk(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(s.Primary); err != nil {
		return err
	}
	if len(seen) != len(members) {
		return fmt.Errorf("disconnected replication topology")
	}
	return nil
}
func (f *Framework) coordinator(external bool, journal core.Executor) *txcoord.Coordinator {
	c := &txcoord.Coordinator{Journal: journal, Participants: map[string]txn.Participant{}}
	for id, backend := range f.clients {
		c.Participants[id] = &native.Participant{Name: id, Backend: backend}
	}
	if external {
		for _, p := range f.options.Transactions.Heterogeneous.Participants {
			c.Participants[p.ID()] = p
		}
	}
	return c
}
func (f *Framework) Execute(ctx context.Context, r core.Request) (core.Record, error) {
	f.mu.Lock()
	ready := f.started && !f.closed
	f.mu.Unlock()
	if !ready {
		return core.Record{}, core.E(core.Unavailable, "framework not running")
	}
	leave, err := f.options.CoordinatorGate.EnterExecution(ctx)
	if err != nil {
		return core.Record{}, err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return core.Record{}, err
	}
	building, err := core.Call(ctx, journal, core.Command{Op: "snapshot_building"})
	if err != nil {
		return core.Record{}, err
	}
	if building.Snapshot != nil && building.Snapshot.ID != "" {
		return core.Record{}, core.E(core.InDoubt, "snapshot %s must be resumed or closed", building.Snapshot.ID)
	}

	external := false
	internal := 0
	for _, b := range r.Branches {
		if _, ok := f.clients[b.Participant]; ok {
			internal++
		} else {
			external = true
		}
	}
	if internal > 0 && !f.options.Transactions.Local {
		return core.Record{}, core.E(core.Disabled, "local transactions disabled")
	}
	if internal > 1 && !f.options.Transactions.CrossShard {
		return core.Record{}, core.E(core.Disabled, "cross-shard transactions disabled")
	}
	if external {
		if !f.options.Transactions.Heterogeneous.Enabled {
			return core.Record{}, core.E(core.Disabled, "heterogeneous transactions disabled")
		}
		return f.options.Transactions.Heterogeneous.Protocol.Execute(ctx, f.coordinator(true, journal), r)
	}
	return (txn.TwoPhaseCommit{}).Execute(ctx, f.coordinator(false, journal), r)
}
func (f *Framework) Write(ctx context.Context, id string, writes []model.Write) (core.Record, error) {
	r, err := f.options.Model.Plan(id, writes, f.options.Router)
	if err != nil {
		return core.Record{}, err
	}
	return f.Execute(ctx, r)
}
func (f *Framework) Read(ctx context.Context, shard, key string, minLSN uint64) (core.Result, error) {
	client, err := f.remoteClient()
	if err != nil {
		return core.Result{}, err
	}
	return client.Read(ctx, shard, key, minLSN)
}
func (f *Framework) Get(ctx context.Context, namespace, key string) (core.Result, error) {
	client, err := f.remoteClient()
	if err != nil {
		return core.Result{}, err
	}
	return client.Get(ctx, namespace, key)
}

// GetModel uses the same model catalog as Write and the same shard read path.
func (f *Framework) GetModel(ctx context.Context, name, namespace, key string) (core.Result, error) {
	client, err := f.remoteClient()
	if err != nil {
		return core.Result{}, err
	}
	return client.GetModel(ctx, name, namespace, key)
}
func (f *Framework) Recover(ctx context.Context) ([]core.Record, error) {
	if err := f.running(); err != nil {
		return nil, err
	}
	leave, err := f.options.CoordinatorGate.EnterRecovery(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return nil, err
	}
	return f.coordinator(f.options.Transactions.Heterogeneous.Enabled, journal).Recover(ctx)
}
func (f *Framework) Transaction(ctx context.Context, id string) (core.Record, error) {
	if err := f.running(); err != nil {
		return core.Record{}, err
	}
	journal, err := f.journalOwner(ctx)
	if err != nil {
		return core.Record{}, err
	}
	result, err := core.Call(ctx, journal, core.Command{Op: "status", ID: id})
	if err != nil {
		return core.Record{}, err
	}
	return *result.Record, nil
}
func (f *Framework) Replica(shard, node string) Replica {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.replicas[shard][node]
	if n == nil {
		return nil
	}
	return n
}
func (f *Framework) Backend(shard string) core.Executor { return f.clients[shard] }
func (f *Framework) NodeURL(id string) string           { return f.urls[id] }
func (f *Framework) Failover(ctx context.Context, s rivulet.Switch) (string, error) {
	if f.options.Failover == nil {
		return "", core.E(core.Unsupported, "failover controller not injected")
	}
	if s.Targets == nil {
		s.Targets = map[string]rivulet.Target{}
		for _, shard := range f.options.Shards {
			if shard.ID != s.Group {
				continue
			}
			for _, id := range append([]string{shard.Primary}, shard.Followers...) {
				if n := f.Replica(s.Group, id); n != nil {
					s.Targets[id] = ClusterTarget(n)
				} else {
					s.Targets[id] = RemoteTarget{Replica: f.options.Transport.Replica(Endpoint{ID: id, URL: f.urls[id]}, s.Group)}
				}
			}
		}
	}
	return f.options.Failover.Switch(ctx, s)
}
func (f *Framework) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, s := range f.servers {
		_ = s.Close(ctx)
	}
	for _, nodes := range f.replicas {
		for _, n := range nodes {
			_ = n.Close()
		}
	}
	for _, engine := range f.engines {
		_ = engine.Close()
	}
}
func (f *Framework) Close() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	if f.cancel != nil {
		f.cancel()
	}
	f.mu.Unlock()
	f.wg.Wait()
	f.cleanup()
	return nil
}
