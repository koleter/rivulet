package framework

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/internal/replica"
	"dbplan/framework/model"
	"dbplan/framework/policy/routing"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type ShardRoute struct {
	ID         string
	Primary    string   // optional authoritative assignment; populated by metadata
	Epoch      uint64   // zero keeps legacy role discovery
	Nodes      []string // preferred primary first; actual role is obtained from Status
	ReadPolicy routing.ReadPolicy
}

func controlTimeout(value time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return 3 * time.Second
}

type ClientOptions struct {
	Nodes          []Endpoint
	Shards         []ShardRoute
	JournalShard   string
	Model          model.Plugin // match the runtime's single model or static model.Catalog and codec versions
	Router         model.Router
	Transport      Transport
	Topology       rivulet.TopologyProvider
	ControlTimeout time.Duration
}

// Client owns no listeners, engines or coordinator state. All transaction
// execution and recovery are sent to the journal primary's shared coordinator.
type Client struct {
	options ClientOptions
	nodes   map[string]Endpoint
	shards  map[string]ShardRoute
}

func validateEndpoint(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || (u.Host == "" && u.Path == "" && u.Opaque == "") || ((u.Scheme == "http" || u.Scheme == "https") && u.Host == "") || u.RawQuery != "" || u.Fragment != "" {
		return core.E(core.Invalid, "invalid RPC endpoint %q", raw)
	}
	return nil
}
func NewClient(o ClientOptions) (*Client, error) {
	if o.Model == nil || o.Router == nil || len(o.Nodes) == 0 || len(o.Shards) == 0 {
		return nil, core.E(core.Invalid, "model, router, endpoints and shard routes required")
	}
	if o.Transport == nil {
		o.Transport = NewHTTPTransport(HTTPOptions{})
	}
	o.Nodes = append([]Endpoint(nil), o.Nodes...)
	o.Shards = append([]ShardRoute(nil), o.Shards...)
	c := &Client{options: o, nodes: map[string]Endpoint{}, shards: map[string]ShardRoute{}}
	for _, e := range o.Nodes {
		if e.ID == "" || c.nodes[e.ID].ID != "" {
			return nil, core.E(core.Invalid, "unique endpoint IDs required")
		}
		if err := validateEndpoint(e.URL); err != nil {
			return nil, err
		}
		c.nodes[e.ID] = e
	}
	for i := range c.options.Shards {
		s := &c.options.Shards[i]
		if s.ID == "" || len(s.Nodes) == 0 || c.shards[s.ID].ID != "" {
			return nil, core.E(core.Invalid, "unique nonempty shard routes required")
		}
		s.Nodes = append([]string(nil), s.Nodes...)
		seen := map[string]bool{}
		for _, id := range s.Nodes {
			if seen[id] || c.nodes[id].ID == "" {
				return nil, core.E(core.Invalid, "invalid route member")
			}
			seen[id] = true
		}
		if s.Primary != "" && !seen[s.Primary] {
			return nil, core.E(core.Invalid, "authoritative primary missing from route")
		}
		if s.ReadPolicy == nil {
			s.ReadPolicy = routing.PrimaryRead{}
		}
		c.shards[s.ID] = *s
	}
	if c.shards[o.JournalShard].ID == "" {
		return nil, core.E(core.Invalid, "journal route required")
	}
	return c, nil
}
func (c *Client) endpoints(shard string) []Endpoint {
	var out []Endpoint
	for _, id := range c.shards[shard].Nodes {
		out = append(out, c.nodes[id])
	}
	return out
}
func isCode(err error, code core.Code) bool {
	var e *core.Error
	return errors.As(err, &e) && e.Code == code
}

type shardExecutor struct {
	transport Transport
	endpoints []Endpoint
	shard     string
	provider  rivulet.TopologyProvider
	primary   string
	epoch     uint64
}

func (s *shardExecutor) Execute(ctx context.Context, command core.Command) (core.Result, error) {
	if s.provider != nil {
		endpoints, group, err := metadataEndpoints(ctx, s.provider, s.shard)
		if err != nil {
			return core.Result{}, err
		}
		copy := *s
		copy.endpoints = endpoints
		copy.provider = nil
		copy.primary = group.Primary
		copy.epoch = group.Epoch
		return copy.Execute(ctx, command)
	}
	for _, e := range s.endpoints {
		if err := ctx.Err(); err != nil {
			return core.Result{}, err
		}
		peer := s.transport.Replica(e, s.shard)
		status, err := peer.Status(ctx)
		if err != nil || !status.Available || status.Role != replication.Primary || status.ID != e.ID || status.Group != s.shard || (s.primary != "" && e.ID != s.primary) || (s.epoch != 0 && status.Epoch != s.epoch) {
			continue
		}
		result, err := peer.Execute(ctx, command)
		if isCode(err, core.NotLeader) {
			continue
		}
		// No transparent retry after a command may have reached a primary.
		return result, err
	}
	return core.Result{}, core.E(core.Unavailable, "no available primary for shard %s", s.shard)
}
func (c *Client) Backend(shard string) core.Executor {
	route := c.shards[shard]
	return &shardExecutor{primary: route.Primary, epoch: route.Epoch, transport: c.options.Transport, endpoints: c.endpoints(shard), shard: shard, provider: c.options.Topology}
}
func (c *Client) Replica(shard, node string) (RemoteReplica, error) {
	if c.options.Topology != nil {
		ctx, cancel := context.WithTimeout(context.Background(), controlTimeout(c.options.ControlTimeout))
		defer cancel()
		return c.metadataReplica(ctx, shard, node)
	}
	for _, id := range c.shards[shard].Nodes {
		if id == node {
			return c.options.Transport.Replica(c.nodes[id], shard), nil
		}
	}
	return nil, core.E(core.NotFound, "replica not in route")
}
func (c *Client) owner(ctx context.Context) (CoordinatorService, error) {
	route := c.shards[c.options.JournalShard]
	for _, e := range c.endpoints(c.options.JournalShard) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s, err := c.options.Transport.Replica(e, c.options.JournalShard).Status(ctx)
		if err == nil && s.Available && s.Role == replication.Primary && s.ID == e.ID && s.Group == c.options.JournalShard && (route.Primary == "" || route.Primary == e.ID) && (route.Epoch == 0 || route.Epoch == s.Epoch) {
			return c.options.Transport.Coordinator(e), nil
		}
	}
	return nil, core.E(core.Unavailable, "journal primary unavailable")
}
func (c *Client) Execute(ctx context.Context, r core.Request) (core.Record, error) {
	if c.options.Topology != nil {
		view, err := c.Refresh(ctx)
		if err != nil {
			return core.Record{}, err
		}
		return view.Execute(ctx, r)
	}
	r, err := core.Normalize(r)
	if err != nil {
		return core.Record{}, err
	}
	owner, err := c.owner(ctx)
	if err != nil {
		return core.Record{}, err
	}
	record, err := owner.Execute(ctx, r)
	if err == nil && (!validRecord(record) || !record.Done || record.State != core.Committed || record.Request.ID != r.ID || record.Digest != core.Digest(r)) {
		return record, core.E(core.InDoubt, "coordinator returned an invalid success record")
	}
	return record, mutationOutcome(err)
}
func mutationOutcome(err error) error {
	if err == nil {
		return nil
	}
	var e *core.Error
	if errors.As(err, &e) && e.Code != core.Unavailable {
		return err
	}
	return core.E(core.InDoubt, "remote coordinator outcome unknown: %v", err)
}
func (c *Client) Recover(ctx context.Context) ([]core.Record, error) {
	if c.options.Topology != nil {
		view, err := c.Refresh(ctx)
		if err != nil {
			return nil, err
		}
		return view.Recover(ctx)
	}
	owner, err := c.owner(ctx)
	if err != nil {
		return nil, err
	}
	records, err := owner.Recover(ctx)
	if err == nil {
		for _, record := range records {
			if !validRecord(record) || !record.Done {
				return records, core.E(core.InDoubt, "coordinator returned an invalid recovery record")
			}
		}
	}
	return records, mutationOutcome(err)
}
func (c *Client) Transaction(ctx context.Context, id string) (core.Record, error) {
	if c.options.Topology != nil {
		view, err := c.Refresh(ctx)
		if err != nil {
			return core.Record{}, err
		}
		return view.Transaction(ctx, id)
	}
	owner, err := c.owner(ctx)
	if err != nil {
		return core.Record{}, err
	}
	record, err := owner.Transaction(ctx, id)
	if err == nil && (record.Request.ID != id || !validRecord(record)) {
		return record, core.E(core.Unavailable, "coordinator returned an invalid transaction record")
	}
	return record, err
}
func validRecord(record core.Record) bool {
	r, err := core.Normalize(record.Request)
	if err != nil || core.Digest(r) != record.Digest {
		return false
	}
	switch record.State {
	case core.Preparing:
		return !record.Done
	case core.Committed, core.RolledBack:
		return true
	}
	return false
}
func (c *Client) Write(ctx context.Context, id string, writes []model.Write) (core.Record, error) {
	r, err := c.options.Model.Plan(id, writes, c.options.Router)
	if err != nil {
		return core.Record{}, err
	}
	return c.Execute(ctx, r)
}
func (c *Client) Read(ctx context.Context, shard, key string, min uint64) (core.Result, error) {
	if c.options.Topology != nil {
		view, err := c.Refresh(ctx)
		if err != nil {
			return core.Result{}, err
		}
		return view.Read(ctx, shard, key, min)
	}
	route, ok := c.shards[shard]
	if !ok {
		return core.Result{}, core.E(core.NotFound, "unknown shard")
	}
	var candidates []routing.Replica
	for _, e := range c.endpoints(shard) {
		start := time.Now()
		s, err := c.options.Transport.Replica(e, shard).Status(ctx)
		if err == nil && s.Available && s.ID == e.ID && s.Group == shard && (route.Epoch == 0 || route.Epoch == s.Epoch) && (route.Primary == "" || (s.Role == replication.Primary) == (route.Primary == e.ID)) {
			candidates = append(candidates, routing.Replica{ID: e.ID, Primary: s.Role == replication.Primary, Healthy: true, Applied: s.Applied, LatencyNanos: time.Since(start).Nanoseconds()})
		}
	}
	chosen, err := route.ReadPolicy.Select(candidates, min)
	if err != nil {
		return core.Result{}, err
	}
	return c.options.Transport.Replica(c.nodes[chosen.ID], shard).Read(ctx, core.Command{Op: "get", Key: key}, min)
}
func (c *Client) Get(ctx context.Context, namespace, key string) (core.Result, error) {
	return c.GetModel(ctx, "", namespace, key)
}

// GetModel resolves a registered model point key in the same native runtime.
func (c *Client) GetModel(ctx context.Context, name, namespace, key string) (core.Result, error) {
	encoded, err := model.ResolveKey(c.options.Model, name, namespace, key)
	if err != nil {
		return core.Result{}, err
	}
	return c.Read(ctx, c.options.Router.Route(encoded), encoded, 0)
}

func (f *Framework) running() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.started || f.closed {
		return core.E(core.Unavailable, "framework not running")
	}
	return nil
}
func (f *Framework) remoteClient() (*Client, error) {
	if err := f.running(); err != nil {
		return nil, err
	}
	o := ClientOptions{JournalShard: f.options.JournalShard, Model: f.options.Model, Router: f.options.Router, Transport: f.options.Transport, Topology: f.options.Topology, ControlTimeout: f.options.ControlTimeout}
	for _, n := range f.options.Nodes {
		o.Nodes = append(o.Nodes, Endpoint{ID: n.ID, URL: f.urls[n.ID]})
	}
	for _, s := range f.options.Shards {
		o.Shards = append(o.Shards, ShardRoute{ID: s.ID, Nodes: append([]string{s.Primary}, s.Followers...), ReadPolicy: s.ReadPolicy})
	}
	return NewClient(o)
}

// Client creates a storage-free handle with the runtime's resolved endpoints.
func (f *Framework) Client() (*Client, error) { return f.remoteClient() }

type epochJournal struct {
	node  *replica.Node
	epoch uint64
}

func (j epochJournal) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	return j.node.ExecuteAtEpoch(ctx, c, j.epoch)
}
func (f *Framework) journalOwner(ctx context.Context) (core.Executor, error) {
	if err := f.running(); err != nil {
		return nil, err
	}
	var expected rivulet.GroupInfo
	if f.options.Topology != nil {
		ctx, cancel := context.WithTimeout(ctx, controlTimeout(f.options.ControlTimeout))
		defer cancel()
		t, err := snapshotTopology(ctx, f.options.Topology)
		if err != nil {
			return nil, err
		}
		expected = t.Groups[f.options.JournalShard]
		if groupTransitioning(t, expected) {
			return nil, core.E(core.Unavailable, "ownership transition pending")
		}
	}
	var owner *replica.Node
	var epoch uint64
	f.mu.Lock()
	var replicas []*replica.Node
	for _, n := range f.replicas[f.options.JournalShard] {
		replicas = append(replicas, n)
	}
	f.mu.Unlock()
	for _, n := range replicas {
		s := n.Status()
		if s.Available && s.Role == replication.Primary && (expected.ID == "" || (expected.Primary == s.ID && expected.Epoch == s.Epoch)) {
			if owner != nil {
				return nil, fmt.Errorf("multiple local journal primaries")
			}
			owner = n
			epoch = s.Epoch
		}
	}
	if owner == nil {
		return nil, core.E(core.NotLeader, "this node does not own the journal primary")
	}
	return epochJournal{node: owner, epoch: epoch}, nil
}
