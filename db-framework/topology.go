package framework

import (
	"context"
	"fmt"
	"io"
	"sort"

	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

// TopologyFromOptions creates initial runtime metadata, not a configuration file.
func TopologyFromOptions(o Options) (rivulet.Topology, error) {
	t := rivulet.Topology{Format: 1, Revision: 1, Nodes: map[string]rivulet.NodeInfo{}, Groups: map[string]rivulet.GroupInfo{}, Rejoins: map[string]rivulet.RejoinOperation{}}
	for _, n := range o.Nodes {
		t.Nodes[n.ID] = rivulet.NodeInfo{ID: n.ID, Endpoint: n.Endpoint}
	}
	for _, s := range o.Shards {
		if s.AckCondition == nil {
			return t, fmt.Errorf("ACK condition required")
		}
		t.Groups[s.ID] = rivulet.GroupInfo{ID: s.ID, Primary: s.Primary, Epoch: s.Epoch, Followers: append([]string(nil), s.Followers...), RequireDurable: s.AckCondition.NeedsDisk()}
		g := t.Groups[s.ID]
		switch policy := s.AckPolicy.(type) {
		case replication.Count:
			g.Policy = &rivulet.ReplicationPolicy{Kind: "count", Count: int(policy), Condition: s.AckCondition.Name()}
		case replication.All:
			g.Policy = &rivulet.ReplicationPolicy{Kind: "all", Condition: s.AckCondition.Name()}
		}
		t.Groups[s.ID] = g
	}
	return t, rivulet.ValidateTopology(t)
}
func snapshotTopology(ctx context.Context, p rivulet.TopologyProvider) (rivulet.Topology, error) {
	t, err := p.Snapshot(ctx)
	if err != nil {
		return t, err
	}
	return t, rivulet.ValidateTopology(t)
}
func metadataEndpoints(ctx context.Context, p rivulet.TopologyProvider, group string) ([]Endpoint, rivulet.GroupInfo, error) {
	t, err := snapshotTopology(ctx, p)
	if err != nil {
		return nil, rivulet.GroupInfo{}, err
	}
	g, ok := t.Groups[group]
	if !ok {
		return nil, rivulet.GroupInfo{}, core.E(core.NotFound, "group missing from metadata")
	}
	if groupTransitioning(t, g) {
		return nil, rivulet.GroupInfo{}, core.E(core.Unavailable, "group ownership transition is incomplete")
	}
	var out []Endpoint
	for _, id := range append([]string{g.Primary}, g.Followers...) {
		out = append(out, Endpoint{ID: id, URL: t.Nodes[id].Endpoint})
	}
	return out, g, nil
}
func (c *Client) Refresh(ctx context.Context) (*Client, error) {
	if c.options.Topology == nil {
		return c, nil
	}
	t, err := snapshotTopology(ctx, c.options.Topology)
	if err != nil {
		return nil, err
	}
	o := c.options
	o.Topology = nil
	o.Nodes = nil
	var ids []string
	for id := range t.Nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		o.Nodes = append(o.Nodes, Endpoint{ID: id, URL: t.Nodes[id].Endpoint})
	}
	o.Shards = append([]ShardRoute(nil), o.Shards...)
	for i := range o.Shards {
		g, ok := t.Groups[o.Shards[i].ID]
		if !ok {
			return nil, core.E(core.NotFound, "shard metadata missing")
		}
		if groupTransitioning(t, g) {
			return nil, core.E(core.Unavailable, "topology switch pending")
		}
		o.Shards[i].Nodes = append([]string{g.Primary}, g.Followers...)
		o.Shards[i].Primary = g.Primary
		o.Shards[i].Epoch = g.Epoch
	}
	return NewClient(o)
}

func (c *Client) metadataReplica(ctx context.Context, group, node string) (RemoteReplica, error) {
	t, err := snapshotTopology(ctx, c.options.Topology)
	if err != nil {
		return nil, err
	}
	g, ok := t.Groups[group]
	if !ok {
		return nil, core.E(core.NotFound, "metadata group missing")
	}
	for _, id := range append([]string{g.Primary}, g.Followers...) {
		if id == node {
			n := t.Nodes[id]
			return c.options.Transport.Replica(Endpoint{ID: id, URL: n.Endpoint}, group), nil
		}
	}
	return nil, core.E(core.NotFound, "metadata replica missing")
}
func (f *Framework) loadTopology(ctx context.Context) error {
	f.rejoins = map[string]map[string]string{}
	f.switches = map[string]map[string]rivulet.SwitchTicket{}
	f.pendingSwitch = map[string]bool{}
	f.configurations = map[string]map[string]rivulet.ConfigurationTicket{}
	if f.options.Topology == nil {
		return nil
	}
	t, err := snapshotTopology(ctx, f.options.Topology)
	if err != nil {
		return err
	}
	// 独立节点启动时补齐新注册的远端地址，旧配置也能在扩容后重启。
	// 新节点仅作为远端加入，不为它打开本机存储或监听。
	if f.options.LocalNodeID != "" {
		declared := map[string]bool{}
		for _, node := range f.options.Nodes {
			declared[node.ID] = true
		}
		var registered []string
		for id := range t.Nodes {
			if !declared[id] {
				registered = append(registered, id)
			}
		}
		sort.Strings(registered)
		for _, id := range registered {
			node := t.Nodes[id]
			if err = validateEndpoint(node.Endpoint); err != nil {
				return err
			}
			f.options.Nodes = append(f.options.Nodes, NodeOptions{ID: id, Endpoint: node.Endpoint})
		}
	}
	for i := range f.options.Nodes {
		n := &f.options.Nodes[i]
		meta, ok := t.Nodes[n.ID]
		if !ok {
			return fmt.Errorf("node missing from metadata")
		}
		if err = validateEndpoint(meta.Endpoint); err != nil {
			return err
		}
		n.Endpoint = meta.Endpoint
	}
	for i := range f.options.Shards {
		s := &f.options.Shards[i]
		g, ok := t.Groups[s.ID]
		if !ok {
			return fmt.Errorf("shard metadata missing")
		}
		startup := f.options.Startup
		if startup == nil {
			startup = StrictStartup{}
		}
		if err = startup.Validate(g); err != nil {
			return err
		}
		f.pendingSwitch[s.ID] = g.Switch != nil
		f.switches[s.ID] = map[string]rivulet.SwitchTicket{}
		for _, id := range append([]string{g.Primary}, g.Followers...) {
			if g.Recovering[id] == 0 && (g.Switch != nil || (g.LastSwitch != nil && id != g.LastSwitch.OldPrimary)) {
				ticket, e := g.Ticket(id)
				if e != nil {
					return e
				}
				f.switches[s.ID][id] = ticket
			}
		}
		if g.RequireDurable && !s.AckCondition.NeedsDisk() {
			return fmt.Errorf("options weaken persisted durability requirement")
		}
		s.Primary = g.Primary
		s.Followers = append([]string(nil), g.Followers...)
		s.Epoch = g.Epoch

		f.rejoins[s.ID] = map[string]string{}
		f.configurations[s.ID] = map[string]rivulet.ConfigurationTicket{}
		for id := range g.Recovering {
			if f.options.LocalNodeID != "" && id != f.options.LocalNodeID {
				continue
			}
			found := ""
			for _, op := range t.Rejoins {
				if op.Plan.Node == id && op.Plan.Group == g.ID && op.Plan.Epoch == g.Epoch && op.Plan.Source == g.Primary && (op.Stage == rivulet.RejoinFenced || op.Stage == rivulet.RejoinQuarantined || op.Stage == rivulet.RejoinSynced || op.Stage == rivulet.RejoinActivating) {
					found = op.Plan.ID
				}
			}
			if found == "" {
				if !startup.ParkRecovering() {
					return fmt.Errorf("recovering member has no fenced rejoin ticket")
				}
				found = fmt.Sprintf("park:%s:%s:%d", g.ID, id, g.Epoch)
			}
			f.rejoins[s.ID][id] = found
		}
		if g.Policy != nil {
			policy, condition, e := conditionFromPolicy(*g.Policy)
			if e != nil {
				return e
			}
			s.AckPolicy = policy
			s.AckCondition = condition
		}
		if err = s.AckPolicy.Validate(s.Followers); err != nil {
			return err
		}
		operationID := g.ChangeID
		if operationID == "" {
			operationID = g.LastChangeID
		}
		if operationID != "" {
			op, ok := t.Placements[operationID]
			if !ok {
				return fmt.Errorf("placement startup receipt missing")
			}
			if rivulet.PlacementStageNumber(op.Stage) < rivulet.PlacementStageNumber(rivulet.PlacementCutover) {
				for _, node := range op.Plan.Members() {
					if !rivulet.Contains(op.OldMembers(), node) {
						f.rejoins[s.ID][node] = op.Plan.OperationID()
					}
				}
			} else if op.Plan.ExpectedEpoch+1 == g.Epoch {
				members := op.Plan.Members()
				published := rivulet.PlacementStageNumber(op.Stage) >= rivulet.PlacementStageNumber(rivulet.PlacementPublished)
				if op.Stage != rivulet.PlacementDone {
					for _, node := range op.OldMembers() {
						if !rivulet.Contains(members, node) {
							members = append(members, node)
						}
					}
				}
				for _, node := range members {
					f.configurations[s.ID][node] = rivulet.ConfigurationTicket{Operation: op, Node: node, Published: published}
				}
			}
		}
	}
	return nil
}

type metadataPeer struct {
	provider    rivulet.TopologyProvider
	transport   Transport
	node, group string
}

func (p metadataPeer) SyncCheckpoint(ctx context.Context, frame replication.CheckpointFrame, reader io.Reader) ([]replication.Receipt, error) {
	topology, err := snapshotTopology(ctx, p.provider)
	if err != nil {
		return nil, err
	}
	node := topology.Nodes[p.node]
	target, ok := p.transport.Replica(Endpoint{ID: p.node, URL: node.Endpoint}, p.group).(replication.CheckpointPeer)
	if !ok {
		return nil, fmt.Errorf("stream checkpoint unsupported")
	}
	return target.SyncCheckpoint(ctx, frame, reader)
}
func groupTransitioning(t rivulet.Topology, g rivulet.GroupInfo) bool {
	if g.Switch != nil {
		return true
	}
	if g.ChangeID != "" {
		return rivulet.PlacementStageNumber(t.Placements[g.ChangeID].Stage) >= rivulet.PlacementStageNumber(rivulet.PlacementCutover)
	}
	return false
}

func (p metadataPeer) Sync(ctx context.Context, frame replication.Frame) ([]replication.Receipt, error) {
	t, err := snapshotTopology(ctx, p.provider)
	if err != nil {
		return nil, err
	}
	n, ok := t.Nodes[p.node]
	if !ok {
		return nil, fmt.Errorf("peer missing from metadata")
	}
	return p.transport.Replica(Endpoint{ID: n.ID, URL: n.Endpoint}, p.group).Sync(ctx, frame)
}
func (f *Framework) replicationPeer(node, group string) replication.Peer {
	if f.options.Topology != nil {
		return metadataPeer{provider: f.options.Topology, transport: f.options.Transport, node: node, group: group}
	}
	return f.options.Transport.Replica(Endpoint{ID: node, URL: f.urls[node]}, group)
}
