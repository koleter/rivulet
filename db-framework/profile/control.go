package profile

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"dbplan/cluster"
	"dbplan/cluster/replication"
	"dbplan/framework"
	"dbplan/framework/policy/routing"
)

// Control assembles trusted administration clients independently of data-node
// lifecycles. The SQL listener remains the business application boundary.
type Control struct {
	Config     Config
	Store      cluster.TopologyStore
	Ownership  cluster.ManagementOwnership
	Client     *framework.Client
	db         *sql.DB
	http       *http.Transport
	httpClient *http.Client
	transport  framework.Transport
	initialize func(context.Context) error
}

func OpenControl(c Config, registry *Registry) (*Control, error) {
	m, err := resolve(&c, registry)
	if err != nil {
		return nil, err
	}
	if c.Cluster == nil {
		return nil, fmt.Errorf("cluster configuration required")
	}
	cc := c.Cluster
	control := &Control{Config: c}
	success := false
	defer func() {
		if !success {
			_ = control.Close()
		}
	}()
	switch {
	case cc.ControlMySQL != nil:
		db, store, err := openControl(cc.ControlMySQL)
		if err != nil {
			return nil, err
		}
		control.db = db
		control.Store = store
		control.Ownership = store
		control.initialize = store.Initialize
	case cc.TopologyPath != "":
		if err = os.MkdirAll(filepath.Dir(cc.TopologyPath), 0700); err != nil {
			return nil, err
		}
		file, err := cluster.OpenFileStore(cluster.FileStoreOptions{Path: cc.TopologyPath})
		if err != nil {
			return nil, err
		}
		store, err := cluster.NewStoredTopology(cluster.TopologyOptions{Store: file})
		if err != nil {
			return nil, err
		}
		control.Store = store
		control.Ownership = cluster.FileOwnership{Path: cc.TopologyPath + ".lock"}
	default:
		return nil, fmt.Errorf("management needs control_mysql or topology_path; topology_url is read-only")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if cc.RPC.CA != "" {
		pem, err := os.ReadFile(cc.RPC.CA)
		if err != nil {
			return nil, err
		}
		tlsConfig.RootCAs = x509.NewCertPool()
		if !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("invalid RPC CA")
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	control.http = transport
	httpClient := &http.Client{Transport: authenticatedTransport{base: transport, token: cc.RPC.Token}}
	control.httpClient = httpClient
	var ids []string
	options := framework.ClientOptions{JournalShard: cc.JournalShard, Model: m.model.Model, Topology: control.Store, Transport: framework.NewHTTPTransport(framework.HTTPOptions{Client: httpClient, AllowAdministration: true})}
	if cc.RPC.RequestTimeoutMillis > 0 {
		options.ControlTimeout = time.Duration(cc.RPC.RequestTimeoutMillis) * time.Millisecond
	}
	control.transport = options.Transport
	for _, n := range cc.Nodes {
		options.Nodes = append(options.Nodes, framework.Endpoint{ID: n.ID, URL: n.Endpoint})
	}
	for _, s := range cc.Shards {
		ids = append(ids, s.ID)
		options.Shards = append(options.Shards, framework.ShardRoute{ID: s.ID, Nodes: append([]string{s.Primary}, s.Followers...)})
	}
	options.Router, err = routing.New(ids)
	if err != nil {
		return nil, err
	}
	control.Client, err = framework.NewClient(options)
	if err != nil {
		return nil, err
	}
	success = true
	return control, nil
}
func (c *Control) Close() error {
	if c.http != nil {
		c.http.CloseIdleConnections()
	}
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}
func (c *Control) Initialize(ctx context.Context) error {
	if c.initialize != nil {
		if err := c.initialize(ctx); err != nil {
			return err
		}
	}
	owned, release, err := cluster.AcquireManagement(ctx, c.Ownership)
	if err != nil {
		return err
	}
	defer release()
	backup, err := openRestore(c.Config)
	if err != nil {
		return err
	}
	t := cluster.Topology{Format: 1, Revision: 1, Nodes: map[string]cluster.NodeInfo{}, Groups: map[string]cluster.GroupInfo{}, Rejoins: map[string]cluster.RejoinOperation{}}
	for _, n := range c.Config.Cluster.Nodes {
		t.Nodes[n.ID] = cluster.NodeInfo{ID: n.ID, Endpoint: n.Endpoint}
	}
	for _, s := range c.Config.Cluster.Shards {
		condition := "applied"
		if c.Config.Storage.Mode == "disk" {
			condition = "durable"
		}
		if backup != nil {
			epoch, ok := backup.Epoch(s.ID)
			if !ok || epoch == ^uint64(0) {
				return fmt.Errorf("invalid backup epoch")
			}
			if s.Epoch <= epoch {
				s.Epoch = epoch + 1
			}
		}
		t.Groups[s.ID] = cluster.GroupInfo{ID: s.ID, Primary: s.Primary, Followers: append([]string(nil), s.Followers...), Epoch: s.Epoch, RequireDurable: condition == "durable", Policy: &cluster.ReplicationPolicy{Kind: "count", Count: s.AckCount, Condition: condition}}
	}
	return c.Store.CompareAndSwap(owned, 0, t)
}
func (c *Control) RegisterNode(ctx context.Context, node cluster.NodeInfo) error {
	owned, release, err := cluster.AcquireManagement(ctx, c.Ownership)
	if err != nil {
		return err
	}
	defer release()
	t, err := c.Store.Snapshot(owned)
	if err != nil {
		return err
	}
	if existing, ok := t.Nodes[node.ID]; ok {
		if existing == node {
			return nil
		}
		return fmt.Errorf("node already registered with different endpoint")
	}
	revision := t.Revision
	t.Nodes[node.ID] = node
	t.Revision++
	return c.Store.CompareAndSwap(owned, revision, t)
}
func (c *Control) PlacementManager(start func(context.Context, string) error, budget replication.TransferOptions) (*framework.Manager, error) {
	backend, err := framework.NewPlacementBackend(framework.PlacementBackendOptions{Client: c.Client, Start: start, Transfer: budget})
	if err != nil {
		return nil, err
	}
	return framework.NewManager(framework.ManagerOptions{Store: c.Store, Ownership: c.Ownership, Placement: backend, Transport: c.transport, NodeHealth: c.nodeHealth})
}
func (c *Control) nodeHealth(ctx context.Context, node string) error {
	topology, err := c.Store.Snapshot(ctx)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, "GET", topology.Nodes[node].Endpoint+"/ready", nil)
	if err != nil {
		return err
	}
	response, err := c.httpClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return fmt.Errorf("node not ready")
	}
	return nil
}
