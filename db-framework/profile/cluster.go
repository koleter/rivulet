package profile

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"dbplan/cluster"
	"dbplan/cluster/controlmysql"
	"dbplan/cluster/replication"
	"dbplan/cluster/topologyhttp"
	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/policy/routing"
	"dbplan/framework/session"
	"dbplan/storage"
	_ "github.com/go-sql-driver/mysql"
)

type ClusterNode struct {
	ID       string `json:"id"`
	Endpoint string `json:"endpoint"`
}
type ClusterShard struct {
	ID        string   `json:"id"`
	Primary   string   `json:"primary"`
	Followers []string `json:"followers"`
	Epoch     uint64   `json:"epoch"`
	AckCount  int      `json:"ack_count"`
}
type RPCConfig struct {
	Token                string `json:"token"`
	Certificate          string `json:"certificate,omitempty"`
	Key                  string `json:"key,omitempty"`
	CA                   string `json:"ca,omitempty"`
	RequestTimeoutMillis int    `json:"request_timeout_ms,omitempty"`
}
type AgentEndpoint struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}
type ClusterConfig struct {
	Agents                   map[string]AgentEndpoint `json:"agents,omitempty"`
	Node                     string                   `json:"node"`
	Address                  string                   `json:"address"`
	Nodes                    []ClusterNode            `json:"nodes"`
	Shards                   []ClusterShard           `json:"shards"`
	JournalShard             string                   `json:"journal_shard"`
	TopologyURL              string                   `json:"topology_url,omitempty"`
	TopologyPath             string                   `json:"topology_path,omitempty"`
	RPC                      RPCConfig                `json:"rpc"`
	ControlMySQL             *ControlMySQLConfig      `json:"control_mysql,omitempty"`
	ReplicationTimeoutMillis int                      `json:"replication_timeout_ms,omitempty"`
}
type ControlMySQLConfig struct {
	DSNEnv    string `json:"dsn_env"`
	Namespace string `json:"namespace"`
}

func (c *ClusterConfig) validate() error {
	if c.RPC.RequestTimeoutMillis < 0 || c.RPC.RequestTimeoutMillis > 3600000 || c.ReplicationTimeoutMillis < 0 || c.ReplicationTimeoutMillis > 3600000 {
		return fmt.Errorf("RPC/replication timeouts must be 0..3600000 ms")
	}
	if c.Node == "" || len(c.Node) > 32 || len(c.Nodes) == 0 || len(c.Shards) == 0 || len(c.RPC.Token) < 16 {
		return fmt.Errorf("cluster needs node (1..32 bytes), topology and RPC token (at least 16 bytes)")
	}
	providers := 0
	if c.TopologyURL != "" {
		providers++
	}
	if c.TopologyPath != "" {
		providers++
	}
	if c.ControlMySQL != nil {
		providers++
	}
	if providers > 1 {
		return fmt.Errorf("select one topology provider")
	}
	if c.ControlMySQL != nil && (c.ControlMySQL.DSNEnv == "" || c.ControlMySQL.Namespace == "") {
		return fmt.Errorf("control MySQL DSN environment variable and namespace required")
	}
	if (c.RPC.Certificate == "") != (c.RPC.Key == "") {
		return fmt.Errorf("both RPC certificate and key required")
	}
	host, _, err := net.SplitHostPort(c.Address)
	if err != nil {
		return fmt.Errorf("cluster listen address: %w", err)
	}
	ip := net.ParseIP(host)
	if c.RPC.Certificate == "" && (ip == nil || !ip.IsLoopback()) && host != "localhost" {
		return fmt.Errorf("remote RPC listeners require TLS")
	}
	nodes := map[string]bool{}
	local := false
	for _, n := range c.Nodes {
		u, err := url.Parse(n.Endpoint)
		if n.ID == "" || len(n.ID) > 32 || nodes[n.ID] || err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("invalid cluster node")
		}
		if u.Scheme == "http" {
			ip := net.ParseIP(u.Hostname())
			if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
				return fmt.Errorf("remote cluster endpoints require HTTPS")
			}
		}
		nodes[n.ID] = true
		local = local || n.ID == c.Node
		if n.ID == c.Node && (u.Scheme == "https") != (c.RPC.Certificate != "") {
			return fmt.Errorf("local endpoint TLS differs from RPC listener")
		}
	}
	for id, agent := range c.Agents {
		u, e := url.Parse(agent.URL)
		if !nodes[id] || e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || len(agent.Token) < 16 || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("invalid node agent")
		}
		if u.Scheme == "http" {
			ip := net.ParseIP(u.Hostname())
			if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
				return fmt.Errorf("remote agents require HTTPS")
			}
		}
	}
	if !local {
		return fmt.Errorf("local node is not registered")
	}
	shards := map[string]bool{}
	for _, s := range c.Shards {
		if s.ID == "" || len(s.ID) > 64 || shards[s.ID] || !nodes[s.Primary] || s.Epoch == 0 {
			return fmt.Errorf("invalid cluster shard")
		}
		shards[s.ID] = true
		seen := map[string]bool{s.Primary: true}
		for _, id := range s.Followers {
			if !nodes[id] || seen[id] {
				return fmt.Errorf("invalid shard replica")
			}
			seen[id] = true
		}
		if err := (replication.Count(s.AckCount)).Validate(s.Followers); err != nil {
			return err
		}
	}
	if !shards[c.JournalShard] {
		return fmt.Errorf("journal shard required")
	}
	return nil
}

type authenticatedTransport struct {
	base  http.RoundTripper
	token string
}

func (t authenticatedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	copy := req.Clone(req.Context())
	copy.Header = req.Header.Clone()
	copy.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(copy)
}
func (r *Runtime) clusterOptions(base framework.Options) (framework.Options, error) {
	c := r.config.Cluster
	clientTLS := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.RPC.CA != "" {
		pem, err := os.ReadFile(c.RPC.CA)
		if err != nil {
			return base, err
		}
		clientTLS.RootCAs = x509.NewCertPool()
		if !clientTLS.RootCAs.AppendCertsFromPEM(pem) {
			return base, fmt.Errorf("invalid RPC CA")
		}
	}
	httpTransport := http.DefaultTransport.(*http.Transport).Clone()
	httpTransport.TLSClientConfig = clientTLS
	timeout := 30 * time.Second
	if c.RPC.RequestTimeoutMillis > 0 {
		timeout = time.Duration(c.RPC.RequestTimeoutMillis) * time.Millisecond
	}
	client := &http.Client{Transport: authenticatedTransport{httpTransport, c.RPC.Token}, Timeout: timeout}
	r.httpTransport = httpTransport
	middleware := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if subtle.ConstantTimeCompare([]byte(req.Header.Get("Authorization")), []byte("Bearer "+c.RPC.Token)) != 1 {
				http.Error(w, "unauthorized", 401)
				return
			}
			if r.controlStore != nil && req.Method == "POST" {
				parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
				action := parts[len(parts)-1]
				admin := action == "role" || action == "switch-release" || strings.HasPrefix(action, "rejoin-") || strings.HasPrefix(action, "recovery-") || strings.HasPrefix(action, "membership-") || strings.HasPrefix(action, "maintenance-") || strings.HasPrefix(action, "placement-") || action == "backup"
				if admin {
					var token cluster.ManagementToken
					if err := json.Unmarshal([]byte(req.Header.Get("X-DBPlan-Management")), &token); err != nil || r.controlStore.Verify(req.Context(), token) != nil {
						http.Error(w, "invalid management ownership", 403)
						return
					}
					req = req.WithContext(cluster.WithManagementToken(req.Context(), token, func(ctx context.Context) error { return r.controlStore.Verify(ctx, token) }))
				}
			}
			if req.Method == "GET" && (req.URL.Path == "/health" || req.URL.Path == "/ready" || req.URL.Path == "/metrics" || req.URL.Path == "/status") {
				r.serveDiagnostics(w, req)
				return
			}
			next.ServeHTTP(w, req)
		})
	}
	base.LocalNodeID = c.Node
	base.ControlTimeout = timeout
	base.Nodes = nil
	base.Shards = nil
	var groups []string
	for _, n := range c.Nodes {
		node := framework.NodeOptions{ID: n.ID, Endpoint: n.Endpoint}
		if n.ID == c.Node {
			node.Address = c.Address
			if c.RPC.Certificate != "" {
				certificate, err := tls.LoadX509KeyPair(c.RPC.Certificate, c.RPC.Key)
				if err != nil {
					return base, err
				}
				listener, err := tls.Listen("tcp", c.Address, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}})
				if err != nil {
					return base, err
				}
				node.Listener = listener
				r.rpcListener = listener
			}
			node.OpenEngine = func(shard string) (storage.Engine, error) {
				m, err := r.shardStorage(shard)
				if err != nil {
					return nil, err
				}
				return m.Open()
			}
			if r.modules.storage.OpenLog != nil {
				node.OpenLog = func(shard string) (replication.LogStore, error) {
					m, err := r.shardStorage(shard)
					if err != nil {
						return nil, err
					}
					return m.OpenLog()
				}
			}
		}
		base.Nodes = append(base.Nodes, node)
	}
	for _, s := range c.Shards {
		timeout := 3 * time.Second
		if c.ReplicationTimeoutMillis > 0 {
			timeout = time.Duration(c.ReplicationTimeoutMillis) * time.Millisecond
		}
		groups = append(groups, s.ID)
		condition := replication.Condition(replication.Applied{})
		if r.config.Storage.Mode == "disk" {
			condition = replication.Durable{}
		}
		base.Shards = append(base.Shards, framework.ShardOptions{ID: s.ID, Primary: s.Primary, Followers: append([]string(nil), s.Followers...), Epoch: s.Epoch, AckPolicy: replication.Count(s.AckCount), AckCondition: condition, Timeout: timeout, CheckpointEntries: 1024, MaxLogEntries: 8192})
	}
	router, err := routing.New(groups)
	if err != nil {
		return base, err
	}
	base.Router = router
	base.JournalShard = c.JournalShard
	base.Transactions.CrossShard = r.config.Transactions.Enabled
	base.Transport = framework.NewHTTPTransport(framework.HTTPOptions{Client: client, Middleware: middleware, AllowAdministration: true})
	base.Startup = framework.MaintenanceStartup{}
	switch {
	case c.ControlMySQL != nil:
		db, store, err := openControl(c.ControlMySQL)
		if err != nil {
			return base, err
		}
		r.controlDB = db
		r.controlStore = store
		base.Topology = store
	case c.TopologyURL != "":
		base.Topology = topologyhttp.NewClient(topologyhttp.ClientOptions{URL: c.TopologyURL, HTTP: client})
	case c.TopologyPath != "":
		file, err := cluster.OpenFileStore(cluster.FileStoreOptions{Path: c.TopologyPath})
		if err != nil {
			return base, err
		}
		base.Topology, err = cluster.NewStoredTopology(cluster.TopologyOptions{Store: file, ReadOnly: true})
		if err != nil {
			return base, err
		}
	default:
		topology, err := framework.TopologyFromOptions(base)
		if err != nil {
			return base, err
		}
		base.Topology, err = cluster.NewStaticTopology(topology)
		if err != nil {
			return base, err
		}
	}
	r.topology = base.Topology
	return base, nil
}
func openControl(c *ControlMySQLConfig) (*sql.DB, *controlmysql.Store, error) {
	dsn := os.Getenv(c.DSNEnv)
	if dsn == "" {
		return nil, nil, fmt.Errorf("control DSN environment variable %q is empty", c.DSNEnv)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid control DSN in environment variable %q", c.DSNEnv)
	}
	store, err := controlmysql.New(controlmysql.Options{DB: db, Namespace: c.Namespace})
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return db, store, nil
}
func (r *Runtime) shardStorage(shard string) (StorageModule, error) {
	c := r.config.Storage
	if c.Mode == "disk" {
		c.Path = filepath.Join(c.Path, "shards", hex.EncodeToString([]byte(shard)))
	}
	m, err := r.modules.storageFactory(c)
	if err != nil {
		return m, err
	}
	open := m.Open
	m.Open = func() (storage.Engine, error) {
		engine, err := open()
		if err != nil {
			return nil, err
		}
		if engine == nil {
			return nil, fmt.Errorf("nil shard engine")
		}
		if engine.Persistent() != (c.Mode == "disk") {
			_ = engine.Close()
			return nil, fmt.Errorf("shard persistence differs from storage mode")
		}
		return engine, nil
	}
	return m, nil
}
func (r *Runtime) snapshotPrefix() string {
	if r.config.Cluster == nil {
		return ""
	}
	return "node:" + hex.EncodeToString([]byte(r.config.Cluster.Node)) + ":"
}

type ownedTransactions struct {
	session.Transactions
	prefix  string
	runtime *Runtime
}

func (t ownedTransactions) Begin(ctx context.Context, id string) (session.View, error) {
	if !t.runtime.ready.Load() {
		return nil, core.E(core.Unavailable, "cluster startup/recovery is not ready")
	}
	return t.Transactions.Begin(ctx, t.prefix+id)
}

type clusterStore struct {
	*framework.Client
	r *Runtime
}

func (s clusterStore) check() error {
	if !s.r.ready.Load() {
		return core.E(core.Unavailable, "cluster startup/recovery is not ready")
	}
	return nil
}
func (s clusterStore) Get(ctx context.Context, namespace, key string) (core.Result, error) {
	if err := s.check(); err != nil {
		return core.Result{}, err
	}
	return s.Client.Get(ctx, namespace, key)
}
func (s clusterStore) WriteDirect(ctx context.Context, id string, writes []model.Write) (core.Result, error) {
	if err := s.check(); err != nil {
		return core.Result{}, err
	}
	return s.Client.WriteDirect(ctx, id, writes)
}
func (r *Runtime) bootstrap(ctx context.Context, client *framework.Client) error {
	topology, err := r.topology.Snapshot(ctx)
	if err != nil {
		return err
	}
	for _, shard := range r.config.Cluster.Shards {
		g := topology.Groups[shard.ID]
		if g.Switch != nil {
			return fmt.Errorf("cluster ownership transition pending")
		}
		primary, err := client.Replica(g.ID, g.Primary)
		if err != nil {
			return err
		}
		s, err := primary.Status(ctx)
		if err != nil {
			return err
		}
		if !s.Available || s.Role != replication.Primary || s.Epoch != g.Epoch {
			return fmt.Errorf("primary is not ready")
		}
		available := 0
		for _, id := range g.Followers {
			replica, err := client.Replica(g.ID, id)
			if err != nil {
				continue
			}
			s, err := replica.Status(ctx)
			if err == nil && s.Available && s.Role == replication.Follower && s.Epoch == g.Epoch {
				available++
			}
		}
		required := shard.AckCount
		if g.Policy != nil {
			required = g.Policy.Count
			if g.Policy.Kind == "all" {
				required = len(g.Followers)
			}
		}
		if available < required {
			return fmt.Errorf("required replication members are not ready")
		}
	}
	if err := r.finishRestore(ctx, client); err != nil {
		return err
	}
	if _, err := client.Recover(ctx); err != nil {
		return err
	}
	journal := r.config.Cluster.JournalShard
	active, err := core.Call(ctx, client.Backend(journal), core.Command{Op: "active_snapshots"})
	if err != nil {
		return err
	}
	for _, snap := range active.Snapshots {
		if strings.HasPrefix(snap.ID, r.snapshotPrefix()) {
			if err = client.CloseSnapshot(ctx, snap.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Ready reports whether startup recovery completed; availability after startup
// is additionally governed by the current topology and configured ACK policy.
func (r *Runtime) Ready() bool { return r.ready.Load() }
