// manager assembles topology, failover and rejoin APIs into a standalone process.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"dbplan/framework"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/topologyhttp"
)

// Options belongs to this example application. No module reads config files.
type Options struct {
	Action, State, Listen, Platform, Group, Node, Operation string
	Peers, Groups                                           string
	Followers                                               int
	Required                                                int64
	Epoch                                                   uint64
	RequireDurable                                          bool
	Timeout                                                 time.Duration
}

func pairs(input string) (map[string]string, error) {
	out := map[string]string{}
	for _, p := range strings.Split(input, ",") {
		k, v, ok := strings.Cut(p, "=")
		if !ok || k == "" || v == "" || out[k] != "" {
			return nil, fmt.Errorf("unique name=value pairs required")
		}
		out[k] = v
	}
	return out, nil
}
func initial(o Options) (rivulet.Topology, error) {
	peers, err := pairs(o.Peers)
	if err != nil {
		return rivulet.Topology{}, err
	}
	groups, err := pairs(o.Groups)
	if err != nil {
		return rivulet.Topology{}, err
	}
	t := rivulet.Topology{Format: 1, Revision: 1, Nodes: map[string]rivulet.NodeInfo{}, Groups: map[string]rivulet.GroupInfo{}}
	var ids []string
	for id, endpoint := range peers {
		u, e := url.Parse(endpoint)
		if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return t, fmt.Errorf("invalid endpoint")
		}
		t.Nodes[id] = rivulet.NodeInfo{ID: id, Endpoint: endpoint}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if o.Followers < 0 || o.Followers >= len(ids) {
		return t, fmt.Errorf("invalid follower count")
	}
	for id, primary := range groups {
		i := sort.SearchStrings(ids, primary)
		if i == len(ids) || ids[i] != primary {
			return t, fmt.Errorf("unknown primary")
		}
		g := rivulet.GroupInfo{ID: id, Primary: primary, Epoch: 1, RequireDurable: o.RequireDurable}
		for j := 1; j <= o.Followers; j++ {
			g.Followers = append(g.Followers, ids[(i+j)%len(ids)])
		}
		t.Groups[id] = g
	}
	return t, rivulet.ValidateTopology(t)
}
func platform(o Options, ctx context.Context, action, node string, epoch uint64) error {
	if o.Platform == "" {
		return fmt.Errorf("platform URL required for real process fencing/startup")
	}
	u, err := url.Parse(o.Platform)
	if err != nil {
		return err
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/" + action
	q := u.Query()
	q.Set("node", node)
	q.Set("epoch", fmt.Sprint(epoch))
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("platform %s HTTP %d", action, resp.StatusCode)
	}
	return nil
}
func run(ctx context.Context, o Options) error {
	if o.State == "" {
		return fmt.Errorf("state path required")
	}
	if err := os.MkdirAll(filepath.Dir(o.State), 0700); err != nil {
		return err
	}
	file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: o.State})
	if err != nil {
		return err
	}
	store, err := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file, ReadOnly: o.Action == "serve" || o.Action == "status"})
	if err != nil {
		return err
	}
	owner := rivulet.FileOwnership{Path: o.State + ".lock"}
	if o.Action == "init" {
		release, err := owner.Acquire(ctx)
		if err != nil {
			return err
		}
		defer release()
		t, err := initial(o)
		if err != nil {
			return err
		}
		return store.CompareAndSwap(ctx, 0, t)
	}
	if o.Action == "serve" {
		t, err := store.Snapshot(ctx)
		if err != nil {
			return err
		}
		if err = rivulet.ValidateTopology(t); err != nil {
			return err
		}
		l, err := net.Listen("tcp", o.Listen)
		if err != nil {
			return err
		}
		s := &http.Server{Handler: topologyhttp.NewHandler(store), ReadHeaderTimeout: 5 * time.Second}
		done := make(chan error, 1)
		go func() { done <- s.Serve(l) }()
		fmt.Println("topology: http://" + l.Addr().String())
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return s.Shutdown(shutdown)
		case err := <-done:
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	t, err := store.Snapshot(ctx)
	if err != nil {
		return err
	}
	if err = rivulet.ValidateTopology(t); err != nil {
		return err
	}
	transport := framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: true})
	if o.Action == "status" {
		type status struct {
			Topology rivulet.Topology
			Replicas map[string]map[string]any
		}
		out := status{Topology: t, Replicas: map[string]map[string]any{}}
		for id, g := range t.Groups {
			out.Replicas[id] = map[string]any{}
			for _, node := range append([]string{g.Primary}, g.Followers...) {
				s, e := transport.Replica(framework.Endpoint{ID: node, URL: t.Nodes[node].Endpoint}, id).Status(ctx)
				if e != nil {
					out.Replicas[id][node] = e.Error()
				} else {
					out.Replicas[id][node] = s
				}
			}
		}
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	var groups []string
	for id := range t.Groups {
		groups = append(groups, id)
	}
	sort.Strings(groups)
	router, err := routing.New(groups)
	if err != nil {
		return err
	}
	co := framework.ClientOptions{Model: kv.Model{}, Router: router, JournalShard: groups[0], Topology: store, Transport: transport}
	for id, n := range t.Nodes {
		co.Nodes = append(co.Nodes, framework.Endpoint{ID: id, URL: n.Endpoint})
	}
	for id, g := range t.Groups {
		co.Shards = append(co.Shards, framework.ShardRoute{ID: id, Nodes: append([]string{g.Primary}, g.Followers...)})
	}
	c, err := framework.NewClient(co)
	if err != nil {
		return err
	}
	backend, err := framework.NewRejoinBackend(framework.RejoinBackendOptions{Client: c, Start: func(ctx context.Context, p rivulet.RejoinPlan) error {
		return platform(o, ctx, "start", p.Node, p.Epoch)
	}})
	if err != nil {
		return err
	}
	m, err := framework.NewManager(framework.ManagerOptions{Store: store, Ownership: owner, Transport: transport, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) {
		if o.Required < 0 {
			return 0, fmt.Errorf("switch requires explicit -required commit evidence")
		}
		return uint64(o.Required), nil
	}), Fencer: rivulet.FenceFunc(func(ctx context.Context, id string, epoch uint64) error { return platform(o, ctx, "fence", id, epoch) }), Start: func(ctx context.Context, id string) error { return platform(o, ctx, "start", id, 0) }, Rejoin: backend})
	if err != nil {
		return err
	}
	var out any
	switch o.Action {
	case "switch":
		if o.Required < 0 || o.Epoch == 0 {
			return fmt.Errorf("explicit -epoch and -required commit evidence required")
		}
		out, err = m.Switch(ctx, o.Group, o.Epoch, uint64(o.Required))
	case "resume":
		out, err = m.ResumeSwitch(ctx, o.Group)
	case "rejoin":
		out, err = m.Rejoin(ctx, o.Operation, o.Group, o.Node)
	default:
		return fmt.Errorf("unknown action")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
func main() {
	var o Options
	flag.StringVar(&o.Action, "action", "status", "init, serve, status, switch, resume or rejoin")
	flag.StringVar(&o.State, "state", "", "durable topology state path")
	flag.StringVar(&o.Listen, "listen", "127.0.0.1:7300", "read-only topology listen address")
	flag.StringVar(&o.Platform, "platform-url", "", "business platform endpoint for POST /fence and /start")
	flag.StringVar(&o.Group, "group", "a", "replication group")
	flag.StringVar(&o.Node, "node", "", "rejoining node")
	flag.StringVar(&o.Operation, "operation", "", "stable rejoin operation ID")
	flag.StringVar(&o.Peers, "peers", "n1=http://127.0.0.1:7201,n2=http://127.0.0.1:7202,n3=http://127.0.0.1:7203", "initial node endpoints")
	flag.StringVar(&o.Groups, "primaries", "a=n1,b=n2,c=n3", "initial shard primaries")
	flag.IntVar(&o.Followers, "followers", 2, "initial cyclic follower count")
	flag.Uint64Var(&o.Epoch, "epoch", 0, "observed epoch for a switch; repeating it resumes the same switch")
	flag.Int64Var(&o.Required, "required", -1, "proven committed prefix for a new switch; never inferred from timeout")
	flag.BoolVar(&o.RequireDurable, "durable", true, "require durable replica evidence")
	flag.DurationVar(&o.Timeout, "timeout", 30*time.Second, "management operation deadline")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, o); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
