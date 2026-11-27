// clusterkv demonstrates a framework server per process and a storage-free client.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/topologyhttp"
)

type Options struct {
	Node, Listen, Directory string
	TopologyURL             string
	Peers, Primaries        map[string]string
	Followers, Acks         int
	Admin                   bool
	Maintenance             bool
}

func pairs(s string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok || k == "" || v == "" || out[k] != "" {
			return nil, fmt.Errorf("expected unique name=value pairs")
		}
		out[k] = v
	}
	return out, nil
}
func assemble(o Options) (framework.Options, framework.ClientOptions, error) {
	var ids, groups []string
	for id := range o.Peers {
		ids = append(ids, id)
	}
	for id := range o.Primaries {
		groups = append(groups, id)
	}
	sort.Strings(ids)
	sort.Strings(groups)
	if len(groups) == 0 || o.Followers < 0 || o.Followers >= len(ids) || o.Acks < 0 || o.Acks > o.Followers {
		return framework.Options{}, framework.ClientOptions{}, fmt.Errorf("invalid replica or ACK count")
	}
	router, err := routing.New(groups)
	if err != nil {
		return framework.Options{}, framework.ClientOptions{}, err
	}
	transport := framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: o.Admin})
	server := framework.Options{Model: kv.Model{}, Router: router, JournalShard: groups[0], Transport: transport, Transactions: txn.Options{Local: true, CrossShard: true}}
	if o.Maintenance {
		server.Startup = framework.MaintenanceStartup{}
	}
	client := framework.ClientOptions{Model: kv.Model{}, Router: router, JournalShard: groups[0], Transport: transport}
	if o.TopologyURL != "" {
		provider := topologyhttp.NewClient(topologyhttp.ClientOptions{URL: o.TopologyURL})
		server.Topology = provider
		client.Topology = provider
	}
	for _, id := range ids {
		e := o.Peers[id]
		parsed, err := url.Parse(e)
		if err != nil || parsed.Host == "" {
			return server, client, fmt.Errorf("invalid peer URL")
		}
		n := framework.NodeOptions{ID: id, Endpoint: e}
		if id == o.Node {
			n.Address = o.Listen
			if n.Address == "" {
				n.Address = parsed.Host
			}
			n.OpenEngine = func(shard string) (storage.Engine, error) {
				if o.Directory == "" {
					return storage.NewMemory(), nil
				}
				return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(o.Directory, hex.EncodeToString([]byte(shard))+".db")})
			}
		}
		server.Nodes = append(server.Nodes, n)
		client.Nodes = append(client.Nodes, framework.Endpoint{ID: id, URL: e})
	}
	for _, group := range groups {
		primary := o.Primaries[group]
		index := sort.SearchStrings(ids, primary)
		if index == len(ids) || ids[index] != primary {
			return server, client, fmt.Errorf("unknown primary")
		}
		var followers []string
		for i := 1; i <= o.Followers; i++ {
			followers = append(followers, ids[(index+i)%len(ids)])
		}
		condition := replication.Condition(replication.Applied{})
		if o.Directory != "" {
			condition = replication.Durable{}
		}
		server.Shards = append(server.Shards, framework.ShardOptions{ID: group, Primary: primary, Followers: followers, Epoch: 1, AckPolicy: replication.Count(o.Acks), AckCondition: condition, Timeout: time.Second})
		client.Shards = append(client.Shards, framework.ShardRoute{ID: group, Nodes: append([]string{primary}, followers...)})
	}
	return server, client, nil
}
func run() error {
	action := flag.String("action", "serve", "serve, write, transaction, read, status, recover or checkpoint")
	node := flag.String("node", "n1", "local physical node")
	listen := flag.String("listen", "", "listen address; defaults to local peer URL host")
	dir := flag.String("dir", "", "local storage directory; empty selects memory")
	peers := flag.String("peers", "n1=http://127.0.0.1:7201,n2=http://127.0.0.1:7202,n3=http://127.0.0.1:7203", "node endpoints")
	primaries := flag.String("primaries", "a=n1,b=n2,c=n3", "shard primaries; first sorted shard is the journal")
	followers := flag.Int("followers", 2, "replicas per shard, selected cyclically after primary")
	acks := flag.Int("acks", 1, "required follower ACKs")
	topologyURL := flag.String("topology-url", "", "authoritative read-only topology endpoint")
	maintenance := flag.Bool("maintenance", false, "allow control-only cold recovery of durable topology transitions")
	admin := flag.Bool("admin", false, "allow trusted replica administration RPC")
	id := flag.String("request", "", "transaction/idempotency ID")
	namespace := flag.String("namespace", "example", "KV namespace")
	key := flag.String("key", "hello", "KV key")
	value := flag.String("value", "world", "KV value")
	shard := flag.String("shard", "", "explicit read shard; checkpoint defaults to journal shard")
	flag.Parse()
	ps, err := pairs(*peers)
	if err != nil {
		return err
	}
	prim, err := pairs(*primaries)
	if err != nil {
		return err
	}
	so, co, err := assemble(Options{TopologyURL: *topologyURL, Node: *node, Listen: *listen, Directory: *dir, Peers: ps, Primaries: prim, Followers: *followers, Acks: *acks, Admin: *admin, Maintenance: *maintenance})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *action == "serve" {
		s, err := framework.NewServer(framework.ServerOptions{NodeID: *node, Options: so})
		if err != nil {
			return err
		}
		if err = s.Start(ctx); err != nil {
			return err
		}
		defer s.Close()
		if err = json.NewEncoder(os.Stdout).Encode(struct{ ID, URL string }{*node, s.NodeURL(*node)}); err != nil {
			return err
		}
		<-ctx.Done()
		return nil
	}
	c, err := framework.NewClient(co)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var output any
	switch *action {
	case "write":
		output, err = c.Write(ctx, *id, []model.Write{{Namespace: *namespace, Key: *key, Value: []byte(*value)}})
	case "transaction":
		r := core.Request{ID: *id}
		for _, s := range co.Shards {
			r.Branches = append(r.Branches, core.Branch{Participant: s.ID, Mutations: []core.Mutation{{Key: kv.Key(*namespace, *key+"-"+s.ID), Value: []byte(*value)}}})
		}
		output, err = c.Execute(ctx, r)
	case "read":
		if *shard == "" {
			output, err = c.Get(ctx, *namespace, *key)
		} else {
			output, err = c.Read(ctx, *shard, kv.Key(*namespace, *key), 0)
		}
	case "status":
		output, err = c.Transaction(ctx, *id)
	case "recover":
		output, err = c.Recover(ctx)
	case "checkpoint":
		var peer framework.RemoteReplica
		group := *shard
		if group == "" {
			group = co.JournalShard
		}
		peer, err = c.Replica(group, *node)
		if err == nil {
			err = peer.Checkpoint(ctx)
		}
		output = struct{ OK bool }{err == nil}
	default:
		return fmt.Errorf("unknown action")
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
