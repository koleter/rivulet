// An application assembles Options from flags; the libraries read no config.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/httptransport"
)

type Options struct {
	ID, Address, Directory string
	Peers                  map[string]string
	Primaries              map[string]string
	AckCount               int
}

func pairs(s string) (map[string]string, error) {
	out := map[string]string{}
	if s == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok || k == "" || v == "" || out[k] != "" {
			return nil, fmt.Errorf("expected unique name=value pairs")
		}
		out[k] = v
	}
	return out, nil
}
func serve(ctx context.Context, o Options) error {
	if o.ID == "" || len(o.Primaries) == 0 {
		return fmt.Errorf("node ID and primaries required")
	}
	if _, ok := o.Peers[o.ID]; !ok {
		return fmt.Errorf("peers must include this node")
	}
	var ids []string
	for id := range o.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	groups := map[string]*r.Node{}
	defer func() {
		for _, n := range groups {
			_ = n.Close()
		}
	}()
	for group, primary := range o.Primaries {
		if _, ok := o.Peers[primary]; !ok {
			return fmt.Errorf("unknown primary %s", primary)
		}
		var members []string
		var peers []r.Peer
		role := rivulet.Follower
		policy := r.AckPolicy(r.Count(0))
		condition := r.Condition(r.Applied{})
		log := r.NewMemoryLog()
		if o.Directory != "" {
			var err error
			log, err = r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(o.Directory, hex.EncodeToString([]byte(group))+".wal")})
			if err != nil {
				return err
			}
		}
		if primary == o.ID {
			role = rivulet.Primary
			policy = r.Count(o.AckCount)
			if log.Persistent() {
				condition = r.Durable{}
			}
			for _, id := range ids {
				if id != o.ID {
					members = append(members, id)
					peers = append(peers, httptransport.NewClient(httptransport.ClientOptions{URLs: []string{o.Peers[id]}, Group: group}))
				}
			}
		}
		n, err := r.New(r.Options{ID: o.ID, Group: group, Epoch: 1, Role: role, LogStore: log, NewStateMachine: kv.New, Members: members, Downstream: peers, AckPolicy: policy, AckCondition: condition, Timeout: time.Second, BatchEntries: 64, BatchBytes: 1 << 20})
		if err != nil {
			_ = log.Close()
			return err
		}
		groups[group] = n
	}
	server, err := httptransport.Start(httptransport.ServerOptions{Address: o.Address, Groups: groups})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Close(closeCtx)
	}()
	if err = json.NewEncoder(os.Stdout).Encode(struct{ ID, URL string }{o.ID, server.URL()}); err != nil {
		return err
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-server.Errors:
			return err
		case <-ticker.C:
			for _, n := range groups {
				if n.Status().Role == rivulet.Primary {
					attempt, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					_ = n.Flush(attempt)
					cancel()
				}
			}
		}
	}
}
func run() error {
	action := flag.String("action", "serve", "serve, put, delete, get, result, status, checkpoint or flush")
	node := flag.String("node", "n1", "physical node ID")
	listen := flag.String("listen", "127.0.0.1:7101", "server address")
	dir := flag.String("dir", "", "data directory; empty selects nonpersistent memory")
	peersText := flag.String("peers", "n1=http://127.0.0.1:7101", "all node IDs and URLs")
	primariesText := flag.String("primaries", "a=n1", "shard-to-primary assignments; every node hosts all listed shards")
	acks := flag.Int("acks", 0, "required follower ACKs on each local primary")
	url := flag.String("url", "http://127.0.0.1:7101", "client endpoint")
	group := flag.String("group", "a", "client shard")
	id := flag.String("request", "", "idempotency ID for mutations or result lookup")
	key := flag.String("key", "", "KV key")
	value := flag.String("value", "", "KV value")
	min := flag.Uint64("min-lsn", 0, "minimum applied position for reads")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *action == "serve" {
		peers, err := pairs(*peersText)
		if err != nil {
			return err
		}
		primaries, err := pairs(*primariesText)
		if err != nil {
			return err
		}
		return serve(ctx, Options{ID: *node, Address: *listen, Directory: *dir, Peers: peers, Primaries: primaries, AckCount: *acks})
	}
	client := httptransport.NewClient(httptransport.ClientOptions{URLs: []string{*url}, Group: *group})
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var output any
	switch *action {
	case "put", "delete", "get", "result":
		if (*action == "put" || *action == "delete" || *action == "result") && *id == "" {
			return fmt.Errorf("request ID required")
		}
		b, _ := json.Marshal(kv.Command{ID: *id, Op: *action, Key: *key, Value: *value})
		var result r.Result
		var err error
		if *action == "get" || *action == "result" {
			result, err = client.Read(ctx, b, *min)
		} else {
			result, err = client.Execute(ctx, b)
		}
		if err != nil {
			return err
		}
		var decoded kv.Result
		if err = json.Unmarshal(result.Data, &decoded); err != nil {
			return err
		}
		if decoded.Error != "" {
			return errors.New(decoded.Error)
		}
		output = decoded
	case "status":
		s, err := client.Status(ctx)
		if err != nil {
			return err
		}
		output = s
	case "checkpoint":
		if err := client.Checkpoint(ctx); err != nil {
			return err
		}
		output = struct{ OK bool }{true}
	case "flush":
		if err := client.Flush(ctx); err != nil {
			return err
		}
		output = struct{ OK bool }{true}
	default:
		return fmt.Errorf("unknown action %s", *action)
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
