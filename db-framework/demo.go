package framework

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	core "dbplan/framework/api"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

// Demo uses real HTTP/TCP replication. Options live in business code; temporary
// engine files contain runtime data, never configuration.
func Demo(ctx context.Context, out io.Writer) error {
	dir, err := os.MkdirTemp("", "dbplan-primary-replica-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	router, err := routing.New([]string{"a", "b", "c"})
	if err != nil {
		return err
	}
	o := Options{Model: kv.Model{}, Router: router, JournalShard: "a", Transactions: txn.Options{Local: true, CrossShard: true}}
	for _, id := range []string{"n1", "n2", "n3"} {
		id := id
		o.Nodes = append(o.Nodes, NodeOptions{ID: id, OpenEngine: func(shard string) (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, id, shard+".db")})
		}})
	}
	for i, id := range []string{"a", "b", "c"} {
		primary := o.Nodes[i].ID
		var followers []string
		for _, n := range o.Nodes {
			if n.ID != primary {
				followers = append(followers, n.ID)
			}
		}
		o.Shards = append(o.Shards, ShardOptions{ID: id, Primary: primary, Followers: followers, Epoch: 1, AckPolicy: replication.Count(1), AckCondition: replication.Durable{}, Timeout: time.Second})
	}
	f, err := New(o)
	if err != nil {
		return err
	}
	if err = f.Start(ctx); err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(out, "started: 3 nodes, 3 interleaved shards, each 1 primary + 2 followers")
	request := core.Request{ID: "demo", Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "account/alice", Value: []byte("90")}}}, {Participant: "b", Mutations: []core.Mutation{{Key: "account/bob", Value: []byte("110")}}}, {Participant: "c", Mutations: []core.Mutation{{Key: "graph/edge", Value: []byte("linked")}}}}}
	record, err := f.Execute(ctx, request)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "transaction: %s, done=%v\n", record.State, record.Done)
	for _, b := range request.Branches {
		result, err := f.Read(ctx, b.Participant, b.Mutations[0].Key, 0)
		if err != nil {
			return err
		}
		if result.Error != nil {
			return result.Error
		}
		fmt.Fprintf(out, "%s: %s\n", b.Mutations[0].Key, result.Cell.Value)
	}
	return nil
}
