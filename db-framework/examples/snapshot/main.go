package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func pair(id, value string) core.Request {
	return core.Request{ID: id, Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "x", Value: []byte(value)}}}, {Participant: "b", Mutations: []core.Mutation{{Key: "y", Value: []byte(value)}}}}}
}
func run() error {
	dir, err := os.MkdirTemp("", "dbplan-snapshot-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	router, err := routing.New([]string{"a", "b"})
	if err != nil {
		return err
	}
	o := framework.Options{Model: kv.Model{}, Router: router, JournalShard: "a", Transactions: txn.Options{Local: true, CrossShard: true}}
	for _, id := range []string{"n1", "n2", "n3"} {
		id := id
		o.Nodes = append(o.Nodes, framework.NodeOptions{ID: id, OpenEngine: func(shard string) (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, id, shard+".db")})
		}})
	}
	o.Shards = []framework.ShardOptions{{ID: "a", Primary: "n1", Followers: []string{"n2", "n3"}, Epoch: 1, AckPolicy: replication.All{}, AckCondition: replication.Durable{}}, {ID: "b", Primary: "n2", Followers: []string{"n1", "n3"}, Epoch: 1, AckPolicy: replication.All{}, AckCondition: replication.Durable{}}}
	f, err := framework.New(o)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err = f.Start(ctx); err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.Execute(ctx, pair("seed", "old")); err != nil {
		return err
	}
	view, err := f.OpenSnapshot(ctx, "report")
	if err != nil {
		return err
	}
	if _, err = f.Execute(ctx, pair("change", "new")); err != nil {
		return err
	}
	x, err := view.Read(ctx, "a", "x")
	if err != nil {
		return err
	}
	y, err := view.Read(ctx, "b", "y")
	if err != nil {
		return err
	}
	current, err := f.Read(ctx, "a", "x", 0)
	if err != nil {
		return err
	}
	fmt.Printf("snapshot: x=%s y=%s; current x=%s\n", x.Cell.Value, y.Cell.Value, current.Cell.Value)
	if err = view.Close(ctx); err != nil {
		return err
	}
	for _, shard := range []string{"a", "b"} {
		for {
			r, err := f.CollectVersions(ctx, shard, 64)
			if err != nil {
				return err
			}
			if !r.More {
				break
			}
		}
	}
	return nil
}
