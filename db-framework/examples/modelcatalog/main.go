// modelcatalog demonstrates model bindings sharing one native transaction kernel.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	txn "dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

type Options struct{ Directory string }

func run(ctx context.Context, o Options) error {
	// Both bindings intentionally reuse KV. They prove keyspace isolation and
	// shared transactions; they do not claim document/graph database semantics.
	catalog, err := model.NewCatalog(model.CatalogOptions{Default: "accounts", Models: []model.Registration{{Name: "accounts", Plugin: kv.Model{}}, {Name: "profiles", Plugin: kv.Model{}}}})
	if err != nil {
		return err
	}
	accountKey, _ := catalog.KeyFor("accounts", "demo", "alice")
	profileKey, _ := catalog.KeyFor("profiles", "demo", "alice")
	router, err := routing.NewExplicit(map[string]string{accountKey: "a", profileKey: "b"}, nil)
	if err != nil {
		return err
	}
	options := framework.Options{Model: catalog, Router: router, JournalShard: "a", Transactions: txn.Options{Local: true, CrossShard: true}}
	ids := []string{"n1", "n2", "n3"}
	for _, id := range ids {
		options.Nodes = append(options.Nodes, framework.NodeOptions{ID: id, OpenEngine: func(shard string) (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(o.Directory, id, shard+".db")})
		}})
	}
	for i, group := range []string{"a", "b"} {
		var followers []string
		for _, id := range ids {
			if id != ids[i] {
				followers = append(followers, id)
			}
		}
		options.Shards = append(options.Shards, framework.ShardOptions{ID: group, Primary: ids[i], Followers: followers, Epoch: 1, AckPolicy: replication.Count(1), AckCondition: replication.Durable{}, Timeout: time.Second})
	}
	f, err := framework.New(options)
	if err != nil {
		return err
	}
	if err = f.Start(ctx); err != nil {
		return err
	}
	defer f.Close()
	c, err := f.Client()
	if err != nil {
		return err
	}
	r, err := c.Write(ctx, "create-alice", []model.Write{{Namespace: "demo", Key: "alice", Value: []byte("balance=100")}, {Model: "profiles", Namespace: "demo", Key: "alice", Value: []byte("name=Alice")}})
	if err != nil {
		return err
	}
	if !r.Done || r.State != core.Committed {
		return fmt.Errorf("transaction incomplete")
	}
	fmt.Printf("transaction=%s state=%s branches=%d external-transactions=%v\n", r.Request.ID, r.State, len(r.Request.Branches), options.Transactions.Heterogeneous.Enabled)
	for _, name := range catalog.Names() {
		result, err := c.GetModel(ctx, name, "demo", "alice")
		if err != nil {
			return err
		}
		if result.Error != nil {
			return result.Error
		}
		fmt.Printf("%s: %s\n", name, result.Cell.Value)
	}
	return nil
}
func main() {
	dir, err := os.MkdirTemp("", "dbplan-modelcatalog-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	err = func() error {
		defer os.RemoveAll(dir)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return run(ctx, Options{Directory: dir})
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
