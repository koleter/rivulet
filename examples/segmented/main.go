// Run with go run ./examples/segmented from rivulet. This example uses a
// temporary directory and reopens both nodes before deleting it on exit.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "dbplan-segmented-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	open := func(id string, role rivulet.Role, follower *r.Node) (*r.Node, error) {
		log, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: filepath.Join(dir, id), SegmentBytes: 4096})
		if err != nil {
			return nil, err
		}
		o := r.Options{ID: id, Group: "counter", Epoch: 1, Role: role, LogStore: log, NewStateMachine: counter.New, CacheEntries: 4, CacheBytes: 2048, CheckpointEntries: 8, MaxLogEntries: 64, Recovery: r.RecoveryBudget{MaxEntries: 64, MaxBytes: 1 << 20}}
		if follower != nil {
			o.Members = []string{"f"}
			o.Downstream = []r.Peer{follower}
			o.AckPolicy = r.All{}
			o.AckCondition = r.Durable{}
		}
		n, err := r.New(o)
		if err != nil {
			_ = log.Close()
		}
		return n, err
	}

	f, err := open("f", rivulet.Follower, nil)
	if err != nil {
		return err
	}
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	p, err := open("p", rivulet.Primary, f)
	if err != nil {
		return err
	}
	defer func() {
		if p != nil {
			_ = p.Close()
		}
	}()
	ctx := context.Background()
	for i := 0; i < 32; i++ {
		data, err := json.Marshal(counter.Command{ID: fmt.Sprint(i), Delta: 1})
		if err != nil {
			return err
		}
		if _, err = p.Execute(ctx, data); err != nil {
			return err
		}
		if err = p.Maintain(ctx); err != nil {
			return err
		}
		if err = f.Maintain(ctx); err != nil {
			return err
		}
	}
	fmt.Printf("before restart: committed=%d checkpoint=%d resources=%+v\n", p.Status().Committed, p.Status().Checkpoint, p.Resources())
	if err = p.Close(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	f, err = open("f", rivulet.Follower, nil)
	if err != nil {
		return err
	}
	p, err = open("p", rivulet.Primary, f)
	if err != nil {
		return err
	}
	result, err := p.Query(ctx, []byte("value"))
	if err != nil {
		return err
	}
	fmt.Printf("after restart: value=%s resources=%+v\n", result.Data, p.Resources())
	return nil
}
