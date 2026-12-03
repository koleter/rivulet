// Command segmented demonstrates bounded segmented logs, automatic group
// elections, checkpoint collection and a full durable group restart.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/tcptransport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	dir, err := os.MkdirTemp("", "rivulet-segmented-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for cycle := 0; cycle < 2; cycle++ {
		if err = runCycle(ctx, dir, cycle); err != nil {
			return err
		}
	}
	return nil
}
func runCycle(ctx context.Context, dir string, cycle int) error {
	ids := []string{"p", "f"}
	nodes := map[string]*r.Node{}
	clients := map[string]*tcptransport.Client{}
	listeners := map[string]net.Listener{}
	servers := []*tcptransport.Server{}
	defer func() {
		for _, s := range servers {
			_ = s.Close(context.Background())
		}
		for _, n := range nodes {
			_ = n.Close()
		}
		for _, c := range clients {
			_ = c.Close()
		}
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		listeners[id] = l
		clients[id] = tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{"tcp://" + l.Addr().String()}, Group: "counter"})
	}
	for i, id := range ids {
		log, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: filepath.Join(dir, id), SegmentBytes: 4096})
		if err != nil {
			return err
		}
		other := "p"
		if id == "p" {
			other = "f"
		}
		n, err := r.New(r.Options{ID: id, Group: "counter", LogStore: log, NewStateMachine: counter.New, Voters: ids, Peers: map[string]r.ConsensusPeer{other: clients[other]}, CacheEntries: 4, CacheBytes: 2048, CheckpointEntries: 8, MaxLogEntries: 64, Recovery: r.RecoveryBudget{MaxEntries: 64, MaxBytes: 1 << 20}, Election: r.ElectionOptions{Priority: i}})
		if err != nil {
			_ = log.Close()
			return err
		}
		nodes[id] = n
		server, err := tcptransport.Start(tcptransport.ServerOptions{Listener: listeners[id], Groups: map[string]*r.Node{"counter": n}})
		if err != nil {
			return err
		}
		servers = append(servers, server)
	}
	var p *r.Node
	for p == nil {
		for _, id := range ids {
			if nodes[id].Status().Role == rivulet.Primary {
				p = nodes[id]
			}
		}
		if p == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	if cycle == 0 {
		for i := 0; i < 32; i++ {
			data, _ := json.Marshal(counter.Command{ID: fmt.Sprint(i), Delta: 1})
			if _, err := p.Execute(ctx, data); err != nil {
				return err
			}
			for _, n := range nodes {
				if err := n.Maintain(ctx); err != nil {
					return err
				}
			}
		}
	}
	result, err := p.Query(ctx, []byte("value"))
	if err != nil {
		return err
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 32 {
		return fmt.Errorf("restart lost value: %s %v", result.Data, err)
	}
	stats := p.Resources()
	if !stats.Indexed || stats.CachedEntries > 4 || stats.CachedBytes > 2048 || stats.RetainedEntries > 64 {
		return fmt.Errorf("resource bounds violated: %+v", stats)
	}
	fmt.Printf("cycle=%d primary=%s value=%s resources=%+v\n", cycle, p.Status().ID, result.Data, p.Resources())
	return nil
}
