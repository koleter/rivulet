// Command counter demonstrates an automatically elected three-node counter
// group over TCP and a controlled leadership transfer without losing writes.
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
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "rivulet-counter-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ids := []string{"n1", "n2", "n3"}
	listeners := map[string]net.Listener{}
	clients := map[string]*tcptransport.Client{}
	nodes := map[string]*r.Node{}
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
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			return e
		}
		listeners[id] = l
		clients[id] = tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{"tcp://" + l.Addr().String()}, Group: "counter"})
	}
	for i, id := range ids {
		log, e := r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(dir, id+".wal")})
		if e != nil {
			return e
		}
		peers := map[string]r.ConsensusPeer{}
		for _, other := range ids {
			if other != id {
				peers[other] = clients[other]
			}
		}
		n, e := r.New(r.Options{ID: id, Group: "counter", LogStore: log, NewStateMachine: counter.New, Voters: ids, Peers: peers, AckPolicy: r.All{}, Election: r.ElectionOptions{Priority: i, ReplicaSources: true}})
		if e != nil {
			_ = log.Close()
			return e
		}
		nodes[id] = n
		s, e := tcptransport.Start(tcptransport.ServerOptions{Listener: listeners[id], Groups: map[string]*r.Node{"counter": n}})
		if e != nil {
			return e
		}
		servers = append(servers, s)
	}
	var primary *r.Node
	for primary == nil {
		for _, id := range ids {
			if nodes[id].Status().Role == rivulet.Primary {
				primary = nodes[id]
				break
			}
		}
		if primary == nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	payload, _ := json.Marshal(counter.Command{ID: "request-1", Delta: 42})
	if _, err = primary.Execute(ctx, payload); err != nil {
		return err
	}
	target := "n2"
	if primary.Status().ID == target {
		target = "n3"
	}
	if err = primary.TransferLeadership(ctx, target); err != nil {
		return err
	}
	if _, err = nodes[target].Execute(ctx, payload); err != nil {
		return err
	} // idempotent across handoff
	result, err := nodes[target].Query(ctx, []byte("value"))
	if err != nil {
		return err
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 42 {
		return fmt.Errorf("handoff/idempotency lost value: %s %v", result.Data, err)
	}
	fmt.Printf("primary=%s value=%s\n", target, result.Data)
	for _, id := range ids {
		s := nodes[id].Status()
		fmt.Printf("%s: role=%s epoch=%d committed=%d\n", id, s.Role, s.Epoch, s.Committed)
	}
	return nil
}
