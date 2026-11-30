// Command counter demonstrates one-primary/two-follower replication over real
// TCP using the optional TCP transport.
//
// It starts two follower Nodes ("f1" and "f2"), each exposing its replication
// endpoint through an tcptransport.Server, then creates a primary Node that
// streams commands downstream with the All ACK policy on the Applied
// condition. Two idempotent Execute calls commit a total delta of 42, and the
// final counter value is read from every node to show that all replicas
// converged to the same committed state.
//
// Run from the module root:
//
//	GOWORK=off go run ./examples/counter
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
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

// run builds the three-node cluster, executes two commands, and prints the
// counter value observed by each node.
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var servers []*tcptransport.Server
	var clients []*tcptransport.Client
	var nodes []*r.Node
	defer func() {
		for _, client := range clients {
			_ = client.Close()
		}
		for _, s := range servers {
			_ = s.Close(context.Background())
		}
		for _, n := range nodes {
			_ = n.Close()
		}
	}()
	var peers []r.Peer
	for _, id := range []string{"f1", "f2"} {
		n, err := r.New(r.Options{ID: id, Group: "counter", Epoch: 1, Role: rivulet.Follower, LogStore: r.NewMemoryLog(), NewStateMachine: counter.New})
		if err != nil {
			return err
		}
		nodes = append(nodes, n)
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		server, err := tcptransport.Start(tcptransport.ServerOptions{Listener: listener, Groups: map[string]*r.Node{"counter": n}})
		if err != nil {
			return err
		}
		servers = append(servers, server)
		client := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{server.URL()}, Group: "counter"})
		clients = append(clients, client)
		peers = append(peers, client)
	}
	primary, err := r.New(r.Options{ID: "primary", Group: "counter", Epoch: 1, Role: rivulet.Primary, LogStore: r.NewMemoryLog(), NewStateMachine: counter.New, Members: []string{"f1", "f2"}, Downstream: peers, AckPolicy: r.All{}, AckCondition: r.Applied{}})
	if err != nil {
		return err
	}
	nodes = append(nodes, primary)
	payload, _ := json.Marshal(counter.Command{ID: "request-1", Delta: 42})
	if _, err = primary.Execute(ctx, payload); err != nil {
		return err
	}
	if _, err = primary.Execute(ctx, payload); err != nil {
		return err
	}
	for _, n := range nodes {
		result, err := n.Read(ctx, []byte("value"), primary.Status().Committed)
		if err != nil {
			return err
		}
		fmt.Printf("%s: %s\n", n.Status().ID, result.Data)
	}
	return nil
}
