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
	"github.com/koleter/rivulet/replication/httptransport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var servers []*httptransport.Server
	var nodes []*r.Node
	defer func() {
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
		server, err := httptransport.Start(httptransport.ServerOptions{Listener: listener, Groups: map[string]*r.Node{"counter": n}})
		if err != nil {
			return err
		}
		servers = append(servers, server)
		peers = append(peers, httptransport.NewClient(httptransport.ClientOptions{URLs: []string{server.URL()}, Group: "counter"}))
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
