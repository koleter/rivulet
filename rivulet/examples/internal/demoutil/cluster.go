// Package demoutil contains the small, real TCP cluster used by the demos.
// It is example infrastructure, not a production cluster supervisor.
package demoutil

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/tcptransport"
)

type ClusterOptions struct {
	Directory            string
	Groups               []string
	AckPolicy            r.AckPolicy
	TimeoutPolicy        r.TimeoutPolicy
	Targets              []string
	Factory              r.MachineFactory
	ServerTLS, ClientTLS *tls.Config
}

type Cluster struct {
	Options   ClusterOptions
	IDs       []string
	URLs      map[string]string
	Nodes     map[string]map[string]*r.Node
	Clients   map[string]map[string]*tcptransport.Client // group -> destination
	servers   map[string]*tcptransport.Server
	listeners map[string]net.Listener
}

func StartCluster(o ClusterOptions) (_ *Cluster, err error) {
	if o.Directory == "" || len(o.Groups) == 0 {
		return nil, fmt.Errorf("demo directory and groups required")
	}
	if o.Factory == nil {
		o.Factory = counter.New
	}
	c := &Cluster{Options: o, IDs: []string{"n1", "n2", "n3"}, URLs: map[string]string{}, Nodes: map[string]map[string]*r.Node{}, Clients: map[string]map[string]*tcptransport.Client{}, servers: map[string]*tcptransport.Server{}, listeners: map[string]net.Listener{}}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	for _, id := range c.IDs {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			return nil, e
		}
		c.listeners[id] = l
		scheme := "tcp"
		if o.ServerTLS != nil {
			scheme = "tls"
		}
		c.URLs[id] = scheme + "://" + l.Addr().String()
	}
	for _, group := range o.Groups {
		c.Clients[group] = map[string]*tcptransport.Client{}
		for _, id := range c.IDs {
			// Use the transport's ordinary timeout so a business call can receive
			// the node's own shorter write-timeout result. Election RPCs already
			// apply their own local RPCTimeout through the caller context.
			c.Clients[group][id] = tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{c.URLs[id]}, Group: group, TLSConfig: o.ClientTLS})
		}
	}
	for _, id := range c.IDs {
		if err = c.Start(id); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Start reopens the same identity, address and WAL after Stop.
func (c *Cluster) Start(id string) error {
	if c.Nodes[id] != nil {
		return fmt.Errorf("node already running: %s", id)
	}
	l := c.listeners[id]
	if l == nil {
		u := c.URLs[id]
		if u == "" {
			return fmt.Errorf("unknown node: %s", id)
		}
		prefix := "tcp://"
		if c.Options.ServerTLS != nil {
			prefix = "tls://"
		}
		var err error
		l, err = net.Listen("tcp", u[len(prefix):])
		if err != nil {
			return err
		}
		c.listeners[id] = l
	}
	c.Nodes[id] = map[string]*r.Node{}
	for gi, group := range c.Options.Groups {
		log, err := r.OpenSegmentedLog(r.SegmentedLogOptions{Path: filepath.Join(c.Options.Directory, id, group), SegmentBytes: 4096})
		if err != nil {
			c.Stop(id)
			return err
		}
		peers := map[string]r.ConsensusPeer{}
		for _, other := range c.IDs {
			if other != id {
				peers[other] = c.Clients[group][other]
			}
		}
		priority := 1
		if id == c.IDs[gi%len(c.IDs)] {
			priority = 0
		}
		n, err := r.New(r.Options{ID: id, Group: group, LogStore: log, NewStateMachine: c.Options.Factory, Voters: c.IDs, Peers: peers, AckPolicy: c.Options.AckPolicy, TimeoutPolicy: c.Options.TimeoutPolicy, ReplicationTargets: c.Options.Targets, CacheEntries: 4, CacheBytes: 4096, Recovery: r.RecoveryBudget{MaxEntries: 128, MaxBytes: 1 << 20}, Election: r.ElectionOptions{Priority: priority, ReplicaSources: true}})
		if err != nil {
			_ = log.Close()
			c.Stop(id)
			return err
		}
		c.Nodes[id][group] = n
	}
	s, err := tcptransport.Start(tcptransport.ServerOptions{Listener: l, Groups: c.Nodes[id], TLSConfig: c.Options.ServerTLS, AllowRejoin: true})
	if err != nil {
		c.Stop(id)
		return err
	}
	c.servers[id] = s
	return nil
}

func (c *Cluster) Stop(id string) {
	if s := c.servers[id]; s != nil {
		_ = s.Close(context.Background())
		delete(c.servers, id)
	}
	for _, n := range c.Nodes[id] {
		_ = n.Close()
	}
	delete(c.Nodes, id)
	if l := c.listeners[id]; l != nil {
		_ = l.Close()
		delete(c.listeners, id)
	}
}

func (c *Cluster) Close() {
	for _, id := range c.IDs {
		c.Stop(id)
	}
	for _, peers := range c.Clients {
		for _, client := range peers {
			_ = client.Close()
		}
	}
}

func (c *Cluster) Primary(ctx context.Context, group string) (*tcptransport.Client, rivulet.Status, error) {
	var primary *tcptransport.Client
	var status rivulet.Status
	err := Wait(ctx, func() error {
		for _, id := range c.IDs {
			if c.Nodes[id] == nil {
				continue
			}
			client := c.Clients[group][id]
			s, err := client.Status(ctx)
			if err == nil && s.Available && s.Role == rivulet.Primary {
				if err = client.Flush(ctx); err == nil {
					primary = client
					status = s
					return nil
				}
			}
		}
		return fmt.Errorf("no primary ready for %s", group)
	})
	return primary, status, err
}

// Wait retries observations only. Callers must not put writes with unknown
// outcomes here unless their operation has its own idempotency contract.
func Wait(ctx context.Context, observe func() error) error {
	for {
		err := observe()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %v", ctx.Err(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
