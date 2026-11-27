package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"dbplan/framework"
	"dbplan/framework/platform"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

type AgentConfig struct {
	Address     string            `json:"address"`
	Directory   string            `json:"directory"`
	Token       string            `json:"token"`
	Certificate string            `json:"certificate,omitempty"`
	Key         string            `json:"key,omitempty"`
	Targets     map[string]string `json:"targets"` // node ID → absolute profile JSON path
}

// OpenAgent builds a fixed process allowlist from validated profile configs.
func OpenAgent(ctx context.Context, c AgentConfig, executable string) (*platform.Agent, func(), error) {
	o := platform.Options{Directory: c.Directory, Token: c.Token}
	cleanup := func() {}
	fail := func(e error) (*platform.Agent, func(), error) { cleanup(); return nil, nil, e }
	for node, path := range c.Targets {
		if !filepath.IsAbs(path) {
			return fail(fmt.Errorf("agent profile paths must be absolute"))
		}
		file, err := os.Open(path)
		if err != nil {
			return fail(err)
		}
		config, err := Decode(file)
		_ = file.Close()
		if err != nil {
			return fail(err)
		}
		runtime, err := New(config, nil)
		if err != nil {
			return fail(err)
		}
		_ = runtime
		if config.Cluster == nil || config.Cluster.Node != node {
			return fail(fmt.Errorf("agent node identity differs"))
		}
		lock := filepath.Join(c.Directory, "instances", fmt.Sprintf("%x.lock", node))
		o.Targets = append(o.Targets, platform.Spec{ID: node, Executable: executable, Directory: filepath.Dir(path), LockPath: lock, Args: []string{"serve", "-config", path, "-supervised-fd", "3", "-instance-lock", lock}})
	}
	agent, err := platform.New(ctx, o)
	if err != nil {
		return fail(err)
	}
	return agent, cleanup, nil
}
func (c *Control) Platform() *platform.Client {
	client := &platform.Client{HTTP: &http.Client{Transport: c.http, Timeout: 30 * time.Second}, Nodes: map[string]platform.Endpoint{}}
	for id, e := range c.Config.Cluster.Agents {
		client.Nodes[id] = platform.Endpoint{URL: e.URL, Token: e.Token}
	}
	return client
}

// Manager shares operation ownership and authenticated transports across placement,
// failover, rejoin and the concrete process supervisor.
func (c *Control) Manager(transfer replication.TransferOptions) (*framework.Manager, error) {
	p := c.Platform()
	placement, err := framework.NewPlacementBackend(framework.PlacementBackendOptions{Client: c.Client, Transfer: transfer, Start: c.startNode})
	if err != nil {
		return nil, err
	}
	rejoin, err := framework.NewRejoinBackend(framework.RejoinBackendOptions{Client: c.Client, Transfer: transfer, Start: func(ctx context.Context, plan rivulet.RejoinPlan) error {
		if err := p.Start(ctx, plan.Node); err != nil {
			return err
		}
		return c.waitControl(ctx, plan.Group, plan.Node)
	}})
	if err != nil {
		return nil, err
	}
	evidence := rivulet.EvidenceFunc(func(ctx context.Context, group string, epoch uint64) (uint64, error) {
		t, err := c.Store.Snapshot(ctx)
		if err != nil {
			return 0, err
		}
		g := t.Groups[group]
		sources := map[string]func(context.Context) (rivulet.Status, error){}
		for _, id := range g.Followers {
			if g.Recovering[id] != 0 {
				continue
			}
			n, err := c.Client.Replica(group, id)
			if err != nil {
				return 0, err
			}
			target := framework.RemoteTarget{Replica: n, Context: ctx, Timeout: c.managementTimeout()}
			sources[id] = func(context.Context) (rivulet.Status, error) { return target.Status(), nil }
		}
		return (rivulet.AllSurvivors{Followers: sources}).Required(ctx, group, epoch)
	})
	return framework.NewManager(framework.ManagerOptions{ControlTimeout: c.managementTimeout(), Store: c.Store, Ownership: c.Ownership, Transport: c.transport, Placement: placement, Rejoin: rejoin, Fencer: p, Start: c.startNode, Promotion: rivulet.CommittedPrefix{}, Evidence: evidence, NodeHealth: c.nodeHealth})
}
func DecodeAgent(file *os.File) (AgentConfig, error) {
	var c AgentConfig
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	err := d.Decode(&c)
	return c, err
}

func (c *Control) startNode(ctx context.Context, node string) error {
	if err := c.Platform().Start(ctx, node); err != nil {
		return err
	}
	for {
		t, err := c.Store.Snapshot(ctx)
		if err != nil {
			return err
		}
		req, e := http.NewRequestWithContext(ctx, "GET", t.Nodes[node].Endpoint+"/health", nil)
		if e != nil {
			return e
		}
		res, e := c.httpClient.Do(req)
		if e == nil {
			_ = res.Body.Close()
			if res.StatusCode == 200 {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
func (c *Control) waitControl(ctx context.Context, group, node string) error {
	for {
		n, err := c.Client.Replica(group, node)
		if err == nil {
			s, e := n.Status(ctx)
			if e == nil && s.ControlReady {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (c *Control) managementTimeout() time.Duration {
	if ms := c.Config.Cluster.RPC.RequestTimeoutMillis; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 3 * time.Second
}
