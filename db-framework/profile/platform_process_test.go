package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	osexec "os/exec"
	"path/filepath"
	"testing"
	"time"

	"dbplan/framework/model"
	"github.com/koleter/rivulet/replication"
)

func TestRealAgentProcessSwitchRejoinAndSupervisorCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("real process integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), testControlTimeout(120*time.Second))
	defer cancel()
	dir := t.TempDir()
	binary := filepath.Join(dir, "dbplan")
	build := osexec.CommandContext(ctx, "go", "build", "-o", binary, "../cmd/dbplan")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	configs := clusterConfigs(t, true)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	agentConfig := AgentConfig{Address: address, Directory: filepath.Join(dir, "agent"), Token: "process-agent-test-token", Targets: map[string]string{}}
	for i := range configs {
		configs[i].Cluster.TopologyPath = filepath.Join(dir, "topology.state")
		configs[i].Cluster.Agents = map[string]AgentEndpoint{}
		for _, n := range configs[i].Cluster.Nodes {
			configs[i].Cluster.Agents[n.ID] = AgentEndpoint{URL: "http://" + address, Token: agentConfig.Token}
		}
		file := filepath.Join(dir, fmt.Sprintf("n%d.json", i+1))
		b, _ := json.Marshal(configs[i])
		if err = os.WriteFile(file, b, 0600); err != nil {
			t.Fatal(err)
		}
		agentConfig.Targets[configs[i].Cluster.Node] = file
	}
	control, err := OpenControl(configs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if err = control.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	agentFile := filepath.Join(dir, "agent.json")
	b, _ := json.Marshal(agentConfig)
	if err = os.WriteFile(agentFile, b, 0600); err != nil {
		t.Fatal(err)
	}
	var agent *osexec.Cmd
	log, err := os.Create(filepath.Join(dir, "agent.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	launch := func() {
		agent = osexec.CommandContext(ctx, binary, "agent", "-config", agentFile)
		agent.Stdout = log
		agent.Stderr = log
		if err := agent.Start(); err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		if agent != nil && agent.Process != nil {
			_ = agent.Process.Kill()
			_ = agent.Wait()
		}
	}()
	launch()
	p := control.Platform()
	for {
		_, err = p.Status(ctx, "n1")
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			raw, _ := os.ReadFile(log.Name())
			t.Fatalf("agent startup: %v %s", ctx.Err(), raw)
		case <-time.After(25 * time.Millisecond):
		}
	}
	for _, c := range configs {
		if err = p.Start(ctx, c.Cluster.Node); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range configs {
		if err = control.waitControl(ctx, c.Cluster.JournalShard, c.Cluster.Node); err != nil && c.Cluster.Node != "n3" {
			t.Fatal(err)
		}
		if c.Cluster.Node == "n2" {
			break
		}
	}
	manager, err := control.Manager(replication.TransferOptions{MaxBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	// The process fencer kills and waits for n1 before the controller changes a's epoch.
	if _, err = manager.Switch(ctx, "a", 1, 0); err != nil {
		t.Fatal(err)
	}
	if _, err = manager.Rejoin(ctx, "agent-rejoin", "a", "n1"); err != nil {
		t.Fatal(err)
	}
	for _, c := range configs {
		for {
			if err = control.nodeHealth(ctx, c.Cluster.Node); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	if _, err = control.Client.Write(ctx, "agent-write", []model.Write{{Namespace: "app", Key: "saved", Value: []byte("survives")}}); err != nil {
		t.Fatal(err)
	}
	before, err := p.Status(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	// Kill only this test's supervisor. Inherited pipe EOF must stop every owned node.
	_ = agent.Process.Kill()
	_ = agent.Wait()
	agent = nil
	launch()
	for {
		after, e := p.Status(ctx, "n1")
		if e == nil && after.State == "stopped" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("supervisor takeover failed", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	for _, c := range configs {
		if err = p.Start(ctx, c.Cluster.Node); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range configs {
		for {
			if err = control.nodeHealth(ctx, c.Cluster.Node); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	value, err := control.Client.Get(ctx, "app", "saved")
	if err != nil || value.Cell == nil || string(value.Cell.Value) != "survives" {
		t.Fatal("restart lost data", value, err)
	}
	after, err := p.Status(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if before.Instance == after.Instance {
		t.Fatal("restart reused instance identity")
	}
	if _, err = p.Stop(ctx, "n1", before.Instance); err == nil {
		t.Fatal("old supervisor receipt stopped successor")
	}
}
