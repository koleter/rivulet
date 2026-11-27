package framework_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/storage"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
)

// Hooks use ONLY public transport contracts. They pause real participant RPC,
// after PREPARE or before finalization following a durable COMMIT decision.
type phaseTransport struct {
	framework.Transport
	phase string
	once  sync.Once
}
type phaseReplica struct {
	framework.RemoteReplica
	owner *phaseTransport
	shard string
}

func (t *phaseTransport) Replica(e framework.Endpoint, shard string) framework.RemoteReplica {
	return &phaseReplica{RemoteReplica: t.Transport.Replica(e, shard), owner: t, shard: shard}
}
func (p *phaseReplica) Execute(ctx context.Context, c core.Command) (core.Result, error) {
	pause := func() bool {
		paused := false
		p.owner.once.Do(func() { paused = true; fmt.Println("PHASE"); <-ctx.Done() })
		return paused
	}
	if p.owner.phase == "decided" && c.Op == "commit" && c.ID == core.BranchID("crash-tx", "a") {
		if pause() {
			return core.Result{}, ctx.Err()
		}
	}
	r, err := p.RemoteReplica.Execute(ctx, c)
	if p.owner.phase == "prepared" && c.Op == "prepare" && c.ID == core.BranchID("crash-tx", "c") && err == nil && r.Error == nil {
		pause()
		return r, ctx.Err()
	}
	return r, err
}
func nodeRuntimeOptions(dir, id string, addresses map[string]string, followers int) framework.Options {
	o := crashOptions(dir, "engine")
	o.Transport = framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: true})
	for i := range o.Nodes {
		n := &o.Nodes[i]
		n.Address = addresses[n.ID]
		n.Endpoint = "http://" + n.Address
		if n.ID != id {
			n.OpenEngine = nil
		}
	}
	if followers == 1 {
		for i := range o.Shards {
			o.Shards[i].Followers = []string{[]string{"n2", "n3", "n1"}[i]}
		}
	}
	return o
}
func processRequest(id string) core.Request {
	r := request(id)
	for i := range r.Branches {
		r.Branches[i].Mutations[0].Key = "crash-" + r.Branches[i].Participant
	}
	return r
}
func TestNodeRuntimeProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_NODE_CHILD") != "1" {
		return
	}
	var addresses map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("DBPLAN_NODE_ADDRESSES")), &addresses); err != nil {
		t.Fatal(err)
	}
	id := os.Getenv("DBPLAN_NODE_ID")
	followers := 2
	if os.Getenv("DBPLAN_NODE_FOLLOWERS") == "1" {
		followers = 1
	}
	o := nodeRuntimeOptions(os.Getenv("DBPLAN_NODE_DIR"), id, addresses, followers)
	if phase := os.Getenv("DBPLAN_NODE_PHASE"); phase != "" {
		o.Transport = &phaseTransport{Transport: o.Transport, phase: phase}
	}
	s, err := framework.NewServer(framework.ServerOptions{NodeID: id, Options: o})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, n := range o.Nodes {
		if n.ID != id {
			for _, shard := range o.Shards {
				if s.Replica(shard.ID, n.ID) != nil {
					t.Fatal("server opened a remote replica")
				}
			}
		}
	}
	ready, _ := json.Marshal(struct{ ID, URL string }{id, s.NodeURL(id)})
	fmt.Println(string(ready))
	for {
		time.Sleep(time.Hour)
	}
}

func TestMultiprocessTransactionsRecoveryAndOwnership(t *testing.T) {
	for _, scenario := range []struct {
		followers     int
		phase, target string
	}{{1, "prepared", "coordinator"}, {1, "decided", "participant"}, {2, "prepared", "participant"}, {2, "decided", "coordinator"}} {
		t.Run(fmt.Sprintf("replicas-%d/%s/%s", scenario.followers, scenario.phase, scenario.target), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			dir := t.TempDir()
			ids := []string{"n1", "n2", "n3"}
			addresses := map[string]string{}
			var ports []net.Listener
			for _, id := range ids {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				ports = append(ports, l)
				addresses[id] = l.Addr().String()
			}
			defer func() {
				for _, l := range ports {
					_ = l.Close()
				}
			}()
			type child struct {
				cmd    *exec.Cmd
				reader *bufio.Reader
			}
			children := map[string]child{}
			encoded, _ := json.Marshal(addresses)
			startNode := func(id string, armed bool) {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNodeRuntimeProcessHelper$")
				phase := ""
				if armed && id == "n1" {
					phase = scenario.phase
				}
				cmd.Env = append(os.Environ(), "DBPLAN_NODE_CHILD=1", "DBPLAN_NODE_ID="+id, "DBPLAN_NODE_DIR="+dir, "DBPLAN_NODE_ADDRESSES="+string(encoded), fmt.Sprintf("DBPLAN_NODE_FOLLOWERS=%d", scenario.followers), "DBPLAN_NODE_PHASE="+phase)
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if cmd.ProcessState == nil {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
				})
				reader := bufio.NewReader(stdout)
				line, err := reader.ReadString('\n')
				if err != nil {
					_ = cmd.Wait()
					t.Fatal("node startup", id, err, stderr.String())
				}
				var ready struct{ ID, URL string }
				if err = json.Unmarshal([]byte(line), &ready); err != nil || ready.ID != id {
					t.Fatal(line, err)
				}
				children[id] = child{cmd: cmd, reader: reader}
			}
			killNode := func(id string) {
				c := children[id]
				if err := c.cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				_ = c.cmd.Wait()
				delete(children, id)
			}
			for i, id := range ids {
				_ = ports[i].Close()
				startNode(id, true)
			}
			base := crashOptions(filepath.Join(dir, "unused"), "engine")
			co := framework.ClientOptions{Model: base.Model, Router: base.Router, JournalShard: "a", Transport: framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: true})}
			for _, id := range ids {
				co.Nodes = append(co.Nodes, framework.Endpoint{ID: id, URL: "http://" + addresses[id]})
			}
			for i, s := range base.Shards {
				members := append([]string{s.Primary}, s.Followers...)
				if scenario.followers == 1 {
					members = []string{s.Primary, []string{"n2", "n3", "n1"}[i]}
				}
				co.Shards = append(co.Shards, framework.ShardRoute{ID: s.ID, Nodes: members})
			}
			client, err := framework.NewClient(co)
			if err != nil {
				t.Fatal(err)
			}
			if done, err := client.Execute(ctx, request("warmup")); err != nil || !done.Done {
				t.Fatal("cross-process transaction", done, err)
			}
			stable, err := client.OpenSnapshot(ctx, "before-crash")
			if err != nil {
				t.Fatal("cross-process snapshot", err)
			}
			r := processRequest("crash-tx")
			executionCtx, stopExecution := context.WithCancel(ctx)
			defer stopExecution()
			outcome := make(chan error, 1)
			go func() { _, err := client.Execute(executionCtx, r); outcome <- err }()
			line, err := children["n1"].reader.ReadString('\n')
			if err != nil || line != "PHASE\n" {
				t.Fatal("missing fault boundary", line, err)
			}
			// A second client cannot abort this still-active coordinator operation.
			other, err := framework.NewClient(co)
			if err != nil {
				t.Fatal(err)
			}
			waitCtx, stopWait := context.WithTimeout(ctx, 150*time.Millisecond)
			_, err = other.Recover(waitCtx)
			stopWait()
			if err == nil {
				t.Fatal("recovery entered live coordinator execution")
			}
			status, err := other.Transaction(ctx, r.ID)
			if err != nil {
				t.Fatal(err)
			}
			want := core.Preparing
			if scenario.phase == "decided" {
				want = core.Committed
			}
			if status.State != want || status.Done {
				t.Fatal("recovery changed active decision", status)
			}
			for _, b := range r.Branches {
				got, err := client.Read(ctx, b.Participant, b.Mutations[0].Key, 0)
				if err != nil || got.Error == nil || got.Error.Code != core.Locked {
					t.Fatal("prepare lock missing", got, err)
				}
			}
			killedCoordinator := children["n1"].cmd
			if scenario.target == "coordinator" {
				killNode("n1")
			} else {
				killNode("n3")
				stopExecution()
			}
			select {
			case err = <-outcome:
				if err == nil {
					t.Fatal("fault falsely acknowledged transaction")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if scenario.target == "coordinator" {
				if scenario.followers == 1 {
					startNode("n1", false)
				} else {
					// The actual OS process has been killed and reaped. Promotion
					// uses remote status/role RPC and the ordinary fencing controller.
					targets := map[string]rivulet.Target{}
					sources := map[string]func(context.Context) (rivulet.Status, error){}
					var candidates []rivulet.Candidate
					for _, node := range ids {
						peer, err := client.Replica("a", node)
						if err != nil {
							t.Fatal(err)
						}
						targets[node] = framework.RemoteTarget{Replica: peer}
						if node != "n1" {
							s, err := peer.Status(ctx)
							if err != nil {
								t.Fatal(err)
							}
							candidates = append(candidates, rivulet.Candidate{ID: node, Committed: s.Committed, Healthy: true})
							sources[node] = peer.Status
						}
					}
					controller := rivulet.ManualFenced{Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error {
						if killedCoordinator.ProcessState == nil {
							return errors.New("old coordinator process not fenced")
						}
						return nil
					}), Authority: &rivulet.MemoryAuthority{}, Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.AllSurvivors{Followers: sources}}
					if promoted, err := controller.Switch(ctx, rivulet.Switch{Group: "a", OldPrimary: "n1", Epoch: 1, Candidates: candidates, Targets: targets}); err != nil || promoted == "n1" {
						t.Fatal("remote failover", promoted, err)
					}
				}
			} else {
				// A missing participant cannot be treated as a completed recovery.
				short, stop := context.WithTimeout(ctx, 2*time.Second)
				records, err := client.Recover(short)
				stop()
				if err == nil || len(records) != 0 {
					t.Fatal("missing participant was silently skipped", records, err)
				}
				startNode("n3", false)
			}
			records, err := client.Recover(ctx)
			if err != nil || len(records) != 1 || !records[0].Done {
				t.Fatal("recovery", records, err)
			}
			terminal := core.RolledBack
			if scenario.phase == "decided" {
				terminal = core.Committed
			}
			if records[0].State != terminal {
				t.Fatal("persisted decision reversed", records[0])
			}
			for _, b := range r.Branches {
				got, err := client.Read(ctx, b.Participant, b.Mutations[0].Key, 0)
				if err != nil || got.Error != nil || got.Cell == nil || got.Cell.Exists != (terminal == core.Committed) {
					t.Fatal("participant outcome", got, err)
				}
				if terminal == core.Committed && string(got.Cell.Value) != string(b.Mutations[0].Value) {
					t.Fatal("committed data lost")
				}
			}
			if records, err = client.Recover(ctx); err != nil || len(records) != 0 {
				t.Fatal("recovery not idempotent", records, err)
			}
			if status, err = client.Transaction(ctx, r.ID); err != nil || !status.Done || status.State != terminal {
				t.Fatal(status, err)
			}
			after := request("after-recovery")
			for i := range after.Branches {
				after.Branches[i].Mutations[0].Value = []byte("updated")
			}
			if done, err := client.Execute(ctx, after); err != nil || !done.Done {
				t.Fatal("continued execution after recovery", done, err)
			}
			stable, err = client.OpenSnapshot(ctx, "before-crash")
			if err != nil {
				t.Fatal("snapshot reopen after process kill", err)
			}
			for _, b := range request("warmup").Branches {
				old, err := stable.Read(ctx, b.Participant, b.Mutations[0].Key)
				if err != nil || old.Error != nil || string(old.Cell.Value) != string(b.Mutations[0].Value) {
					t.Fatal("snapshot version lost across process crash/recovery", old, err)
				}
			}
			if err = stable.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSingleNodeOpensOnlyLocalStorage(t *testing.T) {
	o := options(t)
	opened := map[string]int{}
	for i := range o.Nodes {
		id := o.Nodes[i].ID
		o.Nodes[i].Endpoint = "http://127.0.0.1:1"
		o.Nodes[i].OpenEngine = func(string) (storage.Engine, error) { opened[id]++; return storage.NewMemory(), nil }
	}
	for i := range o.Shards {
		o.Shards[i].AckCondition = replication.Applied{}
	}
	s, err := framework.NewServer(framework.ServerOptions{NodeID: "n2", Options: o})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if opened["n2"] != 3 || opened["n1"] != 0 || opened["n3"] != 0 {
		t.Fatal("opened remote engines", opened)
	}
	_, err = s.Execute(context.Background(), request("not-owner"))
	var e *core.Error
	if !errors.As(err, &e) || e.Code != core.NotLeader {
		t.Fatal("nonowner coordinated", err)
	}
}
