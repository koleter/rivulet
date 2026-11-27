package framework_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/topologyhttp"
)

func rejoinClientOptions(dir string, addresses map[string]string, metadataURL string) framework.ClientOptions {
	o := nodeRuntimeOptions(dir, "n1", addresses, 1)
	c := framework.ClientOptions{Model: o.Model, Router: o.Router, JournalShard: o.JournalShard, Topology: topologyhttp.NewClient(topologyhttp.ClientOptions{URL: metadataURL}), Transport: framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: true})}
	for _, n := range o.Nodes {
		c.Nodes = append(c.Nodes, framework.Endpoint{ID: n.ID, URL: n.Endpoint})
	}
	for _, s := range o.Shards {
		c.Shards = append(c.Shards, framework.ShardRoute{ID: s.ID, Nodes: append([]string{s.Primary}, s.Followers...)})
	}
	return c
}
func TestRejoinDataProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_REJOIN_DATA") != "1" {
		return
	}
	var addresses map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("DBPLAN_REJOIN_ADDRESSES")), &addresses); err != nil {
		t.Fatal(err)
	}
	id := os.Getenv("DBPLAN_REJOIN_NODE")
	followers := 1
	if v := os.Getenv("DBPLAN_COLD_FOLLOWERS"); v != "" {
		followers, _ = strconv.Atoi(v)
	}
	o := nodeRuntimeOptions(os.Getenv("DBPLAN_REJOIN_DIR"), id, addresses, followers)
	if os.Getenv("DBPLAN_COLD_MAINTENANCE") == "1" {
		o.Startup = framework.MaintenanceStartup{}
	}
	o.Topology = topologyhttp.NewClient(topologyhttp.ClientOptions{URL: os.Getenv("DBPLAN_REJOIN_TOPOLOGY")})
	s, err := framework.NewServer(framework.ServerOptions{NodeID: id, Options: o})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	fmt.Println("READY")
	for {
		time.Sleep(time.Hour)
	}
}

type rejoinPauseBackend struct {
	rivulet.RejoinBackend
	stop string
}

func (b rejoinPauseBackend) pause(stage string) {
	if b.stop == stage {
		fmt.Println("BOUNDARY")
		for {
			time.Sleep(time.Hour)
		}
	}
}
func (b rejoinPauseBackend) Quarantine(ctx context.Context, p rivulet.RejoinPlan) error {
	err := b.RejoinBackend.Quarantine(ctx, p)
	if err == nil {
		b.pause("quarantine")
	}
	return err
}
func (b rejoinPauseBackend) Synchronize(ctx context.Context, p rivulet.RejoinPlan) (rivulet.RejoinEvidence, error) {
	e, err := b.RejoinBackend.Synchronize(ctx, p)
	if err == nil {
		b.pause("sync")
	}
	return e, err
}
func (b rejoinPauseBackend) Activate(ctx context.Context, p rivulet.RejoinPlan, e rivulet.RejoinEvidence) error {
	err := b.RejoinBackend.Activate(ctx, p, e)
	if err == nil {
		b.pause("activate")
	}
	return err
}
func TestRejoinManagerProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_REJOIN_MANAGER") != "1" {
		return
	}
	var addresses map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("DBPLAN_REJOIN_ADDRESSES")), &addresses); err != nil {
		t.Fatal(err)
	}
	file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: os.Getenv("DBPLAN_REJOIN_STATE")})
	if err != nil {
		t.Fatal(err)
	}
	store, err := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file})
	if err != nil {
		t.Fatal(err)
	}
	c, err := framework.NewClient(rejoinClientOptions(os.Getenv("DBPLAN_REJOIN_DIR"), addresses, os.Getenv("DBPLAN_REJOIN_TOPOLOGY")))
	if err != nil {
		t.Fatal(err)
	}
	platform := func(ctx context.Context, action string, p rivulet.RejoinPlan) error {
		req, err := http.NewRequestWithContext(ctx, "POST", os.Getenv("DBPLAN_REJOIN_PLATFORM")+"/"+action+"?node="+p.Node, nil)
		if err != nil {
			return err
		}
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != 200 {
			return fmt.Errorf("platform %s HTTP %d", action, response.StatusCode)
		}
		return nil
	}
	backend, err := framework.NewRejoinBackend(framework.RejoinBackendOptions{Client: c, Start: func(ctx context.Context, p rivulet.RejoinPlan) error { return platform(ctx, "start", p) }})
	if err != nil {
		t.Fatal(err)
	}
	controller := rivulet.RejoinController{Store: store, Backend: rejoinPauseBackend{RejoinBackend: backend, stop: os.Getenv("DBPLAN_REJOIN_STOP")}, Fencer: rivulet.FenceFunc(func(ctx context.Context, node string, epoch uint64) error {
		return platform(ctx, "fence", rivulet.RejoinPlan{Node: node, OldEpoch: epoch})
	})}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	op, err := controller.Begin(ctx, "join-n1-a", "a", "n1")
	if err != nil || op.Stage != rivulet.RejoinDone {
		t.Fatal(op, err)
	}
	fmt.Println("DONE")
}

func TestDurableTopologyRejoinResumesAcrossManagerAndReplicaProcessKill(t *testing.T) {
	for _, boundary := range []string{"quarantine", "sync", "activate"} {
		t.Run(boundary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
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
			encoded, _ := json.Marshal(addresses)
			path := filepath.Join(dir, "topology.state")
			file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
			if err != nil {
				t.Fatal(err)
			}
			writer, _ := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file})
			initial, err := framework.TopologyFromOptions(nodeRuntimeOptions(dir, "n1", addresses, 1))
			if err != nil {
				t.Fatal(err)
			}
			if err = writer.CompareAndSwap(ctx, 0, initial); err != nil {
				t.Fatal(err)
			}
			reader, _ := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file, ReadOnly: true})
			mux := http.NewServeMux()
			mux.Handle("/topology", topologyhttp.NewHandler(reader))
			platform := httptest.NewServer(mux)
			defer platform.Close()
			var mu sync.Mutex
			nodes := map[string]*exec.Cmd{}
			var all []*exec.Cmd
			startLocked := func(id string) error {
				if nodes[id] != nil {
					return nil
				}
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRejoinDataProcessHelper$")
				cmd.Env = append(os.Environ(), "DBPLAN_REJOIN_DATA=1", "DBPLAN_REJOIN_NODE="+id, "DBPLAN_REJOIN_DIR="+dir, "DBPLAN_REJOIN_ADDRESSES="+string(encoded), "DBPLAN_REJOIN_TOPOLOGY="+platform.URL+"/topology")
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					return err
				}
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				if err = cmd.Start(); err != nil {
					return err
				}
				all = append(all, cmd)
				line, err := bufio.NewReader(stdout).ReadString('\n')
				if err != nil || line != "READY\n" {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					return fmt.Errorf("node %s readiness %q: %v %s", id, line, err, stderr.String())
				}
				nodes[id] = cmd
				return nil
			}
			killLocked := func(id string) error {
				cmd := nodes[id]
				if cmd == nil {
					return nil
				}
				if err := cmd.Process.Kill(); err != nil {
					return err
				}
				_ = cmd.Wait()
				delete(nodes, id)
				return nil
			}
			defer func() {
				mu.Lock()
				defer mu.Unlock()
				for _, cmd := range all {
					if cmd.ProcessState == nil {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
				}
			}()
			mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if err := startLocked(r.URL.Query().Get("node")); err != nil {
					http.Error(w, err.Error(), 500)
					return
				}
				w.WriteHeader(200)
			})
			mux.HandleFunc("/fence", func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if err := killLocked(r.URL.Query().Get("node")); err != nil {
					http.Error(w, err.Error(), 500)
					return
				}
				w.WriteHeader(200)
			})
			for i, id := range ids {
				_ = ports[i].Close()
				mu.Lock()
				err = startLocked(id)
				mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			c, err := framework.NewClient(rejoinClientOptions(dir, addresses, platform.URL+"/topology"))
			if err != nil {
				t.Fatal(err)
			}
			if done, err := c.Execute(ctx, request("initial")); err != nil || !done.Done {
				t.Fatal(done, err)
			}
			pending := processRequest("prepared-rejoin")
			for i := range pending.Branches {
				pending.Branches[i].Mutations[0].Key = "held-" + pending.Branches[i].Participant
			}
			if _, err = core.Call(ctx, c.Backend("a"), core.Command{Op: "begin", Request: &pending}); err != nil {
				t.Fatal(err)
			}
			for _, b := range pending.Branches {
				if _, err = core.Call(ctx, c.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(pending.ID, b.Participant), Branch: &b}); err != nil {
					t.Fatal(err)
				}
			}
			targets := map[string]rivulet.Target{}
			for _, id := range []string{"n1", "n2"} {
				peer, err := c.Replica("a", id)
				if err != nil {
					t.Fatal(err)
				}
				targets[id] = framework.RemoteTarget{Replica: peer}
			}
			survivor, err := c.Replica("a", "n2")
			if err != nil {
				t.Fatal(err)
			}
			status, err := survivor.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			controller := rivulet.ManagedFailover{Store: writer, Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { mu.Lock(); defer mu.Unlock(); return killLocked("n1") }), Promotion: rivulet.CommittedPrefix{}, Evidence: rivulet.AllSurvivors{Followers: map[string]func(context.Context) (rivulet.Status, error){"n2": survivor.Status}}}
			if primary, err := controller.Switch(ctx, rivulet.Switch{Group: "a", OldPrimary: "n1", Epoch: 1, Candidates: []rivulet.Candidate{{ID: "n2", Committed: status.Committed, Healthy: true}}, Targets: targets}); err != nil || primary != "n2" {
				t.Fatal("managed switch", primary, err)
			}
			short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
			_, err = c.Execute(short, request("blocked-until-rejoin"))
			stop()
			if err == nil {
				t.Fatal("one-primary/one-replica policy silently weakened")
			}
			startManager := func(stopAt string) (*exec.Cmd, *bufio.Reader) {
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRejoinManagerProcessHelper$")
				cmd.Env = append(os.Environ(), "DBPLAN_REJOIN_MANAGER=1", "DBPLAN_REJOIN_STOP="+stopAt, "DBPLAN_REJOIN_STATE="+path, "DBPLAN_REJOIN_DIR="+dir, "DBPLAN_REJOIN_ADDRESSES="+string(encoded), "DBPLAN_REJOIN_TOPOLOGY="+platform.URL+"/topology", "DBPLAN_REJOIN_PLATFORM="+platform.URL)
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				cmd.Stderr = os.Stderr
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if cmd.ProcessState == nil {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
				})
				return cmd, bufio.NewReader(stdout)
			}
			manager, output := startManager(boundary)
			line, err := output.ReadString('\n')
			if err != nil || line != "BOUNDARY\n" {
				t.Fatal("manager fault boundary", line, err)
			}
			if err = manager.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = manager.Wait()
			view, err := reader.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			op := view.Rejoins["join-n1-a"]
			if op.Stage == rivulet.RejoinDone || view.Groups["a"].Recovering["n1"] != 1 {
				t.Fatal("lost interrupted management stage", op)
			}
			returning, err := c.Replica("a", "n1")
			if err != nil {
				t.Fatal(err)
			}
			state, err := returning.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if boundary != "activate" {
				if state.Available || state.Role != replication.Recovering {
					t.Fatal("recovery node exposed before activation", state)
				}
				if _, err = returning.Sync(ctx, replication.Frame{Group: "a", Epoch: 2, Probe: true}); err == nil {
					t.Fatal("recovering node supplied ACK")
				}
			} else {
				if !state.Available || state.Role != replication.Follower {
					t.Fatal("activation not durable", state)
				}
				if done, err := c.Execute(ctx, request("while-manager-down")); err != nil || !done.Done {
					t.Fatal(done, err)
				}
				if err = returning.Checkpoint(ctx); err != nil {
					t.Fatal(err)
				}
			}
			// Also kill the returning data process, then reopen from its durable role
			// and the still-interrupted metadata ticket before restarting management.
			mu.Lock()
			err = killLocked("n1")
			if err == nil {
				err = startLocked("n1")
			}
			mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			manager, output = startManager("")
			line, err = output.ReadString('\n')
			if err != nil || line != "DONE\n" {
				t.Fatal("management resume", line, err)
			}
			if err = manager.Wait(); err != nil {
				t.Fatal(err)
			}
			view, err = reader.Snapshot(ctx)
			if err != nil || view.Rejoins["join-n1-a"].Stage != rivulet.RejoinDone || len(view.Groups["a"].Recovering) != 0 || view.Groups["a"].Epoch != 2 {
				t.Fatal("rejoin publication", view, err)
			}
			locked, err := returning.Read(ctx, core.Command{Op: "get", Key: "held-a"}, 0)
			if err != nil || locked.Error == nil || locked.Error.Code != core.Locked {
				t.Fatal("snapshot lost prepared lock", locked, err)
			}
			for i := 0; i < 4; i++ {
				records, err := c.Recover(ctx)
				if err != nil {
					t.Fatal(records, err)
				}
				if len(records) == 0 {
					break
				}
			}
			record, err := c.Transaction(ctx, pending.ID)
			if err != nil || !record.Done || record.State != core.RolledBack {
				t.Fatal("prepared transaction recovery", record, err)
			}
			if done, err := c.Execute(ctx, request("after-rejoin")); err != nil || !done.Done {
				t.Fatal("original ACK requirement did not recover", done, err)
			}
			state, err = returning.Status(ctx)
			if err != nil || !state.Available || !state.Persistent || state.Epoch != 2 || state.Role != replication.Follower {
				t.Fatal(state, err)
			}
			// Business options deliberately remain epoch=1: metadata drives restart.
			mu.Lock()
			err = killLocked("n2")
			if err == nil {
				err = startLocked("n2")
			}
			mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if done, err := c.Execute(ctx, request("after-primary-restart")); err != nil || !done.Done {
				t.Fatal("durable topology not used on restart", done, err)
			}
		})
	}
}
