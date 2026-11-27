package framework_test

import (
	"bufio"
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
	"strings"
	"sync"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/topologyhttp"
)

func coldPause(stage string) {
	if os.Getenv("DBPLAN_COLD_BOUNDARY") == stage {
		fmt.Println("BOUNDARY")
		for {
			time.Sleep(time.Hour)
		}
	}
}

type coldStore struct{ rivulet.TopologyStore }

func (s coldStore) CompareAndSwap(ctx context.Context, v uint64, t rivulet.Topology) error {
	g := t.Groups["a"]
	if g.Switch == nil && g.LastSwitch != nil {
		coldPause("before-publication")
	}
	err := s.TopologyStore.CompareAndSwap(ctx, v, t)
	if err == nil && g.Switch == nil && g.LastSwitch != nil {
		coldPause("after-publication")
	}
	return err
}

type coldTransport struct{ framework.Transport }
type coldRemote struct {
	framework.RemoteReplica
	pause bool
}

func (t coldTransport) Replica(e framework.Endpoint, shard string) framework.RemoteReplica {
	return coldRemote{RemoteReplica: t.Transport.Replica(e, shard), pause: shard == "a" && e.ID == "n2"}
}
func (r coldRemote) ChangeRole(ctx context.Context, e uint64, role replication.Role, commit uint64) error {
	if r.pause {
		coldPause("before-role")
	}
	err := r.RemoteReplica.ChangeRole(ctx, e, role, commit)
	if err == nil && r.pause {
		coldPause("after-role")
	}
	return err
}
func TestColdManagerProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_COLD_MANAGER") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	path := os.Getenv("DBPLAN_COLD_STATE")
	file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	store, err := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file})
	if err != nil {
		t.Fatal(err)
	}
	required, _ := strconv.ParseUint(os.Getenv("DBPLAN_COLD_REQUIRED"), 10, 64)
	m, err := framework.NewManager(framework.ManagerOptions{Store: coldStore{store}, Ownership: rivulet.FileOwnership{Path: path + ".lock"}, Transport: coldTransport{framework.NewHTTPTransport(framework.HTTPOptions{AllowAdministration: true})}, Promotion: rivulet.Priority{}, Evidence: rivulet.EvidenceFunc(func(context.Context, string, uint64) (uint64, error) { return required, nil }), Fencer: rivulet.FenceFunc(func(ctx context.Context, node string, epoch uint64) error {
		req, err := http.NewRequestWithContext(ctx, "POST", os.Getenv("DBPLAN_COLD_PLATFORM")+"/fence?node="+node, nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return fmt.Errorf("fence failed")
		}
		return nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	var primary string
	if os.Getenv("DBPLAN_COLD_RESUME") == "1" {
		primary, err = m.ResumeSwitch(ctx, "a")
	} else {
		primary, err = m.Switch(ctx, "a", 1, required)
	}
	if err != nil || primary != "n2" {
		t.Fatal(primary, err)
	}
	fmt.Println("DONE")
}

func TestColdSwitchRecoveryAcrossAllProcessDeaths(t *testing.T) {
	for _, followers := range []int{1, 2} {
		for _, boundary := range []string{"before-role", "after-role", "before-publication", "after-publication"} {
			t.Run(fmt.Sprintf("followers%d/%s", followers, boundary), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
				defer cancel()
				dir := t.TempDir()
				ids := []string{"n1", "n2", "n3"}
				addresses := map[string]string{}
				for _, id := range ids {
					l, err := net.Listen("tcp", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					addresses[id] = l.Addr().String()
					_ = l.Close()
				}
				encoded, _ := json.Marshal(addresses)
				path := filepath.Join(dir, "topology.state")
				file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: path})
				if err != nil {
					t.Fatal(err)
				}
				writer, _ := rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file})
				initial, err := framework.TopologyFromOptions(nodeRuntimeOptions(dir, "n1", addresses, followers))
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
				kill := func(id string) error {
					if cmd := nodes[id]; cmd != nil {
						if err := cmd.Process.Kill(); err != nil {
							return err
						}
						_ = cmd.Wait()
						delete(nodes, id)
					}
					return nil
				}
				startNode := func(id string, maintenance bool) error {
					if nodes[id] != nil {
						return nil
					}
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRejoinDataProcessHelper$")
					cmd.Env = append(os.Environ(), "DBPLAN_REJOIN_DATA=1", "DBPLAN_REJOIN_NODE="+id, "DBPLAN_REJOIN_DIR="+dir, "DBPLAN_REJOIN_ADDRESSES="+string(encoded), "DBPLAN_REJOIN_TOPOLOGY="+platform.URL+"/topology", "DBPLAN_COLD_FOLLOWERS="+strconv.Itoa(followers))
					if maintenance {
						cmd.Env = append(cmd.Env, "DBPLAN_COLD_MAINTENANCE=1")
					}
					out, err := cmd.StdoutPipe()
					if err != nil {
						return err
					}
					cmd.Stderr = os.Stderr
					if err = cmd.Start(); err != nil {
						return err
					}
					r := bufio.NewReader(out)
					line, err := r.ReadString('\n')
					if err != nil || line != "READY\n" {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
						rest, _ := r.ReadString('\n')
						return fmt.Errorf("node %s startup %q %q %v", id, line, rest, err)
					}
					nodes[id] = cmd
					return nil
				}
				defer func() {
					mu.Lock()
					defer mu.Unlock()
					for id := range nodes {
						_ = kill(id)
					}
				}()
				mux.HandleFunc("/fence", func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					defer mu.Unlock()
					if err := kill(r.URL.Query().Get("node")); err != nil {
						http.Error(w, err.Error(), 500)
						return
					}
					w.WriteHeader(200)
				})
				for _, id := range ids {
					if err = startNode(id, false); err != nil {
						t.Fatal(err)
					}
				}
				co := rejoinClientOptions(dir, addresses, platform.URL+"/topology")
				if followers == 2 {
					for i := range co.Shards {
						co.Shards[i].Nodes = ids
					}
				}
				c, err := framework.NewClient(co)
				if err != nil {
					t.Fatal(err)
				}
				if r, err := c.Execute(ctx, request("cold-initial")); err != nil || !r.Done {
					t.Fatal(r, err)
				}
				var requests []core.Request
				for _, decided := range []bool{false, true} {
					id := "prepared"
					if decided {
						id = "decided"
					}
					r := processRequest("cold-" + id)
					for i := range r.Branches {
						r.Branches[i].Mutations[0].Key = id + "-" + r.Branches[i].Participant
					}
					if _, err = core.Call(ctx, c.Backend("a"), core.Command{Op: "begin", Request: &r}); err != nil {
						t.Fatal(err)
					}
					for _, b := range r.Branches {
						if _, err = core.Call(ctx, c.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(r.ID, b.Participant), Branch: &b}); err != nil {
							t.Fatal(err)
						}
					}
					if decided {
						if _, err = core.Call(ctx, c.Backend("a"), core.Command{Op: "decide", ID: r.ID, Decision: core.Committed}); err != nil {
							t.Fatal(err)
						}
					}
					requests = append(requests, r)
				}
				survivor, _ := c.Replica("a", "n2")
				status, err := survivor.Status(ctx)
				if err != nil {
					t.Fatal(err)
				}
				startManager := func(stop string, resume bool) (*exec.Cmd, *bufio.Reader) {
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestColdManagerProcessHelper$")
					cmd.Env = append(os.Environ(), "DBPLAN_COLD_MANAGER=1", "DBPLAN_COLD_STATE="+path, "DBPLAN_COLD_PLATFORM="+platform.URL, "DBPLAN_COLD_REQUIRED="+strconv.FormatUint(status.Committed, 10), "DBPLAN_COLD_BOUNDARY="+stop)
					if resume {
						cmd.Env = append(cmd.Env, "DBPLAN_COLD_RESUME=1")
					}
					out, e := cmd.StdoutPipe()
					if e != nil {
						t.Fatal(e)
					}
					cmd.Stderr = os.Stderr
					if e = cmd.Start(); e != nil {
						t.Fatal(e)
					}
					t.Cleanup(func() {
						if cmd.ProcessState == nil {
							_ = cmd.Process.Kill()
							_ = cmd.Wait()
						}
					})
					return cmd, bufio.NewReader(out)
				}
				manager, out := startManager(boundary, false)
				line, err := out.ReadString('\n')
				if err != nil || line != "BOUNDARY\n" {
					rest, _ := out.ReadString('\n')
					t.Fatal("switch boundary", line, rest, err)
				}
				_ = manager.Process.Kill()
				_ = manager.Wait()
				mu.Lock()
				for _, id := range ids {
					if err = kill(id); err != nil {
						t.Fatal(err)
					}
				}
				mu.Unlock()
				for _, id := range ids {
					if err = startNode(id, true); err != nil {
						t.Fatal(err)
					}
				}
				view, err := reader.Snapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				g := view.Groups["a"]
				if g.Epoch != 2 {
					t.Fatal("epoch not reserved exactly once", g)
				}
				old, _ := c.Replica("a", "n1")
				s, err := old.Status(ctx)
				if err != nil || s.Available || s.Role != replication.Recovering {
					t.Fatal("old primary not parked", s, err)
				}
				if boundary != "after-publication" {
					s, err = survivor.Status(ctx)
					if err != nil || s.Available || !s.ControlReady || s.Role != replication.Maintenance {
						t.Fatal(s, err)
					}
					ticket, _ := g.Ticket("n2")
					if err = survivor.ReleaseSwitch(ctx, ticket); err == nil {
						t.Fatal("unpublished switch released by RPC")
					}
					if _, err = survivor.Sync(ctx, replication.Frame{Group: "a", Epoch: 2, Probe: true}); err == nil {
						t.Fatal("maintenance ACK")
					}
					if _, err = survivor.Execute(ctx, core.Command{Op: "get", Key: "prepared-a"}); err == nil {
						t.Fatal("maintenance data access")
					}
				}
				manager, out = startManager("", true)
				line, err = out.ReadString('\n')
				if err != nil || line != "DONE\n" {
					rest, _ := out.ReadString('\n')
					t.Fatal("resume", line, rest, err)
				}
				if err = manager.Wait(); err != nil {
					t.Fatal(err)
				}
				view, err = reader.Snapshot(ctx)
				if err != nil || view.Groups["a"].Switch != nil || view.Groups["a"].LastSwitch == nil || view.Groups["a"].Epoch != 2 {
					t.Fatal("publication", view, err)
				}
				if followers == 1 {
					short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
					_, err = c.Execute(short, request("must-await-rejoin"))
					stop()
					if err == nil {
						t.Fatal("strict ACK lowered")
					}
				}
				// Rejoin always re-fences/restarts the parked process under a real operation ID.
				backend, err := framework.NewRejoinBackend(framework.RejoinBackendOptions{Client: c, Start: func(context.Context, rivulet.RejoinPlan) error { return startNode("n1", true) }})
				if err != nil {
					t.Fatal(err)
				}
				rc := rivulet.RejoinController{Store: writer, Backend: backend, Fencer: rivulet.FenceFunc(func(context.Context, string, uint64) error { return kill("n1") })}
				if op, err := rc.Begin(ctx, "cold-rejoin", "a", "n1"); err != nil || op.Stage != rivulet.RejoinDone {
					t.Fatal(op, err)
				}
				for _, r := range requests {
					key := r.Branches[0].Mutations[0].Key
					result, err := old.Read(ctx, core.Command{Op: "get", Key: key}, 0)
					if err != nil || result.Error == nil || result.Error.Code != core.Locked {
						t.Fatal("prepared lock lost", r.ID, result, err)
					}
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
				for _, r := range requests {
					record, err := c.Transaction(ctx, r.ID)
					want := core.RolledBack
					if strings.Contains(r.ID, "decided") {
						want = core.Committed
					}
					if err != nil || !record.Done || record.State != want {
						t.Fatal("transaction recovery", record, err)
					}
				}
				if record, err := c.Execute(ctx, request("cold-after-recovery")); err != nil || !record.Done {
					t.Fatal("original replication contract", record, err)
				}
				// Repeating the original switch request must never fence the new primary.
				m, err := framework.NewManager(framework.ManagerOptions{Store: writer, Ownership: rivulet.NewMemoryOwnership(), Transport: co.Transport})
				if err != nil {
					t.Fatal(err)
				}
				if primary, err := m.Switch(ctx, "a", 1, status.Committed); err != nil || primary != "n2" {
					t.Fatal("switch retry", primary, err)
				}
				view, err = reader.Snapshot(ctx)
				if err != nil || view.Groups["a"].Epoch != 2 {
					t.Fatal("retry reserved another epoch", view, err)
				}
			})
		}
	}
}
