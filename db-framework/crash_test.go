package framework_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

func crashOptions(dir, backend string) framework.Options {
	router, _ := routing.New([]string{"a", "b", "c"})
	o := framework.Options{JournalShard: "a", Router: router, Model: kv.Model{}, Transactions: txn.Options{Local: true, CrossShard: true}}
	ids := []string{"n1", "n2", "n3"}
	for _, id := range ids {
		node := framework.NodeOptions{ID: id, OpenEngine: func(shard string) (storage.Engine, error) {
			return storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, id, shard+".db")})
		}}
		if backend == "file" {
			node.OpenLog = func(shard string) (replication.LogStore, error) {
				return replication.OpenFileLog(replication.FileLogOptions{Path: filepath.Join(dir, id, shard+".wal")})
			}
		}
		o.Nodes = append(o.Nodes, node)
	}
	for i, shard := range []string{"a", "b", "c"} {
		var followers []string
		for _, id := range ids {
			if id != ids[i] {
				followers = append(followers, id)
			}
		}
		o.Shards = append(o.Shards, framework.ShardOptions{ID: shard, Primary: ids[i], Followers: followers, Epoch: 1, AckPolicy: replication.Count(1), AckCondition: replication.Durable{}, Timeout: time.Second, BatchEntries: 2})
	}
	return o
}

func TestFrameworkCrashHelper(t *testing.T) {
	if os.Getenv("DBPLAN_FRAMEWORK_CHILD") != "1" {
		return
	}
	ctx := context.Background()
	o := crashOptions(os.Getenv("DBPLAN_FRAMEWORK_DIR"), os.Getenv("DBPLAN_FRAMEWORK_BACKEND"))
	f := start(t, ctx, o)
	r := request("crash-transaction")
	if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "begin", Request: &r}); err != nil {
		t.Fatal(err)
	}
	for _, b := range r.Branches {
		if _, err := core.Call(ctx, f.Backend(b.Participant), core.Command{Op: "prepare", ID: core.BranchID(r.ID, b.Participant), Branch: &b}); err != nil {
			t.Fatal(err)
		}
	}
	if os.Getenv("DBPLAN_FRAMEWORK_PHASE") == "decided" {
		if _, err := core.Call(ctx, f.Backend("a"), core.Command{Op: "decide", ID: r.ID, Decision: core.Committed}); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range o.Shards {
		if err := f.Replica(s.ID, s.Primary).Checkpoint(ctx); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Println("CHECKPOINTED")
	for {
		time.Sleep(time.Hour)
	}
}

func TestTransactionEvidenceSurvivesCheckpointAndProcessKill(t *testing.T) {
	for _, backend := range []string{"engine", "file"} {
		for _, phase := range []string{"prepared", "decided"} {
			t.Run(backend+"/"+phase, func(t *testing.T) {
				dir := t.TempDir()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFrameworkCrashHelper$")
				cmd.Env = append(os.Environ(), "DBPLAN_FRAMEWORK_CHILD=1", "DBPLAN_FRAMEWORK_DIR="+dir, "DBPLAN_FRAMEWORK_BACKEND="+backend, "DBPLAN_FRAMEWORK_PHASE="+phase)
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				cmd.Stderr = os.Stderr
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
				line, err := bufio.NewReader(stdout).ReadString('\n')
				if err != nil || line != "CHECKPOINTED\n" {
					t.Fatal("child did not checkpoint transaction evidence", line, err)
				}
				if err = cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				_ = cmd.Wait()
				o := crashOptions(dir, backend)
				f := start(t, ctx, o)
				defer f.Close()
				for _, s := range o.Shards {
					if f.Replica(s.ID, s.Primary).Status().Checkpoint == 0 {
						t.Fatal("test did not recover a compacted checkpoint")
					}
				}
				for _, b := range request("crash-transaction").Branches {
					got, err := f.Read(ctx, b.Participant, b.Mutations[0].Key, 0)
					if err != nil || got.Error == nil || got.Error.Code != core.Locked {
						t.Fatal("prepared lock lost after kill", got, err)
					}
				}
				recovered, err := f.Recover(ctx)
				if err != nil || len(recovered) != 1 || !recovered[0].Done {
					t.Fatal(recovered, err)
				}
				want := core.RolledBack
				if phase == "decided" {
					want = core.Committed
				}
				if recovered[0].State != want {
					t.Fatal("durable decision changed", recovered[0])
				}
				for _, b := range request("crash-transaction").Branches {
					got, err := f.Read(ctx, b.Participant, b.Mutations[0].Key, 0)
					if err != nil || got.Error != nil || got.Cell == nil || got.Cell.Exists != (phase == "decided") {
						t.Fatal("participant recovery diverged", got, err)
					}
					if phase == "decided" && string(got.Cell.Value) != string(b.Mutations[0].Value) {
						t.Fatal("committed value lost")
					}
				}
			})
		}
	}
}
