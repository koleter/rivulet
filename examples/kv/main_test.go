package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/httptransport"
)

// TestKVProcessHelper is not a standalone test: the parent test re-executes
// this binary with DBPLAN_KV_CHILD=1 so each helper process runs serve()
// against pre-allocated ports and a per-node data directory.
func TestKVProcessHelper(t *testing.T) {
	if os.Getenv("DBPLAN_KV_CHILD") != "1" {
		return
	}
	peers, err := pairs(os.Getenv("DBPLAN_KV_PEERS"))
	if err != nil {
		t.Fatal(err)
	}
	err = serve(context.Background(), Options{ID: os.Getenv("DBPLAN_KV_ID"), Address: os.Getenv("DBPLAN_KV_ADDRESS"), Directory: os.Getenv("DBPLAN_KV_DIR"), Peers: peers, Primaries: map[string]string{"a": "n1", "b": "n2", "c": "n3"}, AckCount: 1})
	if err != nil {
		t.Fatal(err)
	}
}

// TestIndependentKVProcessesKillRestartAndInterleavedShards launches three
// real KV processes hosting three interleaved shards, then verifies:
// checkpoint log collection is blocked while a replica is offline, the
// restarted replica catches up and answers reads, all state survives a full
// kill-and-restart cycle, idempotency evidence survives restarts, and a
// follower never spontaneously accepts primary writes.
func TestIndependentKVProcessesKillRestartAndInterleavedShards(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir := t.TempDir()
	ids := []string{"n1", "n2", "n3"}
	addresses := map[string]string{}
	// Hold all ports until the set is allocated, then hand each address to its
	// child. The example remains runnable with ordinary explicit listen flags.
	var listeners []net.Listener
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		addresses[id] = l.Addr().String()
	}
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	peers := fmt.Sprintf("n1=http://%s,n2=http://%s,n3=http://%s", addresses["n1"], addresses["n2"], addresses["n3"])
	children := map[string]*exec.Cmd{}
	start := func(id string) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKVProcessHelper$")
		cmd.Env = append(os.Environ(), "DBPLAN_KV_CHILD=1", "DBPLAN_KV_ID="+id, "DBPLAN_KV_ADDRESS="+addresses[id], "DBPLAN_KV_DIR="+filepath.Join(dir, id), "DBPLAN_KV_PEERS="+peers)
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
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			_ = cmd.Wait()
			t.Fatal("KV child failed", id, err, stderr.String())
		}
		var ready struct{ ID, URL string }
		if err = json.Unmarshal([]byte(line), &ready); err != nil || ready.ID != id {
			t.Fatal("KV readiness", line, err)
		}
		children[id] = cmd
	}
	kill := func(id string) {
		cmd := children[id]
		if err := cmd.Process.Kill(); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()
		delete(children, id)
	}
	client := func(id, group string) *httptransport.Client {
		return httptransport.NewClient(httptransport.ClientOptions{URLs: []string{"http://" + addresses[id]}, Group: group})
	}
	write := func(id, group, request, value string) {
		b, _ := json.Marshal(kv.Command{ID: request, Op: "put", Key: "key", Value: value})
		result, err := client(id, group).Execute(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		var got kv.Result
		if err = json.Unmarshal(result.Data, &got); err != nil || got.Error != "" || got.Value != value {
			t.Fatal(got, err)
		}
	}
	read := func(id, group, want string, min uint64) {
		b, _ := json.Marshal(kv.Command{Op: "get", Key: "key"})
		result, err := client(id, group).Read(ctx, b, min)
		if err != nil {
			t.Fatal(err)
		}
		var got kv.Result
		if err = json.Unmarshal(result.Data, &got); err != nil || !got.Found || got.Value != want {
			t.Fatal("KV value", id, group, got, err)
		}
	}
	for i, id := range ids {
		_ = listeners[i].Close()
		start(id)
	}
	for i, group := range []string{"a", "b", "c"} {
		write(ids[i], group, "first-"+group, "value-"+group)
	}
	if err := client("n1", "a").Checkpoint(ctx); err != nil {
		t.Fatal(err)
	}
	kill("n3")
	write("n1", "a", "while-replica-offline", "new-a")
	if err := client("n1", "a").Checkpoint(ctx); err == nil {
		t.Fatal("offline member did not block log collection")
	}
	start("n3")
	if err := client("n1", "a").Flush(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := client("n1", "a").Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	read("n3", "a", "new-a", s.Committed)
	read("n3", "c", "value-c", 0)
	for _, id := range ids {
		kill(id)
	}
	for _, id := range ids {
		start(id)
	}
	for i, group := range []string{"a", "b", "c"} {
		want := "value-" + group
		if group == "a" {
			want = "new-a"
		}
		read(ids[i], group, want, 0)
	}
	write("n1", "a", "while-replica-offline", "new-a")
	b, _ := json.Marshal(kv.Command{Op: "result", ID: "while-replica-offline"})
	result, err := client("n1", "a").Read(ctx, b, 0)
	if err != nil {
		t.Fatal(err)
	}
	var got kv.Result
	if err = json.Unmarshal(result.Data, &got); err != nil || !got.Known || got.Value != "new-a" {
		t.Fatal("idempotency evidence lost", got, err)
	}
	kill("n1")
	b, _ = json.Marshal(kv.Command{ID: "no-election", Op: "put", Key: "key", Value: "bad"})
	if _, err = client("n2", "a").Execute(ctx, b); err == nil {
		t.Fatal("follower spontaneously accepted primary write")
	}
}
