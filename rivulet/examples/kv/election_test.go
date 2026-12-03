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

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/tcptransport"
)

func TestAutomaticElectionAcrossKVProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ids := []string{"n1", "n2", "n3"}
	addresses := map[string]string{}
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
	peers := fmt.Sprintf("n1=tcp://%s,n2=tcp://%s,n3=tcp://%s", addresses["n1"], addresses["n2"], addresses["n3"])
	dir := t.TempDir()
	children := map[string]*exec.Cmd{}
	seeds := []string{}
	for _, id := range ids {
		seeds = append(seeds, "tcp://"+addresses[id])
	}
	start := func(id string) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKVProcessHelper$")
		cmd.Env = append(os.Environ(), "DBPLAN_KV_CHILD=1", "DBPLAN_KV_ID="+id, "DBPLAN_KV_ADDRESS="+addresses[id], "DBPLAN_KV_DIR="+filepath.Join(dir, id), "DBPLAN_KV_PEERS="+peers)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err = cmd.Start(); err != nil {
			t.Fatal(err)
		}
		children[id] = cmd
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		line, err := bufio.NewReader(out).ReadString('\n')
		if err != nil {
			_ = cmd.Wait()
			t.Fatal(id, err, stderr.String())
		}
		var ready struct{ ID, URL string }
		if err = json.Unmarshal([]byte(line), &ready); err != nil || ready.ID != id {
			t.Fatal("readiness", line, err)
		}
	}
	for i, id := range ids {
		_ = listeners[i].Close()
		start(id)
	}
	clients := map[string]*tcptransport.Client{}
	for _, id := range ids {
		client := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{"tcp://" + addresses[id]}, Group: "a", Timeout: 200 * time.Millisecond})
		clients[id] = client
		t.Cleanup(func() { _ = client.Close() })
	}
	discover := tcptransport.NewClient(tcptransport.ClientOptions{URLs: seeds, Group: "a", DiscoverLeader: true, Timeout: time.Second})
	defer discover.Close()
	waitLeader := func(exclude string) string {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			for _, id := range ids {
				if id == exclude {
					continue
				}
				s, err := clients[id].Status(ctx)
				if err == nil && s.Role == rivulet.Primary {
					q, _ := json.Marshal(kv.Command{Op: "get", Key: "key"})
					if _, err = clients[id].Query(ctx, q); err == nil {
						return id
					}
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatal("no process won automatic election")
		return ""
	}
	write := func(request, value string) []byte {
		b, _ := json.Marshal(kv.Command{ID: request, Op: "put", Key: "key", Value: value})
		result, err := discover.Execute(ctx, b)
		if err != nil {
			t.Fatal("write", err)
		}
		return result.Data
	}
	old := waitLeader("")
	write("before", "one")
	if err := children[old].Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = children[old].Wait()
	next := waitLeader(old)
	afterResult := write("after", "two")
	if err := clients[next].Checkpoint(ctx); err != nil {
		t.Fatal("consensus checkpoint", err)
	}
	start(old)
	deadline := time.Now().Add(5 * time.Second)
	caught := false
	for time.Now().Before(deadline) {
		s, err := clients[old].Status(ctx)
		p, pe := clients[next].Status(ctx)
		if err == nil && pe == nil && s.Role == rivulet.Follower && s.Epoch == p.Epoch && s.Committed == p.Committed {
			caught = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !caught {
		t.Fatal("restarted old primary did not rejoin as a caught-up follower")
	}
	b, _ := json.Marshal(kv.Command{Op: "get", Key: "key"})
	result, err := discover.Read(ctx, b, 0)
	if err != nil {
		t.Fatal(err)
	}
	var value kv.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != "two" {
		t.Fatal(string(result.Data), err)
	}
	// Retrying a completed request after election must retain its result.
	b, _ = json.Marshal(kv.Command{ID: "after", Op: "put", Key: "key", Value: "two"})
	var result2 r.Result
	result2, err = discover.Execute(ctx, b)
	if err != nil || !bytes.Equal(result2.Data, afterResult) {
		t.Fatal("idempotency result lost", string(result2.Data), err)
	}
}
