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

	"github.com/koleter/rivulet/internal/testcert"
	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/tcptransport"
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
	secure, err := loadTLS(os.Getenv("DBPLAN_KV_TLS_CA"), os.Getenv("DBPLAN_KV_TLS_CERT"), os.Getenv("DBPLAN_KV_TLS_KEY"), "", true, true)
	if err != nil {
		t.Fatal(err)
	}
	err = serve(context.Background(), Options{ID: os.Getenv("DBPLAN_KV_ID"), Address: os.Getenv("DBPLAN_KV_ADDRESS"), Directory: os.Getenv("DBPLAN_KV_DIR"), Peers: peers, Primaries: map[string]string{"a": "n1", "b": "n2", "c": "n3"}, AckCount: 1, TLSConfig: secure, ReplicaSources: true})
	if err != nil {
		t.Fatal(err)
	}
}

// TestIndependentKVProcessesKillRestartAndInterleavedShards launches three
// real KV processes hosting three interleaved shards, then verifies:
// committed checkpoints can advance while a replica is offline, the
// restarted replica catches up and answers reads, all state survives a full
// kill-and-restart cycle, idempotency evidence survives restarts, and a
// surviving voters automatically restore primary writes after a failure.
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
	peers := fmt.Sprintf("n1=tcp://%s,n2=tcp://%s,n3=tcp://%s", addresses["n1"], addresses["n2"], addresses["n3"])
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
	client := func(id, group string) *tcptransport.Client {
		seeds := []string{}
		for _, node := range ids {
			seeds = append(seeds, "tcp://"+addresses[node])
		}
		c := tcptransport.NewClient(tcptransport.ClientOptions{URLs: seeds, Group: group, DiscoverLeader: true})
		t.Cleanup(func() { _ = c.Close() })
		waitProcessPrimary(t, ctx, c)
		return c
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
	if err := client("n1", "a").Checkpoint(ctx); err != nil {
		t.Fatal("committed checkpoint was blocked by offline voter", err)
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
	write("n2", "a", "automatic-failover", "recovered-a")
	read("n2", "a", "recovered-a", 0)
}

// Exercise the actual multi-process example independently of platform-specific
// durable directory syncing. Each process leads one shard and follows two.
func TestKVProcessesTCPAndMTLS(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "TCP"
		if encrypted {
			name = "mTLS"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ids := []string{"n1", "n2", "n3"}
			addresses := map[string]string{}
			listeners := map[string]net.Listener{}
			for _, id := range ids {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				listeners[id] = l
				addresses[id] = l.Addr().String()
				t.Cleanup(func() { _ = l.Close() })
			}
			scheme := "tcp://"
			var authority *testcert.Authority
			caFile := ""
			dir := t.TempDir()
			if encrypted {
				scheme = "tls://"
				authority = testcert.New(t)
				caFile = filepath.Join(dir, "ca.pem")
				if err := os.WriteFile(caFile, authority.PEM, 0600); err != nil {
					t.Fatal(err)
				}
			}
			peers := fmt.Sprintf("n1=%s%s,n2=%s%s,n3=%s%s", scheme, addresses["n1"], scheme, addresses["n2"], scheme, addresses["n3"])
			for _, id := range ids {
				certFile, keyFile := "", ""
				if encrypted {
					identity := authority.Issue(t, time.Now().Add(time.Hour))
					certFile, keyFile = filepath.Join(dir, id+".crt"), filepath.Join(dir, id+".key")
					if err := os.WriteFile(certFile, identity.CertPEM, 0600); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(keyFile, identity.KeyPEM, 0600); err != nil {
						t.Fatal(err)
					}
				}
				_ = listeners[id].Close()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKVProcessHelper$")
				cmd.Env = append(os.Environ(), "DBPLAN_KV_CHILD=1", "DBPLAN_KV_ID="+id, "DBPLAN_KV_ADDRESS="+addresses[id], "DBPLAN_KV_PEERS="+peers, "DBPLAN_KV_DIR="+filepath.Join(dir, id), "DBPLAN_KV_TLS_CA="+caFile, "DBPLAN_KV_TLS_CERT="+certFile, "DBPLAN_KV_TLS_KEY="+keyFile)
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				if err = cmd.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
				var ready struct{ ID, URL string }
				if err = json.NewDecoder(stdout).Decode(&ready); err != nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					t.Fatal(err, stderr.String())
				}
				if ready.ID != id || ready.URL != scheme+addresses[id] {
					t.Fatal(ready)
				}
			}
			client := func(id, group string) *tcptransport.Client {
				seeds := []string{}
				for _, node := range ids {
					seeds = append(seeds, scheme+addresses[node])
				}
				o := tcptransport.ClientOptions{URLs: seeds, Group: group, DiscoverLeader: true}
				if encrypted {
					o.TLSConfig = authority.Client(t, true)
				}
				c := tcptransport.NewClient(o)
				t.Cleanup(func() { _ = c.Close() })
				waitProcessPrimary(t, ctx, c)
				return c
			}
			for i, group := range []string{"a", "b", "c"} {
				primary := client(ids[i], group)
				b, _ := json.Marshal(kv.Command{ID: "write-" + group, Op: "put", Key: "key", Value: group})
				if _, err := primary.Execute(ctx, b); err != nil {
					t.Fatal(err)
				}
				if err := primary.Flush(ctx); err != nil {
					t.Fatal(err)
				}
				for _, id := range ids {
					query, _ := json.Marshal(kv.Command{Op: "get", Key: "key"})
					out, err := client(id, group).Read(ctx, query, 1)
					if err != nil {
						t.Fatal(err)
					}
					var value kv.Result
					if err = json.Unmarshal(out.Data, &value); err != nil || value.Value != group {
						t.Fatal(value, err)
					}
				}
			}
		})
	}
}

func TestLoadTLSValidation(t *testing.T) {
	a := testcert.New(t)
	identity := a.Issue(t, time.Now().Add(time.Hour))
	dir := t.TempDir()
	ca, cert, key := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "node.crt"), filepath.Join(dir, "node.key")
	for path, data := range map[string][]byte{ca: a.PEM, cert: identity.CertPEM, key: identity.KeyPEM} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if c, err := loadTLS("", "", "", "", true, true); err != nil || c != nil {
		t.Fatal(c, err)
	}
	if c, err := loadTLS(ca, cert, key, "", true, true); err != nil || c.ClientCAs == nil {
		t.Fatal(c, err)
	}
	if c, err := loadTLS(ca, "", "", "", false, true); err != nil || c.RootCAs == nil {
		t.Fatal(c, err)
	}
	for _, test := range []struct {
		ca, cert, key, name string
		serving             bool
	}{
		{"", cert, key, "", true}, {ca, cert, "", "", true}, {ca, "", "", "", true}, {"missing.pem", cert, key, "", true},
	} {
		if _, err := loadTLS(test.ca, test.cert, test.key, test.name, test.serving, true); err == nil {
			t.Fatal("bad TLS configuration accepted", test)
		}
	}
}

func waitProcessPrimary(t *testing.T, ctx context.Context, c *tcptransport.Client) {
	t.Helper()
	query, _ := json.Marshal(kv.Command{Op: "get", Key: "__readiness__"})
	for {
		if _, err := c.Query(ctx, query); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("primary not ready", ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
}
