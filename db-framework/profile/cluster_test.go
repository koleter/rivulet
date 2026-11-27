package profile

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
)

func clusterConfigs(t *testing.T, enabled bool) []Config {
	t.Helper()
	var nodes []ClusterNode
	for _, id := range []string{"n1", "n2", "n3"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := l.Addr().String()
		_ = l.Close()
		nodes = append(nodes, ClusterNode{ID: id, Endpoint: "http://" + address})
	}
	shards := []ClusterShard{{ID: "a", Primary: "n1", Followers: []string{"n2"}, Epoch: 1, AckCount: 1}, {ID: "b", Primary: "n2", Followers: []string{"n3"}, Epoch: 1, AckCount: 1}, {ID: "c", Primary: "n3", Followers: []string{"n1"}, Epoch: 1, AckCount: 1}}
	var configs []Config
	for i, node := range nodes {
		c := testConfig(t, "bolt", enabled)
		c.Storage.Path = filepath.Join(t.TempDir(), node.ID)
		c.Cluster = &ClusterConfig{Node: node.ID, Address: node.Endpoint[len("http://"):], Nodes: nodes, Shards: shards, JournalShard: "a", RPC: RPCConfig{Token: "cluster-test-rpc-token-12345"}}
		debugMillis := int(testControlTimeout(0) / time.Millisecond)
		c.MySQL.CommandTimeoutMillis = debugMillis
		c.Cluster.RPC.RequestTimeoutMillis = debugMillis
		c.Cluster.ReplicationTimeoutMillis = debugMillis
		configs = append(configs, c)
		_ = i
	}
	return configs
}
func awaitReady(t *testing.T, runtimes ...*Runtime) {
	t.Helper()
	deadline := time.Now().Add(testControlTimeout(30 * time.Second))
	for {
		ready := true
		for _, r := range runtimes {
			ready = ready && r.Ready()
		}
		if ready {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("distributed profile did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
func TestConfiguredMySQLClusterRoutesRemoteWritesAndCrossShardTransactions(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			configs := clusterConfigs(t, enabled)
			var runtimes []*Runtime
			for _, c := range configs {
				runtimes = append(runtimes, start(t, c))
			}
			awaitReady(t, runtimes...)
			db1, db2, db3 := connect(t, runtimes[0]), connect(t, runtimes[1]), connect(t, runtimes[2])
			router, _ := routing.New([]string{"a", "b", "c"})
			keys := map[string]string{}
			for i := 0; len(keys) < 3; i++ {
				key := fmt.Sprintf("route-%d", i)
				keys[router.Route(kv.Key("app", key))] = key
			}
			for _, key := range keys {
				exec(t, db3, "INSERT INTO kv (`key`,value) VALUES (?,?)", key, "before")
				want(t, db1, key, []byte("before"))
				want(t, db2, key, []byte("before"))
			}
			response, err := http.Get(configs[0].Cluster.Nodes[0].Endpoint + "/v1/shards/a/status")
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != 401 {
				t.Fatal("internal RPC exposed without authentication", response.StatusCode)
			}
			if enabled {
				tx, err := db2.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatal(err)
				}
				for _, key := range keys {
					exec(t, tx, "UPDATE kv SET value='after' WHERE `key`=?", key)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
				for _, key := range keys {
					want(t, db1, key, []byte("after"))
				}
				// A different gateway's restart must not close this live read view.
				tx, err = db2.Begin()
				if err != nil {
					t.Fatal(err)
				}
				want(t, tx, keys["a"], []byte("after"))
				_ = db1.Close()
				closeRuntime(t, runtimes[0])
				runtimes[0] = start(t, configs[0])
				awaitReady(t, runtimes[0])
				db1 = connect(t, runtimes[0])
				exec(t, db1, "UPDATE kv SET value='latest' WHERE `key`=?", keys["a"])
				want(t, tx, keys["a"], []byte("after"))
				if err = tx.Rollback(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// Debug launch profiles can extend wall-clock network/test budgets while paused.
func testControlTimeout(fallback time.Duration) time.Duration {
	if raw := os.Getenv("DBPLAN_TEST_TIMEOUT"); raw != "" {
		if value, err := time.ParseDuration(raw); err == nil && value > 0 {
			return value
		}
	}
	return fallback
}
