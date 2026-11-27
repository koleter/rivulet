package profile

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReadinessTracksMaintenanceAndACKMembers(t *testing.T) {
	configs := clusterConfigs(t, true)
	path := filepath.Join(t.TempDir(), "topology")
	for i := range configs {
		configs[i].Storage = StorageConfig{Mode: "memory", Module: "memory"}
		configs[i].Cluster.TopologyPath = path
	}
	control, err := OpenControl(configs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err = control.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var nodes []*Runtime
	for _, c := range configs {
		nodes = append(nodes, start(t, c))
	}
	awaitReady(t, nodes...)
	request := func(path string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "GET", configs[0].Cluster.Nodes[0].Endpoint+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+configs[0].Cluster.RPC.Token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		return res.StatusCode, string(b)
	}
	if code, body := request("/ready"); code != 200 {
		t.Fatal(code, body)
	}
	if code, body := request("/metrics"); code != 200 || !strings.Contains(body, "dbplan_replica_committed") || !strings.Contains(body, "dbplan_replica_recovering") {
		t.Fatal(code, body)
	}
	if err = control.Client.BeginMaintenance(ctx, "test-barrier"); err != nil {
		t.Fatal(err)
	}
	if code, body := request("/ready"); code != 503 || !strings.Contains(body, "test-barrier") {
		t.Fatal(code, body)
	}
	if code, body := request("/health"); code != 200 {
		t.Fatal(code, body)
	}
	if err = control.Client.EndMaintenance(ctx, "wrong-barrier"); err == nil {
		t.Fatal("another ID released maintenance")
	}
	if err = control.Client.EndMaintenance(ctx, "test-barrier"); err != nil {
		t.Fatal(err)
	}
	if code, body := request("/ready"); code != 200 {
		t.Fatal(code, body)
	}
	closeRuntime(t, nodes[1])
	if code, body := request("/ready"); code != 503 {
		t.Fatal(code, body)
	}
}
