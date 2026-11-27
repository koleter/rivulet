package profile

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"dbplan/framework"
)

func TestClusterBackupRestoresNewDomainAndNeverRewindsRestart(t *testing.T) {
	configs := clusterConfigs(t, true)
	topology := filepath.Join(t.TempDir(), "source.state")
	for i := range configs {
		configs[i].Cluster.TopologyPath = topology
	}
	control, err := OpenControl(configs[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err = control.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var nodes []*Runtime
	for _, c := range configs {
		nodes = append(nodes, start(t, c))
	}
	awaitReady(t, nodes...)
	db := connect(t, nodes[1])
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('saved','original')")
	snapshot, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var original string
	if err = snapshot.QueryRowContext(ctx, "SELECT value FROM kv WHERE `key`='saved'").Scan(&original); err != nil {
		t.Fatal(err)
	}
	defer snapshot.Rollback()
	path := filepath.Join(t.TempDir(), "cluster.tar")
	if _, err = control.Backup(ctx, path, framework.BackupOptions{MaxBytes: 32 << 20}); err != nil {
		t.Fatal(err)
	}
	backup, err := framework.OpenBackup(path, 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(backup.Manifest.SnapshotIDs) == 0 {
		t.Fatal("backup omitted existing snapshot pins")
	}
	if len(backup.Manifest.Groups) != 3 {
		t.Fatal(backup.Manifest)
	}
	// Corrupt and truncated artifacts must fail verification before any storage opens.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)/2] ^= 1
	for name, data := range map[string][]byte{"corrupt": corrupt, "truncated": raw[:len(raw)/2]} {
		bad := filepath.Join(t.TempDir(), name)
		if err = os.WriteFile(bad, data, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = framework.OpenBackup(bad, 0); err == nil {
			t.Fatal(name, "accepted")
		}
	}
	exec(t, db, "UPDATE kv SET value='after-backup' WHERE `key`='saved'")
	// Destination uses new listeners, empty storage, and a distinct authoritative topology.
	restored := clusterConfigs(t, true)
	destination := filepath.Join(t.TempDir(), "destination.state")
	for i := range restored {
		restored[i].Cluster.TopologyPath = destination
		restored[i].Restore = &RestoreConfig{Path: path}
	}
	target, err := OpenControl(restored[0], nil)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	if err = target.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	var newNodes []*Runtime
	for _, c := range restored {
		newNodes = append(newNodes, start(t, c))
	}
	awaitReady(t, newNodes...)
	restoredDB := connect(t, newNodes[2])
	want(t, restoredDB, "saved", []byte("original"))
	want(t, db, "saved", []byte("after-backup"))
	exec(t, restoredDB, "UPDATE kv SET value='after-restore' WHERE `key`='saved'")
	for i, n := range newNodes {
		closeRuntime(t, n)
		newNodes[i] = nil
	}
	for i, c := range restored {
		newNodes[i] = start(t, c)
	}
	awaitReady(t, newNodes...)
	restarted := connect(t, newNodes[0])
	want(t, restarted, "saved", []byte("after-restore"))
}
