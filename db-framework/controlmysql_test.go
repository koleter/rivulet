package framework_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"dbplan/cluster"
	"dbplan/cluster/controlmysql"
	_ "github.com/go-sql-driver/mysql"
)

func mysqlControlDatabase(t *testing.T) *sql.DB {
	t.Helper()
	binary := os.Getenv("DBPLAN_TEST_MYSQLD")
	if binary == "" {
		var err error
		binary, err = exec.LookPath("mysqld")
		if err != nil {
			t.Skip("mysqld not installed; set DBPLAN_TEST_MYSQLD for control-plane integration tests")
		}
	}
	dir, err := os.MkdirTemp("/tmp", "dbplan-control-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	data := filepath.Join(dir, "data")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	init := exec.CommandContext(ctx, binary, "--no-defaults", "--initialize-insecure", "--datadir="+data)
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initialize temporary MySQL: %v\n%s", err, output)
	}
	socket := filepath.Join(dir, "mysql.sock")
	log := filepath.Join(dir, "mysql.log")
	command := exec.Command(binary, "--no-defaults", "--datadir="+data, "--socket="+socket, "--skip-networking", "--pid-file="+filepath.Join(dir, "mysql.pid"), "--log-error="+log, "--innodb-buffer-pool-size=32M")
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = command.Process.Kill(); _ = command.Wait() })
	db, err := sql.Open("mysql", "root@unix("+socket+")/?timeout=2s&readTimeout=3s&writeTimeout=3s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for {
		if err = db.PingContext(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			b, _ := os.ReadFile(log)
			t.Fatalf("temporary MySQL not ready: %v\n%s", err, b)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err = db.ExecContext(ctx, "CREATE DATABASE dbplan_test"); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	db, err = sql.Open("mysql", "root@unix("+socket+")/dbplan_test?timeout=2s&readTimeout=3s&writeTimeout=3s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}
func TestMySQLControlPlaneSerializesManagersAndRejectsLostOwnership(t *testing.T) {
	db := mysqlControlDatabase(t)
	first, err := controlmysql.New(controlmysql.Options{DB: db, Namespace: "cluster-test", CheckInterval: 20 * time.Millisecond, CheckTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, release, err := cluster.AcquireManagement(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	topology := cluster.Topology{Format: 1, Revision: 1, Nodes: map[string]cluster.NodeInfo{"n": {ID: "n", Endpoint: "http://127.0.0.1:7000"}}, Groups: map[string]cluster.GroupInfo{"g": {ID: "g", Primary: "n", Epoch: 1}}}
	if err = first.CompareAndSwap(ctx, 0, topology); err != nil {
		t.Fatal(err)
	}
	second, err := controlmysql.New(controlmysql.Options{DB: db, Namespace: "cluster-test"})
	if err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, _, err = cluster.AcquireManagement(blocked, second); err == nil {
		t.Fatal("second manager acquired active ownership")
	}
	oldToken := cluster.Token(ctx)
	if err = first.Verify(context.Background(), oldToken); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(context.Background(), fmt.Sprintf("KILL CONNECTION %d", oldToken.Session)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("lost management session did not cancel operation")
	}
	if err = first.Verify(context.Background(), oldToken); err == nil {
		t.Fatal("lost owner token remained valid")
	}
	ctx2, release2, err := cluster.AcquireManagement(context.Background(), second)
	if err != nil {
		t.Fatal(err)
	}
	defer release2()
	if cluster.Token(ctx2).Generation <= oldToken.Generation {
		t.Fatal("ownership generation did not advance")
	}
	next := cluster.CloneTopology(topology)
	next.Revision = 2
	if err = first.CompareAndSwap(ctx, 1, next); err == nil {
		t.Fatal("lost manager wrote metadata")
	}
	if err = second.CompareAndSwap(ctx2, 1, next); err != nil {
		t.Fatal(err)
	}
	read, err := first.Snapshot(context.Background())
	if err != nil || read.Revision != 2 {
		t.Fatal(read, err)
	}
	b, _ := json.Marshal(read)
	if bytes.Contains(b, []byte("password")) {
		t.Fatal("unexpected credentials in metadata")
	}
}
