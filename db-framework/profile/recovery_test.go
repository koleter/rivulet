package profile

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	osexec "os/exec"
	"path/filepath"
	"testing"
	"time"

	core "dbplan/framework/api"
)

func TestProfileCrashHelper(t *testing.T) {
	raw := os.Getenv("DBPLAN_PROFILE_CRASH_CONFIG")
	if raw == "" {
		return
	}
	var c Config
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		t.Fatal(err)
	}
	r := start(t, c)
	db := connect(t, r)
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('acknowledged','durable')")
	if c.Transactions.Enabled {
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if _, err = conn.ExecContext(context.Background(), "BEGIN"); err != nil {
			t.Fatal(err)
		}
		if _, err = conn.ExecContext(context.Background(), "INSERT INTO kv (`key`,value) VALUES ('uncommitted','invisible')"); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(os.Getenv("DBPLAN_PROFILE_CRASH_READY"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	select {}
}
func TestDiskProfilesRecoverAfterProcessKill(t *testing.T) {
	for _, module := range []string{"bolt", "pebble"} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/transactions=%v", module, enabled), func(t *testing.T) {
				c := testConfig(t, module, enabled)
				b, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				ready := filepath.Join(t.TempDir(), "ready")
				command := osexec.Command(os.Args[0], "-test.run=^TestProfileCrashHelper$")
				command.Env = append(os.Environ(), "DBPLAN_PROFILE_CRASH_CONFIG="+string(b), "DBPLAN_PROFILE_CRASH_READY="+ready)
				output := &bytes.Buffer{}
				command.Stdout = output
				command.Stderr = output
				if err = command.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = command.Process.Kill() })
				deadline := time.Now().Add(20 * time.Second)
				for {
					if _, err = os.Stat(ready); err == nil {
						break
					}
					if time.Now().After(deadline) {
						_ = command.Process.Kill()
						_ = command.Wait()
						t.Fatalf("helper failed: %s", output.String())
					}
					time.Sleep(10 * time.Millisecond)
				}
				if err = command.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				_ = command.Wait()
				c.Transactions.Enabled = !enabled
				r := start(t, c)
				db := connect(t, r)
				want(t, db, "acknowledged", []byte("durable"))
				missing(t, db, "uncommitted")
				active, e := core.Call(context.Background(), r.kernel.Backend("kv"), core.Command{Op: "active_snapshots"})
				if e != nil || len(active.Snapshots) != 0 {
					t.Fatalf("crash-orphaned pins survived startup: %+v %v", active, e)
				}
				exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('after-recovery','ok')")
			})
		}
	}
}
func TestMemoryProfileNeverCreatesStorageOrCheckpointFiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	for _, enabled := range []bool{false, true} {
		r := start(t, testConfig(t, "memory", enabled))
		db := connect(t, r)
		exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('k','v')")
		if err := r.kernel.Replica("kv", "local").Checkpoint(context.Background()); err != nil {
			t.Fatal(err)
		}
		closeRuntime(t, r)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("RAM profile wrote checkpoint/temp files: %v %v", files, err)
	}
}
func TestDiskOwnershipAndStorageIdentity(t *testing.T) {
	c := testConfig(t, "bolt", true)
	r := start(t, c)
	db := connect(t, r)
	exec(t, db, "INSERT INTO kv (`key`,value) VALUES ('k','safe')")
	second, err := New(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err = second.Start(ctx); err == nil {
		t.Fatal("second owner accepted")
	}
	want(t, db, "k", []byte("safe"))
	closeRuntime(t, r)
	c.MySQL.Database = "different"
	second, err = New(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = second.Start(context.Background()); err == nil {
		t.Fatal("incompatible storage identity accepted")
	}
}
