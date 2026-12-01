package replica

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	core "dbplan/framework/api"
	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

type boundedEngine struct {
	storage.Engine
	failPublish                 bool
	maxScan, maxBatch, maxBytes int
}

func (e *boundedEngine) Scan([]byte) ([]storage.Pair, error) {
	return nil, errors.New("full Scan forbidden")
}
func (e *boundedEngine) ScanRange(start, end []byte, limit int) ([]storage.Pair, error) {
	if limit > 64 {
		return nil, errors.New("unbounded range")
	}
	if limit > e.maxScan {
		e.maxScan = limit
	}
	return e.Engine.(storage.RangeScanner).ScanRange(start, end, limit)
}
func (e *boundedEngine) DeleteRange(start, end []byte) error {
	return e.Engine.(storage.RangeDeleter).DeleteRange(start, end)
}
func (e *boundedEngine) Write(updates []storage.Update) error {
	size := 0
	for _, u := range updates {
		if e.failPublish && string(u.Key[len(u.Key)-8:]) == "manifest" {
			return errors.New("injected publication failure")
		}
		size += len(u.Value)
	}
	if len(updates) > e.maxBatch {
		e.maxBatch = len(updates)
	}
	if size > e.maxBytes {
		e.maxBytes = size
	}
	return e.Engine.Write(updates)
}

func TestIndexedEngineRecoveryAndAtomicCheckpointPublication(t *testing.T) {
	for _, kind := range []string{"memory", "bolt", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			var base storage.Engine
			var err error
			switch kind {
			case "memory":
				base = storage.NewMemory()
			case "bolt":
				base, err = storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(t.TempDir(), "db")})
			case "pebble":
				base, err = storage.OpenPebble(storage.PebbleOptions{Path: t.TempDir()})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer base.Close()
			e := &boundedEngine{Engine: base}
			open := func() *Node {
				t.Helper()
				n, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary, CacheEntries: 3, CacheBytes: 1000}, Engine: e})
				if err != nil {
					t.Fatal(err)
				}
				return n
			}
			n := open()
			for i := 0; i < 140; i++ {
				if _, err = n.Execute(context.Background(), core.Command{Op: "rollback", ID: fmt.Sprint(i)}); err != nil {
					t.Fatal(err)
				}
			}
			if s := n.Resources(); !s.Indexed || s.CachedEntries > 3 || s.CachedBytes > 1000 {
				t.Fatal(s)
			}
			if e.maxBatch > 2 {
				t.Fatal("ordinary writes contain history", e.maxBatch)
			}
			e.failPublish = true
			if err = n.Checkpoint(context.Background()); err == nil || n.Status().Available {
				t.Fatal("publication failure left node available", err)
			}
			_ = n.Close()
			e.failPublish = false
			n = open()
			if n.Status().Checkpoint != 0 || n.Resources().ReplayEntries != 140 {
				t.Fatal("failed publication destroyed old log", n.Status(), n.Resources())
			}
			if err = n.Checkpoint(context.Background()); err != nil {
				t.Fatal(err)
			}
			_ = n.Close()
			n = open()
			defer n.Close()
			if n.Resources().ReplayEntries != 0 || n.Status().Checkpoint != 140 {
				t.Fatal(n.Status(), n.Resources())
			}
			e.maxBatch, e.maxBytes = 0, 0
			if _, err = n.Execute(context.Background(), core.Command{Op: "rollback", ID: "after"}); err != nil {
				t.Fatal(err)
			}
			if e.maxBatch > 2 || e.maxBytes > 4096 {
				t.Fatal("commit rewrote checkpoint", e.maxBatch, e.maxBytes)
			}
			result, err := n.Execute(context.Background(), core.Command{Op: "branch_status", ID: "17"})
			if err != nil || result.State != core.RolledBack {
				t.Fatal("idempotency state lost", result, err)
			}
		})
	}
}

func TestV3MigrationAndMissingIndexedEntry(t *testing.T) {
	engine := storage.NewMemory()
	defer engine.Close()
	legacy, err := openLegacyEngineLog(engine, "g")
	if err != nil {
		t.Fatal(err)
	}
	n, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary, LogStore: legacy}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 130; i++ {
		if _, err = n.Execute(context.Background(), core.Command{Op: "rollback", ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	_ = n.Close()
	e := &boundedEngine{Engine: engine}
	log, err := openEngineLog(e, "g")
	if err != nil {
		t.Fatal(err)
	}
	h, err := log.(r.IndexedLogStore).Head()
	if err != nil || h.Metadata.Commit != 130 || e.maxScan > 64 {
		t.Fatal(h, err)
	}
	_ = log.Close()
	if _, err = openLegacyEngineLog(engine, "g"); err == nil {
		t.Fatal("old reader reopened retired v3 state")
	}
	// Hiding the range capability after upgrading must fail, never reopen stale
	// v3 or v2 evidence under the same shard identity.
	if _, err = openEngineLog(&measuredEngine{Engine: engine}, "g"); err == nil {
		t.Fatal("silently fell back to stale v3 log")
	}
	log, err = openEngineLog(e, "g")
	if err != nil {
		t.Fatal(err)
	}
	key := log.(*engineLog).entryKey(65)
	_ = log.Close()
	if err = engine.Write([]storage.Update{{Key: key, Delete: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err = New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: e}); !errors.Is(err, r.ErrCorruptLog) {
		t.Fatal("missing entry not rejected", err)
	}
}
