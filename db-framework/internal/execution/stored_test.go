package execution_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
	"dbplan/storage"
)

func TestStoredMVCCPinsGCAndStream(t *testing.T) {
	for _, kind := range []string{"memory", "bolt", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			var e storage.Engine
			var err error
			switch kind {
			case "memory":
				e = storage.NewMemory()
			case "bolt":
				e, err = storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(t.TempDir(), "db")})
			case "pebble":
				e, err = storage.OpenPebble(storage.PebbleOptions{Path: t.TempDir()})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			s, err := execution.NewStored(e, "test")
			if err != nil {
				t.Fatal(err)
			}
			call := func(c core.Command) core.Result {
				t.Helper()
				r, err := s.Apply(c)
				if err != nil || r.Error != nil {
					t.Fatal(r, err)
				}
				return r
			}
			put := func(id, value string) {
				b := core.Branch{Participant: "p", Mutations: []core.Mutation{{Key: "k", Value: []byte(value)}}}
				call(core.Command{Op: "prepare", ID: id, Branch: &b})
				call(core.Command{Op: "commit", ID: id})
			}
			put("one", "old")
			cut := call(core.Command{Op: "pin", ID: "snapshot"}).Version
			for i := 0; i < 12; i++ {
				put(fmt.Sprint(i), fmt.Sprint(i))
			}
			for i := 0; i < 20; i++ {
				if !call(core.Command{Op: "gc", Limit: 3}).More {
					break
				}
			}
			old := call(core.Command{Op: "get_at", ID: "snapshot", Version: cut, Key: "k"})
			if string(old.Cell.Value) != "old" {
				t.Fatal("GC deleted pinned version", old)
			}
			var stream bytes.Buffer
			if err = s.WriteSnapshot(&stream); err != nil {
				t.Fatal(err)
			}
			restored, err := execution.NewStored(e, "restored")
			if err != nil {
				t.Fatal(err)
			}
			if err = restored.ReadSnapshot(bytes.NewReader(stream.Bytes())); err != nil {
				t.Fatal(err)
			}
			out, err := restored.Apply(core.Command{Op: "get_at", ID: "snapshot", Version: cut, Key: "k"})
			if err != nil || out.Error != nil || string(out.Cell.Value) != "old" {
				t.Fatal(out, err)
			}
			bad := stream.Bytes()[:len(stream.Bytes())-10]
			other, err := execution.NewStored(e, "bad")
			if err != nil {
				t.Fatal(err)
			}
			if err = other.ReadSnapshot(bytes.NewReader(bad)); err == nil {
				t.Fatal("accepted truncated stream")
			}
			call(core.Command{Op: "unpin", ID: "snapshot"})
			removed := 0
			for i := 0; i < 20; i++ {
				r := call(core.Command{Op: "gc", Limit: 3})
				removed += r.Count
				if !r.More {
					break
				}
			}
			if removed == 0 {
				t.Fatal("GC did not reclaim released history")
			}
			if r, _ := s.Apply(core.Command{Op: "get_at", ID: "snapshot", Version: cut, Key: "k"}); r.Error == nil {
				t.Fatal("closed pin remained usable")
			}
			if r := call(core.Command{Op: "get", Key: "k"}); string(r.Cell.Value) != "11" {
				t.Fatal("GC deleted latest version")
			}
		})
	}
}

func TestStoredSnapshotBarrierIsAtomicWithJournalBegin(t *testing.T) {
	e := storage.NewMemory()
	defer e.Close()
	s, err := execution.NewStored(e, "barrier")
	if err != nil {
		t.Fatal(err)
	}
	request := core.Request{ID: "tx", Branches: []core.Branch{{Participant: "a", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}}}
	if r, err := s.Apply(core.Command{Op: "snapshot_start", ID: "snapshot"}); err != nil || r.Error != nil {
		t.Fatal(r, err)
	}
	if r, err := s.Apply(core.Command{Op: "begin", Request: &request}); err != nil || r.Error == nil || r.Error.Code != core.InDoubt {
		t.Fatal("journal begin bypassed a committed snapshot barrier", r, err)
	}
	if r, err := s.Apply(core.Command{Op: "snapshot_close", ID: "snapshot"}); err != nil || r.Error != nil {
		t.Fatal(r, err)
	}
	if r, err := s.Apply(core.Command{Op: "begin", Request: &request}); err != nil || r.Error != nil {
		t.Fatal(r, err)
	}
	if r, err := s.Apply(core.Command{Op: "snapshot_start", ID: "other"}); err != nil || r.Error == nil || r.Error.Code != core.InDoubt {
		t.Fatal("snapshot barrier ignored a committed pending journal entry", r, err)
	}
}
