package mvcc_test

import (
	"context"
	"dbplan/storage"
	"dbplan/storage/mvcc"
	"testing"
)

func store(t *testing.T) *mvcc.Store {
	s, err := mvcc.New(mvcc.Options{Engine: storage.NewMemory(), Namespace: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func put(t *testing.T, s *mvcc.Store, id, key, value string) {
	x, err := s.Begin(id, mvcc.ReadCommitted{})
	if err != nil {
		t.Fatal(err)
	}
	_ = x.Put(key, []byte(value))
	if _, err = x.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
}
func TestReadCommittedAndSnapshot(t *testing.T) {
	for _, p := range []mvcc.Policy{mvcc.ReadCommitted{}, mvcc.Snapshot{}} {
		s := store(t)
		put(t, s, "init", "k", "old")
		x, _ := s.Begin("reader", p)
		first, _ := x.Get("k")
		put(t, s, "writer", "k", "new")
		second, _ := x.Get("k")
		if string(first.Value) != "old" {
			t.Fatal("initial value")
		}
		if p.Name() == "snapshot" && string(second.Value) != "old" {
			t.Fatal("snapshot changed")
		}
		if p.Name() == "read_committed" && string(second.Value) != "new" {
			t.Fatal("read committed did not advance")
		}
	}
}
func TestSerializableRejectsWriteSkewAndPhantoms(t *testing.T) {
	s := store(t)
	put(t, s, "a", "a", "1")
	put(t, s, "b", "b", "1")
	x, _ := s.Begin("x", mvcc.Serializable{})
	y, _ := s.Begin("y", mvcc.Serializable{})
	_, _ = x.Get("b")
	_, _ = y.Get("a")
	_ = x.Put("a", []byte("0"))
	_ = y.Put("b", []byte("0"))
	if _, err := x.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := y.Commit(context.Background()); err == nil {
		t.Fatal("write skew admitted")
	}
	scan, _ := s.Begin("scan", mvcc.Serializable{})
	_, _ = scan.Scan("new/")
	put(t, s, "insert", "new/1", "v")
	if _, err := scan.Commit(context.Background()); err == nil {
		t.Fatal("phantom admitted")
	}
}
