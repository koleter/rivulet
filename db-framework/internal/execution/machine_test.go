package execution_test

import (
	"bytes"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
)

func apply(t *testing.T, m *execution.Machine, c core.Command) core.Result {
	t.Helper()
	r := m.Apply(c)
	if r.Error != nil {
		t.Fatal(r.Error)
	}
	return r
}
func TestPreparedLocksSnapshotAndDelayedPrepare(t *testing.T) {
	m := execution.NewMachine()
	b := core.Branch{Participant: "p", Checks: []core.Check{{Key: "k", Revision: 0}}, Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	apply(t, m, core.Command{Op: "prepare", ID: "t1", Branch: &b})
	if r := m.Apply(core.Command{Op: "get", Key: "k"}); r.Error == nil || r.Error.Code != core.Locked {
		t.Fatalf("prepared value visible: %+v", r)
	}
	snapshot, err := m.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := execution.NewMachine()
	if err = restored.Restore(snapshot); err != nil {
		t.Fatal(err)
	}
	if r := restored.Apply(core.Command{Op: "get", Key: "k"}); r.Error == nil || r.Error.Code != core.Locked {
		t.Fatal("prepared lock lost")
	}
	apply(t, restored, core.Command{Op: "commit", ID: "t1"})
	first := apply(t, restored, core.Command{Op: "get", Key: "k"}).Cell
	apply(t, restored, core.Command{Op: "commit", ID: "t1"})
	second := apply(t, restored, core.Command{Op: "get", Key: "k"}).Cell
	if !bytes.Equal(second.Value, []byte("v")) || first.Revision != second.Revision {
		t.Fatal("commit is not idempotent")
	}
	apply(t, restored, core.Command{Op: "rollback", ID: "late"})
	if r := restored.Apply(core.Command{Op: "prepare", ID: "late", Branch: &b}); r.Error == nil || r.Error.Code != core.Aborted {
		t.Fatal("late prepare resurrected abort")
	}
}
func TestDeleteRevisionDetectsABAAndOwnership(t *testing.T) {
	m := execution.NewMachine()
	b := core.Branch{Participant: "p", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	apply(t, m, core.Command{Op: "prepare", ID: "create", Branch: &b})
	b.Mutations[0].Value[0] = 'X'
	apply(t, m, core.Command{Op: "commit", ID: "create"})
	r := apply(t, m, core.Command{Op: "get", Key: "k"})
	if string(r.Cell.Value) != "v" {
		t.Fatal("caller mutated state")
	}
	r.Cell.Value[0] = 'Y'
	if r := apply(t, m, core.Command{Op: "get", Key: "k"}); string(r.Cell.Value) != "v" {
		t.Fatal("result mutated state")
	}
	b.Mutations[0].Delete = true
	apply(t, m, core.Command{Op: "prepare", ID: "delete", Branch: &b})
	apply(t, m, core.Command{Op: "commit", ID: "delete"})
	cell := apply(t, m, core.Command{Op: "get", Key: "k"}).Cell
	if cell.Exists || cell.Revision == 0 || len(cell.Value) != 0 {
		t.Fatalf("invalid tombstone: %+v", cell)
	}
	b.Checks = []core.Check{{Key: "k", Revision: 0}}
	if r := m.Apply(core.Command{Op: "prepare", ID: "stale", Branch: &b}); r.Error == nil || r.Error.Code != core.Conflict {
		t.Fatal("insert/delete ABA was not detected")
	}
}
