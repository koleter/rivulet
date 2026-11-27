package execution_test

import (
	"bytes"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
	"dbplan/storage"
)

func TestDirectBatchCASIdempotencyLocksAndCheckpoint(t *testing.T) {
	for _, stored := range []bool{false, true} {
		t.Run(map[bool]string{false: "reference", true: "stored"}[stored], func(t *testing.T) {
			e := storage.NewMemory()
			defer e.Close()
			var apply func(core.Command) core.Result
			var snapshot func() ([]byte, error)
			var restore func([]byte) error
			if stored {
				s, err := execution.NewStored(e, "direct")
				if err != nil {
					t.Fatal(err)
				}
				apply = func(c core.Command) core.Result {
					r, err := s.Apply(c)
					if err != nil {
						t.Fatal(err)
					}
					return r
				}
				snapshot = s.Snapshot
				restore = s.Restore
			} else {
				m := execution.NewMachine()
				apply = m.Apply
				snapshot = m.Snapshot
				restore = m.Restore
			}
			b := core.Branch{Participant: "p", Checks: []core.Check{{Key: "a", Revision: 0}, {Key: "b", Revision: 0}}, Mutations: []core.Mutation{{Key: "a", Value: []byte("one")}, {Key: "b", Value: []byte("two")}}}
			command := core.Command{Op: "direct", ID: "first", Branch: &b}
			if r := apply(command); r.Error != nil {
				t.Fatal(r.Error)
			}
			first := apply(core.Command{Op: "get", Key: "a"}).Cell
			if r := apply(command); r.Error != nil {
				t.Fatal(r.Error)
			}
			if r := apply(core.Command{Op: "get", Key: "a"}); r.Cell.Revision != first.Revision {
				t.Fatal("retry applied twice")
			}
			b.Mutations[0].Value = []byte("reuse")
			if r := apply(command); r.Error == nil || r.Error.Code != core.Mismatch {
				t.Fatal("ID reuse accepted", r)
			}
			b.Mutations[0].Value = []byte("one")
			command.ID = "stale"
			if r := apply(command); r.Error == nil || r.Error.Code != core.Conflict {
				t.Fatal("stale CAS accepted", r)
			}
			if r := apply(core.Command{Op: "get", Key: "b"}); string(r.Cell.Value) != "two" {
				t.Fatal("partial failed batch")
			}
			locked := core.Branch{Participant: "p", Mutations: []core.Mutation{{Key: "a", Value: []byte("prepared")}}}
			if r := apply(core.Command{Op: "prepare", ID: "lock", Branch: &locked}); r.Error != nil {
				t.Fatal(r.Error)
			}
			if r := apply(core.Command{Op: "direct", ID: "blocked", Branch: &locked}); r.Error == nil || r.Error.Code != core.Conflict {
				t.Fatal("direct bypassed lock", r)
			}
			apply(core.Command{Op: "rollback", ID: "lock"})
			image, err := snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if err = restore(image); err != nil {
				t.Fatal(err)
			}
			command.ID = "first"
			if r := apply(command); r.Error != nil {
				t.Fatal("receipt lost on restore", r)
			}
			if r := apply(core.Command{Op: "get", Key: "a"}); r.Cell.Revision != first.Revision {
				t.Fatal("restored retry applied twice")
			}
			if stored {
				pin := apply(core.Command{Op: "pin", ID: "view"})
				next := core.Branch{Participant: "p", Mutations: []core.Mutation{{Key: "a", Value: []byte("new")}}}
				if r := apply(core.Command{Op: "direct", ID: "next", Branch: &next}); r.Error != nil {
					t.Fatal(r.Error)
				}
				r := apply(core.Command{Op: "get_at", ID: "view", Version: pin.Version, Key: "a"})
				if r.Error != nil || !bytes.Equal(r.Cell.Value, first.Value) {
					t.Fatal("direct write broke MVCC", r)
				}
				apply(core.Command{Op: "snapshot_start", ID: "building"})
				if r = apply(core.Command{Op: "direct", ID: "barrier", Branch: &next}); r.Error == nil || r.Error.Code != core.InDoubt {
					t.Fatal("direct bypassed snapshot barrier", r)
				}
			}
		})
	}
}
