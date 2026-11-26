package execution_test

import (
	"context"
	core "dbplan/framework/api"
	"dbplan/framework/internal/execution"
	"dbplan/storage"
	"path/filepath"
	"testing"
)

func TestPreparedStateSurvivesLocalRestart(t *testing.T) {
	dir := t.TempDir()
	open := func() storage.Engine {
		e, err := storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, "state.db")})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := open()
	l, err := execution.NewLocal(execution.LocalOptions{Engine: e})
	if err != nil {
		t.Fatal(err)
	}
	b := core.Branch{Participant: "p", Mutations: []core.Mutation{{Key: "k", Value: []byte("v")}}}
	if _, err = core.Call(context.Background(), l, core.Command{Op: "prepare", ID: "t", Branch: &b}); err != nil {
		t.Fatal(err)
	}
	_ = e.Close()
	e = open()
	defer e.Close()
	l, err = execution.NewLocal(execution.LocalOptions{Engine: e})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = core.Call(context.Background(), l, core.Command{Op: "get", Key: "k"}); err == nil {
		t.Fatal("lock lost")
	}
	if _, err = core.Call(context.Background(), l, core.Command{Op: "commit", ID: "t"}); err != nil {
		t.Fatal(err)
	}
}
