package txn_test

import (
	"context"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"errors"
	"path/filepath"
	"testing"
)

func TestSagaCompensationSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "saga.db")
	e, err := storage.OpenBolt(storage.BoltOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	s, err := txn.NewSaga(txn.SagaOptions{Engine: e, Namespace: "test"})
	if err != nil {
		t.Fatal(err)
	}
	undoAttempts := 0
	steps := []txn.SagaStep{{ID: "reserve", Do: func(context.Context, string) error { return nil }, Undo: func(context.Context, string) error { return nil }}, {ID: "fail", Do: func(context.Context, string) error { return errors.New("business rejected") }, Undo: func(context.Context, string) error {
		undoAttempts++
		if undoAttempts == 1 {
			return errors.New("reply lost")
		}
		return nil
	}}}
	r := txn.SagaRequest{ID: "r", Fingerprint: "immutable-plan", Steps: steps}
	result, err := s.Execute(context.Background(), r)
	if err == nil || result.Undo != 1 {
		t.Fatal(result, err)
	}
	_ = e.Close()
	e, err = storage.OpenBolt(storage.BoltOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	s, _ = txn.NewSaga(txn.SagaOptions{Engine: e, Namespace: "test"})
	result, err = s.Execute(context.Background(), r)
	if err == nil || result.State != "aborted" || undoAttempts != 2 {
		t.Fatal(result, err, undoAttempts)
	}
}
