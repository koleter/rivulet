package replication_test

import (
	"context"
	"github.com/koleter/rivulet"
	"io"
	"path/filepath"
	"testing"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

type streamCounter struct{ r.StateMachine }

func (m *streamCounter) WriteSnapshot(w io.Writer) error {
	b, err := m.Snapshot()
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}
func (m *streamCounter) ReadSnapshot(reader io.Reader) error {
	b, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	return m.Restore(b)
}

type cancelInstallLog struct {
	r.StreamLogStore
	cancel   context.CancelFunc
	installs int
}

func (s *cancelInstallLog) InstallStream(state r.LogState, reader io.Reader) error {
	s.installs++
	s.cancel()
	return s.StreamLogStore.InstallStream(state, reader)
}
func TestCheckpointFinishesPublicationWhenMaintenanceDeadlineExpires(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	base := segmented(t, filepath.Join(t.TempDir(), "log"))
	log := &cancelInstallLog{StreamLogStore: base.(r.StreamLogStore), cancel: cancel}
	n, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, LogStore: log, NewStateMachine: func() r.StateMachine { return &streamCounter{counter.New()} }})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if _, err = n.Execute(context.Background(), payload("one", 1)); err != nil {
		t.Fatal(err)
	}
	if err = n.Checkpoint(ctx); err != nil {
		t.Fatal("deadline interrupted atomic publication", err)
	}
	if ctx.Err() == nil || log.installs != 1 || !n.Status().Available || n.Status().Checkpoint != 1 {
		t.Fatal("checkpoint did not complete publication", n.Status())
	}
	if _, err = n.Execute(context.Background(), payload("two", 1)); err != nil {
		t.Fatal("maintenance cancellation poisoned healthy node", err)
	}
	if value(t, n) != 2 {
		t.Fatal("lost committed data after checkpoint cancellation")
	}
}
