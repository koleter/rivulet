package replication_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"path/filepath"
	"testing"
	"time"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	tcpwire "github.com/koleter/rivulet/replication/tcptransport"
)

type largeStreamMachine struct {
	value int64
	size  int64
}

func (m *largeStreamMachine) Apply(b []byte) ([]byte, error) {
	var command counter.Command
	if err := json.Unmarshal(b, &command); err != nil {
		return nil, err
	}
	m.value += command.Delta
	return json.Marshal(counter.Result{Value: m.value})
}
func (m *largeStreamMachine) Query([]byte) ([]byte, error) {
	return json.Marshal(counter.Result{Value: m.value})
}
func (*largeStreamMachine) Snapshot() ([]byte, error) {
	return nil, fmt.Errorf("unbounded snapshot forbidden")
}
func (*largeStreamMachine) Restore([]byte) error { return fmt.Errorf("unbounded restore forbidden") }
func (m *largeStreamMachine) WriteSnapshot(w io.Writer) error {
	var head [8]byte
	binary.BigEndian.PutUint64(head[:], uint64(m.value))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	chunk := bytes.Repeat([]byte{'x'}, 64<<10)
	for left := m.size; left > 0; {
		block := chunk
		if int64(len(block)) > left {
			block = block[:left]
		}
		if _, err := w.Write(block); err != nil {
			return err
		}
		left -= int64(len(block))
	}
	return nil
}
func (m *largeStreamMachine) ReadSnapshot(reader io.Reader) error {
	var head [8]byte
	if _, err := io.ReadFull(reader, head[:]); err != nil {
		return err
	}
	m.value = int64(binary.BigEndian.Uint64(head[:]))
	_, err := io.CopyN(io.Discard, reader, m.size)
	return err
}
func archiveNode(t *testing.T, id string, role rivulet.Role, epoch uint64, operation string, size int64) *r.Node {
	t.Helper()
	log := segmented(t, filepath.Join(t.TempDir(), id))
	n, err := r.OpenStorageForTest(r.Options{ID: id, Group: "g", Role: role, Epoch: epoch, RejoinID: operation, LogStore: log, NewStateMachine: func() r.StateMachine { return &largeStreamMachine{size: size} }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}
func TestRecoveryArchivesStreamBeyondLegacyLimitAndPreserveQuarantine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	source := archiveNode(t, "source", rivulet.Primary, 2, "", 40<<20)
	target := archiveNode(t, "target", rivulet.Recovering, 2, "operation", 40<<20)
	if _, err := source.Execute(ctx, payload("one", 7)); err != nil {
		t.Fatal(err)
	}
	server, err := tcpwire.Start(tcpwire.ServerOptions{Groups: map[string]*r.Node{"g": source}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	targetServer, err := tcpwire.Start(tcpwire.ServerOptions{Groups: map[string]*r.Node{"g": target}, AllowRejoin: true})
	if err != nil {
		t.Fatal(err)
	}
	defer targetServer.Close(context.Background())
	client := tcpwire.NewClient(tcpwire.ClientOptions{URLs: []string{server.URL()}, Group: "g"})
	defer client.Close()
	targetClient := tcpwire.NewClient(tcpwire.ClientOptions{URLs: []string{targetServer.URL()}, Group: "g"})
	defer targetClient.Close()
	a, err := target.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	archive, reader, err := client.OpenRecoveryArchive(ctx, &a, r.TransferOptions{MaxBytes: 50 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if archive.Checkpoint.Size <= 32<<20 {
		t.Fatal("test archive does not exceed old TCP limit")
	}
	if err = targetClient.InstallRecoveryArchive(ctx, archive, reader, r.TransferOptions{MaxBytes: 50 << 20}); err != nil {
		t.Fatal(err)
	}
	if target.Status().Role != rivulet.Recovering || target.Status().Available {
		t.Fatal("installation activated quarantined target")
	}
	a, err = target.RejoinAnchor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = target.ActivateRejoin(ctx, "operation", 2, a.Committed, a.Digest); err != nil {
		t.Fatal(err)
	}
	if target.Status().Committed != 1 || !target.Status().Available {
		t.Fatal(target.Status())
	}
}
func TestArchiveBudgetsCorruptionAndRestoreEpoch(t *testing.T) {
	ctx := context.Background()
	source := archiveNode(t, "p", rivulet.Primary, 1, "", 64<<10)
	if _, err := source.Execute(ctx, payload("one", 3)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := source.OpenRecoveryArchive(ctx, nil, r.TransferOptions{MaxBytes: 100}); !errors.Is(err, r.ErrTransferBudget) {
		t.Fatal("export budget ignored", err)
	}
	archive, reader, err := source.OpenRecoveryArchive(ctx, nil, r.TransferOptions{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	target := archiveNode(t, "restored", rivulet.Primary, 2, "", 64<<10)
	bad := bytes.Clone(raw)
	bad[len(bad)-1] ^= 1
	if err = target.RestoreArchive(ctx, archive, bytes.NewReader(bad), r.TransferOptions{}); err == nil {
		t.Fatal("corrupt archive accepted")
	}
	if !target.Status().Available || target.Status().Committed != 0 {
		t.Fatal("rejected archive damaged existing target")
	}
	if err = target.RestoreArchive(ctx, archive, bytes.NewReader(raw), r.TransferOptions{MaxBytes: 100}); !errors.Is(err, r.ErrTransferBudget) {
		t.Fatal("install budget ignored", err)
	}
	if err = target.RestoreArchive(ctx, archive, bytes.NewReader(raw), r.TransferOptions{}); err != nil {
		t.Fatal(err)
	}
	if value(t, target) != 3 {
		t.Fatal("restore lost data")
	}
	if _, err = target.Execute(ctx, payload("after", 7)); err != nil {
		t.Fatal(err)
	}
	if err = target.RestoreArchive(ctx, archive, bytes.NewReader(raw), r.TransferOptions{}); err != nil {
		t.Fatal(err)
	}
	if value(t, target) != 10 {
		t.Fatal("restart restore rewound subsequent writes")
	}
	other := archive
	other.Source = "other"
	if err = target.RestoreArchive(ctx, other, bytes.NewReader(raw), r.TransferOptions{}); err == nil {
		t.Fatal("different backup overwrote live target")
	}
	sameEpoch := archiveNode(t, "old", rivulet.Primary, 1, "", 64<<10)
	if err = sameEpoch.RestoreArchive(ctx, archive, bytes.NewReader(raw), r.TransferOptions{}); err == nil {
		t.Fatal("backup restored under old deployment epoch")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	paced := r.PaceReader(canceled, bytes.NewReader(raw), r.TransferOptions{BytesPerSecond: 1})
	if _, err = paced.Read(make([]byte, 10)); !errors.Is(err, context.Canceled) {
		t.Fatal("paced transfer ignored cancellation", err)
	}
}
