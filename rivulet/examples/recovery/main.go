// Command recovery demonstrates streamed consensus snapshots, an offline
// follower catching up after compaction, and verified recovery archive export.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/koleter/rivulet/examples/internal/demoutil"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

type streamCounter struct {
	Value int64
	Seen  map[string]int64
}

func newCounter() r.StateMachine { return &streamCounter{Seen: map[string]int64{}} }
func (s *streamCounter) Apply(b []byte) ([]byte, error) {
	var c counter.Command
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.ID == "" {
		return json.Marshal(counter.Result{Value: s.Value, Error: "id required"})
	}
	if old, ok := s.Seen[c.ID]; ok {
		if old != c.Delta {
			return json.Marshal(counter.Result{Value: s.Value, Error: "id reused"})
		}
	} else {
		s.Seen[c.ID] = c.Delta
		s.Value += c.Delta
	}
	return json.Marshal(counter.Result{Value: s.Value})
}
func (s *streamCounter) Query([]byte) ([]byte, error) {
	return json.Marshal(counter.Result{Value: s.Value})
}
func (s *streamCounter) WriteSnapshot(w io.Writer) error { return json.NewEncoder(w).Encode(s) }
func (s *streamCounter) ReadSnapshot(reader io.Reader) error {
	var state streamCounter
	d := json.NewDecoder(reader)
	if err := d.Decode(&state); err != nil {
		return err
	}
	if state.Seen == nil {
		return fmt.Errorf("missing idempotency state")
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("trailing snapshot data")
	}
	*s = state
	return nil
}
func (s *streamCounter) Snapshot() ([]byte, error) {
	var b bytes.Buffer
	err := s.WriteSnapshot(&b)
	return b.Bytes(), err
}
func (s *streamCounter) Restore(b []byte) error { return s.ReadSnapshot(bytes.NewReader(b)) }

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "rivulet-recovery-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	c, err := demoutil.StartCluster(demoutil.ClusterOptions{Directory: dir, Groups: []string{"counter"}, Factory: newCounter})
	if err != nil {
		return err
	}
	defer c.Close()
	p, status, err := c.Primary(ctx, "counter")
	if err != nil {
		return err
	}
	command, _ := json.Marshal(counter.Command{ID: "before-offline", Delta: 1})
	if _, err = p.Execute(ctx, command); err != nil {
		return err
	}
	offline := "n1"
	if offline == status.ID {
		offline = "n2"
	}
	c.Stop(offline)
	for i := 0; i < 16; i++ {
		b, _ := json.Marshal(counter.Command{ID: fmt.Sprint(i), Delta: 1})
		if _, err = p.Execute(ctx, b); err != nil {
			return err
		}
	}
	if err = p.Checkpoint(ctx); err != nil {
		return err
	}
	cut, err := p.Status(ctx)
	if err != nil {
		return err
	}
	if cut.Checkpoint == 0 {
		return fmt.Errorf("checkpoint did not advance")
	}
	if err = c.Start(offline); err != nil {
		return err
	}
	if err = demoutil.Wait(ctx, func() error {
		s := c.Nodes[offline]["counter"].Status()
		if s.Checkpoint < cut.Checkpoint || s.Committed < cut.Committed {
			return fmt.Errorf("follower has not installed snapshot")
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Printf("offline-follower=%s streamed-checkpoint=%d catchup=done\n", offline, cut.Checkpoint)
	budget := r.TransferOptions{MaxBytes: 1 << 20, BytesPerSecond: 1 << 20, Concurrency: 1}
	archive, reader, err := p.OpenRecoveryArchive(ctx, nil, budget)
	if err != nil {
		return err
	}
	defer reader.Close()
	if err = r.ValidateArchive(archive, budget); err != nil {
		return err
	}
	var payload bytes.Buffer
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(&payload, hash), io.LimitReader(reader, archive.Checkpoint.Size+1))
	if err != nil {
		return err
	}
	if size != archive.Checkpoint.Size || hex.EncodeToString(hash.Sum(nil)) != archive.Checkpoint.Checksum {
		return fmt.Errorf("archive checksum/size mismatch")
	}
	restored := newCounter().(*streamCounter)
	if err = restored.ReadSnapshot(bytes.NewReader(payload.Bytes())); err != nil {
		return err
	}
	if restored.Value != 17 {
		return fmt.Errorf("archive lost value: %d", restored.Value)
	}
	if _, err = restored.Apply(command); err != nil || restored.Value != 17 {
		return fmt.Errorf("archive lost idempotency state: %v", err)
	}
	if _, unexpected, e := p.OpenRecoveryArchive(ctx, nil, r.TransferOptions{MaxBytes: 1}); e == nil {
		_ = unexpected.Close()
		return fmt.Errorf("archive exceeded byte budget")
	}
	// A raw archive cannot grant membership or overwrite a running voting node.
	if err = c.Clients["counter"][offline].InstallRecoveryArchive(ctx, archive, bytes.NewReader(payload.Bytes()), budget); err == nil {
		return fmt.Errorf("consensus node accepted raw archive installation")
	}
	if _, err = p.Execute(ctx, command); err != nil {
		return err
	}
	result, err := p.Query(ctx, []byte("value"))
	if err != nil {
		return err
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 17 {
		return fmt.Errorf("duplicate changed counter: %s %v", result.Data, err)
	}
	fmt.Printf("archive-bytes=%d checksum=verified offline-restore-value=17 duplicate=deduplicated budget=checked raw-install=rejected\n", size)
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
