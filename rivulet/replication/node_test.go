package replication_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/koleter/rivulet"
	"os"
	"path/filepath"
	"testing"
	"time"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
)

type dead struct{}

func (dead) Sync(context.Context, r.Frame) ([]r.Receipt, error) { return nil, errors.New("offline") }
func makeNode(t *testing.T, o r.Options) *r.Node {
	t.Helper()
	if o.Store == nil {
		o.Store = r.NewMemoryStore()
	}
	o.NewStateMachine = counter.New
	n, err := r.OpenStorageForTest(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}
func payload(id string, delta int64) []byte {
	b, _ := json.Marshal(counter.Command{ID: id, Delta: delta})
	return b
}
func value(t *testing.T, n *r.Node) int64 {
	t.Helper()
	result, err := n.Read(context.Background(), []byte("value"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var out counter.Result
	if err = json.Unmarshal(result.Data, &out); err != nil {
		t.Fatal(err)
	}
	return out.Value
}
func fileStore(t *testing.T, path string) *r.FileStore {
	t.Helper()
	s, err := r.OpenFileStore(r.FileStoreOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func TestOpaqueApplicationAndReplicationPolicies(t *testing.T) {
	for _, c := range []struct {
		name          string
		policy        r.AckPolicy
		condition     r.Condition
		cascade, disk bool
	}{{"async", r.Count(0), r.Received{}, false, false}, {"any", r.Count(1), r.Received{}, false, false}, {"all-applied", r.All{}, r.Applied{}, false, false}, {"durable", r.All{}, r.Durable{}, false, true}, {"cascade", r.All{}, r.Applied{}, true, false}, {"priority", r.Priority{Candidates: []string{"f2", "f1"}, Required: 1}, r.Received{}, false, false}} {
		t.Run(c.name, func(t *testing.T) {
			store := func(id string) r.StateStore {
				if c.disk {
					return fileStore(t, filepath.Join(t.TempDir(), id+".state"))
				}
				return r.NewMemoryStore()
			}
			f2 := makeNode(t, r.Options{ID: "f2", Group: "counter", Epoch: 1, Role: rivulet.Follower, Store: store("f2")})
			var children []r.Peer
			if c.cascade {
				children = []r.Peer{f2}
			}
			f1 := makeNode(t, r.Options{ID: "f1", Group: "counter", Epoch: 1, Role: rivulet.Follower, Store: store("f1"), Downstream: children})
			peers := []r.Peer{f1, f2}
			if c.cascade {
				peers = []r.Peer{f1}
			}
			p := makeNode(t, r.Options{ID: "p", Group: "counter", Epoch: 1, Role: rivulet.Primary, Store: store("p"), Members: []string{"f1", "f2"}, Downstream: peers, AckPolicy: c.policy, AckCondition: c.condition})
			for i := 0; i < 2; i++ {
				if _, err := p.Execute(context.Background(), payload("same", 42)); err != nil {
					t.Fatal(err)
				}
			}
			if err := p.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}
			if value(t, f1) != 42 || value(t, f2) != 42 {
				t.Fatal("opaque state machine or dedup failed")
			}
		})
	}
}
func TestPersistenceSnapshotAndChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "counter.state")
	o := r.Options{ID: "p", Group: "counter", Epoch: 1, Role: rivulet.Primary, Store: fileStore(t, path)}
	p := makeNode(t, o)
	if _, err := p.Execute(context.Background(), payload("one", 7)); err != nil {
		t.Fatal(err)
	}
	snapshot, err := p.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Close()
	p = makeNode(t, o)
	if value(t, p) != 7 {
		t.Fatal("restart lost state")
	}
	f := makeNode(t, r.Options{ID: "f", Group: "counter", Epoch: 1, Role: rivulet.Follower})
	if err = f.Install(context.Background(), snapshot); err != nil {
		t.Fatal(err)
	}
	if value(t, f) != 7 {
		t.Fatal("snapshot lost state")
	}
	if err = f.ChangeRole(2, rivulet.Follower, 1); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Sync(context.Background(), r.Frame{Group: "counter", Epoch: 1}); err == nil {
		t.Fatal("old epoch accepted")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = fileStore(t, path).Load(); err == nil {
		t.Fatal("corrupt state accepted")
	}
}
func TestTimeoutAndExplicitDegradation(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		policy := r.TimeoutPolicy(r.ReturnUnknown{})
		if fallback {
			policy = r.Degrade{To: r.Count(0)}
		}
		p := makeNode(t, r.Options{ID: "p", Group: "counter", Epoch: 1, Role: rivulet.Primary, Members: []string{"f"}, Downstream: []r.Peer{dead{}}, AckPolicy: r.All{}, Timeout: time.Millisecond, TimeoutPolicy: policy})
		result, err := p.Execute(context.Background(), payload("one", 1))
		if fallback {
			if err != nil || !result.Degraded {
				t.Fatal(result, err)
			}
		} else {
			var failure *r.Error
			if !errors.As(err, &failure) || failure.Code != r.InDoubt {
				t.Fatal(err)
			}
		}
	}
	if _, err := r.OpenStorageForTest(r.Options{ID: "p", Group: "counter", Epoch: 1, Role: rivulet.Primary, Store: r.NewMemoryStore(), NewStateMachine: counter.New, AckCondition: r.Durable{}}); err == nil {
		t.Fatal("memory advertised durability")
	}
}

func TestMalformedFrameDoesNotPartiallyAppend(t *testing.T) {
	p := makeNode(t, r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary})
	if _, err := p.Execute(context.Background(), payload("one", 1)); err != nil {
		t.Fatal(err)
	}
	b, err := p.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var source struct{ Entries []r.Entry }
	if err = json.Unmarshal(b, &source); err != nil {
		t.Fatal(err)
	}
	source.Entries = append(source.Entries, r.Entry{LSN: 2, Epoch: 1, Digest: "invalid"})
	f := makeNode(t, r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower})
	if _, err = f.Sync(context.Background(), r.Frame{Group: "g", Epoch: 1, Entries: source.Entries}); err == nil {
		t.Fatal("invalid log accepted")
	}
	if f.Status().Last != 0 {
		t.Fatal("malformed frame partially mutated log")
	}
}
