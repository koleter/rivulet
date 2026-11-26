// Package mvcc provides local MVCC isolation policies over any storage.Engine.
// One Store owns a namespace; it is not a global timestamp or distributed SI.
package mvcc

import (
	"bytes"
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"

	"dbplan/storage"
)

type Validation struct {
	Start         uint64
	Latest, Reads map[string]uint64
	Writes        []string
	Prefixes      []string
}
type Policy interface {
	Name() string
	ReadVersion(start, current uint64) uint64
	Validate(Validation) error
}
type ReadCommitted struct{}

func (ReadCommitted) Name() string                         { return "read_committed" }
func (ReadCommitted) ReadVersion(_, current uint64) uint64 { return current }
func (ReadCommitted) Validate(Validation) error            { return nil }

type Snapshot struct{}

func (Snapshot) Name() string                       { return "snapshot" }
func (Snapshot) ReadVersion(start, _ uint64) uint64 { return start }
func (Snapshot) Validate(v Validation) error {
	for _, k := range v.Writes {
		if v.Latest[k] > v.Start {
			return E(Conflict, "snapshot write conflict")
		}
	}
	return nil
}

type Serializable struct{ Snapshot }

func (Serializable) Name() string { return "serializable" }
func (Serializable) Validate(v Validation) error {
	if err := (Snapshot{}).Validate(v); err != nil {
		return err
	}
	for k, read := range v.Reads {
		if v.Latest[k] != read {
			return E(Conflict, "point read changed")
		}
	}
	for _, p := range v.Prefixes {
		for k, latest := range v.Latest {
			if strings.HasPrefix(k, p) && latest > v.Start {
				return E(Conflict, "predicate changed")
			}
		}
	}
	return nil
}

type Options struct {
	Engine    storage.Engine
	Namespace string
}
type Version struct {
	Timestamp uint64
	Value     []byte
	Deleted   bool
}
type outcome struct {
	Digest    string
	Timestamp uint64
}
type image struct {
	Version  int
	Clock    uint64
	Values   map[string][]Version
	Outcomes map[string]outcome
}
type Store struct {
	mu      sync.Mutex
	options Options
	data    image
	failed  error
}

func New(o Options) (*Store, error) {
	if o.Engine == nil || o.Namespace == "" {
		return nil, E(Invalid, "engine and namespace required")
	}
	s := &Store{options: o, data: image{Version: 1, Values: map[string][]Version{}, Outcomes: map[string]outcome{}}}
	b, err := o.Engine.Get(s.key())
	if err != nil {
		return nil, err
	}
	if b != nil {
		if err = json.Unmarshal(b, &s.data); err != nil {
			return nil, err
		}
		if s.data.Version != 1 || s.data.Values == nil || s.data.Outcomes == nil {
			return nil, E(Invalid, "incompatible MVCC state")
		}
	}
	return s, nil
}
func (s *Store) key() []byte { return []byte("mvcc/" + s.options.Namespace) }

type Tx struct {
	store    *Store
	id       string
	policy   Policy
	start    uint64
	reads    map[string]uint64
	prefixes []string
	writes   map[string]Version
	closed   bool
}

func (s *Store) Begin(id string, p Policy) (*Tx, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id == "" || p == nil {
		return nil, E(Invalid, "id and isolation policy required")
	}
	if s.failed != nil {
		return nil, s.failed
	}
	return &Tx{store: s, id: id, policy: p, start: s.data.Clock, reads: map[string]uint64{}, writes: map[string]Version{}}, nil
}
func (t *Tx) get(key string, readTS uint64) Version {
	if v, ok := t.writes[key]; ok {
		return v
	}
	versions := t.store.data.Values[key]
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Timestamp <= readTS {
			return versions[i]
		}
	}
	return Version{Deleted: true}
}
func (t *Tx) Get(key string) (Version, error) {
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return Version{}, s.failed
	}
	if t.closed {
		return Version{}, E(Invalid, "transaction closed")
	}
	v := t.get(key, t.policy.ReadVersion(t.start, s.data.Clock))
	if _, own := t.writes[key]; !own {
		t.reads[key] = v.Timestamp
	}
	v.Value = bytes.Clone(v.Value)
	return v, nil
}
func (t *Tx) Scan(prefix string) (map[string]Version, error) {
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return nil, s.failed
	}
	if t.closed {
		return nil, E(Invalid, "transaction closed")
	}
	t.prefixes = append(t.prefixes, prefix)
	keys := map[string]bool{}
	for k := range s.data.Values {
		keys[k] = true
	}
	for k := range t.writes {
		keys[k] = true
	}
	out := map[string]Version{}
	ts := t.policy.ReadVersion(t.start, s.data.Clock)
	for k := range keys {
		if strings.HasPrefix(k, prefix) {
			v := t.get(k, ts)
			if !v.Deleted {
				v.Value = bytes.Clone(v.Value)
				out[k] = v
			}
		}
	}
	return out, nil
}
func (t *Tx) Put(key string, value []byte) error {
	return t.write(key, Version{Value: bytes.Clone(value)})
}
func (t *Tx) Delete(key string) error { return t.write(key, Version{Deleted: true}) }
func (t *Tx) write(key string, v Version) error {
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if t.closed || key == "" {
		return E(Invalid, "closed transaction or empty key")
	}
	t.writes[key] = v
	return nil
}
func (t *Tx) Commit(ctx context.Context) (uint64, error) {
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.failed != nil {
		return 0, s.failed
	}
	digest := digest(struct {
		Writes   map[string]Version
		Reads    map[string]uint64
		Prefixes []string
		Policy   string
	}{t.writes, t.reads, t.prefixes, t.policy.Name()})
	if previous, ok := s.data.Outcomes[t.id]; ok {
		if previous.Digest != digest {
			return 0, E(Mismatch, "transaction ID reused")
		}
		return previous.Timestamp, nil
	}
	if t.closed {
		return 0, E(Invalid, "transaction closed")
	}
	latest := map[string]uint64{}
	for k, versions := range s.data.Values {
		if len(versions) > 0 {
			latest[k] = versions[len(versions)-1].Timestamp
		}
	}
	var keys []string
	for k := range t.writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if err := t.policy.Validate(Validation{Start: t.start, Latest: latest, Reads: t.reads, Writes: keys, Prefixes: t.prefixes}); err != nil {
		t.closed = true
		return 0, err
	}
	s.data.Clock++
	timestamp := s.data.Clock
	for _, k := range keys {
		v := t.writes[k]
		v.Timestamp = timestamp
		s.data.Values[k] = append(s.data.Values[k], v)
	}
	s.data.Outcomes[t.id] = outcome{Digest: digest, Timestamp: timestamp}
	b, err := json.Marshal(s.data)
	if err == nil {
		err = s.options.Engine.Write([]storage.Update{{Key: s.key(), Value: b}})
	}
	if err != nil {
		s.failed = E(InDoubt, "MVCC persistence failed; reopen and resolve ID: %v", err)
		return 0, s.failed
	}
	t.closed = true
	return timestamp, nil
}
func (t *Tx) Rollback() { s := t.store; s.mu.Lock(); defer s.mu.Unlock(); t.closed = true }
