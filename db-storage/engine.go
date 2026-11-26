package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	bolt "go.etcd.io/bbolt"
)

// Engine owns byte slices returned to callers. Write applies a batch atomically.
// Persistent means a successful Write includes the engine's durability barrier.
type Engine interface {
	Get([]byte) ([]byte, error)
	Scan([]byte) ([]Pair, error)
	Write([]Update) error
	Persistent() bool
	Close() error
}
type Pair struct{ Key, Value []byte }
type Update struct {
	Key, Value []byte
	Delete     bool
}
type Factory func() (Engine, error)

type Memory struct {
	mu     sync.RWMutex
	values map[string][]byte
	closed bool
}

func NewMemory() *Memory           { return &Memory{values: map[string][]byte{}} }
func (m *Memory) Persistent() bool { return false }
func (m *Memory) Get(k []byte) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, fmt.Errorf("engine closed")
	}
	return bytes.Clone(m.values[string(k)]), nil
}
func (m *Memory) Scan(prefix []byte) ([]Pair, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, fmt.Errorf("engine closed")
	}
	var out []Pair
	for k, v := range m.values {
		if bytes.HasPrefix([]byte(k), prefix) {
			out = append(out, Pair{[]byte(k), bytes.Clone(v)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i].Key, out[j].Key) < 0 })
	return out, nil
}
func (m *Memory) Write(ops []Update) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("engine closed")
	}
	for _, op := range ops {
		if op.Delete {
			delete(m.values, string(op.Key))
		} else {
			m.values[string(op.Key)] = bytes.Clone(op.Value)
		}
	}
	return nil
}
func (m *Memory) Close() error { m.mu.Lock(); defer m.mu.Unlock(); m.closed = true; return nil }

type BoltOptions struct {
	Path    string
	Timeout time.Duration
}
type Bolt struct{ db *bolt.DB }

func OpenBolt(o BoltOptions) (*Bolt, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("Bolt path required")
	}
	if err := os.MkdirAll(filepath.Dir(o.Path), 0700); err != nil {
		return nil, err
	}
	if o.Timeout <= 0 {
		o.Timeout = time.Second
	}
	db, err := bolt.Open(o.Path, 0600, &bolt.Options{Timeout: o.Timeout})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists([]byte("data")); return err })
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Bolt{db}, nil
}
func (b *Bolt) Persistent() bool { return true }
func (b *Bolt) Get(k []byte) (out []byte, err error) {
	err = b.db.View(func(tx *bolt.Tx) error { out = bytes.Clone(tx.Bucket([]byte("data")).Get(k)); return nil })
	return
}
func (b *Bolt) Scan(prefix []byte) (out []Pair, err error) {
	err = b.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("data")).Cursor()
		for k, v := c.Seek(prefix); k != nil && bytes.HasPrefix(k, prefix); k, v = c.Next() {
			out = append(out, Pair{bytes.Clone(k), bytes.Clone(v)})
		}
		return nil
	})
	return
}
func (b *Bolt) Write(ops []Update) error {
	return b.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("data"))
		for _, op := range ops {
			var err error
			if op.Delete {
				err = bucket.Delete(op.Key)
			} else {
				err = bucket.Put(op.Key, op.Value)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}
func (b *Bolt) Close() error { return b.db.Close() }

type PebbleOptions struct{ Path string }
type Pebble struct{ db *pebble.DB }

func OpenPebble(o PebbleOptions) (*Pebble, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("Pebble path required")
	}
	db, err := pebble.Open(o.Path, &pebble.Options{})
	if err != nil {
		return nil, err
	}
	return &Pebble{db}, nil
}
func (p *Pebble) Persistent() bool { return true }
func (p *Pebble) Get(k []byte) ([]byte, error) {
	v, c, err := p.db.Get(k)
	if err == pebble.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return bytes.Clone(v), nil
}
func (p *Pebble) Scan(prefix []byte) ([]Pair, error) {
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: prefix})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []Pair
	for ok := it.First(); ok && bytes.HasPrefix(it.Key(), prefix); ok = it.Next() {
		out = append(out, Pair{bytes.Clone(it.Key()), bytes.Clone(it.Value())})
	}
	return out, it.Error()
}
func (p *Pebble) Write(ops []Update) error {
	b := p.db.NewBatch()
	defer b.Close()
	for _, op := range ops {
		var err error
		if op.Delete {
			err = b.Delete(op.Key, nil)
		} else {
			err = b.Set(op.Key, op.Value, nil)
		}
		if err != nil {
			return err
		}
	}
	return b.Commit(pebble.Sync)
}
func (p *Pebble) Close() error { return p.db.Close() }
