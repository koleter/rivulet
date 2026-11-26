package storage

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/cockroachdb/pebble"
	bolt "go.etcd.io/bbolt"
)

// RangeScanner is an optional bounded scan in ascending byte order over
// [start, end). A nil end has no upper bound. Returned buffers belong to the
// caller. Each call observes one engine snapshot; successive calls do not.
// limit must be positive. Engine remains compatible with existing adapters.
type RangeScanner interface {
	ScanRange(start, end []byte, limit int) ([]Pair, error)
}

// RangeDeleter removes [start, end) atomically without returning its values.
// end must be non-nil. A successful call includes the same durability barrier
// as Engine.Write.
type RangeDeleter interface{ DeleteRange(start, end []byte) error }

func (m *Memory) DeleteRange(start, end []byte) error {
	if end == nil {
		return fmt.Errorf("DeleteRange requires a finite upper bound")
	}
	if err := validRange(start, end, 1); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return fmt.Errorf("engine closed")
	}
	for key := range m.values {
		if bytes.Compare([]byte(key), start) >= 0 && (end == nil || bytes.Compare([]byte(key), end) < 0) {
			delete(m.values, key)
		}
	}
	return nil
}

func (b *Bolt) DeleteRange(start, end []byte) error {
	if end == nil {
		return fmt.Errorf("DeleteRange requires a finite upper bound")
	}
	if err := validRange(start, end, 1); err != nil {
		return err
	}
	return b.db.Update(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("data")).Cursor()
		for k, _ := c.Seek(start); k != nil && (end == nil || bytes.Compare(k, end) < 0); k, _ = c.Next() {
			if err := c.Delete(); err != nil {
				return err
			}
		}
		return nil
	})
}

func (p *Pebble) DeleteRange(start, end []byte) error {
	if err := validRange(start, end, 1); err != nil {
		return err
	}
	if end == nil {
		return fmt.Errorf("Pebble DeleteRange requires a finite upper bound")
	}
	return p.db.DeleteRange(start, end, pebble.Sync)
}

func validRange(start, end []byte, limit int) error {
	if limit <= 0 || (end != nil && bytes.Compare(start, end) > 0) {
		return fmt.Errorf("invalid scan range or limit")
	}
	return nil
}

func (m *Memory) ScanRange(start, end []byte, limit int) ([]Pair, error) {
	if err := validRange(start, end, limit); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, fmt.Errorf("engine closed")
	}
	// Keep only the smallest limit keys, rather than materializing all values.
	keys := make([]string, 0)
	for key := range m.values {
		if bytes.Compare([]byte(key), start) < 0 || (end != nil && bytes.Compare([]byte(key), end) >= 0) {
			continue
		}
		at := sort.SearchStrings(keys, key)
		if at >= limit {
			continue
		}
		keys = append(keys, "")
		copy(keys[at+1:], keys[at:])
		keys[at] = key
		if len(keys) > limit {
			keys = keys[:limit]
		}
	}
	out := make([]Pair, 0, len(keys))
	for _, key := range keys {
		out = append(out, Pair{[]byte(key), bytes.Clone(m.values[key])})
	}
	return out, nil
}

func (b *Bolt) ScanRange(start, end []byte, limit int) (out []Pair, err error) {
	if err = validRange(start, end, limit); err != nil {
		return nil, err
	}
	err = b.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("data")).Cursor()
		for k, v := c.Seek(start); k != nil && (end == nil || bytes.Compare(k, end) < 0) && len(out) < limit; k, v = c.Next() {
			out = append(out, Pair{bytes.Clone(k), bytes.Clone(v)})
		}
		return nil
	})
	return
}

func (p *Pebble) ScanRange(start, end []byte, limit int) ([]Pair, error) {
	if err := validRange(start, end, limit); err != nil {
		return nil, err
	}
	it, err := p.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []Pair
	for ok := it.First(); ok && len(out) < limit; ok = it.Next() {
		out = append(out, Pair{bytes.Clone(it.Key()), bytes.Clone(it.Value())})
	}
	return out, it.Error()
}
