package storage_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"dbplan/storage"
)

func TestBoundedRangesAndDeletion(t *testing.T) {
	for _, kind := range []string{"memory", "bolt", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			var e storage.Engine
			var err error
			switch kind {
			case "memory":
				e = storage.NewMemory()
			case "bolt":
				e, err = storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(t.TempDir(), "data")})
			case "pebble":
				e, err = storage.OpenPebble(storage.PebbleOptions{Path: t.TempDir()})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer e.Close()
			var updates []storage.Update
			for i := 99; i >= 0; i-- {
				key := []byte(fmt.Sprintf("k%03d", i))
				updates = append(updates, storage.Update{Key: key, Value: bytes.Clone(key)})
			}
			if err = e.Write(updates); err != nil {
				t.Fatal(err)
			}
			scan := e.(storage.RangeScanner)
			start := []byte("k010")
			seen := 0
			for {
				pairs, err := scan.ScanRange(start, []byte("k090"), 7)
				if err != nil {
					t.Fatal(err)
				}
				if len(pairs) == 0 {
					break
				}
				if len(pairs) > 7 {
					t.Fatal("unbounded range")
				}
				for _, pair := range pairs {
					if string(pair.Key) != fmt.Sprintf("k%03d", seen+10) {
						t.Fatal("wrong ordering/boundary", string(pair.Key))
					}
					seen++
				}
				start = append(bytes.Clone(pairs[len(pairs)-1].Key), 0)
				pairs[0].Value[0] = 'x'
				pairs[0].Key[0] = 'x'
			}
			if seen != 80 {
				t.Fatal(seen)
			}
			value, _ := e.Get([]byte("k010"))
			if string(value) != "k010" {
				t.Fatal("borrowed scan buffer")
			}
			if _, err = scan.ScanRange(nil, nil, 0); err == nil {
				t.Fatal("accepted unbounded limit")
			}
			if _, err = scan.ScanRange([]byte("z"), []byte("a"), 1); err == nil {
				t.Fatal("accepted reversed bounds")
			}
			if err = e.(storage.RangeDeleter).DeleteRange([]byte("k010"), []byte("k090")); err != nil {
				t.Fatal(err)
			}
			rows, err := e.Scan(nil)
			if err != nil || len(rows) != 20 {
				t.Fatal(len(rows), err)
			}
			if string(rows[10].Key) != "k090" {
				t.Fatal("deleted exclusive upper bound")
			}
		})
	}
}
