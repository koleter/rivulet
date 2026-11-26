package storage_test

import (
	"path/filepath"
	"testing"

	"dbplan/storage"
)

func TestEngineContractAndRestart(t *testing.T) {
	for _, kind := range []string{"memory", "bolt", "pebble"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			open := func() storage.Engine {
				t.Helper()
				switch kind {
				case "memory":
					return storage.NewMemory()
				case "bolt":
					e, err := storage.OpenBolt(storage.BoltOptions{Path: filepath.Join(dir, "data.db")})
					if err != nil {
						t.Fatal(err)
					}
					return e
				default:
					e, err := storage.OpenPebble(storage.PebbleOptions{Path: filepath.Join(dir, "lsm")})
					if err != nil {
						t.Fatal(err)
					}
					return e
				}
			}
			e := open()
			if err := e.Write([]storage.Update{{Key: []byte("a"), Value: []byte("1")}, {Key: []byte("b"), Value: []byte("2")}}); err != nil {
				t.Fatal(err)
			}
			v, err := e.Get([]byte("a"))
			if err != nil || string(v) != "1" {
				t.Fatal("write missing")
			}
			v[0] = 'X'
			v, _ = e.Get([]byte("a"))
			if string(v) != "1" {
				t.Fatal("buffer ownership violation")
			}
			rows, err := e.Scan(nil)
			if err != nil || len(rows) != 2 {
				t.Fatal("batch/scan failed")
			}
			persistent := e.Persistent()
			if err = e.Close(); err != nil {
				t.Fatal(err)
			}
			e = open()
			defer e.Close()
			v, err = e.Get([]byte("a"))
			if err != nil {
				t.Fatal(err)
			}
			if persistent && string(v) != "1" {
				t.Fatal("disk data lost")
			}
			if !persistent && v != nil {
				t.Fatal("memory engine persisted data")
			}
		})
	}
}
