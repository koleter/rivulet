package cluster

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

type MemoryStore struct {
	mu   sync.Mutex
	data []byte
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{} }
func (s *MemoryStore) Load() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.data), nil
}
func (s *MemoryStore) Save(b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = bytes.Clone(b)
	return nil
}
func (*MemoryStore) Persistent() bool { return false }

type FileStoreOptions struct{ Path string }

// FileStore uses checksum + fsync + atomic rename + directory fsync. The caller
// guarantees a single process owns Path, using its supervisor/lock provider.
type FileStore struct {
	mu   sync.Mutex
	path string
}

func OpenFileStore(o FileStoreOptions) (*FileStore, error) {
	if o.Path == "" {
		return nil, fmt.Errorf("state path required")
	}
	if err := os.MkdirAll(filepath.Dir(o.Path), 0700); err != nil {
		return nil, err
	}
	return &FileStore{path: o.Path}, nil
}
func (*FileStore) Persistent() bool { return true }
func (s *FileStore) Load() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := os.ReadFile(s.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(b) < sha256.Size {
		return nil, fmt.Errorf("truncated state file")
	}
	sum := sha256.Sum256(b[sha256.Size:])
	if !bytes.Equal(sum[:], b[:sha256.Size]) {
		return nil, fmt.Errorf("state checksum mismatch")
	}
	return bytes.Clone(b[sha256.Size:]), nil
}
func (s *FileStore) Save(b []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := os.CreateTemp(filepath.Dir(s.path), ".cluster-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer os.Remove(name)
	sum := sha256.Sum256(b)
	if _, err = file.Write(sum[:]); err == nil {
		_, err = file.Write(b)
	}
	if err == nil {
		err = file.Sync()
	}
	if e := file.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, s.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
