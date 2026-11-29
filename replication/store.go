package replication

import "github.com/koleter/rivulet"

// Store implementations are shared with cluster maintenance, while each
// component still owns a separate instance/slot/path.
type MemoryStore = rivulet.MemoryStore
type FileStore = rivulet.FileStore
type FileStoreOptions = rivulet.FileStoreOptions

// NewMemoryStore returns a volatile in-memory state store.
func NewMemoryStore() *MemoryStore { return rivulet.NewMemoryStore() }

// OpenFileStore opens a file-backed state store.
func OpenFileStore(o FileStoreOptions) (*FileStore, error) { return rivulet.OpenFileStore(o) }
