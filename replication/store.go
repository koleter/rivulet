package replication

import "github.com/koleter/rivulet"

// Store implementations are shared with cluster maintenance, while each
// component still owns a separate instance/slot/path.
type MemoryStore = rivulet.MemoryStore
type FileStore = rivulet.FileStore
type FileStoreOptions = rivulet.FileStoreOptions

func NewMemoryStore() *MemoryStore                         { return rivulet.NewMemoryStore() }
func OpenFileStore(o FileStoreOptions) (*FileStore, error) { return rivulet.OpenFileStore(o) }
