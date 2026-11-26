package replication

import "dbplan/cluster"

// Store implementations are shared with cluster maintenance, while each
// component still owns a separate instance/slot/path.
type MemoryStore = cluster.MemoryStore
type FileStore = cluster.FileStore
type FileStoreOptions = cluster.FileStoreOptions

func NewMemoryStore() *MemoryStore                         { return cluster.NewMemoryStore() }
func OpenFileStore(o FileStoreOptions) (*FileStore, error) { return cluster.OpenFileStore(o) }
