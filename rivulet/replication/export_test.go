package replication

// OpenStorageForTest exposes the isolated storage primitive only to component
// tests. It is not built into the library and cannot disable a public Node's runtime.
func OpenStorageForTest(o Options) (*Node, error) { return openReplica(o, false) }
