# db-storage: standalone storage and local MVCC

[中文](README.md) | [English](README.en.md)

An independent Go module for byte storage and local transactions. It has no dependency on the database framework, replication, or cluster modules.

## Implementations

- Memory: nonpersistent storage.
- Bolt: reuses bbolt for atomic batches and persistence.
- Pebble: reuses the Pebble LSM engine for atomic batches and persistence.
- Engine: Get, Scan, Write, Persistent, and Close.
- mvcc: ReadCommitted, Snapshot, and Serializable policies; persistent versions and results; conflict certification for point reads and prefix scans.

```go
type Engine interface {
    Get([]byte) ([]byte, error)
    Scan([]byte) ([]Pair, error)
    Write([]Update) error
    Persistent() bool
    Close() error
}
```

All three built-in engines also implement optional RangeScanner (bounded ordered pagination over [start,end)) and RangeDeleter (atomic deletion with a finite upper bound). Existing Engine implementations remain compatible.

Construct engines with NewMemory, OpenBolt(BoltOptions), or OpenPebble(PebbleOptions). Use mvcc.New(mvcc.Options) and Store.Begin(id, policy) for local transactions. The library does not read application configuration files. Each MVCC namespace has a single owning Store; its clock and certification apply only to that Store and do not provide global distributed isolation.

```sh
go test -race ./...
```

The database-specific Machine/Local implementations have moved to db-framework/internal/execution. This storage module does not interpret database commands, transaction branches, or locking protocols. mvcc.Error/Code belong to its independent API; callers should use them to identify local transaction conflicts.

Local MVCC is a reference implementation that snapshots the complete version history. Version garbage collection and large-scale optimizations are not implemented. Framework integrations determine how to coordinate the engine with replication logs; atomic Engine.Write alone does not provide cross-node transactions.
