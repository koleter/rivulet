# Consistent snapshots across shards

[中文](README.md) | [English](README.en.md)

Run `go run ./examples/snapshot` from db-framework. Three real TCP nodes host two interleaved primary/two-replica groups using bbolt and Durable/All acknowledgments. After opening a snapshot, a transaction updates both shards:

```text
snapshot: x=old y=old; current x=new
```

The example closes its snapshot and collects historical versions in bounded batches. It removes its temporary data directory on exit. See [stored MVCC and snapshots](../../docs/11-stored-mvcc-and-snapshots.md) for consistency, retries, and compatibility boundaries.
