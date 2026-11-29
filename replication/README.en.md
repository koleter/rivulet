# replication: optional primary/replica replication within the cluster module

[中文](README.md) | [English](README.en.md)

Maintenance is a durable quarantine role for surviving replicas restarting during a persisted switch. Inject rivulet.SwitchTicket through Options.SwitchRecovery; local committed evidence, roles, and old/new epochs must match, and empty storage cannot impersonate a survivor. Business reads/writes, ordinary replication, and ACKs remain disabled after role changes. Status.ControlRole/ControlReady/SwitchID expose control evidence. Call ReleaseSwitch only after verifying publication. Framework administration RPC checks LastSwitch; direct package users must perform this check themselves. The standalone tcptransport does not yet expose release RPC; use the Go API or an application Transport.

Import `github.com/koleter/rivulet/replication`; this package shares rivulet's go.mod and version. It supports one primary with one or multiple replicas and direct/cascading replication without Raft. The cluster controller and application supply authority and fencing.

## Interfaces and implementations

- `StateMachine`: Apply, Query, Snapshot, and Restore operate on application bytes without tying replication to a database model.
- `LogStore`: Load, Read, Append, SaveMetadata, TruncateSuffix, Sync, Install, Persistent, and Close.
- `IndexedLogStore`: adds Head for indexed replay/reads without a whole-log Load; implemented by segmented logs and the default framework engine adapter.
- `NewMemoryLog()`: nonpersistent storage. `OpenFileLog(FileLogOptions{Path: ...})`: persistent file logging.
- `AckPolicy`: Count(0/1/N), All, and Priority. `Condition`: Received, Durable, and Applied.
- `TimeoutPolicy`: Wait, ReturnUnknown, and Degrade; explicitly degraded results carry Degraded.
- `Topology`: Direct and Cascading. Each group has its own role, epoch, log, and state machine.

All assembly uses Options/interfaces, with no application configuration files. Role, Status, and StateStore are shared with the root rivulet package. Node directly implements rivulet.Target.

```go
log, err := replication.OpenSegmentedLog(replication.SegmentedLogOptions{Path: "/data/group-a-log", SegmentBytes: 16 << 20})
if err != nil { return err }
node, err := replication.New(replication.Options{
    ID: "p", Group: "a", Epoch: 1, Role: rivulet.Primary,
    LogStore: log, NewStateMachine: newBusinessMachine,
    Members: []string{"f"}, Downstream: []replication.Peer{follower},
    AckPolicy: replication.Count(1), AckCondition: replication.Durable{},
    BatchEntries: 128, BatchBytes: 4 << 20,
})
if err != nil { _ = log.Close(); return err }
defer node.Close()
```

The application supplies newBusinessMachine and follower. Each node/shard exclusively owns its LogStore. Node takes ownership after successful New; callers close it on failure. File paths require a single owning process; the library supplies no cross-process lock. Root MemoryStore/FileStore still store control metadata and remain available for the legacy image path.

## Incremental replication and recovery

Each attempt probes the receiver's actual position and digest, then sends missing entries bounded by BatchEntries/BatchBytes. Commit boundaries advance with each batch; an up-to-date receiver gets only the boundary. Cascading nodes probe their own downstream receivers rather than forwarding upstream deltas. One valid command may exceed BatchBytes; MaxPayload limits command size.

Status exposes Received, Durable, Committed, Applied, and Checkpoint; Last remains an alias for Received. After a storage failure, Durable/Committed report only the last successful persistence barrier and Available is false. The in-memory Applied position may temporarily be ahead and must not be used as failover evidence. Durable acknowledgments require persistent logs and a saved commit boundary. Applied alone does not promise power-loss durability.

The file log appends versioned records with length checks and checksums; Sync calls fsync. Recovery removes a physically incomplete final record. A complete record with a bad checksum returns ErrCorruptLog and is never skipped. Storage failures stop the node until it is reopened for recovery. Read uses half-open ranges and returns ErrCompacted for collected positions.

Apply must be deterministic and have no external side effects that cannot safely be repeated. Encode ordinary business rejections in results; an Apply error is a replica failure. Query must be read-only. Snapshot must be canonical and cover all state, including idempotency results, locks, PREPARE state, and commit decisions.

## Snapshots and safe collection

`Node.Checkpoint(ctx)` requires all configured descendants to confirm application through the current commit position. It then atomically persists the full checkpoint plus the uncommitted suffix before collecting earlier logs. Timeout degradation does not apply; an offline member blocks collection. When downstream peers exist, Members must name all descendant IDs.

An empty replica behind the collected position bootstraps from a snapshot and then catches up incrementally. A nonempty replica is not automatically overwritten if its committed prefix cannot be proven consistent with the snapshot. Restoring an older backup requires the application to fence the former instance and explicitly arrange recovery. Do not hide divergence by deleting data.

This collects replication logs. Applications separately manage version history, idempotency results, and database-object garbage collection. Checkpoint is explicit by default. Set CheckpointEntries and schedule Node.Maintain for threshold-based collection. MaxLogEntries rejects new primary appends until a safe checkpoint frees space; offline members still block GC. RecoveryBudget limits entries, payload bytes, and cooperative replay time. Node.Resources exposes cache and replay counters.

## Returning replicas

Recovering is a durable quarantine role created with Options.Role=Recovering, RejoinID, and LogStore. It rejects ordinary reads/writes, Sync/ACK, and ChangeRole. Recovery uses RejoinAnchor, RecoverySnapshot, InstallRejoin, and ActivateRejoin. The framework creates this state from a fenced management ticket rather than reopening old Primary Options.

The source proves the target's committed anchor in the same group/epoch; the target independently validates source, committed prefix, and snapshot. Unprovable or divergent committed prefixes are never overwritten. Only uncommitted tails can be safely replaced. Recovery snapshots do not require ordinary follower confirmation, so strict one-primary/one-replica deployments can recover while the replica is missing.

Activation permits only a follower in the same epoch, bound to an operation ID, position, and digest. Durable activation evidence survives lost management replies, log collection, and node restarts. rivulet.RejoinController manages stages; applications inject startup/transfer through RejoinBackend. Independent tcptransport recovery RPC requires AllowRejoin; the framework uses AllowAdministration.

## Reads, unknown outcomes, and failover

Execute writes to a primary, Query queries a primary, Read supports replicas with a minimum applied position, and Flush drives asynchronous catch-up. A timeout may follow a commit; reuse the same idempotency ID for lookup or retry. A currently missing result does not rule out a later commit.

Failover requires actual fencing, commit evidence, and exclusive authority. ACK counts do not elect a primary. With one primary and one replica, losing a node blocks writes if one replica acknowledgment remains required. Weaker policies must be explicitly configured; guarantees do not degrade automatically.

## Examples, compatibility, and scope

Run from rivulet:

```sh
go run ./examples/counter
go test -race ./...
```

The [multiprocess KV example](../examples/kv/README.en.md) demonstrates interleaved shard roles, file/memory logs, result lookup, checkpointing, and process restart.

The LogStore path uses v3 checkpoint images and can read/import legacy v2 images once. The old Store path remains available. The framework defaults to an engine adapter that stores individual records. Older v1 data still requires explicit migration. Old binaries cannot read v3; mixed-version rolling upgrades are not guaranteed.

Legacy OpenFileLog uses version 1, retains its suffix in memory, and replaces the file at checkpoint. OpenSegmentedLog uses a private directory with segment files, disk offset indexes, and a version 1 atomic manifest; Node keeps a bounded entry cache. Small segment descriptors grow with retained segment count. Applications supply cross-process authority arbitration. tcptransport supports native TCP and TLS/mTLS, with a default 32 MiB JSON frame limit. StreamMachine/StreamLogStore/CheckpointPeer and Probe.Streaming support raw chunked checkpoints and follower bootstrap; recovery archives also support streaming and bandwidth limits. The HTTP transport has been removed; see the [transport guide](tcptransport/README.en.md) for migration and limits. Durability depends on the actual storage and its fsync/atomic-replacement contract. No Raft protocol is used.

See [resource control interfaces](resources.go) and the [segmented log](segmented.go) for budgets, caching and collection. Run `go run ./examples/segmented` from rivulet for an executable example.
