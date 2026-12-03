# replication: automatic elections and controlled leadership transfer

[中文](README.md) | [English](README.en.md)

Every `replication.New` starts failure detection and elections. There is no automatic/manual mode switch. A failed primary is replaced when a voting majority can communicate; an operator or external controller can initiate a planned handoff through `TransferLeadership`.

## Group configuration

Configure the same `Options.Voters` on all members, including themselves, and `Options.Peers` for the other members. Node and tcptransport.Client implement ConsensusPeer. Each member requires its own persistent incremental LogStore. A standalone node without Voters/Peers defaults to itself as the only voter; multi-node groups require explicit membership. Zero Epoch starts at 1. Startup Role never grants authority, and restarted primaries begin as followers.

```go
node, err := replication.New(replication.Options{
    ID: "n1", Group: "orders", LogStore: durableLog,
    NewStateMachine: newBusinessMachine,
    Voters: []string{"n1", "n2", "n3"},
    Peers: map[string]replication.ConsensusPeer{"n2": n2Client, "n3": n3Client},
    AckPolicy: replication.Quorum{},
    Election: replication.ElectionOptions{ReplicaSources: true},
})
```

ElectionOptions only tunes timeouts, log-rank delays, priority and replica sources; its zero value still starts elections. New owns the log after success; on error the caller closes it. Close cancels and joins background work. StateMachine Apply must be deterministic and free of non-repeatable external effects; Query is read-only, and canonical snapshots include application state and idempotency results.

## Automatic and requested transitions

Candidates rank durable `(LastLogEpoch, LastLogIndex)`, including checkpoint anchors, then configured Priority and random jitter. Current campaign epoch is not log freshness. Pre-votes, persisted terms/votes, one vote per term and log eligibility protect elections. Loss of quorum prevents successful writes and linearizable reads; the former leader steps down.

An operator or controller calls `node.TransferLeadership(ctx, "n2")`, or the corresponding TCP Client method, on the current primary. It drains new local proposals, commits a target-bound intent, catches up the target and asks it to win the next term. Voters independently check the committed intent before bypassing the healthy-leader pre-vote delay. The target must commit its current-term barrier and confirm a fresh majority. Internal no-op/transfer entries never reach application Apply. Direct ChangeRole cannot assign group authority.

Failure detection continues throughout. A failed/canceled transfer never permanently disables elections; a still-legitimate primary can resume work. A lost response may mean the transfer succeeded: inspect Status and retry against the discovered primary. Requesting transfer to the already-current primary is idempotent.

## Replication and acknowledgement

Quorum commitment is the safety floor. V voters need `floor(V/2)+1` durable copies including the leader once: 3/4/5 voters require 1/2/2 follower copies. Offline members do not lower the denominator. Only current-term entries commit directly by counting copies; a new leader appends a no-op barrier before serving linearizable reads.

- Quorum is the default acknowledgement policy.
- Count(N) additionally waits for N followers; All waits for all.
- Fixed{Nodes: ids, Required: N} waits for N from the named set; zero means all. The named local durable node counts once.
- ReplicationTargets restricts physical log destinations, independently of ACK selection. It must cover a majority for every possible leader and satisfy extra ACK requirements. Control messages still reach all voters.

Policies never weaken quorum commitment, durable confirmation or silently degrade on timeout. Query/Read require the primary, its committed term barrier and a fresh quorum round; followers return NotPrimary. Unknown writes return InDoubt and must be resolved using the original application request ID.

With ReplicaSources, lagging members fetch bytes from caught-up replicas with leader fallback. Each entry must match current-leader index/term/digest references and the local prefix; sources cannot authorize commits. FetchEntries never recursively fetches. Batches are bounded by 4096 entries and 32 MiB of payload. Outgoing batch limits may differ between members; payload and transport frame limits must be compatible.

Committed checkpoints compact locally; lagging members install checksummed consensus snapshots using raw TCP uploads. Delayed snapshots retain matching acknowledged suffixes. Non-streaming machines still materialize their state. CheckpointEntries/Maintain, MaxLogEntries, RecoveryBudget and Resources provide retention and replay controls. Online voter reconfiguration and direct conversion of nonempty legacy logs are not supported; changing Voters cannot reopen the same WAL.

## Transport, logs and examples

Internal peer clients identify one endpoint. Business clients may use seed URLs with DiscoverLeader to inspect statuses before sending an operation once. Network failures/InDoubt never replay writes. Use trusted/authenticated member endpoints, mTLS and identity authorization across hosts; Byzantine voters are outside the protocol model.

Options.Logger defaults to slog.Default. Info records votes, elections, roles, sources, snapshots and leadership.transfer_* events; Debug records batches, positions and commits; Warn/Error records failures. Command payloads and values are never logged.

See the [KV example](../examples/kv/README.en.md), [TCP transport](tcptransport/README.en.md) and [resource controls](resources.go). Run `go test -race ./...`, `go vet ./...`, `go run ./examples/counter` and `go run ./examples/segmented` from the module root.
