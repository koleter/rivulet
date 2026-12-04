# Rivulet: cluster maintenance and optional replication

[中文](README.md) | [English](README.en.md)

Rivulet is an independent Go module for membership maintenance, automatic failure elections, controlled leadership transfer and primary/replica replication. It depends only on the Go standard library, with no dependency on the database framework or storage library. All settings are supplied through Options or interfaces; no application configuration files are read.

## Go version

The minimum supported version is **Go 1.22**, declared as `go 1.22.0` in go.mod. Replication and topology queries use a native TCP protocol with TLS supplied by the Go standard library.

A newer Go toolchain can also build Rivulet; go.mod declares the minimum supported version.

Validated with Go 1.22.12, Go 1.23.0 and Go 1.25.11 using `go test -race ./...` and `go vet ./...`.

## Installation

```sh
go get github.com/koleter/rivulet@latest
```

The examples run directly from this repository. The library has no third-party module dependencies.

## Packages and responsibilities

| Import path | Responsibility |
| --- | --- |
| github.com/koleter/rivulet | Member registration, heartbeats, draining, leaving, failure observation, roles, epochs, commit evidence, and controlled failover |
| github.com/koleter/rivulet/replication | Optional replication with one primary and multiple replicas, state machines, ACK policies, and snapshot recovery |
| github.com/koleter/rivulet/replication/tcptransport | Optional TCP replication transport with TLS/mTLS and snapshot streams |
| github.com/koleter/rivulet/topologytcp | Read-only topology TCP server/client with TLS/mTLS |

Membership maintenance and replication share one module, version, and release cycle, with separate Go packages. Using the root package alone does not start replication. A replication Node directly implements rivulet.Target; Role, Status, and StateStore are shared with the root package.

## Membership and failover

NewMembership provides Register, Heartbeat, Drain, Leave, Expire, and List. Session/Generation reject traffic from stale registrations. Heartbeats preserve the draining state. A timeout only marks a member Suspect; it does not grant primary authority.

ManualFenced, Planned, and AutomaticFenced provide manual, planned, and automatic controlled failover. Automatic detection still requires actual fencing of the former primary, commit evidence, and exclusive control authority. MemoryAuthority / DurableAuthority both require a single active owner; a persistent epoch is not a protocol for arbitrating multiple active controllers. The low-level controllers apply to application-defined Targets; running replication groups use TransferLeadership rather than direct role assignment.

The membership registry and authority each require a single owner. A Fencer must actually prevent writes by the former primary; changing routing or heartbeat status is insufficient.

## Optional replication and shared stores

The replication package accepts application bytes and a StateMachine without interpreting database commands. Running groups enforce durable majority commitment, with Count/All/Fixed adding confirmation requirements and ReplicationTargets choosing log destinations. Timeouts return unknown outcomes or keep waiting; runtime guarantees cannot automatically degrade. Memory/file/segmented log primitives support incremental records; voting members require persistent incremental logs.

MemoryStore / FileStore are implemented in the root package, with convenience aliases in the replication package. Each component needs its own Store instance, storage slot, and Path to avoid overwriting another component's state. The file implementation uses checksums, fsync, atomic rename, and directory fsync; it does not provide cross-process locking.

Checkpoint persists committed recovery state and collects logs locally; offline replicas catch up through verified snapshots. Empty replicas can bootstrap from snapshots; unproven committed prefixes on nonempty replicas are never overwritten automatically.

See the [replication README](replication/README.en.md). Every New starts automatic failure elections; ElectionOptions only tunes scheduling. Operators and external controllers use Node/Client.TransferLeadership for planned handoff through the same voting protocol. Voters/Peers define fixed membership and Logger supplies structured events. There is no election enable/disable mode.

## Topology metadata and rejoin

TopologyProvider / TopologyStore provide snapshots and revision CAS. StaticTopology uses Go values. StoredTopology reuses MemoryStore/FileStore for node addresses, group roles, epochs, SwitchIntent, and RejoinOperation. topologytcp supplies a read-only TCP service/client. Management writes remain with one active owner; this is not a consensus protocol.

ManagedFailover atomically reserves an epoch and switch intent before changing survivor roles. Resume handles a role persisted before its reply was lost. RejoinController uses the generic RejoinBackend for actual fencing, recovery startup, synchronization, and authorized activation. Durable stages are independent of the database framework.

Rejoin applies only to existing recovering members, without changing the member set or automatically reducing ACK requirements. Metadata files are runtime state, not application configuration. Multiple active writers must not share file-based management storage. See the [topology implementation](topology.go) and [recovery state machine](rejoin.go) for metadata and rejoin flows.

ManagedFailover also supports Maintenance targets: SwitchTicket binds a single switch, Status distinguishes business availability from ControlReady, and optional SwitchRecoveryTarget releases maintenance after LastSwitch publication. Lost replies after publication can be resumed. ManagementOwnership serializes whole management operations: NewMemoryOwnership is for one process, and FileOwnership supports macOS/Linux/BSD on one host/local filesystem. Every writer must use the same lock path; process death releases the OS lock. Multi-host exclusive ownership remains application-supplied. StoredTopology CAS itself does not lock across processes. See [controller.go](controller.go), [rejoin.go](rejoin.go), and the [multiprocess KV example](examples/kv/README.en.md).

## Running independently

Run from this module's directory:

```sh
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off go run ./examples/workers
GOWORK=off go run ./examples/counter
GOWORK=off go run ./examples/segmented
GOWORK=off go run ./examples/policies
GOWORK=off go run ./examples/recovery
GOWORK=off go run ./examples/controllers
```

The workers example demonstrates membership maintenance; counter runs a three-node TCP group and controlled handoff. The [multiprocess KV example](examples/kv/README.en.md) hosts multiple shards with interleaved roles and verifies automatic failover, TCP/mTLS, restart recovery and idempotency.

The [demo coverage table](examples/README.en.md) maps features to runnable scenarios. Run `sh examples/check.sh` for all demo scenarios and module checks. The [independent manager](examples/manager/README.en.md) observes KV processes, persists and publishes global topology, and follows elections and controlled transfers. The controllers demo uses application adapters for generic recovery/placement without bypassing running groups' voting protocol.

Use the `go get` command above in other projects. For local development, add `replace github.com/koleter/rivulet => /path/to/rivulet` to go.mod.

## Migration and scope

The former `db-cluster` module is now **Rivulet**: directory `rivulet/`, root package `rivulet`, and module path `github.com/koleter/rivulet` instead of `dbplan/cluster`. Subpackage structure is preserved. Update consumer imports and go.mod require/replace directives; configuration keys, log and snapshot formats remain unchanged.

Change old dbplan/replication imports to github.com/koleter/rivulet/replication. The former db-replication directory and its go.mod have been removed. The new LogStore path uses v3 checkpoints and can import v2 images; the legacy Store path remains available. Older v1 data still requires explicit migration. Old binaries cannot read v3; mixed-version rolling upgrades are not guaranteed.

This change removes `replication/httptransport` and `topologyhttp`, breaking their APIs and wire compatibility. Import `replication/tcptransport` and `topologytcp`, migrate endpoints to `tcp://host:port` or `tls://host:port`, and close clients when finished. HTTP client and Middleware options no longer apply; use `topologytcp.Start` for the topology service. The management owner must also update endpoint strings in existing topology metadata.

## TCP and encrypted communication

TCP messages carry an `RVT1` marker and length framing. RPC metadata, replication messages and topology use positional binary encoding; byte payloads travel directly without JSON field names or Base64 expansion. Checkpoints and recovery archives use 64 KiB raw chunks. Bounded persistent connection pools support concurrent calls, queue deadlines, context cancellation and explicit closure. Network failures and unknown outcomes never automatically replay writes; Execute tries another endpoint only after an explicit NotPrimary reply.

Client and server request/stream timeouts are independent; the protocol does not transmit timeout budgets. The current protocol uses the `RVT1` binary format throughout. Application commands, results and snapshot contents are opaque bytes whose formats belong to the application or replication core.

Use `tcp://` for local development. For production, use `tls://`, a cluster-specific CA and `TLSConfig` with `RequireAndVerifyClientCert` for mTLS. Certificate SANs must match endpoint hosts, with server/client certificate usages as appropriate. TLS requires version 1.2 or newer and certificate verification; a TLS configuration rejects plaintext endpoints. Trusting a CA admits its issued identities; applications can enforce more specific member authorization through `VerifyConnection`.

Client defaults are 3s ordinary RPCs, 5m streams and four connections. Server defaults are 30s requests, 3s TLS handshakes and 256 connections. Binary frames are limited to 32 MiB and raw streams to 1 GiB, configurable through Options. Use streaming APIs for large snapshots. Topology frames are limited to 8 MiB. See the [transport guide](replication/tcptransport/README.en.md) and [KV TLS examples](examples/kv/README.en.md).

Incremental logging, conservative checkpoint collection, and failure recovery are implemented. OpenSegmentedLog, IndexedLogStore, bounded node caches, recovery budgets, retention limits, and threshold-based Maintain checkpoints are implemented. Legacy OpenFileLog and in-memory logs still retain their full suffix. Optional StreamMachine/StreamLogStore/CheckpointPeer interfaces support raw streamed checkpoints with segmented logs; applications can inject their storage and transport adapters. Recovery archives support raw streaming and per-transfer bandwidth throttling. Simultaneous management writers and a production SLA are not provided. See [resource control interfaces](replication/resources.go).

Topology uses configuration or local state files and requires no external database. `PlacementController` and `PlanBalance` support resumable whole-group changes and bounded balancing through backend interfaces. The library remains standard-library-only. See [placement changes](placement.go) and [balance planning](balance.go).

## Group configuration update

Election is always active. ElectionOptions is a value containing scheduling parameters; configure membership through Options.Voters/Peers and destinations through ReplicationTargets. Members/Downstream/Promotion are storage primitives rather than group bootstrap configuration. Use TransferLeadership for planned changes. Existing consensus WAL membership hashes remain compatible; do not delete durable voting state.
