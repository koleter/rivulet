# Standalone management example

[中文](README.md) | [English](README.en.md)

This application assembles management APIs into an executable: initialize/serve read-only topology, inspect status, perform controlled failover, resume switches, and rejoin replicas. Data processes use [clusterkv](../clusterkv/README.en.md). Both applications construct Go Options from flags; no application configuration files are read.

## Build and initialize

Run from db-framework:

```sh
go build -o /tmp/dbplan-manager ./examples/manager
go build -o /tmp/dbplan-clusterkv ./examples/clusterkv
/tmp/dbplan-manager -action init -state /tmp/dbplan-control/topology.state -followers 1
/tmp/dbplan-manager -action serve -state /tmp/dbplan-control/topology.state -listen 127.0.0.1:7300
```

Initialization requires empty state; repeating it returns a revision conflict. Defaults are n1/n2/n3 at ports 7201/7202/7203 and interleaved primaries for a/b/c. Set followers to 1 or 2 consistently across initialization and data processes. Durable storage is required by default; initialize with durable=false for an in-memory demonstration.

Start each data process in a separate terminal, replacing node and dir:

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-data/n1 -followers 1 -admin -maintenance -topology-url http://127.0.0.1:7300
```

The maintenance flag selects framework.MaintenanceStartup. Healthy shards serve normally. Shards with pending switches expose control operations while rejecting business reads/writes and replication ACKs. Fenced former primaries remain recovering, allowing other shards to start independently. The default StrictStartup still rejects pending switches. An empty disk cannot masquerade as a surviving replica.

## Operations

```sh
/tmp/dbplan-manager -action status -state /tmp/dbplan-control/topology.state
/tmp/dbplan-manager -action switch -state /tmp/dbplan-control/topology.state -group a -epoch 1 -required 42 -platform-url http://127.0.0.1:7400
/tmp/dbplan-manager -action resume -state /tmp/dbplan-control/topology.state -group a -platform-url http://127.0.0.1:7400
/tmp/dbplan-manager -action rejoin -state /tmp/dbplan-control/topology.state -group a -node n1 -operation rejoin-a-n1-001 -platform-url http://127.0.0.1:7400
```

42 is illustrative: replace it with a minimum committed position proven by the application. New switches require explicit epoch (the current epoch observed through status) and required evidence. Manager.Switch(ctx, group, expectedEpoch, requiredCommit) resumes the original switch when the same epoch is repeated, avoiding accidental fencing of the new primary. The framework also accepts alternative CommitEvidence implementations. Resume uses the persisted RequiredCommit and epoch; it does not choose a different primary or reserve another epoch. Retry rejoin with the same operation ID.

## Application platform contract

This example does not include a process supervisor. Supply platform-url with these application endpoints:

| Request | Required before returning HTTP 200 |
| --- | --- |
| POST /fence?node=ID&epoch=E | Confirm the physical node's former writer cannot continue writing; routing changes or timeout observations alone are insufficient |
| POST /start?node=ID&epoch=E | Start the node using current topology and maintenance startup, then wait for control RPC readiness; E=0 means obtain the epoch from topology |

Operations must be idempotent and honor cancellation. Rejoin fences first; the platform must restart the process to read its actual RejoinPlan. A running process parked under a synthetic quarantine ticket cannot be treated as the current rejoin process. Switch recovery starts only surviving members; former primaries return through rejoin. Applications can inject Transport, HTTP Client, Middleware, and Listener for authentication and TLS.

## Crash recovery and ownership

The public assembly API is framework.NewManager(ManagerOptions), with Store, ManagementOwnership, Transport, Fencer, Promotion, Evidence, Rejoin, and optional Start. Every mutation acquires ownership for the complete operation. Commands serialize through the same state.lock, and the OS releases ownership after process death. Do not delete or replace a lock file in use. Read-only serve/status can run alongside mutations.

FileOwnership supports macOS/Linux/BSD on a local filesystem and one host. All writers must use the same stable lock path. It provides neither multi-host election nor fencing; multi-host deployments must inject an ownership implementation honoring the exclusive-owner contract. MemoryOwnership is for single-process development. No Raft is introduced.

Cold startup retains durable role evidence. Once every role is confirmed, management persists a LastSwitch publication receipt before releasing maintenance nodes. A crash after publication but before release resumes from that receipt. Former primaries still require prefix validation, synchronization, and activation. Original ACK requirements are preserved; a primary with a single offline replica may remain unable to write.

## Validation

```sh
go test -race -run TestColdSwitchRecoveryAcrossAllProcessDeaths .
sh workspace/check.sh
```

Tests kill management and all data processes before/after role changes and before/after publication, with one or multiple replicas. They check resumption at the reserved epoch, ownership release, business/ACK quarantine, prepared locks, durable decisions, and transaction recovery after rejoin.
