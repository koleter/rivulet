# Demo feature coverage

[中文](README.md) | [English](README.en.md)

Run from the module root. Short demos use temporary directories and random ports, cleaning up on exit. KV and manager use explicit endpoints and exclusive persistent directories. No external service or third-party Go dependency is needed.

```sh
sh examples/check.sh
```

The script runs every module test with the race detector, then vet. Every short demo has an execution test with assertions. KV tests launch data-node subprocesses; manager tests launch an independent management subprocess and exercise transfer, node failure, manager kill/restart and mTLS. Coverage means supported features and key failure paths, not every parameter combination or deployment environment.

| Feature | Runnable demo / check |
| --- | --- |
| Registration, labels, heartbeats, draining, expiry, Leave, durable incarnations and stale-session rejection | `go run ./examples/workers` |
| TCP replication, state machines, WAL persistence, controlled transfer, request deduplication | `go run ./examples/counter` |
| Multiple groups with interleaved roles, primary discovery, KV operations and request result lookup | [KV](kv/README.en.md) |
| Automatic elections, failure/restart, minority read/write rejection | KV tests; `go run ./examples/policies` |
| Quorum, Count, All, Fixed N/all confirmations, separate destinations, cancellation and Wait | `policies`, using real three-replica TCP groups |
| Direct/Cascading link planners, Priority receipts, Received/Durable/Applied helpers | `policies`, as standalone helpers rather than runtime protocol changes |
| Segmented/indexed WAL, bounded caches/retention, replay budgets, Maintain checkpoints and full group restart | `go run ./examples/segmented`, verifying value 32 after restart |
| StreamMachine, streamed checkpoints, offline replica catchup after compaction | `go run ./examples/recovery` |
| Follower log sources and primary fallback | KV `-replica-sources=true`; `replication/election_test.go` verifies FetchEntries behavior |
| Archive export, byte/rate budgets, checksum/size validation, offline state-machine restore and preserved deduplication | `recovery`, verifying value 17 |
| Global topology observation, revision CAS, persistence and TCP snapshots | [Independent manager](manager/README.en.md) connected to KV processes |
| Topology refresh after elections, manager failure/restart, single-owner locking | `go test -race ./examples/manager` |
| TLS/mTLS, certificate checks, unauthorized-client rejection, structured logging | KV commands and KV/manager integration tests |
| Manual/planned/automatic fencing, commit evidence, priorities, durable epochs | `go run ./examples/controllers` against a persistent application adapter |
| ManagedFailover, SwitchTicket, maintenance release, Resume after lost replies | `controllers`, reopening topology after a durable role change |
| Rejoin isolation, synchronization, proof verification and activation | `controllers`, verifying the former primary's data as a follower |
| Whole-group placement, copying, write barriers, configuration, publication and Resume | `controllers`, including a lost configuration reply |
| Bounded weighted balancing preserving replica count and ACK policy | `controllers` actually executes PlanBalance results |
| Immutable StaticTopology, stale CAS rejection and process-local ownership | `controllers` |

Start three KV processes using the KV guide, then start the manager in another terminal:

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
go run ./examples/manager -peers "$PEERS" -groups a,b,c -dir /tmp/rivulet/manager
```

From another terminal:

```sh
go run ./examples/manager -action snapshot
go run ./examples/manager -action transfer -group a -target n2
go run ./examples/manager -action snapshot
```

Transfer uses the node's TransferLeadership protocol. The observation loop publishes its result on a subsequent refresh; a snapshot immediately after transfer may still contain the preceding view.

The `controllers` services are application adapters with persistent state/data and a write path that enforces fencing. Their backend copies actual example data into new members. They demonstrate Target, Fencer, RejoinBackend and PlacementBackend; they are not replication.Node instances or an alternative voting implementation.

Public `replication.New` always starts fixed-membership elections. Raw roles, recovery tickets, archive installation and placement controllers cannot bypass that protocol. Online voting-member addition/removal is not implemented. `policies` demonstrates rejection of non-durable ACKs, degradation and raw recovery arguments; `recovery` checks that a running node rejects raw archive installation. Successful legacy/storage-only recovery paths remain covered by storage-layer tests in `replication/*_test.go`; demos do not expose test-only constructors or advertise those paths as online scaling.
