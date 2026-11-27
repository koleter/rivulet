# dbplan database framework

[中文](README.md) | [English](README.en.md)

The architecture consists of **two independent libraries and one database framework**. Cluster maintenance and primary/replica replication share db-cluster, organized as separate Go packages within one module.

The main direction is a **unified multi-model distributed database kernel**. Models, queries, and protocols share transactions, shards, replication, and recovery. Database projects are composable application assemblies. Heterogeneous transactions remain a low-priority optional bridge to outside resources and are disabled by default. See the [architecture decision and implementation boundaries](docs/09-unified-multimodel-kernel.md) (Chinese).

Start with the [architecture and migration overview](docs/00-architecture.md) (Chinese).

A configurable [mysql-kv profile](examples/mysql-kv/README.en.md) now independently selects memory/disk storage and transactions, exposing a bounded point-key SQL subset through MySQL. Run `go run ./cmd/dbplan serve -config examples/mysql-kv/memory-txn.json`. The profile layer resolves registered factories and validates capability dependencies; the kernel still accepts Go Options. See the [implementation boundaries](docs/12-configurable-mysql-kv.md) (Chinese).

Configurable clusters now include resumable membership changes, whole-shard relocation, bounded balancing, shared MySQL management ownership, process agents, streamed recovery, verified backup/restore and diagnostics. Start with the [annotated debugging demo](examples/clusterlab/README.en.md): `go run ./examples/clusterlab -scenario all`. See [cluster operations and boundaries](docs/13-cluster-completion.md) (Chinese).

## Three modules

| Module | Responsibility |
| --- | --- |
| [db-storage](../db-storage/README.en.md) | Memory/bbolt/Pebble, atomic batches, and local MVCC |
| [db-cluster](../db-cluster/README.en.md) | Membership maintenance, controlled failover, epochs, and optional primary/replica replication with HTTP transport |
| db-framework | Database APIs, models, policies, and transaction extensions; internal execution, adaptation, coordination, and RPC; assembly through Options and project generation |

The two libraries depend on neither each other nor the framework. The kernel accepts Options and interfaces; the optional profile layer translates JSON into registered factories and Options. The framework currently does not use Raft.

## Model catalog and native transactions

Inject model.NewCatalog(CatalogOptions) into Options.Model / ClientOptions.Model. Each model.Write.Model selects a registration; an empty selector uses the default. Catalog isolates physical keyspaces, applies the same scope before routing, and merges branches targeting the same shard into one native transaction using the existing coordinator and decision journal. Cross-model transactions do not require Heterogeneous.

Get reads the default model. GetModel performs named point reads for plugins implementing model.Keyer. Specialized queries require model-specific planners. Existing kv.Model keeps its key format. Explicit Catalog mode uses a new keyspace, so existing data requires migration.

Run go run ./examples/modelcatalog for the [catalog example](examples/modelcatalog/README.en.md). Two KV bindings demonstrate isolation and joint commit; document/graph models and arbitrary multi-engine transactions are not implemented by this example. A persistent system catalog and dynamic registration remain future work. OpenSnapshot/ReadView now provide consistent point reads across native shards.

## Running and generating projects

Go 1.25 or later is required. Run from this directory:

```sh
go run ./cmd/dbplan demo
sh workspace/check.sh
go run ./cmd/dbplan scaffold -profile kv -out /tmp/example-kv-db -root ..
```

The demo starts three real TCP nodes hosting three interleaved shards, each with one primary and two replicas. It uses bbolt to complete a cross-shard transaction. graph/edge is an example KV key, not an implemented graph database model. See [demo.go](demo.go) for application assembly and [options.go](options.go) for public options.

Replication defaults to storing individual log/metadata records through OpenEngine, reusing atomic Memory/bbolt/Pebble batches. NodeOptions.OpenLog injects a separate log backend. Replica.Checkpoint explicitly performs conservative collection; ShardOptions.BatchEntries/BatchBytes bound incremental batches.

Generated projects use application-owned Options and include both README.md (Chinese) and README.en.md (English). KV currently has a concrete model; the other database templates explicitly return unsupported. The modules have not been published remotely; local replace directives connect the three directories.

## Topology and returning replicas

Inject static or persistent providers through Options.Topology / ClientOptions.Topology. Metadata records node addresses, group roles, epochs, and recovery stages. Startup and requests consult authoritative metadata and check the assigned primary/epoch. StateStore persists runtime data; no application configuration files are added.

cluster.ManagedFailover saves switch intent. cluster.RejoinController and framework.RejoinBackend perform fencing, recovery startup, committed-prefix validation, synchronization, and activation. A recovering replica rejects reads/writes and ordinary replication acknowledgments. Original ACK requirements remain in force. Durable stages and activation evidence support resuming after management or returning-node process kills.

See [topology and rejoin](docs/08-topology-and-rejoin.md) (Chinese) for initialization and API examples. Management operations hold exclusive ownership per domain, using local locks or the optional shared MySQL backend. Durable placement stages support replica changes and whole-shard relocation.

Options.Startup selects StrictStartup (default) or MaintenanceStartup. Maintenance startup exposes control operations for interrupted switches, checks durable roles/epochs, and enables business traffic and ACKs only after the LastSwitch publication receipt is saved. Former primaries remain quarantined. Public ManagerOptions assembles management workflows with ManagementOwnership serializing mutations. The [standalone manager](examples/manager/README.en.md) provides init/serve/status/switch/resume/rejoin; flags only assemble Go Options.

## Runtime modes

| Entry point | Purpose |
| --- | --- |
| New(Options), with empty LocalNodeID | Embed all declared nodes |
| NewServer(ServerOptions{NodeID, Options}) | One process opens only its own listener and replicas |
| NewClient(ClientOptions) | Independent model planning, routing, remote transactions, and recovery |

NodeOptions.Endpoint declares remote addresses. Supply OpenEngine/OpenLog only for the local node. ClientOptions uses Endpoint/ShardRoute and opens no local storage. Application entry points share the Database contract; the Transport interface supports alternative RPC implementations.

Execute/Recover run on the current journal primary. All clients share its RecoveryGate. Recovery waits for active transactions, and every operation binds to the journal epoch so an old coordinator cannot follow a new primary and change decisions. Unknown replies are not automatically retried; query or retry the original ID.

The [framework multiprocess KV example](examples/clusterkv/README.en.md) runs three independent services and a client. Inject Client/Middleware through HTTPOptions and TLS listeners through NodeOptions.Listener. Administration RPC is disabled by default; controlled failover still requires actual fencing and commit evidence.

## Public boundaries

- dbplan/framework: Options, Server, Client, Database, ModelDatabase, Transport, reads/writes, recovery, RemoteTarget, and Replica.
- framework/api: database requests, results, branches, errors, and execution contracts.
- framework/model and model/kv: model extensions, static Catalog, point-read Keyer, and the KV reference implementation.
- framework/policy/routing and policy/placement: routing and placement policies.
- framework/transaction: protocol, participant, resource, and coordinator interfaces and RecoveryGate, plus Saga and Outbox/Inbox.
- framework/scaffold: project generation.

Database state machines, replication adaptation, the built-in coordinator, and RPC implementations live under internal. Server/client/transport contracts are public. Import dbplan/cluster for cluster capabilities and dbplan/cluster/replication for optional replication. They share Role/Status/StateStore; replication nodes can be passed directly to the cluster controller.

Heterogeneous transactions are enabled through options. External resources are called when the feature is used, without remote capability preflight at startup.

## Migration and scope

Replace old dbplan/replication imports with dbplan/cluster/replication. Replication no longer has its own go.mod. Wire/snapshot images remain v3. The default engine namespace is v4, migrates v3 records in bounded pages, and still imports legacy v2 images once. Old engine readers are explicitly rejected after upgrade. Older v1 data still requires explicit migration. Old binaries cannot read the upgraded engine format; mixed-version rolling upgrades are not guaranteed.

Incremental logging, position-based replication, and conservative checkpoint collection are implemented. The registry and authority still require single active owners. The standalone storage MVCC reference API remains compatible. The default framework execution layer now stores records and versions incrementally, supports coordinated consistent snapshots, point-read certified writes, safe version GC, and streaming checkpoints/bootstrap. Indexed engine logs, a segmented WAL, bounded entry caches, recovery budgets, retention limits, and threshold-based safe checkpoints are implemented. Streamed fenced-rejoin, backup/restore, process supervision and metrics are available; predicate/range isolation, complete database protocols and a production SLA remain outside the implemented scope. See [stored MVCC and snapshots](docs/11-stored-mvcc-and-snapshots.md) and run `go run ./examples/snapshot`. See [log resource control](docs/10-log-resource-control.md).

Tests run cross-shard transactions across three independent framework processes, kill coordinators or participants after PREPARE/a durable commit decision, and recover. They also cover remote controlled failover after actual process fencing, recovery exclusion during active execution, lost replies, and TLS. Persistent topology, authoritative epoch checks, and returning-replica recovery are now implemented. Complete database protocols, an active-active management control plane remain future work. See [multiprocess runtime and ownership](docs/07-multiprocess-runtime.md) and [incremental logging and recovery](docs/06-incremental-log-and-recovery.md) (Chinese).

## Documentation

The following design documents are currently in Chinese:

- [Architecture and migration](docs/00-architecture.md)
- [Survey of official database designs](docs/01-database-survey.md)
- [Policies and open-source reuse](docs/02-modules-and-architecture.md)
- [Cross-shard and heterogeneous transactions](docs/03-cross-database-transactions.md)
- [Running and extending the framework](docs/04-extension-guide.md)
- [Implementation status and roadmap](docs/05-roadmap.md)
- [Incremental logging and recovery](docs/06-incremental-log-and-recovery.md)
- [Multiprocess runtime and coordinator ownership](docs/07-multiprocess-runtime.md)
- [Topology metadata and returning replicas](docs/08-topology-and-rejoin.md)
- [Unified multi-model kernel and implementation boundaries](docs/09-unified-multimodel-kernel.md)
