# Annotated cluster debugging demo

[中文](README.md) | [English](README.en.md)

Four independent runtimes use separate storage, RPC and MySQL listeners in one Go process. Communication uses real TCP. Chinese comments explain each phase, so one debugger can follow the complete path.

From the repository root:

```sh
export GOWORK="$PWD/db-framework/workspace/go.work"
go run ./db-framework/examples/clusterlab -scenario all -step -keep
```

Scenarios: `transaction`, `placement`, `backup`, `all`. `-step` pauses between phases; `-keep` preserves generated configs/data/backup after services stop. `-dir` requires an empty directory and preserves it. Request budgets are extended to 30 minutes for debugging.

Open the repository root in VS Code, install the Go extension and Delve, and select the full cluster configuration in `.vscode/launch.json`. Alternatively, from `db-framework`:

```sh
GOWORK="$PWD/workspace/go.work" dlv debug ./examples/clusterlab -- -scenario all -keep
```

Useful breakpoints:

| Path | Function / state |
| --- | --- |
| `profile/runtime.go` | Runtime.Start: config/factories |
| `session/kv/session.go` | Session.Execute: SQL and staged writes |
| `internal/txcoord/coordinator.go` | Coordinator.Execute: branches and durable decisions |
| `internal/execution/stored.go` | Stored.ApplyAt, condition `c.Op == "prepare"` |
| `../db-cluster/replication/node.go` | Node.ExecuteAtEpoch: epoch, LSN and ACKs |
| `../db-cluster/placement.go` | PlacementController.Resume: copying/freezing/cutover/published/done |
| `placement_backend.go` | Freeze/Configure/Publish: final prefix and publication |
| `../db-cluster/balance.go` | PlanBalance: weights and bounded plans |
| `backup.go` | ExportBackup: barrier, manifest and seal |
| `../db-cluster/replication/archive.go` | RestoreArchive: new epoch and durable restore receipt |

The complete scenario commits and rolls back transactions spanning three shards, adds a learner, moves a primary, removes a replica, executes a weighted balance plan, backs up to a verified artifact, restores into a second cluster, writes new data and restarts the restored primary without rewinding it.

Fault debugging entries, also available in the VS Code launch configurations:

```sh
go test ./db-framework/profile -run TestPlacementRestartsEveryPhaseAfterLostReply -v
go test ./db-framework/profile -run TestRealAgentProcessSwitchRejoinAndSupervisorCrash -v
```

The first restarts every runtime after a lost response at each placement phase. The second builds a private executable and exercises real process fencing, failover, rejoin, supervisor death and takeover. Attach separately to child processes when needed.

See the [cluster operations and boundaries](../../docs/13-cluster-completion.md) (Chinese) for topology files, agents, CLI, monitoring and backup recovery. The demo requires no external database. This is whole-shard relocation; changing the hash shard count or full MySQL compatibility is outside the implemented scope.
