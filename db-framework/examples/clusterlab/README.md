# 带注释的集群调试 Demo

[中文](README.md) | [English](README.en.md)

在一个 Go 进程内启动四个独立 Runtime，每个节点有自己的存储、RPC 和 MySQL 监听；节点之间使用真实 TCP。一个调试器即可跟入完整调用链。`main.go` 的启动、事务、迁移、均衡和恢复阶段均有中文注释。

## 直接运行

在仓库根目录执行：

```sh
export GOWORK="$PWD/db-framework/workspace/go.work"
go run ./db-framework/examples/clusterlab -scenario all
```

默认执行完后关闭所有节点并删除临时目录。以下参数可组合：

```sh
go run ./db-framework/examples/clusterlab -scenario all -step -keep
# 只读事务链路
go run ./db-framework/examples/clusterlab -scenario transaction
# 事务 + 增副本/迁移/减副本/均衡
go run ./db-framework/examples/clusterlab -scenario placement
# 事务 + 备份/恢复/重启
go run ./db-framework/examples/clusterlab -scenario backup
```

`-step` 在每个阶段等待回车，可先设置断点。`-keep` 保留生成的配置、数据、拓扑和归档，但结束后服务仍关闭。`-dir /绝对路径/空目录` 使用指定目录且保留文件；已有数据不会被覆盖。生成的配置包含本地演示口令，请勿用于外部部署。暂停期间的 RPC、复制和 MySQL 请求预算为 30 分钟。

## VS Code / Delve

用 VS Code 打开仓库根目录，安装 Go 扩展及 Delve，选择 `.vscode/launch.json` 中的“集群完整流程（中文注释）”后按 F5。调试器会自动设置模块工作区和工作目录；无需启动多个调试会话。

也可从 `db-framework` 目录执行：

```sh
GOWORK="$PWD/workspace/go.work" dlv debug ./examples/clusterlab -- -scenario all -keep
```

建议先在下表函数设置断点。状态机命令较多，使用条件断点可减少维护/GC 请求的干扰。

| 观察内容 | 文件 / 函数 | 建议关注 |
| --- | --- | --- |
| 配置选择模块 | `profile/runtime.go` → `Runtime.Start`，`profile/cluster.go` → `clusterOptions` | Config、OpenEngine、Topology、Transport |
| MySQL 与会话 | `frontend/mysql/server.go`，`session/kv/session.go` → `Session.Execute` | SQL、参数、暂存写集、COMMIT |
| 跨分片决定 | `internal/txcoord/coordinator.go` → `Coordinator.Execute` | Request.Branches、Preparing/Committed、journal |
| 状态机与持久存储 | `internal/execution/stored.go` → `Stored.ApplyAt` | 条件 `c.Op == "prepare"` 或 `c.Op == "decide"` |
| 主从确认 | `../db-cluster/replication/node.go` → `Node.ExecuteAtEpoch` | epoch、LSN、ACK 条件、提交位置 |
| 热挂载副本 | `placement_replica.go` → `Framework.AttachLearner` | recovering、独立日志和引擎 |
| 搬迁状态机 | `../db-cluster/placement.go` → `PlacementController.Resume` | op.Stage、RequiredCommit、拓扑 Revision |
| 最终追赶与发布 | `placement_backend.go` → `Freeze` / `Configure` / `Publish` | 写屏障、摘要、角色、epoch |
| 均衡规划 | `../db-cluster/balance.go` → `PlanBalance` | 节点权重、候选评分、有限计划 |
| 备份屏障 | `backup.go` → `Framework.ExportBackup` | BarrierID、Manifest、seal |
| 安装归档 | `../db-cluster/replication/archive.go` → `Node.RestoreArchive` | Checkpoint、Origin、RestoredArchive |

```mermaid
flowchart TD
  A[MySQL 驱动] --> B[协议 / SQL 编译 / 会话]
  B --> C[日志分片的协调者]
  C --> D[各分片 PREPARE]
  D --> E[决定日志 / COMMIT]
  D --> F[复制 / ACK / 引擎]
  G[PlacementController] --> H[复制 learner]
  H --> I[持久写屏障 / 冻结 / 最终追赶]
  I --> J[新 epoch / 角色配置]
  J --> K[发布收据 / 解除屏障]
  L[备份] --> M[同一事务域的持久写屏障]
  M --> N[逐片原始归档 / 校验 / 原子文件发布]
  N --> O[新集群 / 新 epoch / 恢复收据]
```

## 每个阶段应该看到什么

1. 三个固定分片 a/b/c 交错部署，n4 只提供网关和管理服务。
2. 通过 n2 的 MySQL 连接提交一笔真正跨三个分片的事务，另验证 ROLLBACK。
3. 增加 n4 为 a 的副本，归档复制期间原成员仍服务写入。
4. a 的主节点从 n1 搬到 n4，成员变更时短暂阻止整个事务域的新写入。
5. 移除 a 在 n1 上的副本，分片 ID 和键路由不变。
6. 给 n1 两倍容量权重，均衡器生成并执行实际迁移。
7. 导出完整备份，启动另一组独立四节点，验证旧值；写入新值后重启恢复集群的 a 主节点，验证恢复配置不会重放旧备份。

## 故障流程与进程调试

以下测试是另外两个可直接打断点的入口：

```sh
# 在每个阶段效果完成但响应丢失后，重启全部节点并续作
go test ./db-framework/profile -run TestPlacementRestartsEveryPhaseAfterLostReply -v
# 实际二进制 + 节点代理：隔离、切主、重加入、代理强杀和接管
go test ./db-framework/profile -run TestRealAgentProcessSwitchRejoinAndSupervisorCrash -v
```

VS Code 也提供这两个测试调试配置，并通过 DBPLAN_TEST_TIMEOUT 放宽父进程的测试/请求预算。进程测试会构建私有临时二进制并启动自己管理的子进程；跟进子进程请直接调试 `cmd/dbplan` 或附加到打印/代理状态中的 PID。

单进程 Demo 便于阅读调用链，跨进程测试验证进程死亡语义。多机控制后端、节点代理配置、CLI 以及功能范围见[集群模块实现说明](../../docs/13-cluster-completion.md)。
