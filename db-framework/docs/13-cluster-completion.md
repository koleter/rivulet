# 配置化集群、调度和运维

本轮在现有非 Raft 主从内核上贯通配置化多节点、可续作成员变更、整分片搬迁、自动均衡、共享管理存储、进程代理、流式重加入、备份恢复及运行观测。内核仍由接口和 Options 组装；JSON 属于可选 `profile` 层。

## 最快阅读入口

运行[带中文注释的 clusterlab](../examples/clusterlab/README.md)，或选择仓库根目录 `.vscode/launch.json` 的完整流程。一个调试器可跟入 MySQL、会话、跨分片决定、复制、引擎及管理状态机。

```sh
# 仓库根目录
export GOWORK="$PWD/db-framework/workspace/go.work"
go run ./db-framework/examples/clusterlab -scenario all -step -keep
sh db-framework/workspace/check.sh
```

Demo 使用四个独立 Runtime 和真实 TCP；`profile/platform_process_test.go` 另使用真实二进制和代理，验证进程隔离、切主、重加入及代理死亡后的接管。

## 配置与启动

没有 `cluster` 时，原单节点 Profile 行为保留。配置 `cluster` 后，每个进程只打开自己的分片；任一 MySQL 网关都能路由到当前主节点。事务开启时支持同一原生域内跨分片事务，关闭时直接批次仍必须落到一个分片。

```json
{
  "version": 1,
  "profile": "mysql-kv",
  "storage": {"mode": "disk", "module": "bolt", "path": "/srv/dbplan/n1"},
  "transactions": {"enabled": true},
  "mysql": {"address": "127.0.0.1:3307", "user": "app", "password": "replace-me", "database": "app"},
  "cluster": {
    "node": "n1", "address": "127.0.0.1:7401",
    "nodes": [
      {"id": "n1", "endpoint": "http://127.0.0.1:7401"},
      {"id": "n2", "endpoint": "http://127.0.0.1:7402"},
      {"id": "n3", "endpoint": "http://127.0.0.1:7403"}
    ],
    "shards": [
      {"id": "a", "primary": "n1", "followers": ["n2"], "epoch": 1, "ack_count": 1},
      {"id": "b", "primary": "n2", "followers": ["n3"], "epoch": 1, "ack_count": 1},
      {"id": "c", "primary": "n3", "followers": ["n1"], "epoch": 1, "ack_count": 1}
    ],
    "journal_shard": "a",
    "topology_path": "/srv/dbplan/control/topology.state",
    "rpc": {"token": "replace-with-private-rpc-token"}
  }
}
```

n2/n3 使用同一节点/分片声明，分别修改 `node`、`address`、存储目录和 MySQL 端口。先执行一次 `init-cluster`，再启动节点；已有拓扑不会被初始化命令覆盖。启动后以权威拓扑中的主节点、成员、ACK 策略和 epoch 为准，原 JSON 声明不会覆盖已完成的迁移。

```sh
cd db-framework
go build -o /tmp/dbplan ./cmd/dbplan
/tmp/dbplan init-cluster -config /absolute/n1.json
/tmp/dbplan serve -config /absolute/n1.json
# 另两个终端启动 n2/n3
/tmp/dbplan status -config /absolute/n1.json
```

`topology_path` 及 `FileOwnership` 仅用于同一主机、本地文件系统。跨机器改用 `control_mysql`；`topology_url` 是只读元数据提供者，不能作为管理命令的写入后端。三者互斥；都省略时使用静态拓扑。

业务入口仍为 MySQL。节点间 HTTP 是内部复制/事务/管理协议，需共享至少 16 字节 bearer token；非回环监听和地址强制 TLS，使用 `rpc.certificate/key/ca` 配置证书。现有 MySQL 前端仍仅允许回环地址，远程业务入口需前端 TLS 模块或受控转发。`command_timeout_ms`、`rpc.request_timeout_ms` 和 `replication_timeout_ms` 可调整调试预算，0 使用默认值，最大 3600000ms。

各网关的持久快照 ID 带节点前缀。网关重启只清理自己的崩溃会话，业务就绪前完成恢复；不会关闭另一网关仍在使用的快照。

## 副本增减和整分片迁移

```sh
# n3 已注册、运行并提供管理接口；给 a 增加副本
/tmp/dbplan place -config /absolute/n1.json -id expand-a -group a -primary n1 -followers n2,n3
# 更换主节点并保留两个副本
/tmp/dbplan place -config /absolute/n1.json -id move-a -group a -primary n3 -followers n1,n2
# 移除 n1，仍要求一个从节点持久确认
/tmp/dbplan place -config /absolute/n1.json -id shrink-a -group a -primary n3 -followers n2
# 中断后只续作相同 ID
/tmp/dbplan resume-placement -config /absolute/n1.json -id shrink-a
/tmp/dbplan balance -config /absolute/n1.json -max-moves 2
/tmp/dbplan balance -config /absolute/n1.json -max-moves 1 -interval 30s
```

可用 `Control.RegisterNode` 将空闲节点加入元数据；节点启动配置也应声明该节点和固定分片域。没有自动发现或 gossip。管理计划支持显式 `-epoch` 前置条件；`-acks`、`-condition` 改变确认策略，降低原要求时必须显式 `-allow-weaken`。

| 阶段 | 持久效果及恢复规则 |
| --- | --- |
| copying | 保留源日志，热挂载 recovering learner，复制带校验归档；原成员继续写入 |
| freezing | 持久事务域写屏障、固定源提交边界、冻结目标、有界增量追赶并核对摘要 |
| cutover | CAS 保存新成员/epoch 及未发布意图；先撤旧主，再配置新主；业务/ACK 隔离 |
| published | CAS 保存发布收据，核验后逐个解除配置隔离 |
| done | 解除域写屏障和保留保护；操作收据保留用于幂等重试 |

每阶段效果都可用同一操作 ID 重试；不通过超时自动解除屏障。当前同一事务域串行执行一个 placement，冻结期间阻止整个域的新写入。已有快照可保留，但点读遇到所有权过渡可能暂时不可用。成员变更要求涉及的旧副本和目标均可达，离线故障成员先按 switch/rejoin 恢复。失败任务使用 resume；没有自动回滚/取消或静默换源。

均衡器为纯规划器，按副本和主分片分布及节点容量权重评分，生成有界、确定性计划；仅选健康候选，复用相同管理状态机。它不改变 ACK 数、持久性或副本数量。迁移单位为完整 shard，保持 shard ID 与键哈希不变；没有在线改变分片数量、范围拆分/合并或热点键拆分。

## 跨机器管理所有权

替换 `topology_path`：

```json
"control_mysql": {"dsn_env": "DBPLAN_CONTROL_DSN", "namespace": "my-cluster"}
```

DSN 从环境变量读取，不打印到日志；`New` / `check-config` 不连接外部服务。显式 `init-cluster` 创建 InnoDB 控制表并保存初始拓扑。`db-cluster/controlmysql` 仅依赖标准库，通过 `database/sql` 注入驱动；Profile 注入 MySQL 驱动。

管理者通过专用 SQL 连接的 GET_LOCK 串行执行完整操作，持久 generation、会话 ID 和拓扑 revision。CAS 在行锁事务内验证 generation；连接失效取消管理上下文。管理 RPC 和节点代理验证同一 token，过期管理者不能发布新拓扑或影响后继实例。工作线程仍可多进程部署，但每个域同时只有一个有效管理者。

此模式要求所有管理客户端访问同一个权威 MySQL 写入端，保持专用连接的会话粘性。外部控制数据库的 HA、主节点隔离和连接代理语义由其部署保证；GET_LOCK 不提供跨独立 MySQL 实例的共识。语义参考 MySQL 官方文档：[会话锁](https://dev.mysql.com/doc/refman/8.4/en/locking-functions.html)、[InnoDB 锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)。

## 实际进程代理与故障切换

每台机器运行一个 `dbplan agent`。代理仅允许启动配置声明的节点，命令通过 argv 执行；请求不能指定任意命令、路径或 PID。

```json
{
  "address": "127.0.0.1:7501",
  "directory": "/srv/dbplan/agent",
  "token": "replace-with-private-agent-token",
  "targets": {"n1": "/srv/dbplan/config/n1.json"}
}
```

`directory`、目标配置路径必须绝对化。多机代理额外配置 TLS `certificate/key`，以及与节点相同的 `control_mysql`。节点的 `cluster.agents` 声明管理地址，例如：

```json
"agents": {
  "n1": {"url": "http://127.0.0.1:7501", "token": "replace-with-private-agent-token"}
}
```

配置 n2/n3 所在代理后运行：

```sh
/tmp/dbplan agent -config /srv/dbplan/agent.json
# 各节点均经声明的代理启动
/tmp/dbplan start-node -config /absolute/n1.json -node n1
/tmp/dbplan start-node -config /absolute/n1.json -node n2
/tmp/dbplan start-node -config /absolute/n1.json -node n3
/tmp/dbplan switch -config /absolute/n1.json -group a -epoch 1
/tmp/dbplan resume-switch -config /absolute/n1.json -group a
/tmp/dbplan rejoin -config /absolute/n1.json -id rejoin-a-n1 -group a -node n1
```

代理持久保存随机实例身份和管理 generation；停止请求绑定观察到的实例，过期停止请求不能杀死后继实例。fencing 使用代理自己持有的进程句柄执行 Kill 并 Wait；不凭重启前记录的 PID 杀进程。受管节点持有实例文件锁，读取继承的生命管道；代理死亡后 EOF 使节点关闭退出。新代理取得旧节点的生命周期锁后才能接管，无法证明退出时拒绝操作。

`platform.Client` 实现 `cluster.Fencer` 和 Start hook，`profile.Control.Manager` 将其与切换/重加入/placement 接好。进程必须由该代理独占管理；直接启动的其他副本不在其证明范围内。代理不可达时拒绝晋升；断电、整机隔离和失联机器的 STONITH 需替换 `Fencer` 适配器。默认提交证据使用全部可能确认的存活从节点；证据不足时拒绝切主，保留既有 ACK 要求。

## 流式恢复和资源预算

`replication.RecoveryArchiver` 通过原始流传输状态，带组/源/epoch、提交摘要、长度及 SHA-256。非空旧目标必须证明精确已提交前缀；不默默清空分歧数据。目标安装后保持 recovering，只有持久激活票据核验通过才参加普通业务和 ACK。

`TransferOptions` 提供 `BytesPerSecond`、`MaxBytes`、`Concurrency`。框架 backend 限制并发槽，HTTP 流使用调用上下文控制整体时间；内存模式在 RAM 暂存，落盘模式使用临时文件。校验及模型恢复成功后才原子安装；取消/损坏/超预算不会发布半张快照。并发槽是 backend 实例范围，速率是单条传输范围；没有全局跨管理实例带宽调度。源快照序列化和目标最终安装仍可能短暂持有本地复制锁。

## 备份与恢复

```sh
/tmp/dbplan backup -config /absolute/n1.json -out /backups/cluster.tar -bytes-per-second 10485760 -max-bytes 1073741824
```

备份先完成既有原生事务决定并建立持久域写屏障，随后逐片导出当前主节点归档，保存 manifest、逐片校验和全局 seal。客户端边接收边验证，私有临时文件 fsync 后以不覆盖旧文件的原子操作发布。读取不可信/损坏/截断归档时先完整验证再开放恢复入口。备份包含模型状态、事务记录/幂等信息及备份时存在的快照 ID。

恢复在**独立新集群/新目录**进行，配置相同模型/数据库/分片域和：

```json
"restore": {"path": "/backups/cluster.tar", "max_bytes": 1073741824}
```

每个节点均能读取该文件。先以新的 `topology_path` 或新的控制 MySQL namespace 执行 `init-cluster`，初始化 epoch 严格大于各备份源；再启动节点。成员放置可重新配置，存储后端可选择 memory/bolt/pebble。运行时逐副本拒绝覆盖不同备份或已有提交数据；落盘模式的持久恢复收据令同一配置的重启成为幂等操作，不回滚恢复后的写入。内存模式的收据和后续写入随进程退出丢失，再次启动会重新从备份初始化。恢复完成只清理 manifest 中的旧会话 pin 和匹配的备份屏障。

备份阻止域内写入，没有增量/PITR、加密或远端对象存储发布。备份进程或日志主节点在解除屏障前死亡时，屏障会保留；确认该备份操作已经终止并丢弃不完整产物后，可在授权管理终端使用 `end-maintenance -id backup:<原ID>` 解除。`/ready` 返回该屏障 ID。不要在有效 placement 中手动解除其屏障，应使用 resume。

## 观测与验收

受相同 RPC 认证保护的接口：

| 路径 | 语义 |
| --- | --- |
| GET /health | 本地 Runtime 和存储控制接口健康；recovering 可健康但不就绪 |
| GET /ready | 初始化完成、权威主节点/epoch、满足配置的 ACK 成员、没有域维护屏障；故障返回 503 |
| GET /status | 本地状态与资源快照，包含 quarantined/configuration/retention 证据 |
| GET /metrics | Prometheus 文本：初始化、存储健康、epoch、commit/applied/durable/checkpoint、日志保留/缓存/重放字节、恢复及配置隔离状态 |

`Runtime.Ready()` 是启动恢复标志；负载均衡探针应请求 `/ready` 检查当前可用性。metrics 只采本地状态，不触发远程操作。没有内置告警管理器或监控后端。

验证入口：

- `TestConfiguredMySQLClusterRoutesRemoteWritesAndCrossShardTransactions`：三节点 MySQL、事务开关、远程路由及网关快照隔离。
- `TestConfiguredClusterExpandsMovesRemovesAndRestartsWithoutChangingKeyRoute`：扩容、主分片迁移、缩容和新主重启。
- `TestNewlyRegisteredNodePlacementSurvivesOldConfigRestart`：新节点登记后迁移，原节点沿用旧配置重启。
- `TestPlacementRestartsEveryPhaseAfterLostReply`：六个效果边界后全部节点重启，原 ID 续作。
- `TestRealAgentProcessSwitchRejoinAndSupervisorCrash`：实际进程隔离/切主/重加入、代理强杀和接管，拒绝旧实例停止请求。
- `TestClusterBackupRestoresNewDomainAndNeverRewindsRestart`：完整备份校验、损坏/截断拒绝、新集群恢复及后续写入保留。
- `TestRecoveryArchivesStreamBeyondLegacyLimitAndPreserveQuarantine` / `TestArchiveBudgetsCorruptionAndRestoreEpoch`：40 MiB 原始流、预算、取消、恢复隔离和新 epoch。
- `TestMySQLControlPlaneSerializesManagersAndRejectsLostOwnership`（见 `controlmysql_test.go`）：原生临时 MySQL 上的管理互斥、连接丢失、后继 generation 和拒绝旧 CAS；无可用 mysqld 时明确 skip。

这些是当前实现与故障测试边界。任意故障模型、长期网络分区、介质损坏、混合版本升级、完整数据库模型、范围/谓词隔离及生产 SLA 仍需另外验收。

原生命令行另验证了 init-cluster/start-node、MySQL 客户端读写、place、backup、metrics、stop-node/switch/rejoin 及恢复后的数据读取。
