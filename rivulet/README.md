# Rivulet：集群维护与可选复制

[中文](README.md) | [English](README.en.md)

Rivulet（溪流）是一个独立 Go 模块，提供成员维护、受控切换和可选的主从复制。仅依赖标准库，不依赖数据库框架或存储库。所有选项通过 Options 或接口传入，不读取业务配置文件。

## Go 版本

最低支持 **Go 1.22**，`go.mod` 声明 `go 1.22.0`。HTTP 复制接口使用该版本新增的 `net/http` 通配路由和 `Request.PathValue`，因此现有实现不能直接声明更低版本。[Go 1.22 官方说明](https://go.dev/doc/go1.22#enhanced_routing_patterns)

该版本要求适用于独立的 Rivulet 模块；`db-framework` 和联合工作区仍使用各自的 Go 1.25 要求。`go.mod` 声明的是最低要求，使用更新的 Go 工具链也可以构建。

已使用 Go 1.22.12、Go 1.23.0、Go 1.25.11 验证 `go test -race ./...` 和 `go vet ./...`。

## 包与职责

| 导入路径 | 职责 |
| --- | --- |
| dbplan/rivulet | 成员注册、心跳、排空、离开、故障观察，角色、epoch、提交证据和受控切换 |
| dbplan/rivulet/replication | 可选一主多从复制、状态机、ACK 策略和快照恢复 |
| dbplan/rivulet/replication/httptransport | 可选复制 HTTP 传输 |

成员维护与复制共用一个模块、版本和发布周期，仍按不同 Go 包组织。只使用根包不会启动复制。复制 Node 直接满足 rivulet.Target，Role、Status、StateStore 与根包统一。

## 成员维护与切换

NewMembership 提供 Register、Heartbeat、Drain、Leave、Expire 和 List。Session/Generation 拒绝旧注册流量；排空状态不被心跳清除；超时只标记 Suspect，不自动授予新主权。

ManualFenced、Planned、AutomaticFenced 分别提供人工、计划内、自动受控切换。自动检测仍要求真正的旧主隔离、提交证据和唯一控制权。MemoryAuthority / DurableAuthority 均要求单活；持久 epoch 不是多活仲裁协议。Target 可以是复制 Node 或业务自己的服务。

成员注册表和 authority 由单一所有者维护。Fencer 必须实际阻止旧业务写入，仅修改路由或心跳状态不够。

## 可选复制与共享存储

复制子包接收业务字节和 StateMachine，不解释数据库命令。提供直接/级联拓扑、Count/All/Priority 确认、Received/Durable/Applied 条件，以及等待、返回未知和显式降级。新增 LogStore 的内存/文件实现，逐条追加日志，按接收端位置增量补齐。

MemoryStore / FileStore 在根包实现，复制子包保留便捷别名。每个组件需要独立 Store 实例、槽位和 Path，避免相互覆盖。文件实现使用校验和、fsync、原子 rename 与目录 fsync，不负责跨进程锁。

Checkpoint 在所有配置副本确认应用后保存完整恢复状态并回收提交日志；离线副本阻止回收。空副本可通过快照引导，非空副本的提交前缀无法证明时拒绝覆盖。

复制详情见 [replication/README.md](replication/README.md)。当前保留非 Raft 主从实现；本次合并不引入 Raft。

## 拓扑元数据与重新加入

TopologyProvider / TopologyStore 提供不可变快照与 revision CAS。StaticTopology 来自 Go 结构体；StoredTopology 复用 MemoryStore/FileStore 保存节点地址、复制组主从、epoch、SwitchIntent 与 RejoinOperation。topologyhttp 提供只读 HTTP 服务和客户端，管理写入保留在单活所有者，不是共识协议。

ManagedFailover 在改变幸存副本角色前原子预留 epoch 和切换意图，支持角色已持久但回复丢失后的 Resume。RejoinController 通过通用 RejoinBackend 依次执行真实隔离、恢复启动、同步和授权激活；阶段可持久恢复，不要求依赖数据库框架。

重新加入只针对已有组内的待恢复成员，不改变成员集合或自动降低 ACK。元数据文件是运行状态，不是业务配置文件；文件管理存储不能由多个活动写入进程共享。[框架集成与验收](../db-framework/docs/08-topology-and-rejoin.md) 展示默认后端及多进程恢复。

ManagedFailover 也支持 Maintenance 控制目标：SwitchTicket 绑定同一次切换，Status 区分业务可用与 ControlReady；发布 LastSwitch 后通过可选 SwitchRecoveryTarget 释放维护状态，发布后回复丢失可重复续作。ManagementOwnership 将完整管理操作串行化；NewMemoryOwnership 用于单进程，FileOwnership 用于 macOS/Linux/BSD 本机本地文件系统。所有写入者须使用同一锁路径；强杀释放 OS 锁，多机独占仍由业务注入。底层 StoredTopology 的 CAS 本身不提供跨进程锁。[管理程序示例](../db-framework/examples/manager/README.md) 使用这些接口。

## 独立运行

在本模块目录执行：

```sh
GOWORK=off go test -race ./...
GOWORK=off go vet ./...
GOWORK=off go run ./examples/workers
GOWORK=off go run ./examples/counter
```

workers 演示成员维护，counter 演示真实 TCP 一主两从。另有[多进程 KV 示例](examples/kv/README.md)，每个进程承载多个主从交错的分片。集成测试直接使用根包控制器提升复制 Node 后继续写入，无需数据库框架。

其他项目只需 require dbplan/rivulet v0.0.0，以 replace dbplan/rivulet => /path/to/rivulet 引入本地模块；不再单独依赖 dbplan/replication。当前尚未发布远程模块。

## 迁移与范围

模块原名为 `db-cluster`，现统一命名为 **Rivulet**：目录为 `rivulet/`，根包为 `rivulet`，导入路径由 `dbplan/cluster` 改为 `dbplan/rivulet`，子包路径保留相同层级。更新业务导入及 go.mod 的 require/replace 即可；配置字段、日志和快照格式保持不变。

旧 dbplan/replication 导入迁至 dbplan/rivulet/replication，HTTP 导入增加相同前缀。原 db-replication 目录及 go.mod 已删除。新增 LogStore 路径使用 v3 检查点，旧 v2 可导入，旧 Store 路径保留；v1 仍需显式迁移。旧二进制不能读取 v3，当前不保证混合版本滚动升级。

当前提供增量日志、保守检查点回收及故障恢复。新增 OpenSegmentedLog、IndexedLogStore、节点有限缓存、恢复预算、日志保留上限和 Maintain 阈值回收；旧 OpenFileLog/内存日志仍保留全量后缀参考路径。新增可选 StreamMachine/StreamLogStore/CheckpointPeer 协议，分段日志支持原始流式检查点，框架提供 HTTP 空副本引导。现支持有校验的恢复归档流及单传输限速；自动多写者控制面和生产 SLA 尚未提供。详见[资源控制](../db-framework/docs/10-log-resource-control.md)。

集群拓扑由配置或本地状态保存，不依赖外部数据库；`PlacementController` / `PlanBalance` 提供可恢复整组成员变更和有界均衡，数据复制通过 backend 接口适配。独立库仍仅依赖标准库。详见[集群实现与边界](../db-framework/docs/13-cluster-completion.md)。
