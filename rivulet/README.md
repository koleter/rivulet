# Rivulet：集群维护与可选复制

[中文](README.md) | [English](README.en.md)

Rivulet是一个独立 Go 模块，提供成员维护、自动故障选主、受控主权转移和主从复制。仅依赖标准库，不依赖数据库框架或存储库。所有选项通过 Options 或接口传入，不读取业务配置文件。

## Go 版本

最低支持 **Go 1.22**，`go.mod` 声明 `go 1.22.0`。复制和拓扑查询使用原生 TCP 协议，TLS 由 Go 标准库提供。

`go.mod` 声明的是最低要求，使用更新的 Go 工具链也可以构建。

已使用 Go 1.22.12、Go 1.23.0、Go 1.25.11 验证 `go test -race ./...` 和 `go vet ./...`。

## 安装

```sh
go get github.com/koleter/rivulet@latest
```

仓库中的示例可以直接运行；库本身没有第三方模块依赖。

## 包与职责

| 导入路径 | 职责 |
| --- | --- |
| github.com/koleter/rivulet | 成员注册、心跳、排空、离开、故障观察，角色、epoch、提交证据和受控切换 |
| github.com/koleter/rivulet/replication | 可选一主多从复制、状态机、ACK 策略和快照恢复 |
| github.com/koleter/rivulet/replication/tcptransport | 可选复制 TCP 传输，支持 TLS/mTLS 与快照流 |
| github.com/koleter/rivulet/topologytcp | 只读拓扑 TCP 服务与客户端，支持 TLS/mTLS |

成员维护与复制共用一个模块、版本和发布周期，仍按不同 Go 包组织。只使用根包不会启动复制。复制 Node 使用统一的 Role、Status、StateStore；运行组的角色必须通过投票和主权转移协议变更。

## 成员维护与切换

NewMembership 提供 Register、Heartbeat、Drain、Leave、Expire 和 List。Session/Generation 拒绝旧注册流量；排空状态不被心跳清除；超时只标记 Suspect，不自动授予新主权。

ManualFenced、Planned、AutomaticFenced 分别提供人工、计划内、自动受控切换。自动检测仍要求真正的旧主隔离、提交证据和唯一控制权。MemoryAuthority / DurableAuthority 均要求单活；持久 epoch 不是多活仲裁协议。这些低层控制器可用于业务自定义 Target；复制 Node 的计划切换使用 TransferLeadership，不能直接赋予角色。

成员注册表和 authority 由单一所有者维护。Fencer 必须实际阻止旧业务写入，仅修改路由或心跳状态不够。

## 可选复制与共享存储

复制子包接收业务字节和 StateMachine，不解释数据库命令。运行组默认多数派持久化，可配置 Count/All/Fixed 额外确认和固定目的节点，支持从其他副本补日志。超时返回未知结果或按策略继续等待，不自动降低安全下限。LogStore 提供内存、文件和分段原语；投票成员使用持久化增量日志。

MemoryStore / FileStore 在根包实现，复制子包保留便捷别名。每个组件需要独立 Store 实例、槽位和 Path，避免相互覆盖。文件实现使用校验和、fsync、原子 rename 与目录 fsync，不负责跨进程锁。

Checkpoint 保存已提交恢复状态并回收日志，离线成员随后通过校验快照追赶；迟到的快照保留匹配的日志尾部，不覆盖已提交分歧。

复制详情见 [replication/README.md](replication/README.md)。New 默认启动组内故障检测和多数派竞选，没有启停模式配置；ElectionOptions 仅调整超时和排名。人工或外部控制器通过 Node/Client.TransferLeadership 指定切换目标和时机，与自动故障选主共用主权检查。Voters/Peers 配置固定投票成员；Options.Logger 提供结构化日志。

## 拓扑元数据与重新加入

TopologyProvider / TopologyStore 提供不可变快照与 revision CAS。StaticTopology 来自 Go 结构体；StoredTopology 复用 MemoryStore/FileStore 保存节点地址、复制组主从、epoch、SwitchIntent 与 RejoinOperation。topologytcp 提供只读 TCP 服务和客户端，管理写入保留在单活所有者，不是共识协议。

ManagedFailover 在改变幸存副本角色前原子预留 epoch 和切换意图，支持角色已持久但回复丢失后的 Resume。RejoinController 通过通用 RejoinBackend 依次执行真实隔离、恢复启动、同步和授权激活；阶段可持久恢复，不要求依赖数据库框架。

重新加入只针对已有组内的待恢复成员，不改变成员集合或自动降低 ACK。元数据文件是运行状态，不是业务配置文件；文件管理存储不能由多个活动写入进程共享。[拓扑实现](topology.go) 和 [恢复状态机](rejoin.go) 给出元数据与重新加入的完整流程。

ManagedFailover 也支持 Maintenance 控制目标：SwitchTicket 绑定同一次切换，Status 区分业务可用与 ControlReady；发布 LastSwitch 后通过可选 SwitchRecoveryTarget 释放维护状态，发布后回复丢失可重复续作。ManagementOwnership 将完整管理操作串行化；NewMemoryOwnership 用于单进程，FileOwnership 用于 macOS/Linux/BSD 本机本地文件系统。所有写入者须使用同一锁路径；强杀释放 OS 锁，多机独占仍由业务注入。底层 StoredTopology 的 CAS 本身不提供跨进程锁。管理接口见 [controller.go](controller.go) 与 [rejoin.go](rejoin.go)，多进程运行见[独立 KV 示例](examples/kv/README.md)。

## 独立运行

在本模块目录执行：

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

workers 演示成员维护，counter 演示真实 TCP 一主两从。另有[多进程 KV 示例](examples/kv/README.md)，每个进程承载多个主从交错的分片，集成测试验证自动故障接替、TCP/mTLS、重启恢复及幂等结果，无需数据库框架。

[Demo 功能覆盖表](examples/README.md) 列出各功能的可运行入口；`sh examples/check.sh` 一键执行全部示例场景与模块检查。[独立 manager 示例](examples/manager/README.md) 连接 KV 进程，采集、持久化并发布全局拓扑，跟踪自动选主及受控切换。controllers 使用业务适配器演示通用恢复和放置流程，不绕过运行复制组的投票协议。

其他项目可以通过上述 `go get` 命令引用模块；本地联调时可使用 `replace github.com/koleter/rivulet => /path/to/rivulet`。

## 迁移与范围

模块原名为 `db-cluster`，现统一命名为 **Rivulet**：目录为 `rivulet/`，根包为 `rivulet`，导入路径由 `dbplan/cluster` 改为 `github.com/koleter/rivulet`，子包路径保留相同层级。更新业务导入及 go.mod 的 require/replace 即可；配置字段、日志和快照格式保持不变。

旧 dbplan/replication 导入迁至 github.com/koleter/rivulet/replication。原 db-replication 目录及 go.mod 已删除。新增 LogStore 路径使用 v3 检查点，旧 v2 可导入，旧 Store 路径保留；v1 仍需显式迁移。旧二进制不能读取 v3，当前不保证混合版本滚动升级。

本次移除 `replication/httptransport` 和 `topologyhttp`，属于传输 API 与网络协议的不兼容变更。调用方改用 `replication/tcptransport` 和 `topologytcp`，将节点地址迁为 `tcp://host:port` 或 `tls://host:port`，并在退出时关闭客户端。原来的 HTTP 客户端和 Middleware 配置不再适用；拓扑服务改为 `topologytcp.Start`。已有拓扑元数据中的节点地址也需要由管理所有者更新。

## TCP 与加密通信

TCP 传输采用 `RVT1` 标识和长度帧，RPC 元数据、复制消息及拓扑均使用按字段顺序排列的二进制编码，字节载荷直接传输，无 JSON 字段名或 Base64 开销；检查点和恢复归档使用 64 KiB 原始数据块。客户端复用有界长连接，支持并发请求、排队超时、上下文取消和显式关闭。网络错误或结果不确定不会触发写请求自动重放；仅明确的 NotPrimary 回复允许 Execute 尝试下一个地址。

客户端与服务端独立控制请求和流传输超时，协议不传递超时预算。当前统一使用 `RVT1` 二进制格式；应用命令、结果和快照内容按原始字节传递，其内容格式由应用或复制核心决定。

本地开发可使用 `tcp://`。生产集群建议使用 `tls://` 并配置 `TLSConfig`、独立集群 CA 和 `RequireAndVerifyClientCert`，实现 mTLS。证书必须具有与连接地址匹配的 SAN；节点作为服务端和客户端时需要相应证书用途。TLS 最低版本为 1.2，拒绝关闭证书验证；配置 TLS 时拒绝明文地址。信任 CA 代表允许其签发的身份访问该服务，更细的成员授权由应用使用 `VerifyConnection` 等方式校验。

默认客户端普通 RPC 超时 3 秒、流传输 5 分钟、最多 4 条连接；服务端普通请求 30 秒、握手 3 秒、最多 256 条连接。单条二进制帧上限 32 MiB、单个原始流上限 1 GiB，可通过 Options 调整；大快照应使用流式接口。只读拓扑帧上限 8 MiB。[传输配置](replication/tcptransport/README.md)与 [KV 的 TLS 启动示例](examples/kv/README.md)提供具体用法。

当前提供增量日志、保守检查点回收及故障恢复。新增 OpenSegmentedLog、IndexedLogStore、节点有限缓存、恢复预算、日志保留上限和 Maintain 阈值回收；旧 OpenFileLog/内存日志仍保留全量后缀参考路径。新增可选 StreamMachine/StreamLogStore/CheckpointPeer 协议，分段日志支持原始流式检查点，应用可通过这些接口接入自己的存储和传输。现支持有校验的恢复归档流及单传输限速；自动多写者控制面和生产 SLA 尚未提供。详见[资源控制接口](replication/resources.go)。

集群拓扑由配置或本地状态保存，不依赖外部数据库；`PlacementController` / `PlanBalance` 提供可恢复整组成员变更和有界均衡，数据复制通过 backend 接口适配。独立库仍仅依赖标准库。详见[放置变更](placement.go)和[均衡规划](balance.go)。

## 组配置升级

竞选不再需要启用参数，KV 命令移除了竞选开关。Options.Election 使用值类型，仅保存超时/优先级参数；成员与地址统一放到 Options.Voters/Peers，目的节点使用 ReplicationTargets。旧的 Members/Downstream/Promotion 低层配置不能用于新建运行组。人工切换调用 TransferLeadership，经过追平和投票，不直接调用 ChangeRole。现有共识 WAL 的成员摘要保持兼容，不要删除持久状态。
