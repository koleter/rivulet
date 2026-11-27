# dbplan 数据库框架

[中文](README.md) | [English](README.en.md)

架构为 **2 个独立库 + 1 个数据库框架**。集群维护和主从复制已合并到 Rivulet，同一模块内按 Go 包组织。

主线为 **统一多模型分布式数据库内核**：模型、查询和协议可以不同，共享事务、分片、复制和恢复。数据库项目是可组合的业务组装单元；异构事务作为连接域外资源的低优先级可选扩展，默认关闭。详见[架构决定与实施边界](docs/09-unified-multimodel-kernel.md)。

先看 [架构总览与迁移](docs/00-architecture.md)。

现已提供配置化 [mysql-kv Profile](examples/mysql-kv/README.md)：内存/落盘与事务开关独立，使用 MySQL 协议执行固定 KV 表的 SQL 子集。运行 `go run ./cmd/dbplan serve -config examples/mysql-kv/memory-txn.json`；模块工厂、能力校验、兼容范围及故障恢复见[实现说明](docs/12-configurable-mysql-kv.md)。配置解析位于 Profile 装配层，核心继续接受 Go Options。MySQL 在这里表示客户端协议，集群分片和主从复制不依赖外部 MySQL 实例。

配置化集群现已支持副本增减、整分片迁移、自动均衡、节点进程代理、流式恢复、备份恢复和观测。阅读入口为[带中文注释的调试 Demo](examples/clusterlab/README.md)，运行 `go run ./examples/clusterlab -scenario all`；[集群运维说明](docs/13-cluster-completion.md) 给出配置、CLI、故障续作及范围。

## 三个模块

| 模块 | 职责 |
| --- | --- |
| [db-storage](../db-storage/README.md) | Memory/bbolt/Pebble、原子批次、本地 MVCC |
| [Rivulet](../rivulet/README.md) | 成员维护、受控切换、epoch，以及可选主从复制与 HTTP |
| db-framework | 数据库 API、模型、策略和事务扩展；内部执行、适配、协调及 RPC；Options 组装与生成器 |

两个库互不依赖，也不依赖框架。内核通过 Options/接口注入；可选 Profile 装配层将 JSON 转为模块工厂及 Options。当前不使用 Raft。

## 模型目录与原生事务

model.NewCatalog(CatalogOptions) 可直接注入 Options.Model / ClientOptions.Model。model.Write.Model 选择注册名称，空名称使用默认模型；目录隔离物理键空间、在路由前添加相同前缀，并将同分片分支合并为一笔原生事务，复用原协调器与决定日志。跨模型事务无需开启 Heterogeneous。

Get 读取默认模型；GetModel 进行指定模型的点读，插件需实现 model.Keyer。复杂查询由模型自己的规划器负责。直接使用 kv.Model 的既有键格式保留；显式启用 Catalog 使用新键空间，存量数据需要迁移。

[模型目录示例](examples/modelcatalog/README.md) 可执行 go run ./examples/modelcatalog。示例使用两个 KV 绑定验证隔离和共同提交，不表示图、文档等模型或多引擎事务已经完成。当前没有持久系统目录或动态注册；新增 OpenSnapshot/ReadView 提供同一原生事务域中的跨分片一致点读。

## 运行与生成

需要 Go 1.25+，在本目录执行：

```sh
go run ./cmd/dbplan demo
sh workspace/check.sh
go run ./cmd/dbplan scaffold -profile kv -out /tmp/example-kv-db -root ..
```

演示启动三个真实 TCP 节点，交错承载三个一主两从分片，并以 bbolt 完成跨分片事务。graph/edge 是示例 KV 键，尚非图数据库模型。业务组装见 [demo.go](demo.go)，公开选项见 [options.go](options.go)。

复制默认通过 OpenEngine 按位置读取 v4 引擎日志，复用 Memory/bbolt/Pebble 的原子批次。NodeOptions.OpenLog 可注入独立分段 WAL；ShardOptions 提供缓存、恢复预算、日志保留上限和检查点阈值，既有维护循环执行安全回收。详见[日志资源控制](docs/10-log-resource-control.md)。

生成项目使用业务 Options，默认包含 README.md（中文）和 README.en.md（英文）。当前 KV 有具体模型，其他数据库模板明确返回 unsupported。尚未发布远程模块，本地通过 replace 连接三个目录。

## 拓扑与故障副本重新加入

Options.Topology / ClientOptions.Topology 可注入静态或持久化提供者，记录节点地址、复制组角色、epoch 和恢复阶段。启动与请求读取权威元数据，核对当前主节点和 epoch；运行数据由 StateStore 保存，不新增业务配置文件。

rivulet.ManagedFailover 保存切换意图；rivulet.RejoinController 配合 framework.RejoinBackend 执行隔离、恢复启动、提交前缀验证、同步和激活。recovering 节点拒绝读写及普通复制确认，恢复后保留原 ACK 要求。管理阶段和激活证据持久化，可在管理/恢复节点强杀后续作。

[拓扑与重新加入说明](docs/08-topology-and-rejoin.md) 包含初始化和 API 示例。集群元数据由配置和本地状态文件保存，管理操作在单一管理节点串行执行。副本增减与整分片迁移通过持久 placement 阶段和发布收据完成。

Options.Startup 可选择 StrictStartup（默认）或 MaintenanceStartup。后者支持未完成切换时的控制接口冷启动，先核对持久角色/epoch，待 LastSwitch 发布凭据保存后才开放业务和 ACK；旧主保持隔离。公开 ManagerOptions 组装管理流程，并通过 ManagementOwnership 串行化写操作。[独立管理程序](examples/manager/README.md) 提供 init/serve/status/switch/resume/rejoin 入口；参数只组装 Go Options。

## 运行方式

| 入口 | 用途 |
| --- | --- |
| New(Options)，LocalNodeID 为空 | 嵌入式启动全部节点 |
| NewServer(ServerOptions{NodeID, Options}) | 每个进程只启动本节点的监听和分片 |
| NewClient(ClientOptions) | 独立客户端，模型规划、路由、远程事务与恢复 |

远端节点用 NodeOptions.Endpoint 声明地址；只为本节点提供 OpenEngine/OpenLog。ClientOptions 使用 Endpoint/ShardRoute，不打开本地存储。两种应用入口共用 Database 契约，RPC 可通过 Transport 接口替换。

Execute/Recover 由日志分片当前主节点承接，所有客户端共享服务端 RecoveryGate。恢复等待活动事务完成；每个协调操作绑定日志主节点 epoch，旧协调器不能追随新主修改决定。回复未知时不自动重发，请使用原 ID 查询或重试。

[框架多进程 KV 示例](examples/clusterkv/README.md) 提供三个独立服务进程及客户端。HTTPOptions 可注入 Client/Middleware，NodeOptions.Listener 可注入 TLS；管理 RPC 默认关闭，受控切换仍要求实际隔离旧主和提交证据。

## 公开边界

- dbplan/framework：Options、Server、Client、Database、ModelDatabase、Transport、读写、恢复、RemoteTarget 和 Replica。
- framework/api：数据库请求、结果、分支、错误和执行契约。
- framework/model、model/kv：模型扩展、静态 Catalog、点读 Keyer 与 KV 参考实现。
- framework/policy/routing、policy/placement：路由与放置策略。
- framework/transaction：协议、参与者、资源、协调器接口及 RecoveryGate，Saga 和 Outbox/Inbox。
- framework/scaffold：项目生成。

数据库状态机、复制适配、内置协调器和 RPC 实现放在 internal，服务端/客户端/传输契约公开。集群能力导入 github.com/koleter/rivulet；可选复制导入 github.com/koleter/rivulet/replication。共享 Role/Status/StateStore，复制节点可直接交给集群控制器。

异构事务仍按配置开启、实际使用时调用外部资源，启动不做远端能力预检。

## 迁移与范围

旧 dbplan/replication 导入改为 github.com/koleter/rivulet/replication，不再存在独立复制 go.mod。网络/快照继续使用 v3 镜像；默认引擎存储升级为 v4 并分页迁移 v3，旧 v2 镜像可一次性导入；旧 v1 仍需显式迁移。旧二进制不能读取升级后的引擎格式，当前不保证混合版本滚动升级。

当前实现增量日志、按位置复制和保守检查点回收，注册表与 authority 仍要求单活。默认执行层已按记录存储用户数据、版本、锁、分支及决定，支持一致快照、点读认证写入、安全版本 GC，以及流式检查点/空副本引导；已增加流式重加入、备份恢复、代理和指标；范围/谓词隔离、完整数据库协议和生产 SLA 仍未提供。见[存储化 MVCC 与快照](docs/11-stored-mvcc-and-snapshots.md)。

已验证三个独立框架进程完成跨分片事务，在 PREPARE/持久提交决定后强杀协调或参与节点并恢复；也覆盖实际进程隔离后的远端受控切换、活动事务恢复互斥、回复丢失及 TLS。已增加持久拓扑、权威 epoch 校验和旧副本重新加入；完整数据库协议和同时多写者的管理控制面尚待后续实现。详见[多进程运行与所有权](docs/07-multiprocess-runtime.md)及[增量日志与恢复](docs/06-incremental-log-and-recovery.md)。

## 文档

- [架构与迁移](docs/00-architecture.md)
- [官方设计调研](docs/01-database-survey.md)
- [策略与开源复用](docs/02-modules-and-architecture.md)
- [跨分片与异构事务](docs/03-cross-database-transactions.md)
- [运行与扩展](docs/04-extension-guide.md)
- [实现状态和路线](docs/05-roadmap.md)
- [增量日志与恢复](docs/06-incremental-log-and-recovery.md)
- [多进程运行与协调器所有权](docs/07-multiprocess-runtime.md)
- [拓扑元数据与故障副本重新加入](docs/08-topology-and-rejoin.md)
- [统一多模型内核与实施边界](docs/09-unified-multimodel-kernel.md)
- [日志按需读取、分段 WAL 与资源控制](docs/10-log-resource-control.md)
- [存储化 MVCC、跨分片一致快照和流式检查点](docs/11-stored-mvcc-and-snapshots.md)
- [配置化集群、调度和运维](docs/13-cluster-completion.md)
- [带注释的完整集群调试 Demo](examples/clusterlab/README.md)
