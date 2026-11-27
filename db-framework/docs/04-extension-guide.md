# 运行与扩展

## 开发

在 db-framework 运行 `go run ./cmd/dbplan demo`。从仓库根目录运行 `sh db-framework/workspace/check.sh`，它设置框架目录内 go.work，检查三个模块及其全部 Go 包。

三个模块均可独立 `GOWORK=off go test ./...`。模块间使用相邻路径 replace；尚未发布远程 module path。生成项目中的本地 replace 在移动 checkout 后需要更新。

## Options

完整业务组装见 demo.go。Options 要求模型、路由、节点工厂、分片和 journal shard。NodeOptions.OpenEngine 按 shard 返回独立引擎，框架接管其关闭；业务负责安全路径与工厂异常。

- 非持久化：storage.NewMemory()。
- 持久化：OpenBolt(BoltOptions{Path: ...}) 或 OpenPebble(PebbleOptions{Path: ...})。
- 日志后端：NodeOptions.OpenLog 可注入 MemoryLog/FileLog；为空时通过 OpenEngine 按条目保存日志，复用引擎原子批次。
- 批次与回收：ShardOptions.BatchEntries/BatchBytes 限制增量批次；Replica.Checkpoint 显式执行保守回收，离线副本阻止回收。
- 副本数量：ShardOptions.Followers；一主一从与一主多从使用相同接口。
- 确认：Count(0/1/N)、All、Priority；条件独立选择 Received/Durable/Applied。
- 自动放置：Options.Placement，Primary 留空，指定 FollowerCount，节点填写真实 Host/Zone/Capacity。
- 按需异构：txn.Adapter 包装业务 Resource，注入 HeterogeneousOptions；没有 Probe/Capabilities 接口。

业务应保留请求 ID。未知错误不能换新 ID 重做副作用；查询或恢复原 ID。策略对象创建后不可并发修改；运行中改变成员和策略需要显式 epoch 变更，不能直接改切片。

## 模型项目

模型项目是统一内核上的模型、查询与协议组装单元。已实现的 model.Catalog 可注册多个 model.Plugin，通过 Options.Model / ClientOptions.Model 注入；Write.Model 选择注册名，GetModel 点读需实现 model.Keyer。同分片模型计划合并成一笔原生事务，无需开启异构功能。示例见[模型目录](../examples/modelcatalog/README.md)。

Plan 必须是纯规划，不执行 I/O、锁定数据或自行提交事务。目录为模型局部键添加独立前缀，并使用相同物理键路由。启用 Catalog 会进入新键空间，不能自动读取既有单模型数据。多个生成项目若各自运行独立内核，仍是不同事务域，不能仅凭共享模块获得共同决定。

`go run ./cmd/dbplan scaffold -profile graph -out /tmp/my-graph-db -root ..` 生成独立项目；main.go 含 Options，model.go 含公开 model 包的模型入口，不生成 profile.json。除 KV 外入口明确返回 unsupported。

Plan 将模型原子变化编译为分支。例如图将正反向边、主记录、索引共同规划；文件将 inode/dentry 共同规划；对象将 manifest 与引用共同规划。查询、协议、专有 codec 在数据库项目实现。内部键空间必须隔离，现有 KV 使用无歧义 tuple/base64 编码。

## 运行边界

New(Options) 保留同进程嵌入式模式；NewServer(ServerOptions{NodeID, Options}) 只打开本节点的监听和分片；NewClient(ClientOptions) 在独立业务进程使用模型、路由、跨分片事务和恢复。远端节点只声明 ID/Endpoint；本节点通过 Address/Listener 和引擎工厂创建资源。详见[框架多进程示例](../examples/clusterkv/README.md)。

客户端只提交一次可能执行的事务请求。Execute/Recover 在日志分片当前主节点运行，共享 RecoveryGate；协调日志绑定本地主副本 epoch。普通业务使用 Database，低层 Backend 仅供可信协议或停写维护。完整所有权约定见[多进程运行](07-multiprocess-runtime.md)。

独立集群模块的[KV 示例](../../rivulet/examples/kv/README.md) 仍可单独复用，不依赖框架。Options.Topology/ClientOptions.Topology 可注入静态、持久化或只读 HTTP 提供者。数据启动与客户端核对权威角色/epoch，不提供自动成员增减或多活仲裁。

FailoverController 可注入框架或直接使用 cluster 模块。业务提供实际 fencing、证据与单活 authority；切换后应保存新角色/epoch，重启传入相符 Options。节点拒绝旧身份覆盖持久状态。MemoryAuthority 仅开发测试，DurableAuthority 不具备多活仲裁能力。

HTTP 示例默认绑定 loopback。框架通过 Transport 公开契约注入 RPC，默认 HTTPOptions.Client/Middleware 与 NodeOptions.Listener 支持业务提供认证/TLS。HTTPOptions.AllowAdministration 默认关闭；RemoteTarget 可接入原有切换控制器，仍需实际 fencing。WAL、快照、epoch 和事务记录属于运行数据，不是业务配置文件。

## 运行元数据与重新加入

framework.TopologyFromOptions 可生成初始元数据，StoredTopology.CompareAndSwap(ctx,0,initial) 仅用于首次初始化。不要在重启时覆盖已持久化角色。文件是运行状态，不是业务配置。

使用 ManagedFailover 保存切换意图，用 RejoinController + framework.NewRejoinBackend 让旧副本在真实隔离后以 recovering 角色启动。Start 回调由业务平台幂等实现；阶段与激活证据支持管理/数据进程重启。细节与验收命令见[拓扑与重新加入](08-topology-and-rejoin.md)。

## 复用到其他项目

只需要复制时，引入 github.com/koleter/rivulet/replication，提供 StateMachine 和 LogStore（旧 StateStore 仍支持）；只需要集群维护时，引入 github.com/koleter/rivulet，使用 Membership 或自定义 Target。模块各有 README 和可独立运行的 examples，两种能力位于同一个模块，均不依赖 db-framework，可按包使用。

数据库框架内部通过 replica.New 传入状态机与按条目引擎适配器，复制节点直接满足 rivulet.Target。新 LogStore 使用 v3 镜像，支持导入旧 v2；v1 仍需显式迁移。旧程序不能读取 v3，当前不支持混合版本滚动升级。

## 公开包与内部包

数据库项目导入 dbplan/framework、framework/api、framework/model、framework/model/kv、framework/policy/routing、framework/policy/placement、framework/transaction。不要导入 framework/internal 包，Go 会阻止跨模块访问。

Framework.Replica 返回公开 Replica 接口；transaction.Protocol 接收公开 Coordinator 接口。自定义业务协议、策略与资源实现只依赖这些公开边界。具体迁移见 [架构总览](00-architecture.md)。
