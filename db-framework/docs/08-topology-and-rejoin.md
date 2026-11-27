# 持久化拓扑、受控切换与故障副本重新加入

## 模块边界

db-cluster 保存通用 NodeInfo、GroupInfo、Topology、切换意图和 RejoinOperation；提供 TopologyProvider/TopologyStore、StaticTopology、StoredTopology、ManagedFailover 和 RejoinController。topologyhttp 子包只发布只读元数据，没有远端写入接口。

db-cluster/replication 提供 recovering 角色、已提交前缀锚点、恢复快照、安装和激活，以及内存/文件日志。独立 HTTP 传输通过 ServerOptions.AllowRejoin 显式开启恢复 RPC。

db-framework 将通用复制组投影到已配置的数据库分片；Namespace/模型键的路由仍由业务 Router 决定。框架提供 RejoinBackend、启动隔离、元数据感知的客户端与 Peer，不增加 Go 模块。

## 提供者与持久性

| 实现 | 使用方式 | 保证 |
| --- | --- | --- |
| StaticTopology | NewStaticTopology(Go 结构体) | 不可变静态快照 |
| StoredTopology + MemoryStore | 非持久化管理状态 | 不承诺管理进程重启保留 |
| StoredTopology + FileStore | 校验和、fsync、原子替换 | 保留拓扑 revision、epoch 和管理阶段 |
| topologyhttp.Client | 从只读服务获取快照 | 实际持久性由服务端提供者决定 |

文件是运行状态，不是业务配置文件。所有工厂、提供者和策略通过 Options/接口注入。管理状态的路径必须与 authority、数据副本和其他组件的状态路径隔离。

TopologyStore 只有一个活动写入所有者；CAS 以 revision 防止同一所有者中的陈旧更新，不是分布式共识。FileStore 不能供多个活动管理进程同时写入。管理程序按复制组串行执行操作。需要管理高可用时，业务必须另行提供可靠的所有权/隔离机制；没有引入 Raft。

存储 Save 错误后，StoredTopology 拒绝继续写；重新创建提供者并读取实际持久状态后再恢复。只读提供者可跨进程读取原子替换后的文件，也可通过 topologyhttp 部署到其他机器。

## 初始化

先在 Go 中组装 framework.Options，填入明确的节点 Endpoint、Primary、Followers、Epoch 和确认条件，再初始化一次运行元数据：

```go
file, err := cluster.OpenFileStore(cluster.FileStoreOptions{Path: "/data/control/topology.state"})
if err != nil { return err }
store, err := cluster.NewStoredTopology(cluster.TopologyOptions{Store: file})
if err != nil { return err }
current, err := store.Snapshot(ctx)
if err != nil { return err }
if current.Revision == 0 {
    initial, err := framework.TopologyFromOptions(options)
    if err != nil { return err }
    if err := store.CompareAndSwap(ctx, 0, initial); err != nil { return err }
}
```

不要在每次重启时覆盖现存元数据。只读 HTTP 可由业务自己的服务挂载：

```go
mux.Handle("/topology", topologyhttp.NewHandler(store))
provider := topologyhttp.NewClient(topologyhttp.ClientOptions{
    URL: "https://control.example/topology", HTTP: authenticatedHTTPClient,
})
options.Topology = provider
clientOptions.Topology = provider
```

本地读取文件可使用 ReadOnly=true 的 StoredTopology。所有节点和客户端应使用同一权威提供者。静态提供者适合静态部署；它不会自动获得另一个存储中的管理变更。

## 正常运行

服务器启动前读取最新元数据，并投影 Endpoint、Primary、Followers、Epoch。存储工厂仍只由本节点的业务 Options 提供，元数据不传递可执行工厂或凭据。旧业务 Options 的角色/epoch 不会覆盖已有管理结果。

客户端每个操作创建不可变拓扑视图，核对已声明的 Primary/epoch；分片 Executor 和复制 Peer 也解析最新地址。请求发出后不会因为刷新元数据而透明重做未知写入。数据模型 Router 及分片 ID 集合保持原有职责，支持保持 shard ID 的整分片搬迁，不支持在线改变分片数量或范围拆分。

未完成的 SwitchIntent 阻止普通启动和元数据感知客户端操作；管理句柄仍可查询和修改目标角色以完成续作。正在重新加入的 follower 仍保留在确认成员集合，不能通过忽略它降低 Count/All 等要求。

## 受控切换

ManagedFailover 是可选的 FailoverController。它使用与原有控制器相同的真实 Fencer、CommitEvidence、PromotionPolicy：

1. 隔离旧主，取得提交证据，校验候选身份、旧角色、epoch 和提交位置。
2. 用 TopologyStore CAS 原子预留下一 epoch 和 SwitchIntent，同时把旧主标记为待恢复成员。
3. 更新幸存从节点，再提升候选；遇到已完成的相同目标角色/epoch，幂等跳过。
4. 发布完成后的拓扑，清除切换意图。

epoch 由此单活拓扑存储的 CAS 预留，不另外调用可能产生不确定预留结果的 Authority。原 ManualFenced 的 Authority 接口和实现保持原样。

在角色已持久但回复丢失、或管理程序退出后，重新创建管理提供者，使用 ManagedFailover.Resume(ctx, group, targets) 完成意图。它不会再申请另一个 epoch。仅等待心跳超时或修改路由不满足 Fencer 的契约。

## 重新加入状态机

RejoinController 只接纳已有组内被标记 Recovering 的 follower，不实现新节点加入或成员删除。每个操作有不可复用到其他目标的 ID；计划中的 Source、Group、Node、Epoch 固定，证据在 synced 后不可改变。

| 持久阶段 | 执行动作 | 可重复行为 |
| --- | --- | --- |
| planned | 真正隔离旧实例 | Fencer 必须幂等 |
| fenced | 按恢复票据启动/确认目标 | Start 回调不能重复启动同一实例 |
| quarantined | 证明提交前缀并传输完整恢复状态 | 重复锚点校验与原子安装 |
| synced | 保存 activating 授权 | 此时仍不提供数据确认 |
| activating | 校验并激活 follower | 保留激活位置/摘要，支持回复丢失及重启 |
| done | 原子清除待恢复标记并保存完成结果 | 同 ID 返回原结果 |

具体使用：

```go
backend, err := framework.NewRejoinBackend(framework.RejoinBackendOptions{
    Client: managementClient,
    Start: startRecoveringProcess, // 由业务/平台幂等实现
})
if err != nil { return err }
controller := cluster.RejoinController{
    Store: store, Fencer: realFencer, Backend: backend,
}
op, err := controller.Begin(ctx, "rejoin-n1-a", "a", "n1")
// 重新打开管理存储后：
op, err = controller.Resume(ctx, "rejoin-n1-a")
```

Start 回调在 fenced 阶段成功持久化后才调用。进程使用正常的 NewServer 和同一 TopologyProvider 启动；框架找到恢复票据后，以 recovering 角色打开旧数据。没有已隔离票据的旧成员拒绝启动，不能按旧 Primary Options 重新提供服务。

若 Source 或 epoch 已变化，操作拒绝继续，不把已有计划暗中重定向到另一主。当前没有自动取消/改派管理任务。

## 数据证明、隔离与激活

目标从本地持久提交位置获取 RecoveryAnchor，包含组、节点、操作 ID、目标 epoch、提交位置和摘要。新主在自己的已提交历史中验证同一位置的摘要；落后、分歧或已回收而无法证明的前缀均返回错误。

源快照接口不要求正常写入的 follower 确认，因此一主一从失去从节点时不会形成“必须先恢复正常写入才能重加入”的循环。它不降低正常 Execute/Query 的 ACK 条件。目标独立重复校验已提交前缀、快照状态、组、来源和 epoch，然后原子安装。只允许替换未提交尾部，不能默默擦掉已提交数据。

recovering 持久化为独立角色。它拒绝 Execute、Query、Read、普通 Sync/ACK 和通用 ChangeRole，仅开放受控恢复接口。旧二进制不认识该角色，应拒绝读取；没有对旧程序开放强制回退途径。

完整应用快照包括数据、幂等结果、PREPARE、锁、提交决定和恢复状态。证据要求持久性时，源和目标必须实际使用持久后端。

激活仅转为同 epoch 的 follower，绑定操作 ID、提交位置和摘要。成功激活的证明随日志元数据保存；即使管理阶段尚未写成 done、目标继续追赶并回收日志、随后再次重启，也能幂等确认原激活。激活后的节点可安全参与确认，因此管理程序暂时离线不必重新隔离它。

## 验证与范围

可直接运行完整闭环：

```sh
cd db-framework
go test -race -run TestDurableTopologyRejoinResumesAcrossManagerAndReplicaProcessKill -v .
```

测试运行三个真实数据进程、持久元数据和独立管理进程，交错承载三个一主一从分片。先完成事务和 PREPARE，再隔离旧主并切换；缺失从节点时正常写入失败。分别在隔离、同步和激活效果已完成但管理阶段尚未保存的边界强杀管理进程，也强杀并重启恢复节点，然后继续完成原操作。验证 PREPARE 锁保留、事务恢复、原 Count(1)+Durable 要求恢复，以及业务 Options 仍为旧 epoch 时从最新元数据重启新主。

独立库测试覆盖 CAS/只读/重启、角色回复丢失后续作、提交前缀分歧/回收后无法证明时拒绝、未提交尾部安全替换、恢复角色拒绝读写/ACK，以及激活后日志回收和重启。HTTP 恢复接口默认关闭，框架通过 AllowAdministration、独立复制 HTTP 通过 AllowRejoin 显式开启；认证/TLS 仍由业务注入。

已有组成员变更现在必须通过 placement 意图和新 epoch 发布；在线副本增减、整分片搬迁及均衡见[集群模块实现](13-cluster-completion.md)。自动发现、范围/谓词隔离及同时多写者管理控制面尚未实现。冷启动需要显式选择维护启动策略、保留权威拓扑和本地恢复证据，并由管理程序续作；平台负责真实隔离与进程启动。fenced-rejoin 现优先使用带预算的原始归档流，保留旧接口兼容。无法证明非空旧副本前缀时不自动清空数据。

## 冷启动和独立管理程序

框架提供 StartupPolicy 两种实现：StrictStartup 默认拒绝未完成 SwitchIntent；MaintenanceStartup 允许使用已有意图的幸存副本以持久 Maintenance 角色启动。同一进程中其他健康分片可独立启动。被隔离旧主没有真实 rejoin 票据时使用 park 票据维持 Recovering，不能参与业务和 ACK。后续必须重新 fencing 并按真实 RejoinPlan 重启。

SwitchTicket 绑定 group、node、旧/新主、旧/新 epoch、要求的提交前缀及目标角色。本地只允许意图中的旧 follower 或已完成角色变更的副本续作，拒绝空盘、epoch 回退、提交证据不足和其他切换票据。Status.ControlReady 表示存储和控制接口健康；Available 仍为 false，ControlRole 表示隔离期间实际已持久角色。

```go
serverOptions.Startup = framework.MaintenanceStartup{}
serverOptions.Topology = provider
manager, err := framework.NewManager(framework.ManagerOptions{
    Store: store,
    Ownership: cluster.FileOwnership{Path: "/var/lib/business/control.lock"},
    Transport: transport,
    Fencer: businessFencer,
    Promotion: cluster.CommittedPrefix{},
    Evidence: businessCommitEvidence,
    Rejoin: rejoinBackend,
    Start: startSurvivingNode,
})
// 检查 err 后：
primary, err := manager.ResumeSwitch(ctx, "a")
```

ResumeSwitch 只完成原意图，不重新选主或递增 epoch。所有目标角色确认后，先原子保存 LastSwitch 并清除 Switch，再逐个 ReleaseSwitch。管理 RPC 从权威提供者核对发布凭据才放行业务。若发布成功后释放前崩溃，节点重启可核对 LastSwitch 恢复；管理程序重复 resume 也可补齐释放。直接使用 replication.Node 时，调用方负责验证发布凭据。发布凭据保留到下一次切换，重新加入不会删除。

Manager 每个写操作通过 ManagementOwnership 获取完整操作所有权，覆盖 fencing、状态写入和 RPC 效果。FileOwnership 是本机 OS 文件锁，macOS/Linux/BSD 支持，强杀后自动释放；所有写入者须遵守同一稳定锁路径。MemoryOwnership 仅限单进程。管理操作在持有本地状态文件的单一管理节点执行，跨机器数据节点可读取只读 HTTP 拓扑；受认证的节点代理执行受控进程隔离，整机隔离可替换 Fencer。本功能没有加入共识协议。

[可运行示例及中英文说明](../examples/manager/README.md) 包含初始化、只读元数据服务、状态、switch/resume/rejoin、平台接口和数据节点参数。所有配置由业务 Options/接口组装，运行状态和锁文件不属于配置文件。

TestColdSwitchRecoveryAcrossAllProcessDeaths 覆盖一主一从及一主多从，在角色变更前后、拓扑发布前后强杀独立管理进程和全部数据进程，再冷启动、续作和重新加入。验证 epoch 仅预留一次、未发布不能释放、旧主不恢复写入、PREPARE 锁和持久提交决定保留，以及原确认要求恢复。TestManagementOwnershipReleasedAfterProcessKill 验证并发写入者被拒绝且强杀后可取得锁。
