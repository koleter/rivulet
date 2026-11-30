# replication：集群模块中的可选主从复制

[中文](README.md) | [English](README.en.md)

导入 `github.com/koleter/rivulet/replication`，与 rivulet 共用 go.mod 和版本。提供非 Raft 的一主一从、一主多从、直接与级联复制；主权与旧主隔离由集群控制器及业务提供。

## 接口与实现

- `StateMachine`：Apply、Query、Snapshot、Restore，处理业务字节，不绑定数据库模型。
- `LogStore`：Load、Read、Append、SaveMetadata、TruncateSuffix、Sync、Install、Persistent、Close。
- `IndexedLogStore`：增加 Head，支持节点按位置读取/重放，避免全量 Load；新分段日志与框架默认引擎适配器均实现。
- `NewMemoryLog()`：非持久化；`OpenFileLog(FileLogOptions{Path: ...})`：持久化文件日志。
- `AckPolicy`：Count(0/1/N)、All、Priority；`Condition`：Received、Durable、Applied。
- `TimeoutPolicy`：Wait、ReturnUnknown、Degrade，显式降级结果带 Degraded。
- `Topology`：Direct、Cascading。每个复制组有独立的角色、epoch、日志与状态机。

全部通过 Options/接口组装，不读取业务配置文件。Role、Status、StateStore 与根包 rivulet 共用；Node 直接满足 rivulet.Target。

```go
log, err := replication.OpenSegmentedLog(replication.SegmentedLogOptions{Path: "/data/group-a-log", SegmentBytes: 16 << 20})
if err != nil { return err }
node, err := replication.New(replication.Options{
    ID: "p", Group: "a", Epoch: 1, Role: rivulet.Primary,
    LogStore: log, NewStateMachine: newBusinessMachine,
    Members: []string{"f"}, Downstream: []replication.Peer{follower},
    AckPolicy: replication.Count(1), AckCondition: replication.Durable{},
    BatchEntries: 128, BatchBytes: 4 << 20,
    CacheEntries: 128, CacheBytes: 4 << 20,
    CheckpointEntries: 10_000, MaxLogEntries: 100_000,
})
if err != nil { _ = log.Close(); return err }
defer node.Close()
```

newBusinessMachine 和 follower 由业务注入。每个节点/分片独占 LogStore；New 成功后 Node 接管其关闭，失败时调用方关闭。文件路径必须单进程独占，库不提供跨进程锁。根包 MemoryStore/FileStore 仍是控制元数据存储，也保留用于旧镜像路径。

## 增量复制与恢复

每轮先探测接收端实际位置和摘要，再按 BatchEntries/BatchBytes 发送缺失日志。提交边界随批次推进；已追平时只发送边界。级联节点独立探测下游，不直接转发上游的增量批次。单条合法命令可超过 BatchBytes，命令上限由 MaxPayload 控制。

Status 提供 Received、Durable、Committed、Applied、Checkpoint；Last 是 Received 的兼容字段。存储失败时，Durable/Committed 只报告最后一次成功持久化的位置，节点 Available=false；内存 Applied 可能暂时领先，不能用作切换证据。Durable 确认要求持久日志和已保存的提交边界；Applied 本身不承诺掉电持久性。

文件日志逐条追加带长度、校验和和版本的记录，Sync 执行 fsync。恢复会移除物理上不完整的最后一条记录；完整记录的校验失败返回 ErrCorruptLog，不跳过。存储失败后节点停止服务，必须重新打开恢复。Read 使用左闭右开区间，读取已回收位置返回 ErrCompacted。

Apply 必须确定且无不可重复外部副作用，普通业务拒绝编码进结果；Apply error 视为副本故障。Query 必须只读，Snapshot 必须规范化并覆盖完整状态，包括幂等结果、锁、PREPARE 和提交决定。

## 快照与安全回收

`Node.Checkpoint(ctx)` 要求所有已配置后代副本确认应用当前提交位置，然后原子持久化完整检查点和剩余未提交日志，再回收此前日志。该操作不使用超时降级；离线成员会阻止回收。存在下游时，Members 必须列出全部后代 ID。

落后于回收位置的空副本通过快照引导，再追赶增量日志。非空副本若不能证明其已提交前缀与快照一致，会拒绝自动覆盖；较旧备份需要业务先隔离旧实例，再显式安排恢复。不要通过删除数据来掩盖分歧。

此处回收的是复制日志；应用版本历史、幂等结果和数据库对象的 GC 由业务另外设计。默认不自动回收。配置 CheckpointEntries 并调度 Node.Maintain 后可按阈值检查点；MaxLogEntries 可阻止主节点保留日志继续增长，离线成员仍阻止回收。RecoveryBudget 对恢复条数、负载字节及协作式耗时设限，Node.Resources 提供节点缓存与重放计数。

## 故障副本重新加入

Recovering 是持久化的隔离角色，需通过 Options.Role=Recovering、RejoinID 与 LogStore 创建。它拒绝普通读写、Sync/ACK 和 ChangeRole，只开放 RejoinAnchor、RecoverySnapshot、InstallRejoin 和 ActivateRejoin 恢复流程。框架从管理存储中的已隔离票据创建此状态，不按旧 Primary Options 启动。

源节点必须在同组同 epoch 的已提交历史中证明目标锚点；目标独立校验来源、提交前缀与快照。无法证明或提交日志分歧时拒绝覆盖，只允许安全替换未提交尾部。恢复快照不需要正常 follower 确认，因此严格一主一从在缺失从节点时仍可恢复。

激活仅允许同 epoch 的 follower，绑定操作 ID、位置和摘要，持久激活证据支持管理回复丢失、日志回收和节点重启。管理状态机在 rivulet.RejoinController，业务启动/传输通过 RejoinBackend 注入。独立 tcptransport 的恢复 RPC 通过 AllowRejoin 显式开启；框架通过 AllowAdministration 开启。

Maintenance 是另一种持久隔离角色，用于已有切换意图的幸存副本冷启动。Options.SwitchRecovery 注入 rivulet.SwitchTicket；本地提交前缀、旧/新 epoch 和角色必须匹配，空盘不能冒充原副本。业务读写、普通复制和 ACK 在角色变更后仍关闭；Status.ControlRole/ControlReady/SwitchID 提供管理证据。管理方确认拓扑发布后调用 ReleaseSwitch；框架的管理 RPC 额外核对 LastSwitch。直接使用本包时，该核对由调用者负责。独立 tcptransport 尚未暴露此释放 RPC，可通过 Go API 或业务 Transport 接入。

## 读写、未知结果与切换

Execute 写主，Query 查主，Read 可查从并指定最小应用位置，Flush 用于后台异步追赶。网络超时可能已提交；复用同一幂等 ID 查询或重试。暂时查不到结果不代表以后不会提交。

切换需要真正隔离旧主、提交证据和唯一控制权，ACK 票数不构成选主协议。一主一从失去一个节点后，继续等待一个从节点确认会阻止写入；更弱的策略必须显式配置，框架不自动降低保证。

## 示例、兼容与范围

在 rivulet 目录运行：

```sh
go run ./examples/counter
go test -race ./...
```

[多进程 KV 示例](../examples/kv/README.md) 支持分片主从交错部署、文件/内存日志、请求结果查询、checkpoint 和进程重启。

LogStore 路径使用 v3 检查点镜像，能读取并一次性导入旧 v2 镜像；旧 Store 路径保留。框架默认使用按记录存储的引擎适配器。旧 v1 仍需显式迁移；旧二进制不能读取 v3，当前不提供混合版本滚动升级保证。

旧 OpenFileLog 格式为版本 1，仍保留完整内存后缀并在检查点时整体替换。新增 OpenSegmentedLog 在独占目录使用分段数据、磁盘位置索引和版本 1 原子清单，Node 只保留有限缓存；小型段描述符随未回收段数增长。跨进程控制权仲裁由应用负责。tcptransport 提供原生 TCP 和 TLS/mTLS，普通 JSON 帧默认上限 32 MiB；StreamMachine/StreamLogStore/CheckpointPeer 与 Probe.Streaming 接入原始分块检查点和空副本引导，恢复归档也支持流式传输及限速。原 HTTP 传输已移除，迁移方式及限制见[传输说明](tcptransport/README.md)。所有数据持久性均依赖实际存储和 fsync/原子替换约定；不使用 Raft。

资源预算、缓存和回收参数见[资源控制接口](resources.go)，持久日志实现见[segmented.go](segmented.go)。分段示例可执行 `go run ./examples/segmented`（从 rivulet 目录）。
