# replication：自动选主与主从复制

[中文](README.md) | [English](README.en.md)

`replication.New` 默认启动组内故障检测、预投票和选举，无需启用开关。主节点失联后，可互通的投票多数派会选出新主；人工和外部控制器也可通过 `TransferLeadership` 决定计划内切换的时机和目标。所有切换都遵守相同的任期、日志资格和多数派规则。

## 创建复制组

每个成员配置同一份 `Voters`，以及除自身以外的 `Peers`。投票成员必须使用独立的持久化 LogStore，进程之间不能共享 WAL 文件。`tcptransport.Client` 和 Node 都实现 ConsensusPeer。

```go
log, err := replication.OpenSegmentedLog(replication.SegmentedLogOptions{
    Path: "/data/orders/n1", SegmentBytes: 16 << 20,
})
if err != nil { return err }
node, err := replication.New(replication.Options{
    ID: "n1", Group: "orders",
    LogStore: log, NewStateMachine: newBusinessMachine,
    Voters: []string{"n1", "n2", "n3"},
    Peers: map[string]replication.ConsensusPeer{
        "n2": n2Client, "n3": n3Client,
    },
    AckPolicy: replication.Quorum{},
    ReplicationTargets: []string{"n1", "n2", "n3"}, // 可省略，默认全部成员
    Election: replication.ElectionOptions{ // 仅调整调度参数，零值也会竞选
        HeartbeatInterval: 100 * time.Millisecond,
        ElectionTimeout: time.Second,
        RankDelay: 150 * time.Millisecond,
        ReplicaSources: true,
    },
    Logger: slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
        Level: slog.LevelDebug,
    })),
})
if err != nil { _ = log.Close(); return err }
defer node.Close()
```

New 成功后后台运行；Close 取消并等待后台工作。未提供 Voters/Peers 的独立节点默认以自身为唯一投票成员；多节点组必须明确提供完整成员和地址。Epoch 零值从 1 开始，Role 启动参数不授予主权。节点即使持久化角色是 Primary，重启后也先成为 Follower，再重新取得多数票。

StateMachine 必须确定且无不可重复的外部副作用，Apply error 使节点停止服务；业务拒绝应编码在返回结果中。Query 必须只读；Snapshot 必须规范化并覆盖完整业务状态和幂等结果。New 成功后 Node 接管 LogStore 的关闭，失败时由调用方关闭。

## 故障选举和受控切换

自动竞选按最后持久日志 `(LastLogEpoch, LastLogIndex)` 排名，包括快照锚点；日志较新的更早尝试，再参考 Priority（小者优先）和随机延迟。节点当前 CurrentEpoch 大不代表日志更新。预投票避免隔离节点不断抬高任期；正式投票前保存 epoch 和 VotedFor，同任期只投给一个候选者。

主节点失去多数派后退回 Follower。少数派不能确认新写或执行强一致主读。日志不满足资格的节点不会因先发起或人工指定而获胜。

计划内维护、人工操作或外部控制器直接调用当前主节点：

```go
ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
defer cancel()
err := node.TransferLeadership(ctx, "n2")
// TCP 客户端同样支持：client.TransferLeadership(ctx, "n2")
```

流程是暂停接纳本节点的新提案、提交目标绑定的切换意图、确认多数派及目标都保存该意图、追平目标日志，再触发目标竞选下一任期。投票方独立核对已提交意图和日志资格，目标提交本任期屏障并确认多数派后才完成切换。内部空日志与切换意图不交给业务 Apply。

自动故障检测在整个过程中继续运行。目标离线、网络分区或取消不会留下永久停止竞选的状态；原主仍合法时可以继续工作，若主权已经转移则拒绝旧主写入。回复丢失可能返回 InDoubt，应查询 Status 确认当前主；对已经接任的目标请求转移到自己可幂等完成。不能用 ChangeRole 直接强制分配主权。

## 复制目标和确认策略

复制给谁与等待谁独立配置：

| 配置 | 返回前的确认条件 |
| --- | --- |
| `Quorum{}` | 包含主节点在内的严格多数派 |
| `Count(N)` | 额外等待任意 N 个从节点 |
| `All{}` | 等全部配置副本 |
| `Fixed{Nodes: ids, Required: N}` | 等固定集合中任意 N 个；Required=0 等全部；本机被列出时计一次 |
| `ReplicationTargets` | 限制实际日志目的节点；空值表示全部成员，控制消息仍发给全部投票成员 |

组内多数派持久化提交是安全下限，Count/Fixed/All 只增加确认条件，不能降低下限或自动 Degrade。确认条件为 Durable。V 个投票成员需要 `floor(V/2)+1` 份持久副本，主节点自身算一份；3/4/5 个成员分别需要 1/2/2 个从节点。离线成员不降低分母。复制目标集合必须足以支持任何候选主的多数派，并能满足自定义 ACK 条件；不满足的配置启动时拒绝。

仅当前任期日志可以通过多数派计数直接推进提交。新主先追加内部空日志，旧任期前缀随它一起确认。超时可能发生在提交之后，返回 InDoubt；业务查询或重试必须复用原请求 ID。

Query/Read 要求当前主节点、本任期已提交屏障和新的一轮多数派交互；从节点返回 NotPrimary。快照导出是管理操作，不替代强一致业务读取。

## 从节点同步、快照与恢复

开启 `Election.ReplicaSources` 后，落后副本可从已追平的同组副本获取日志，失败后回退主节点。接收端逐条核对当前主提供的 index/epoch/digest 和日志前缀；数据来源不授予提交权限。FetchEntries 只读取本地日志，不递归形成复制环。回执按实际成员身份去重。

BatchEntries/BatchBytes 控制发送批次，协议上限为每批 4096 条、32 MiB 负载。单条命令由 MaxPayload 限制，两端传输帧上限须兼容。增量日志被回收时安装已校验的共识快照；迟到快照保留匹配前缀之后已经确认的日志尾部，不覆盖已提交分歧。

`Checkpoint` 可以在本地保存已提交状态并回收日志，离线成员通过快照追赶。进行中的切换意图不会被本节点检查点回收。TCP 使用原始上传流传输快照，非流式 StateMachine 仍需在内存中恢复完整业务状态。RPC 和选举超时应覆盖实际传输耗时。

LogStore 包括内存/文件/分段实现；内存实现供存储组件使用，运行投票组要求持久化增量日志。OpenSegmentedLog 配合 IndexedLogStore、有限缓存和 RecoveryBudget 限制回放开销。CheckpointEntries 配合 Maintain 执行阈值回收，MaxLogEntries 限制保留日志，Resources 查看缓存与恢复计数。每个分片独立日志与状态机。

投票集合固定，配置摘要持久化在日志中。不能直接修改 Voters 重开原 WAL，也不能把旧版非空、没有共识配置的日志自动转换为新组。在线增删投票成员需要安全配置变更协议；原始的恢复票据、角色变更和放置接口不能绕过运行组的主权协议。

## TCP、日志和示例

内部 Peer Client 使用一个明确的节点地址；业务 Client 可配置多个种子 URLs 和 DiscoverLeader，操作前只读发现任期最高的可用主，再提交一次请求。网络错误和未知写入结果不自动重放。跨机器使用独立集群 CA、mTLS 和身份授权；协议不处理恶意成员。

Logger 默认 slog.Default。Info 记录启停、投票、升降主、同步源、快照和 leadership.transfer_*；Debug 记录批次、LSN、提交和确认；Warn/Error 记录同步失败、超时、多数派丢失和磁盘错误。字段包括 node/group/epoch/target，不输出业务命令和值。

参见 [多进程 KV](../examples/kv/README.md)、[TCP 传输](tcptransport/README.md)、[资源接口](resources.go)。在模块目录执行：

```sh
go test -race ./...
go vet ./...
go run ./examples/counter
go run ./examples/segmented
```
