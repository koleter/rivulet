# 日志按需读取、分段 WAL 与资源控制

## 已实现范围

默认 Memory/bbolt/Pebble 引擎适配器使用 v4 存储命名空间。节点启动只读取日志头和检查点，逐条校验并重放后缀；运行时复制、提交、提交前缀证明和角色切换按位置读取日志，不再同时在节点和适配器中保留完整日志后缀。

db-cluster/replication 增加独立的 OpenSegmentedLog；它只依赖标准库，可由 NodeOptions.OpenLog 注入框架，也可单独用于复制库。独立库之间的依赖方向不变，不引入 Raft、业务配置文件或后台选主。

## 使用参数

框架通过 ShardOptions 注入：

```go
shard := framework.ShardOptions{
    // 其余 ID、Primary、Followers、epoch 与确认策略由业务设置。
    BatchEntries: 128, BatchBytes: 4 << 20,
    CacheEntries: 128, CacheBytes: 4 << 20,
    CheckpointEntries: 10_000,
    MaxLogEntries: 100_000,
    Recovery: replication.RecoveryBudget{
        MaxEntries: 100_000,
        MaxBytes: 512 << 20,
        Timeout: 30 * time.Second,
    },
}
```

这些值是展示组合方式的例子，需要按负载测量后设置，并非通用容量建议。独立复制库在 replication.Options 上提供相同字段。

| 参数 | 行为 |
| --- | --- |
| BatchEntries / BatchBytes | 每次发送的条数和应用负载字节目标；单条受 MaxPayload 限制，可超过 BatchBytes |
| CacheEntries / CacheBytes | 节点条目缓存的双重上限；零值分别选 128 和 4 MiB，任一为负关闭缓存 |
| Recovery.MaxEntries | 检查点之后允许校验的日志条数，包含尚未提交尾部；零值不限 |
| Recovery.MaxBytes | 允许校验的应用负载累计字节，包含尚未提交尾部；零值不限 |
| Recovery.Timeout | 检查点恢复及逐条校验/应用过程的协作式时间预算；零值不限，不打断正在执行的引擎 I/O 或状态机方法 |
| CheckpointEntries | 已提交但未回收日志达到阈值时，Maintain 尝试检查点；零值关闭 |
| MaxLogEntries | 主节点保留日志达到上限时，在追加前返回 unavailable；零值不限，不影响已有决定或读服务 |

CheckpointEntries 不能大于非零 MaxLogEntries。预算耗尽返回可用 errors.Is 识别的 replication.ErrRecoveryBudget，节点不会跳过、截断或自动提交该日志。恢复字节预算不包括完整检查点、业务状态、存储引擎缓存或编码开销。

框架现有维护循环调用 Node.Maintain，主节点继续执行 Flush，主从均可按阈值回收各自日志。独立复制库用户自行在维护循环调用 Maintain(ctx)；库不隐式启动维护 goroutine。后台失败不改变此前 Execute 的成功结果。Checkpoint/阈值回收始终要求全部已配置后代 Applied，不使用 Degrade，离线副本会阻止回收。达到 MaxLogEntries 后，可在副本恢复并安全检查点后重试原请求 ID。

本地流式检查点在准备期间检查 context；完整快照交给日志存储安装后，会完成该次发布，即使维护期限随后到期。不会把 context 取消注入本地安装读取器中，避免发布中途取消将健康节点标为存储故障。该阶段可超过 context 期限，实际存储错误仍令节点停止服务并等待重启恢复。

Node.Resources() 提供 Indexed、CachedEntries、CachedBytes、ReplayEntries、ReplayBytes 和 RetainedEntries。缓存字节按负载、摘要长度及每条 64 字节固定费用计数，属于缓存计费值，不是进程 RSS；map、分配器和存储引擎开销另计。条数上限同时约束这些条目相关的固定开销。

## 默认引擎的发布与迁移

db-storage 的三个内置引擎均实现可选 RangeScanner.ScanRange 和 RangeDeleter.DeleteRange，原 Engine 接口保持不变。按位置 Get 读取日志；ScanRange 按字节序提供有条数上限的分页，DeleteRange 不读取待删除值。自定义引擎可实现相同可选接口。

v4 清单包含元数据、逻辑尾部和检查点描述；完整检查点单独保存。普通追加原子保存新条目及新尾部，提交只更新清单，不重复编码检查点。安装检查点先写随机新代的数据，条目每批最多 64 条，再以一次引擎原子批次发布清单。发布前失败保留旧代；发布后失败重启使用新代。旧代和未发布代可在重新打开时回收。应用/读日志遇到存储错误后节点停止服务。

旧 v3 引擎日志按最多 64 条一页校验并迁移；旧 v2 镜像仍在新日志没有身份时导入。只有完整链、检查点和提交边界通过验证后才发布 v4。发布时同时写入旧读取器拒绝标记，再回收旧 v3 条目及检查点，避免旧程序读取过期副本。v4 已存在时，损坏或缺少 RangeScanner 都直接报错，不能回退至 v3/v2。

未实现 RangeScanner 的自定义引擎，在没有 v4 数据时保留原 v3 全量参考路径；这条兼容路径不提供有界日志驻留保证。包装内置引擎时，应转发 RangeScanner/RangeDeleter；隐藏 RangeScanner 不能用来打开已升级的 v4 数据。

存储命名空间 v4 与网络/快照镜像版本 v3 是不同层面的版本。旧二进制不能读取 v4；不支持混合版本滚动升级或直接降级。实际数据升级前应保留可恢复的备份。

## 独立分段日志

```go
log, err := replication.OpenSegmentedLog(replication.SegmentedLogOptions{
    Path: "/data/group-a-log",
    SegmentBytes: 16 << 20,
})
// 成功创建 Node 后由 Node.Close 关闭 log；New 失败由调用方关闭。
```

目录由一个进程独占，不与 OpenFileLog 的单文件路径混用，不提供跨进程锁。每条记录包含长度及其反码、SHA-256 和 JSON 内容；固定宽度的位置索引单独落盘。SegmentBytes 是软轮转目标，单条大记录可单独占一段。

Append/SaveMetadata 暂存改变；Sync 先 fsync 数据和索引、保存目录项，再写临时清单、fsync、rename 和目录 fsync。检查点使用独立文件，并在新日志段和检查点完整落盘后发布新清单。清单只引用可恢复前缀，关闭本身不发布暂存操作。

重新打开时只保留清单引用的文件及字节，清除未发布文件/物理尾部。清单引用范围内的缺失、截断、坏校验和、错误位置索引和哈希链都报错，不能被当作未确认尾部丢弃。角色变化截断只改变未提交后缀，后续写入使用新段，不覆盖旧清单仍可能引用的字节。

## 仍保留的限制

- IndexedLogStore.Head 支持不读取后缀的恢复头；LogStore.Load、Snapshot、RecoverySnapshot 仍是显式全量接口。
- 后续已实现默认应用状态存储化及流式检查点、启动恢复和空副本引导，见[存储化 MVCC](11-stored-mvcc-and-snapshots.md)。旧全量 API、非流式后端与内存参考状态机仍可能物化全量状态；存储引擎自身缓存另计。
- 分段日志在内存中保存小型段描述符，数量随未回收段数增长；位置索引和日志负载在磁盘上。清单每次同步仍整体发布，不是无限规模元数据设计。
- 分段后端非流式记录及清单沿用 256 MiB 编码上限；流式检查点状态使用独立原始文件，不受旧单记录限制，但执行流每条编码记录限制 4 MiB。
- OpenFileLog 保留原单文件格式及全量后缀参考实现；NewMemoryLog 本身也保存全部数据。节点可使用 Head 避免自身重复保留后缀，但不会使内存日志具备磁盘资源特性。
- 复制日志回收不回收事务决定、幂等结果或 MVCC 历史。协调一致快照、存储化 MVCC、版本 GC 和流式检查点已进一步实现；在线成员变更、谓词认证及流式 fenced-rejoin 仍是后续工作。

## 验证

workspace/check.sh 执行三个模块的 race 测试和 vet。新增测试禁止节点调用全量 Load、禁止默认引擎调用全量 Scan；覆盖三引擎分页/范围删除、v3 迁移、缺失日志、检查点发布失败和重开、缓存/恢复预算、分段轮转、主从增量追赶、离线回收阻断、保留上限、清单/索引/数据损坏，以及持久确认后和提交前强杀、epoch 截断后的重写。三节点、三分片交错主从的真实 TCP 测试验证了维护循环自动回收全部主从，并在重启后保留跨分片提交和幂等结果。既有跨进程 PREPARE/提交决定恢复与管理冷启动测试继续覆盖默认引擎路径。
