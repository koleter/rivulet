# 统一内核事务与可选异构事务

## 原生跨模型事务

主线为同一内核中的原生事务。model.Catalog 将多个模型的计划编译为一个 Request，隔离模型键空间，合并同分片分支，复用现有原生协调器、JournalShard、参与分片和恢复机制。不同模型不因为名称或规划方式不同就被视为外部数据库，不要求开启 Heterogeneous。

Local 控制原生事务；CrossShard 控制涉及多个原生分片的请求。同一分片内多个模型只需要 Local，跨分片则需要 CrossShard。当前分支仍为声明点读检查与 KV 修改；目录不自动提供任意执行引擎事务或全局一致读。完整边界见[统一多模型内核](09-unified-multimodel-kernel.md)。

## 开关与按需使用

业务通过公开包 dbplan/framework/transaction 的 txn.Options 的 Local、CrossShard、Heterogeneous 分别控制功能。HeterogeneousOptions 包含 Enabled、Protocol、Participants。New 只检查本地对象和参数；Start 不查询外部数据库版本、参数、能力，也不主动试验 Prepare。

Heterogeneous 是连接域外资源的低优先级可选扩展，零值默认关闭，保留既有接口与按需错误处理。具体外部数据库驱动不作为统一多模型主线的前置条件。

关闭异构功能时返回 feature_disabled；开启后直接执行 Participant.Prepare/Finalize。公开 txn.Resource 提供 Prepare/Commit/Rollback，txn.Adapter 将实际 XA 或 TCC 资源接到协调器。具体数据库连接、驱动和业务语义由适配器注入，本次未对真实外部数据库做认证。

## 内置两阶段提交

协调器实现在 internal/txcoord，协议扩展只依赖公开 transaction.Coordinator 接口，不依赖具体内部类型。

1. BEGIN 将 ID、规范化分支和摘要保存到 journal shard。
2. PREPARE 校验声明点读 revision、锁定依赖和写键，保存 intent，按所选复制策略确认。
3. DECIDE 的 PREPARING 只能第一次变成 COMMITTED 或 ABORTED；执行与恢复以日志实际决定为准。
4. FINALIZE 幂等执行决定；回滚保存墓碑，阻止延迟 Prepare。
5. 全部分支确认后 DONE。

同一 ID 不允许换内容。事务日志、intent、锁和 outcome 的持久性由实际引擎与复制策略决定，Memory 模式不保证重启恢复。

## 错误处理

| 操作结果 | 行为 |
| --- | --- |
| 明确 unsupported/invalid/conflict/aborted | 记录中止，清理所有分支，保留实际操作错误 |
| 超时、断连、未知错误、in_doubt/unavailable | 返回未知，使用同一 ID 重试或恢复 |
| COMMIT 已记录但后续调用失败 | 继续重放 COMMIT，不改回滚 |
| 权威 journal 或所需复制确认不可用 | 不猜测决定 |
| 恢复到明确 PREPARING | 首次决定 ABORT，回滚全部参与者 |

外部适配器的 Finalize 必须支持重复和空回滚，防止晚到 Prepare 复活。XA RECOVER 中找不到某分支不等于它已提交，需要可靠终态/业务幂等证据。Prepare 的锁不按普通 TTL 自动释放。

Recover 重投已有决定，对未决定事务中止。公开框架运行时通过同一日志主节点上的 RecoveryGate 与前台事务互斥；直接使用低层协调器/Backend 时，调用方负责相同的互斥与所有权契约。主节点可能已应用决定却没有收到要求的确认，所以 pending/status 读取也执行复制屏障。

## XA、TCC、Saga、Outbox

XA 与 TCC 使用相同协调决定机制、不同资源语义。TCC 的 Prepare 是 Try，Commit 是 Confirm，Rollback 是 Cancel，资源负责持久预留、幂等、空回滚和防悬挂。

PostgreSQL 提供外部事务管理器使用的 prepared transaction。[官方说明](https://www.postgresql.org/docs/current/sql-prepare-transaction.html) MySQL 的 XA 连接与恢复行为因版本/设置而异。[XA 状态](https://dev.mysql.com/doc/refman/8.0/en/xa-states.html) OceanBase 内部跨节点事务不直接证明外部 XA 可用。[XA 说明](https://en.oceanbase.com/docs/common-oceanbase-database-10000000001105877) 按用户要求，这些差异在实际资源调用中处理，不做启动预检。

Saga 是独立 NewSaga API：保存前进/补偿检查点，失败从当前尝试步骤逆序补偿。Do/Undo 必须支持重复、空补偿和晚到操作，进程可能在副作用之后、检查点之前退出。Saga 有中间可见状态；持久恢复需要持久引擎与 namespace 单活 owner。

Outbox 在同一 Engine 的原子 batch 中保存业务 Update 与事件；投递成功后删除事件，崩溃可重复投递。Inbox 将接收变化与去重标记原子写入。每 namespace 单活 owner。它是至少一次投递加去重，不是异构原子提交。

Redis MULTI/EXEC、普通 S3 Put 不能被伪装为通用外部 XA。缓存投影可用 Outbox；文件/对象数据可先写不可变 blob，再事务性发布 manifest，失败回收孤儿数据。[Redis 事务](https://redis.io/docs/latest/develop/using-commands/transactions/)

## 保证边界

原生协议提供共同决定、幂等落地、声明点读校验和锁。不同分片分别应用，两个普通 Get 不产生共同快照。2PC/XA 不自动提供全局可串行化。本地 MVCC、原子提交、复制持久性、切换证据及外部资源原生隔离分别表达。

实际测试覆盖多节点跨分片事务、全节点重启、已决定/未决定恢复、决定应答丢失、执行/恢复竞争、按需 unsupported、异构关闭时零远端调用、Saga 补偿重启及 Outbox 重投去重。
