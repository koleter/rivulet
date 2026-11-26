# 模块、策略与开源复用

## 组织与依赖

根目录保留 db-storage、db-cluster、db-framework 三个 Go 模块。独立库按跨项目复用边界划分；框架公开扩展包与 internal 运行组件在同一模块中按包组织。完整目录和迁移表见 [架构总览](00-architecture.md)。

统一多模型内核是主线：多个模型与协议通过同一事务、分片和恢复机制运行；数据库项目提供可组合的业务组装。异构资源桥属于默认关闭的低优先级扩展，详见[实施边界](09-unified-multimodel-kernel.md)。

两个独立库互不依赖，也不反向依赖框架。db-storage 仅有存储引擎第三方依赖；集群模块（含复制子包）仅使用标准库。框架公开 api 为模型、策略和事务扩展提供公共契约；数据库执行、复制适配、内置协调器和专用 RPC 放在 internal。

业务参数仍通过 Options/接口传入。注入对象创建后保持不可变，并满足接口的并发契约。框架没有配置文件读取器和远端事务启动预检。

## 接口与具体实现

| 变化维度 | 接口 | 实现 |
| --- | --- | --- |
| 存储 | storage.Engine | Memory、Bolt、Pebble；Get/Scan、原子 Write、Persistent |
| 复制日志 | replication.LogStore | MemoryLog、FileLog；框架默认复用 Engine 的按条目适配器 |
| 本地隔离 | mvcc.Policy | ReadCommitted、Snapshot、Serializable；后者认证点读和前缀谓词 |
| 复制确认 | replication.AckPolicy | Count(0)、Count(1)、Count(N)、All、Priority 固定候选 |
| 确认条件 | replication.Condition | Received、Durable、Applied |
| 超时 | replication.TimeoutPolicy | ReturnUnknown、Wait、Degrade；降级的低层结果带 Degraded |
| 拓扑 | replication.Topology | Direct、Cascading；级联由从节点继续转发 |
| 分片路由 | routing.Router | Static rendezvous、Range、Explicit |
| 读路由 | routing.ReadPolicy | PrimaryRead、ReplicaRead、LowestLatency、SessionRead |
| 放置 | placement.Policy | RoundRobin、Weighted、LoadAware、FailureDomain |
| 拓扑元数据 | cluster.TopologyProvider / TopologyStore | StaticTopology；StoredTopology 复用 Memory/File Store；只读 HTTP |
| 重新加入 | cluster.RejoinBackend | 框架恢复后端，业务注入幂等进程启动；状态机在 RejoinController |
| 候选选择 | cluster.PromotionPolicy | CommittedPrefix、Priority |
| 切换 | cluster.FailoverController | ManualFenced、Planned、AutomaticFenced |
| 所有权 | cluster.Authority | MemoryAuthority、DurableAuthority，均要求单活 |
| 检测 | cluster.FailureDetector | 可注入 Probe/次数/超时的 Heartbeat |
| 提交协议 | txn.Protocol | TwoPhaseCommit、XA、TCC；共用决定机制，资源语义不同 |
| 事务参与者 | txn.Participant / Resource | 原生分片使用 native.Participant；域外可选 txn.Adapter，无远端启动预检 |
| 补偿与事件 | Saga / Outbox / Inbox | 持久检查点、逆序补偿、至少一次投递、接收去重 |
| 通信 | Peer / Executor | HTTP Client/Server，实际 TCP，按分片分发 |
| 模型 | framework/model.Plugin | KV planner；Catalog 注册、隔离并合并多个模型计划 |
| 模型点读 | model.Keyer / NamedKeyer | KV Key、Catalog.KeyFor；复杂查询由模型自己的规划器实现 |

ACK 只计从节点。All 使用固定成员集合，Priority 等待前 N 个指定候选，不会因健康状态自动缩小要求或替换成员。多数 ACK 并不提供选举或脑裂保护。实际日志后端非持久化时不能声明 Durable。

## 日志、可见性与代价

日志包含 LSN、epoch、前缀摘要、命令与摘要。主节点保存 intent，复制并满足前置条件后应用本地状态，再发送提交边界并等待所选条件。Received 用于允许弱保证的模式；Durable 要求保存日志及提交边界；Applied 要求完成应用。

Get/status/pending 等主节点读取也满足配置的确认屏障，避免恢复器依据只在主节点存在的决定推进事务。Count(0) 不等待从节点，由 Flush 后台追赶。同步超时返回 in_doubt；Degrade 是业务显式选择的弱化策略。高层事务的持久性随全部参与者与复制策略变化，不能将弱策略当成严格事务。

默认路径按条目保存日志/元数据，复用 Engine 原子 batch；独立集群模块还提供内存和文件 LogStore。重启以检查点与已提交后缀恢复，断线按接收位置发送缺失批次。检查点确认所有配置副本已应用后回收日志；无法证明非空副本提交前缀一致时拒绝快照覆盖。详情见[日志与恢复](06-incremental-log-and-recovery.md)。

## 放置与切换

一个 Server 承载多个 shard，每个 shard 独立选择主从、epoch、拓扑、ACK 和读策略。可直接指定放置，或注入 Placement 并提供真实 Host/Zone/容量/负载。交错部署分散主写和故障接管压力；后台恢复仍需容量余量。

ManualFenced 执行隔离旧主 → 读取证据 → 选择候选 → 获取新 epoch → 更新可用从节点 → 提升。Planned 在此前调用 Drain/CatchUp；AutomaticFenced 增加故障检测，仍执行全部隔离和证据步骤。新主使用明确的 Promotion 复制选项，不会因原来是从节点就退化成 Count(0)。

AllSurvivors 要求检查所有可能确认过写入的从节点；缺一个就拒绝证明。业务可提供更强提交证书。Authority 是单活所有权服务，不是多活仲裁协议。DurableAuthority 保存单活服务的 epoch，不解决其多活竞争。低层 ChangeRole 由管理调用者保证先隔离及证明；单改路由不够。[PostgreSQL failover](https://www.postgresql.org/docs/current/warm-standby-failover.html)

ManagedFailover 可用持久拓扑 CAS 保存 SwitchIntent 并预留 epoch，角色回复丢失后可 Resume；RejoinController 保存隔离、同步和激活阶段。recovering 角色不承担读写和 ACK，无法证明的已提交前缀不自动覆盖。元数据由单活管理所有者写入，在线成员集合改变在当前实现中拒绝。详见[拓扑与重新加入](08-topology-and-rejoin.md)。

## 开源复用

实际复用 [bbolt v1.4.3](https://github.com/etcd-io/bbolt) 与 [Pebble v1.1.5](https://github.com/cockroachdb/pebble)，分别提供 B+tree 与 LSM 持久引擎；通信使用标准库。bbolt 名称中的 etcd 不表示运行 etcd 或其复制协议，运行依赖不含 Raft 实现。

确认维度参考 [PostgreSQL 同步复制](https://www.postgresql.org/docs/current/runtime-config-replication.html) 和 [MySQL 半同步](https://dev.mysql.com/doc/refman/8.4/en/replication-semisync.html)，框架不默认超时降级。异步复制切换仍可能丢失已确认写入。[Redis Sentinel](https://redis.io/docs/latest/management/sentinel/)

调研中的 TiKV、NebulaGraph、Neo4j 等用于比较，不作为默认底座。后续 SDK/服务适配仍需核实无 Raft 要求、许可证和实际能力；DTM/Seata、文件/对象服务没有被隐式启动。

## 本地 MVCC

db-storage/mvcc 提供独立事务 API，一个 Store 独占 namespace，原子保存版本、时钟和 outcome。Snapshot 校验写冲突；Serializable 额外认证点读及前缀谓词，采用保守中止。

当前没有将它冒充为通用 2PC 的全局隔离。KV planner 使用声明点读版本和 prepared 锁，没有全局一致读时间戳。跨分片 MVCC 仍需共同读版本、分布式认证与安全 GC。

## 通用复制与集群维护的适配边界

复制包接收 []byte、StateMachine、LogStore（以及旧 StateStore 路径），内置内存/文件日志与 HTTP 子包。集群根包定义共享 Status/Role/Target/StateStore，负责成员注册、心跳、排空、离开及超时观察。它们共用一个 go.mod，不依赖数据库框架或存储模块。

数据库命令解码、只读判断、execution.Machine 和引擎日志适配位于 db-framework/internal/replica。复制节点直接满足 cluster.Target；cluster_adapter.go 保留便捷入口。通用持久性由实际日志后端决定；非数据库项目可独立使用集群模块。

## 框架内部位置

公开策略实现位于 policy/routing 和 policy/placement；模型位于 model，协议和资源扩展位于 transaction。内置状态机位于 internal/execution，数据库复制适配位于 internal/replica，2PC 实现位于 internal/txcoord，数据库 RPC 位于 internal/transport。它们不再维护独立 go.mod。

db-cluster/replication 接收通用字节与状态机，直接复用集群根包的 Status/Role/Target/StateStore；框架只负责数据库命令适配。
