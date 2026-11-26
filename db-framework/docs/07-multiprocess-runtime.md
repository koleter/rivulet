# 框架多进程运行与协调器所有权

## 公开入口

同一 db-framework 模块提供三种运行方式：

| 入口 | 用途 | 资源所有权 |
| --- | --- | --- |
| New(Options)，LocalNodeID 为空 | 嵌入式多节点测试/开发 | 运行时打开所有声明节点的监听和引擎 |
| NewServer(ServerOptions{NodeID, Options}) | 一个进程承载一个物理节点 | 只打开本节点监听、引擎与分片副本 |
| NewClient(ClientOptions) | 独立业务进程 | 无本地数据引擎、监听或事务决定状态 |

Database 统一 Execute、Write、Read、Get、Recover、Transaction。单节点服务端的直接事务调用只在本地拥有日志主副本时接受；普通业务应使用 Client，由它定位协调服务。

NodeOptions.Endpoint 是对外公布的 RPC 地址，Address 是本地监听地址，Listener 可以注入已有/TLS 监听器。远端节点只需 ID/Endpoint，不需要 OpenEngine；即使提供远端工厂也不会调用。每个 OpenEngine/OpenLog 调用返回独占分片实例。

ClientOptions 使用 Endpoint 和 ShardRoute，不接受本地存储工厂。模型与 Router 在客户端规划请求；服务器上的 Transactions 决定本地、跨分片和异构功能是否启用。外部资源适配器注册在协调服务端，实际请求使用时才调用，不进行远端版本/能力预检。

Options.Transport 提供 Replica、Coordinator、Serve 接口。RemoteReplica、CoordinatorService、RPCServerOptions、RPCServer 均为公开类型，不要求业务导入 internal。默认 HTTP 实现通过 NewHTTPTransport(HTTPOptions) 注入 Client、Middleware 和管理开关。NodeOptions.Listener 可承载 TLS，Endpoint 需对应实际服务地址。注入对象应保持不可变并满足并发与 context 契约。

## 数据路径

Client.Write → 模型 planner / Router → Request → 日志分片主节点的协调服务 → 各分片当前主节点的参与者 RPC → 原有增量复制和存储。

Client.Read/Get 使用配置的读策略，并从远端 Status 获得实际角色、健康状态和 Applied 位置。静态 ShardRoute 可以仅做角色发现；配置 TopologyProvider 后，每次操作从元数据取得权威 Primary/epoch，并核对远端状态。

启动只创建本地资源，不要求远端节点已上线。可注入静态、持久化和只读 HTTP 拓扑提供者；没有自动成员增减或后台事务恢复。

## 协调器与恢复所有权

多进程模式把协调服务绑定到日志分片当前主节点。只有本地确实拥有可用日志主副本的服务才接受 Execute/Recover；其他节点返回 not_leader。Client 先发现该主节点，再提交一次请求。

默认 transaction.RecoveryGate 对前台 Execute 使用共享准入，对 Recover 使用排他准入。排队的恢复阻止新 Execute，等待已运行的 Execute 返回，然后读取 pending、决定未决事务并重新投递已持久决定。不同 Client 的请求由同一主节点 gate 约束，不是各自加一个互不相关的锁。context 取消可退出等待，不泄漏 gate。

每个协调操作捕获本地日志主副本及 epoch。日志命令通过 ExecuteAtEpoch/QueryAtEpoch 在副本互斥锁内校验，不能在“检查 epoch”和“追加日志”之间穿插角色变化。协调器不使用自动寻找新日志主节点的 Executor；旧主被隔离/改变 epoch 后，旧协调操作不能继续向新主写决定。

已持久决定只允许幂等重投。旧协调器可能已有参与者请求在途；参与者的最终状态和 abort tombstone 阻止延迟 PREPARE 复活。外部 XA/TCC 资源仍须满足各自的幂等与恢复契约；框架 gate 不代替外部资源隔离。

## 重试与缺失参与者

仅发现阶段的状态探测可以继续寻找其他节点。请求已经发到协调器而回复丢失/超时，返回 in_doubt，不透明重发。保留原 ID，使用 Transaction 查询或显式重试。业务拒绝的 Record 与错误一起返回，不能丢弃 abort/done 状态。

事务恢复不跳过未注册或不可达的参与者，不把它们当作完成。部分分支已结束而其他分支缺失时，日志中的最终决定保留，done 保持 false；参与者恢复后继续投递。不存在最终决定的 preparing 事务在取得恢复排他准入后中止。

Client.Backend/Framework.Backend 是低层维护入口，原生 begin/decide/done 操作不自动进入高层 gate。它们仅供可信协议实现或停写维护；自定义协议也不得在前台执行中绕过 gate 启动全局恢复。普通业务使用 Database 接口。

## 管理与切换

RemoteReplica 提供显式状态、快照、checkpoint、flush 和 ChangeRole RPC。HTTPOptions.AllowAdministration 默认 false，关闭快照安装、checkpoint、flush、角色修改；复制通道自己的快照引导仍正常运行。Middleware 由业务保护整个服务。

RemoteTarget 将远端句柄适配到 cluster.Target。Framework.Failover 在单节点模式下为远端成员构造此适配器。真正隔离旧主、提交证据、候选选择和唯一控制权仍由原有控制器及业务提供。启用管理 RPC 不代表已经满足隔离条件。

测试先强杀并回收旧主操作系统进程，再通过远端 status/role RPC 提升候选，Client 根据新角色定位协调服务。仅修改路由或等待心跳超时不能作为等价隔离。

默认保留静态启动。注入 TopologyProvider 后，启动读取权威角色/epoch，框架找到已隔离恢复票据时以 recovering 角色打开旧数据。ManagedFailover 和 RejoinController 支持切换意图、前缀证明及断点续作，详见[拓扑与重新加入](08-topology-and-rejoin.md)。不自动擦盘或回退身份。

## 实际验证

- 新服务端只打开本节点的存储，拒绝由非日志主节点协调。
- 三个独立框架服务进程，多个分片主从交错；分别覆盖一主一从和一主两从。
- 真实跨进程 2PC 正常完成后，进一步在 PREPARE 全部完成或持久 COMMIT 决定之后暂停。
- 第二个独立 Client 的恢复等待活动协调操作，不能提前中止它。
- 强杀协调节点/参与节点、重启，以及在实际隔离后远端切换；恢复锁、决定和最终值。
- 缺失参与者时恢复保持未完成；再次恢复幂等；恢复后继续执行新事务。
- 回复在服务器完成后丢失，客户端只提交一次并返回未知，原 ID 查询/重试不重复生效。
- 通过公开 Transport 注入 TLS 和认证中间件；管理默认关闭。
- 生成项目作为外部 Go 模块编译 Server/Client/Transport/Database 公开契约。
- 保留旧嵌入式、v2 兼容、增量日志、race/vet 检查。

可运行入口见[框架多进程 KV 示例](../examples/clusterkv/README.md)。这不是完整 Redis/图/文件数据库协议，也没有新增全局 MVCC 隔离、动态成员控制面或自动故障仲裁。RPC 大小限制及日志内存边界见[增量日志与恢复](06-incremental-log-and-recovery.md)。
