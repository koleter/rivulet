# 独立管理程序示例

[中文](README.md) | [English](README.en.md)

此程序把框架的管理 API 组装成独立可执行文件。它负责初始化/提供只读拓扑、查看状态、受控切换、切换续作和旧副本重新加入。数据进程继续使用 [clusterkv](../clusterkv/README.md)。两者都由业务 Go Options 配置，命令行参数只负责构造这些结构体，没有配置文件。

## 构建与初始化

在 db-framework 目录执行：

```sh
go build -o /tmp/dbplan-manager ./examples/manager
go build -o /tmp/dbplan-clusterkv ./examples/clusterkv
/tmp/dbplan-manager -action init -state /tmp/dbplan-control/topology.state -followers 1
/tmp/dbplan-manager -action serve -state /tmp/dbplan-control/topology.state -listen 127.0.0.1:7300
```

init 只允许空状态，重复执行会返回 revision 冲突。默认三个节点为 n1/n2/n3（7201/7202/7203），三个分片为 a/b/c，主节点交错部署；followers 支持 1 或 2，服务和管理初始化必须一致。默认要求持久存储；内存演示初始化需加 durable=false。

在三个终端分别启动数据节点，替换 node 与 dir：

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-data/n1 -followers 1 -admin -maintenance -topology-url http://127.0.0.1:7300
```

数据进程的 maintenance 参数选择 framework.MaintenanceStartup。正常分片照常服务；存在未完成切换的分片只开放管理操作，拒绝业务读写和复制 ACK；已隔离的旧主停留在 recovering，其他分片可独立启动。默认 StrictStartup 仍拒绝未完成切换。新空盘不能被当作原幸存副本续作。

## 操作

```sh
/tmp/dbplan-manager -action status -state /tmp/dbplan-control/topology.state
/tmp/dbplan-manager -action switch -state /tmp/dbplan-control/topology.state -group a -epoch 1 -required 42 -platform-url http://127.0.0.1:7400
/tmp/dbplan-manager -action resume -state /tmp/dbplan-control/topology.state -group a -platform-url http://127.0.0.1:7400
/tmp/dbplan-manager -action rejoin -state /tmp/dbplan-control/topology.state -group a -node n1 -operation rejoin-a-n1-001 -platform-url http://127.0.0.1:7400
```

42 只是示例，必须替换为业务能够证明的最低提交位置，不能直接照抄。新切换必须显式传 epoch（status 中观察到的当前 epoch）和 required；Manager.Switch(ctx, group, expectedEpoch, requiredCommit) 重复相同 epoch 时续作原切换，避免误隔离新主。框架 API 也允许注入其他 CommitEvidence 实现。resume 读取已持久化的 RequiredCommit 和 epoch，不重新选主或申请 epoch。rejoin 重试必须使用相同 operation ID。

## 业务平台契约

本示例不内置进程托管器。platform-url 必须由业务提供，暴露以下接口：

| 请求 | 返回 HTTP 200 前必须完成 |
| --- | --- |
| POST /fence?node=ID&epoch=E | 确认该物理节点的旧写入者已不能继续写；仅改路由或观察超时不足以满足条件 |
| POST /start?node=ID&epoch=E | 按最新拓扑及维护启动策略启动节点，等待管理 RPC 就绪；E=0 表示从拓扑读取 epoch |

操作须幂等，并遵守调用取消。重新加入流程先 fencing，平台必须重新启动进程以读取真实 RejoinPlan，不能把已停留在 park 隔离票据的进程直接当作当前 rejoin 进程。正常切换续作只启动幸存成员，旧主通过 rejoin 恢复。需要认证/TLS 时，在业务中注入 Transport、HTTP Client、Middleware 和 Listener。

## 崩溃恢复与所有权

业务接口为 framework.NewManager(ManagerOptions)。ManagerOptions 注入 Store、ManagementOwnership、Transport、Fencer、Promotion、Evidence、Rejoin 和可选 Start。每个写操作获取完整操作范围的所有权；并发命令通过同一 state.lock 串行执行，进程强杀后操作系统释放锁。不要删除/替换正在使用的锁文件。只读 serve/status 不获取写锁，可与写命令并行。

FileOwnership 支持 macOS/Linux/BSD 的本机本地文件系统；所有写入者须使用同一个稳定锁路径。它不提供多机选主或隔离，多机部署应注入满足同等独占契约的 ManagementOwnership。MemoryOwnership 仅适用于单进程开发。框架未引入 Raft。

冷启动保留原角色变更证据。切换角色全部确认后，先持久化 LastSwitch 发布凭据，再释放维护节点；发布后释放前崩溃，可从该凭据继续。旧主仍需完成前缀验证、同步和激活。恢复不降低原 ACK 要求；一主一从中旧副本缺失时，写入仍可能不可用。

## 验证

```sh
go test -race -run TestColdSwitchRecoveryAcrossAllProcessDeaths .
sh workspace/check.sh
```

测试覆盖一主一从/多从，在角色变更前、变更后、发布前、发布后强杀管理及全部数据进程，验证原 epoch 续作、管理锁释放、业务/ACK 隔离、PREPARE 锁和提交决定保留、重新加入后事务恢复。
