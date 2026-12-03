# Demo 功能覆盖

[中文](README.md) | [English](README.en.md)

在模块根目录运行。demo 共用标准库和本模块，没有外部服务依赖。独立运行的短示例使用临时目录、随机端口，结束时清理资源；KV 和 manager 使用显式配置和独占数据目录，适合分终端运行。

## 一键验证

```sh
sh examples/check.sh
```

脚本执行全模块 race 测试和 vet。每个短 demo 都有运行测试，测试中的断言验证业务值、状态转换或失败条件；KV 测试启动真实数据节点子进程，manager 测试启动独立管理子进程，验证切主、故障接替、管理进程强杀重启及 mTLS。

这里只覆盖当前支持的功能和关键失败路径，不代表所有参数组合、生产环境或故障模型均已验证。

## 功能与入口

| 功能 | Demo / 验证入口 |
| --- | --- |
| 成员注册、标签、心跳、排空、超时 Suspect、Leave | `go run ./examples/workers` |
| 成员持久化、进程代次、拒绝旧 Session/Generation | `workers` 重新打开注册表并验证旧心跳和已离开会话被拒绝 |
| 状态机、TCP 一主多从、日志持久化、请求幂等 | `go run ./examples/counter`；[KV](kv/README.md) |
| 多组共存、交错主从、当前主发现、业务读写及请求结果查询 | KV 的 `serve/put/delete/get/result/status` 命令 |
| 预投票、自动选主、主故障接替、少数派拒绝读写 | KV 故障测试；`go run ./examples/policies` |
| 指定目标的计划内主权转移 | `counter`；KV 和 manager 的 `transfer` 命令 |
| Quorum、Count、All、Fixed 任意 N / 全集合确认 | `policies`，每种策略都在真实 TCP 组三副本执行写入 |
| 复制目标集合与 ACK 集合分离；超时取消、Wait | `policies` 的 `ReplicationTargets` 与 Wait 场景 |
| Direct/Cascading 链路规划、Priority 回执策略、Received/Durable/Applied 条件 | `policies` 中的独立辅助接口示例，不改变运行组协议 |
| 分段 WAL、索引读取、缓存及保留上限、恢复预算、Maintain 回收 | `go run ./examples/segmented`；整组重启后验证值仍为 32 |
| 流式状态机、流式检查点、离线副本跨日志回收恢复 | `go run ./examples/recovery`；等待旧副本安装新检查点 |
| 其他从节点补日志、回退主节点 | KV 默认 `-replica-sources=true`；`replication/election_test.go` 验证实际 FetchEntries 路径 |
| 归档导出、字节预算、限速配置、大小与校验和验证、离线恢复状态机 | `recovery`；恢复后验证值为 17 且保留幂等记录 |
| 全局拓扑采集、revision CAS、持久化、TCP 快照查询 | [独立 manager](manager/README.md)，连接实际 KV 进程 |
| 拓扑变更传播、管理服务停止不影响组内选主和写入、单活文件锁 | manager 集成测试；`go test -race ./examples/manager` |
| TLS/mTLS、证书验证、拒绝无身份客户端、结构化日志 | KV 的 TLS 命令；KV 与 manager 的 mTLS 集成测试 |
| 人工 / 计划内 / 自动隔离切换，提交证据，优先级，持久 epoch | `go run ./examples/controllers`，使用持久化业务服务适配器 |
| ManagedFailover、SwitchTicket、维护状态释放、回复丢失后 Resume | `controllers`，保存角色后故意丢失回复，重开拓扑继续操作 |
| RejoinController 隔离、同步、证据校验、授权激活 | `controllers`，恢复旧主为从节点并核对业务数据 |
| PlacementController 整组放置变更、复制新成员、冻结写入、发布、恢复 | `controllers`，配置保存后故意丢失回复，Resume 后验证新副本数据 |
| 有界、带权均衡规划与执行，保留副本数和 ACK 策略 | `controllers` 调用 PlanBalance 并实际执行返回计划 |
| 不可变 StaticTopology、拒绝过期 revision、内存管理锁 | `controllers` |

## 独立管理进程

先按 [KV README](kv/README.md) 启动 n1/n2/n3，各进程承载 a/b/c 三组，再启动第四个终端：

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
go run ./examples/manager -peers "$PEERS" -groups a,b,c -dir /tmp/rivulet/manager
```

第五个终端：

```sh
go run ./examples/manager -action snapshot
go run ./examples/manager -action transfer -group a -target n2
go run ./examples/manager -action snapshot
```

`transfer` 通过节点的 TransferLeadership 协议执行，采集循环随后更新拓扑。第二次 snapshot 可能早于下次采集；等待下一轮后再查。manager 不分配复制组任期，也不代替组内投票。详细的故障、重启和 TLS 操作见 [manager README](manager/README.md)。

## 通用控制器与运行复制组的边界

`controllers` 中的服务是演示用的业务适配器：持久化状态和业务值，写入路径检查隔离标志，实际复制数据到新成员。它展示调用方应如何实现 Target、Fencer、RejoinBackend 和 PlacementBackend，并非另一套投票复制实现。

公开的 `replication.New` 始终启动固定成员的自动选主。当前不能通过原始角色、恢复票据、归档安装或放置控制器绕过共识协议，也不支持在线增删投票成员。`policies` 验证非持久 ACK、自动降级及原始恢复参数被拒绝；`recovery` 验证运行副本拒绝直接安装恢复归档。底层兼容存储/恢复 API 的成功路径由 `replication/*_test.go` 中的存储层测试覆盖，demo 不暴露测试专用构造器，也不把这些路径称为在线扩缩容。
