# 多进程 KV：自动故障选主与受控切换

[中文](README.md) | [English](README.en.md)

每个进程承载所有配置分片。所有复制组默认自动检测主故障并选主，没有竞选开关；`-primaries` 仅作为同日志时的初始竞选偏好。运行组使用持久化 WAL，`-dir` 默认为 `data/<node>`，每个进程必须独占自己的目录。

## 启动三个节点

三个终端分别设置相同 PEERS，然后运行对应命令：

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
# 终端 1
go run ./examples/kv -node n1 -listen 127.0.0.1:7101 -dir /tmp/rivulet/n1 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
# 终端 2
go run ./examples/kv -node n2 -listen 127.0.0.1:7102 -dir /tmp/rivulet/n2 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
# 终端 3
go run ./examples/kv -node n3 -listen 127.0.0.1:7103 -dir /tmp/rivulet/n3 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
```

stdout 的就绪消息表示服务已监听；等待初始选举后再提交写入。可以使用单节点演示，但单节点没有副本容错；两投票成员组需要双方在线，推荐三个及以上成员验证故障切换。

## 访问与人工切换

```sh
URLS='tcp://127.0.0.1:7101,tcp://127.0.0.1:7102,tcp://127.0.0.1:7103'
go run ./examples/kv -action put -urls "$URLS" -group a -request req-1 -key hello -value world
go run ./examples/kv -action get -urls "$URLS" -group a -key hello
# 在选定时机把 a 组主权转交 n2；外部控制器可以调用同一 TCP API
go run ./examples/kv -action transfer -urls "$URLS" -group a -target n2
go run ./examples/kv -action status -urls "$URLS" -group a
```

客户端先只读发现当前主，再发送一次操作。停止当前主进程后，剩余多数派自动选主；旧主用原身份和目录重启后自动以从节点追赶。人工 transfer 会先提交切换意图、追平目标，再经多数派投票接任，不改变自动故障检测行为。失败或回复丢失后查询状态，不要假设切换未发生。

可另外启动[独立 manager](../manager/README.md)，采集 a/b/c 的当前主、持久化全局拓扑，并提供 TCP 快照查询。它运行在独立进程中，停止它不影响 KV 组内选主。所有 demo 的功能覆盖与一键验证见[示例索引](../README.md)。

put/delete/result 需要原 request ID。写入超时可能已经提交，查询或重试应复用该 ID。Read/Query 只允许当前主通过多数派屏障执行；`-urls` 支持多个种子地址，单独指定从节点地址无法发现主节点，请提供完整种子列表。

## 复制确认和参数

- `-ack-mode quorum` 默认多数派持久化。
- `-ack-mode count -acks N` 额外等待 N 个从节点；`all` 等全部成员。
- `-ack-mode fixed -ack-nodes n2,n3 -acks 0` 等固定集合全部节点；正数 -acks 等集合内指定数量。候选主自身若在集合内，计入其本地持久化一次。
- `-replication-targets` 限制实际日志目的节点，必须覆盖投票多数派并满足 ACK 条件；控制消息仍发给全部成员。
- `-replica-sources=true` 默认允许从其他从节点补日志，按当前主提供的摘要校验，失败回退主节点。
- `-heartbeat`、`-election-timeout`、`-rank-delay` 调整故障检测和竞选延迟。日志的新旧按最后持久化日志任期和位置判断。

任何确认策略都不能降低组内多数派安全下限。网络少数派无法确认写入或提供强一致主读。投票成员集合固定，不能通过改 peers/删除目录修改原组，暂不支持在线增删投票成员。旧版非空且没有共识配置的 WAL 需要显式迁移。

## TLS 和日志

所有 peers/url 改为 `tls://`，各节点提供 `-tls-ca/-tls-cert/-tls-key`，默认双向认证；服务端证书须有匹配地址的 SAN。外部客户端使用受信任身份，同一服务可通过 VerifyConnection 等方式进一步限制访问。`-tls-server-name` 可指定预期名称，不关闭证书校验。

日志以 JSON 写到 stderr，stdout 保留就绪信息和客户端结果。Info 记录启停、投票、升降主、同步源、快照和 leadership.transfer_*；Debug 记录批次、LSN、提交与 ACK；Warn/Error 记录失败、超时和磁盘异常。不输出业务键值或命令正文。

```sh
go test -race ./examples/kv
```

集成测试覆盖多分片、TCP/mTLS、整组重启、幂等结果、主故障自动接替和旧主恢复。
