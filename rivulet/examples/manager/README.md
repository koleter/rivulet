# 独立拓扑管理 Demo

[中文](README.md) | [English](README.en.md)

这是一个独立运行的管理进程，连接多个主从复制组，周期性探测当前主，将确认过的拓扑保存到 FileStore，再通过 topologytcp 发布只读快照。它可以和数据节点分别启动、停止、重启。

示例限定每个进程都承载全部配置组，所有组使用相同的固定投票成员，与 [KV demo](../kv/README.md) 一致。它校验节点身份和成员配置摘要；`-peers` 必须提供完整成员，不能当作少量发现种子。

## 运行

在模块根目录，先在三个终端启动 KV：

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
# 三个终端分别运行其中一行，先设置相同 PEERS。
go run ./examples/kv -node n1 -listen 127.0.0.1:7101 -dir /tmp/rivulet/n1 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
go run ./examples/kv -node n2 -listen 127.0.0.1:7102 -dir /tmp/rivulet/n2 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
go run ./examples/kv -node n3 -listen 127.0.0.1:7103 -dir /tmp/rivulet/n3 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
```

第四个终端设置相同 PEERS，然后启动 manager：

```sh
go run ./examples/manager -listen 127.0.0.1:7100 -dir /tmp/rivulet/manager -peers "$PEERS" -groups a,b,c -interval 500ms
```

首次启动等待所有组出现可确认的主，然后 stdout 输出就绪 JSON：`{"URL":"tcp://127.0.0.1:7100"}`。诊断和 revision 变化写 stderr。重新启动时可先提供持久化的最后已确认快照。

第五个终端操作：

```sh
go run ./examples/manager -action snapshot -url tcp://127.0.0.1:7100
go run ./examples/manager -action transfer -url tcp://127.0.0.1:7100 -group a -target n2
go run ./examples/manager -action snapshot -url tcp://127.0.0.1:7100
```

transfer 读取拓扑取得组成员地址，通过节点 TransferLeadership 发起受控切换；不会直接改拓扑授予主权。若 n2 已经是主，转给自身可幂等完成。采集循环确认新主后才增加 revision，因此紧接 transfer 的查询可能仍是前一轮视图。

## 故障与重启验证

1. 查询 snapshot，找出某组的当前主，停止相应 KV 进程。
2. 组内多数派自行选主，manager 在后续采集中发布新主和新任期。
3. 使用原参数、原数据目录重启旧主；它通过组内协议追赶。
4. 停止 manager，KV 仍可通过多个种子地址发现主并继续读写；重启 manager，revision 不重置。
5. 停止两个数据节点；无法确认多数派时，manager 保留最后确认的组视图，stderr 报告观察失败，不将“探测超时”解释为新主授权。

快照是最后确认的信息，不是租约、实时可用性保证或写授权。业务客户端仍须处理 NotPrimary、网络错误及未知写入结果。即使采集时通过了多数派屏障，返回快照后仍可能发生切主。

同一个管理目录由 FileOwnership 在进程整个生命周期独占；第二个 manager 使用相同目录会等待锁。强杀释放本机文件锁，之后可用原参数重启。此 demo 不提供多机管理服务选主；不同机器的本地锁不能互相协调。不要使用 manager 的拓扑文件驱动通用 controllers demo，两者的生命周期模型不同。

## mTLS

沿用 KV 的集群 CA 和节点证书设置，所有 peer URL 和查询 URL 改成 `tls://`。manager 既是 RPC 客户端又是拓扑服务端，证书需要对应地址的 SAN、客户端及服务端用途：

```sh
go run ./examples/manager -peers "$TLS_PEERS" -groups a,b,c -dir /tmp/rivulet/manager-tls \
  -tls-ca ca.pem -tls-cert manager.crt -tls-key manager.key
go run ./examples/manager -action snapshot -url tls://127.0.0.1:7100 \
  -tls-ca ca.pem -tls-cert client.crt -tls-key client.key
go run ./examples/manager -action transfer -url tls://127.0.0.1:7100 -group a -target n2 \
  -tls-ca ca.pem -tls-cert client.crt -tls-key client.key
```

两条通信链路都验证证书，不允许 TLS 配置与明文地址混用。集成测试生成临时 CA/证书，验证采集、拓扑查询、主权转移，以及无客户端证书时被拒绝：

```sh
GOWORK=off go test -race ./examples/manager
```
