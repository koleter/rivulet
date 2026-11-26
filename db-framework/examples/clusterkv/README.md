# 框架多进程 KV 示例

[中文](README.md) | [English](README.en.md)

每个服务进程通过 framework.NewServer 只打开本节点的分片；独立客户端通过 framework.NewClient 访问集群。示例直接使用框架的模型、跨分片事务和恢复入口。

## 启动服务

在 db-framework 目录构建：

```sh
go build -o /tmp/dbplan-clusterkv ./examples/clusterkv
```

在三个终端分别启动，替换下表的 node 和 dir；默认端口由 peers 指定：

| node | dir | 地址 | 主分片 |
| --- | --- | --- | --- |
| n1 | /tmp/dbplan-framework/n1 | 127.0.0.1:7201 | a |
| n2 | /tmp/dbplan-framework/n2 | 127.0.0.1:7202 | b |
| n3 | /tmp/dbplan-framework/n3 | 127.0.0.1:7203 | c |

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-framework/n1
```

默认每个节点承载三个分片，每个分片一主两从，写入等待一个从节点的 Durable 确认。省略 dir 使用内存与 Applied 确认。一主一从模式为所有服务和客户端加上 followers=1；单节点模式需同时指定 peers、primaries、followers=0、acks=0。

peers 默认为 n1=http://127.0.0.1:7201,n2=http://127.0.0.1:7202,n3=http://127.0.0.1:7203，primaries 默认为 a=n1,b=n2,c=n3。可通过同名参数替换。最小字典序分片是事务日志分片，默认 a。参数由示例业务组装为 Go Options，没有业务配置文件。

## 客户端

```sh
# 使用 KV 模型规划和路由
/tmp/dbplan-clusterkv -action write -request put-1 -key hello -value world
/tmp/dbplan-clusterkv -action read -key hello

# 明确给 a/b/c 各写一个键，使用真实跨进程 2PC
/tmp/dbplan-clusterkv -action transaction -request cross-1 -value approved
/tmp/dbplan-clusterkv -action read -shard a -key hello-a
/tmp/dbplan-clusterkv -action read -shard b -key hello-b
/tmp/dbplan-clusterkv -action read -shard c -key hello-c
/tmp/dbplan-clusterkv -action status -request cross-1
/tmp/dbplan-clusterkv -action recover
```

transaction 子命令通过底层 Request 明确指定分片及 hello-分片 键；读取这些键需显式 shard。write/read 默认使用 KV 模型路由。值在底层 api.Result 中按字节编码，JSON 输出为 base64。

客户端不打开引擎或监听端口。Execute/Recover 发送到日志分片当前主节点，同一服务端 gate 保护全部客户端，恢复不会进入正在执行的事务。每个协调操作绑定日志主节点 epoch，旧协调器不能追随新主继续修改决定。

未知结果通过原 request 查询或重试，客户端不自动重发可能已经执行的请求。暂时查不到结果不是最终中止证据。

## 重启与受控管理

可停止/强杀某个服务，再以相同目录和身份重启。参与者缺失时恢复保留未完成状态，不跳过它；恢复完成后重复调用 recover 不会重复提交。

此示例不自动选主。需要远端 checkpoint 等管理操作时，启动服务显式添加 admin：

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-framework/n1 -admin
/tmp/dbplan-clusterkv -action checkpoint -node n1 -shard a
```

管理 RPC 默认关闭；业务可通过 HTTPOptions.Middleware、Client 与 NodeOptions.Listener 接入认证和 TLS。受控切换仍要求实际隔离旧主和提交证据，admin 开关不替代这些条件。角色/epoch 变化后，重启 Options 必须匹配持久状态；旧节点重新加入仍需业务安排隔离与恢复。

## 使用权威拓扑

服务端和客户端可添加 topology-url，例如 -topology-url https://control.example/topology，使用同一只读元数据服务。没有此参数时保留原来的静态部署方式。管理程序通过 Go Options 组装 ManagedFailover 和 RejoinController，示例不内置未经平台隔离的自动接管命令。

[持久拓扑与重新加入](../../docs/08-topology-and-rejoin.md) 包含初始化、恢复进程的 Start 回调和断点续作。完整自动验收可执行 go test -race -run TestDurableTopologyRejoinResumesAcrossManagerAndReplicaProcessKill .（在 db-framework 目录）。

[独立管理程序](../manager/README.md) 提供 init/serve/status/switch/resume/rejoin。需要冷启动续作时，为数据服务加上 maintenance 参数并使用权威拓扑；未完成切换的分片仅开放控制接口，其他健康分片照常启动。没有该参数时沿用 StrictStartup。维护状态持久化，角色变更本身不会解除业务/ACK 隔离，必须确认 LastSwitch 发布凭据。

## 验证

```sh
go test -race -run 'TestMultiprocess|TestRemote|TestPublicTransport' .
```

测试覆盖三个独立框架进程、一主一从/多从、协调/参与节点强杀、活动事务与恢复互斥、持久提交不反转、真实进程隔离后通过远端 Target 切换并恢复，以及回复丢失、TLS 和管理默认关闭。
