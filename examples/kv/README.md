# 多进程 KV 复制示例

[中文](README.md) | [English](README.en.md)

这是 rivulet 内的验收示例，不是独立数据库项目。不依赖 db-framework；每个进程可以承载多个分片，各分片主从交错部署。业务将命令行参数组装为 Options，库不读取业务配置文件。

## 启动三个进程

在 rivulet 目录构建：

```sh
go build -o /tmp/dbplan-kv ./examples/kv
```

分别在三个终端运行以下命令，按表格替换 node、listen 和 dir：

| 进程 | node | listen | dir | 主分片 |
| --- | --- | --- | --- | --- |
| 1 | n1 | 127.0.0.1:7101 | /tmp/dbplan-kv-data/n1 | a |
| 2 | n2 | 127.0.0.1:7102 | /tmp/dbplan-kv-data/n2 | b |
| 3 | n3 | 127.0.0.1:7103 | /tmp/dbplan-kv-data/n3 | c |

```sh
/tmp/dbplan-kv -node n1 -listen 127.0.0.1:7101 \
  -dir /tmp/dbplan-kv-data/n1 \
  -peers 'n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103' \
  -primaries 'a=n1,b=n2,c=n3' -acks 1
```

每个进程都承载 a/b/c；每个分片一主两从。文件模式要求一个从节点的 Durable 确认。省略 dir 选择非持久化内存，条件为 Applied；acks 仍由业务指定。一主一从可只列出 n1/n2，并配置 a=n1,b=n2。单节点演示使用 acks=0。

## 访问、检查点与恢复

```sh
/tmp/dbplan-kv -action put -group a -request order-1 -key hello -value world
/tmp/dbplan-kv -action get -group a -key hello
/tmp/dbplan-kv -action result -group a -request order-1
/tmp/dbplan-kv -action status -group a
/tmp/dbplan-kv -action flush -group a
/tmp/dbplan-kv -action checkpoint -group a
```

默认客户端地址为 tcp://127.0.0.1:7101。访问 b/c 的主节点时指定 url 为 7102/7103 的地址。从节点读取可指定 min-lsn。put/delete 必须携带 request；重复同一命令返回原结果，复用 ID 发送不同命令报错。

超时后使用原 request 查询或重试。Known=false 只表示当前不可见，不代表以后不会提交。不要生成新 ID 重复执行未知操作。

记录进程启动时输出的节点信息。可以停止或强杀副本，然后用相同命令、目录和身份重启；后续写入或 flush 会补齐日志。checkpoint 要求所有配置副本在线并应用提交位置，离线副本会阻止回收。

此示例没有自动选主。停止主进程会使该分片停止接受主写；再次启动可恢复。受控切换通过 cluster 控制器的测试验证，业务接入时仍需真正的 fencing 和提交证据。数据目录、角色和 epoch 的变更不能用来绕过旧主隔离。

## TLS 与双向认证

服务端和节点间复制共用 TCP 传输。准备可信 CA 文件 `ca.crt`，为每个节点签发独立证书及私钥，证书 SAN 必须包含连接使用的主机名/IP，且支持 serverAuth/clientAuth；外部客户端使用具有 clientAuth 用途的证书。以下文件名表示你准备的文件，不是仓库内置密钥。

单节点 mTLS 演示（不带 dir 时使用内存）：

```sh
/tmp/dbplan-kv -node n1 -listen 127.0.0.1:7101 \
  -tls-ca ca.crt -tls-cert n1.crt -tls-key n1.key
```

另一个终端使用客户端证书访问：

```sh
/tmp/dbplan-kv -action put -group a -request order-1 -key hello -value world \
  -url tls://127.0.0.1:7101 \
  -tls-ca ca.crt -tls-cert client.crt -tls-key client.key
```

三个节点的部署中，把前面的 peers 全部改为 `tls://`，每个进程附加自己的 `-tls-ca/-tls-cert/-tls-key`。指定 tls-ca 后，省略 peers/url 时自动选择本地 `tls://127.0.0.1:7101`；显式提供的明文地址会被拒绝。默认要求双向认证；仅需验证服务端时，可给服务端增加 `-tls-client-auth=false`，此时外部客户端仅提供 tls-ca 即可。tls-server-name 可指定预期服务端 DNS 名称，默认使用地址中的主机名；它不关闭证书验证。

普通请求使用连接池和 3 秒传输超时。网络错误不会自动重发写命令，仍应使用原 request 查询结果或重试。原 HTTP 接口已移除，节点地址须使用 tcp:// 或 tls://。

## 自动验收

```sh
go test -race ./examples/kv ./replication/...
```

测试启动三个独立操作系统进程，验证多分片交错部署、离线副本期间写入、恢复追赶、全部进程强杀重启、幂等结果恢复，以及从节点拒绝自行提升。

`go test ./examples/kv -run 'TestKVProcessesTCPAndMTLS|TestLoadTLSValidation'` 独立验证 TCP/mTLS 三进程复制和证书参数，不依赖文件持久化。当前 Windows 上既有的目录 fsync 会返回 Access is denied，持久化验收需要支持目录 fsync 的运行环境；竞争检测还需要可用的 C 编译器。
