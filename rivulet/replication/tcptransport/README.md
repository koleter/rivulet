# TCP 复制传输

[中文](README.md) | [English](README.en.md)

此包替代原 `httptransport`，直接通过 TCP 交换带版本和长度边界的二进制消息。RPC 封装和结构化载荷不使用 JSON，字节载荷不经过 Base64；协议不包含 HTTP。它实现 `Peer`、`CheckpointPeer` 和 `RecoveryArchiver`，可直接注入 `replication.Options.Downstream`。

## 基本用法

```go
server, err := tcptransport.Start(tcptransport.ServerOptions{
    Address: "127.0.0.1:7101",
    Groups: map[string]*replication.Node{"orders": node},
})
if err != nil { return err }
defer server.Close(context.Background())

client := tcptransport.NewClient(tcptransport.ClientOptions{
    URLs: []string{server.URL()}, Group: "orders",
})
defer client.Close()
status, err := client.Status(ctx)
```

地址必须是 `tcp://host:port` 或 `tls://host:port`。一个服务可以承载多个复制组。除 Execute 可以配置多个候选节点外，其余操作要求一个明确的节点地址。

## TLS 与 mTLS

通过 `tls.LoadX509KeyPair` 读取身份，使用 `x509.NewCertPool` 和 `AppendCertsFromPEM` 建立信任池，检查所有读取和解析错误，然后配置：

```go
nodeTLS := &tls.Config{
    MinVersion: tls.VersionTLS12,
    Certificates: []tls.Certificate{identity},
    RootCAs: clusterCA,
    ClientCAs: clusterCA,
    ClientAuth: tls.RequireAndVerifyClientCert,
}
```

把配置同时传给服务端和节点间客户端的 `TLSConfig`。服务端 `URL()` 自动返回 `tls://`；客户端校验链和地址主机名，服务端校验客户端证书。节点证书需要 serverAuth/clientAuth 用途及匹配连接地址的 SAN。仅验证服务端的 TLS 可省略 ClientAuth/ClientCAs，客户端可不提供证书。为每个集群使用独立 CA；额外的节点身份授权可通过 `tls.Config.VerifyConnection` 实施。

库克隆 TLS 配置并将最低版本提高到 TLS 1.2。拒绝 `InsecureSkipVerify`、不校验证书的客户端认证模式，以及携带 TLSConfig 的 `tcp://` 地址。仅提供 `tls://` 而省略客户端 TLSConfig 时使用系统信任根。证书文件和签发、轮换由应用负责；库不读取配置文件。[KV 示例](../../examples/kv/README.md)演示证书文件参数。

## 超时、资源和重试

| 配置 | 客户端默认值 | 服务端默认值 |
| --- | --- | --- |
| 普通请求超时 | Timeout：3 秒 | RequestTimeout：30 秒 |
| 流传输总超时 | StreamTimeout：5 分钟 | StreamTimeout：5 分钟 |
| 空闲连接期限 | IdleTimeout：15 秒 | IdleTimeout：30 秒 |
| TLS 握手 | 受连接/RPC 超时约束 | HandshakeTimeout：3 秒 |
| 连接数上限 | MaxConnections：4，含空闲连接 | MaxConnections：256 |
| 二进制帧上限 | MaxFrameBytes：32 MiB | MaxFrameBytes：32 MiB |
| 原始流总大小上限 | MaxStreamBytes：1 GiB | MaxStreamBytes：1 GiB |

零值选择默认值，负值或非法上限会被拒绝。NewClient 保持单返回值风格，配置错误在首次请求时返回；Start 直接返回配置错误。两端独立设置超时，协议不传递调用方的超时预算。调用方更早的 context 截止时间只缩短客户端本地的等待，覆盖排队、拨号及传输；服务端使用自己的 RequestTimeout 或 StreamTimeout 创建请求上下文，并在服务关闭时取消。客户端取消会关闭当前连接，不会直接取消服务端请求上下文，但断连仍可能使服务端网络读写提前失败。上传方提供的 Reader 还应能自行响应其底层读取取消。

当前统一使用 `RVT1` 二进制协议，格式如下：

| 部分 | 编码 |
| --- | --- |
| 帧头 | 4 字节 `RVT1` + 4 字节大端载荷长度 |
| 结构体 | 导出字段按 Go 声明顺序排列，无字段名和类型描述 |
| 整数 | 8 字节大端；有符号整数使用补码 |
| 布尔值、指针是否存在 | 1 字节，只允许 0 或 1；非空指针后接其值 |
| 字符串 | 4 字节大端字节数 + 原始字节 |
| 字节切片、其他切片、映射 | 4 字节大端计数：0 为 nil，其他值为实际长度/元素数加 1；随后是内容 |
| 映射 | 字符串键按字节顺序排序，再依次编码键和值 |

请求依次包含 Group、Method、Data、Upload、Streaming、Size；响应依次包含 Data、Error（Code、Message）、Stream、Size。Data 是对应 RPC 参数或结果的二进制编码，无参数请求使用空指针标记。空帧只用于结束原始数据流。接收端检查版本、长度、完整字段、标志和尾随字节，分配集合前按实际剩余帧大小检查元素数。结构化消息的字段类型或顺序属于协议定义，修改时应同步检查收发两端。

类型布局按类型缓存，发送前计算大小并一次分配编码缓冲区；接收的字节切片直接引用所属帧，避免额外复制。应用命令、结果和旧式快照的内部内容是透明字节，传输层不改变其格式。可用 `go test ./internal/tcpwire -run '^$' -bench BenchmarkReplicationCodec -benchmem` 对比复制消息的二进制与 JSON 编解码。

每条连接串行交换一组请求/响应，连接池支持并发。空闲连接失效或网络断开时，本次请求返回错误，后续调用可以建立新连接。所有网络错误都不会自动重放当前请求；Execute 仅在明确收到 NotPrimary 时尝试下一节点。未知写入结果必须由业务按原幂等 ID 查询或重试。

Close 会中断活动请求并释放连接。服务端 Close 停止接入、取消请求并等待处理器直到传入上下文截止；被中断的写入可能结果不确定。检查服务端 Errors 通道以发现监听失败。

## 快照与恢复

SyncCheckpoint 使用原始分块流接入空副本引导；OpenRecoveryArchive/InstallRecoveryArchive 以相同方式下载和安装恢复归档。每块最大 64 KiB，声明长度与终止边界均校验；归档的摘要、epoch 和恢复权限仍由复制核心验证。完整消费下载流后复用连接，提前关闭则丢弃连接；调用者必须关闭 Reader。流式传输绕过单条 RPC 帧限制，但仍受 MaxStreamBytes、TransferOptions 和截止时间约束。

恢复 RPC 必须通过服务端 `AllowRejoin: true` 显式开启。安装归档不自动激活节点，隔离状态和 ActivateRejoin 的提交证据约束保持有效。计划内切换通过 Node/Client.TransferLeadership 及 transfer-leadership RPC 请求，内部 election-transfer 验证已提交意图；原始恢复管理接口不能替代主权协议。

## 共识 RPC 与主节点发现

所有运行组节点开放 election-probe/vote/append/fetch/snapshot 及快照原始上传流，处理组内投票和日志同步。普通 replicate/install/checkpoint-stream 不能绕过共识任期检查。节点间 Client 仍只配置一个 URL，集群 RPC 应使用可信节点证书和应用身份授权。

业务客户端可用 `ClientOptions{URLs: seeds, Group: group, DiscoverLeader: true}` 在请求前查询种子节点状态，选择任期最高的可用主节点。发现不构成写权限，服务端仍检查多数派。写请求发送一次，网络错误/InDoubt 不重放。运行组的 Read/Query 仅允许主节点执行强一致读。

人工或外部控制器调用当前主的 `client.TransferLeadership(ctx, "n2")`。业务客户端启用主节点发现时会先定位当前主；切换回复丢失返回未知结果，查询状态后处理，不直接强制改角色。
