# 配置化模块装配与 mysql-kv Profile

本阶段交付一个实际运行的 `mysql-kv` Profile：通过 MySQL 协议读写固定 KV 表；内存/落盘与事务开关相互独立。核心仍保留 Go Options 和公开接口。JSON 配置属于 `profile` 装配层，底层两个独立库没有新增框架依赖。

这是有明确兼容范围的数据库组装，不宣称与完整 MySQL 功能一致。协议库为 `go-mysql-org/go-mysql`，互操作测试使用独立的 `go-sql-driver/mysql`，通过真实 TCP、认证及 `database/sql` 运行。

## 运行与配置

见[四种配置和 SQL 示例](../examples/mysql-kv/README.md)。配置版本为 1，使用严格 JSON，未知字段、多个 JSON 对象、超过 64 KiB 的文件均拒绝。`check-config` 输出所选模块及能力，不打开引擎、创建目录或监听，也不输出密码。`serve` 在 SIGINT/SIGTERM 时关闭连接并清理会话。

```json
{
  "version": 1,
  "profile": "mysql-kv",
  "storage": {"mode": "disk", "module": "bolt", "path": "./.dbplan/mysql-kv"},
  "transactions": {"enabled": true, "module": "native"},
  "modules": {"model": "kv", "language": "kvsql", "session": "kv", "frontend": "mysql"},
  "mysql": {"address": "127.0.0.1:3307", "user": "app", "password": "", "database": "app"}
}
```

`modules` 可省略，使用 Profile 默认值。事务配置可省略，默认关闭。内存模式禁止配置磁盘路径，固定选择内存引擎及内存复制日志，检查点也保存在内存。落盘模式默认 bbolt，也可选择 Pebble；数据与默认增量日志使用同一持久引擎。内存事务提供运行期间的原子性与点读隔离，不提供进程退出后的持久性。

省略 cluster 时为单进程、单节点、单原生分片，内部使用进程内 Transport。配置 cluster 可启动多节点/多分片，各 MySQL 网关路由到当前主节点；内部复制、协调和管理使用受认证的 HTTP/TLS。见[集群配置与运维](13-cluster-completion.md)及[调试 Demo](../examples/clusterlab/README.md)。

## 模块接口和能力校验

```mermaid
flowchart TD
  C[JSON Config + Registry] --> V[本地能力依赖校验]
  V --> F[frontend.Factory: MySQL 协议]
  F --> S[session.Factory: 连接状态与暂存写入]
  S --> Q[frontend.Compiler: KV SQL 计划与参数槽]
  S --> T[session.Transactions: none / native]
  S --> D[session.Store: 点读与直接批次]
  T --> K[统一内核: 模型 / 执行 / 复制 / 恢复]
  D --> K
  K --> E[storage.Engine: memory / bbolt / Pebble]
```

| 边界 | 注册入口 / 接口 | 当前实现 |
| --- | --- | --- |
| Profile | RegisterProfile / ProfileModule | mysql-kv 默认模块与必要能力 |
| 物理存储与日志 | RegisterStorage / StorageFactory | memory、bolt、pebble |
| 数据模型 | RegisterModel / model.Plugin | kv |
| 查询编译 | RegisterLanguage / frontend.Compiler | kvsql，生成参数槽和点操作计划 |
| 连接会话 | RegisterSession / session.Factory | kv，多语句暂存及读己之写 |
| 事务 | RegisterTransactions / session.Transactions / View | none、native |
| 前端协议 | RegisterFrontend / frontend.Factory | mysql |

模块声明 `Contract.Provides/Requires`。装配时检查未知名称、重复注册、缺少能力、存储模式与事务开关矛盾；启动时继续核对引擎/日志的实际持久性以及原生快照需要的 RangeScanner。声明是实现者的契约，不会自动生成缺失的语义，也不通过探测外部服务猜测功能。注册在启动前通过 Go 代码完成，未实现动态加载 `.so` 或运行中更换模块。

例如新建应用注册表并选择自己的前端：

```go
registry := profile.DefaultRegistry()
err := registry.RegisterFrontend("my-mysql", profile.FrontendModule{
    Contract: profile.Contract{
        Provides: []profile.Capability{profile.MySQLProtocol},
        Requires: []profile.Capability{profile.SQLSessions},
    },
    Factory: myFrontendFactory, // func(frontend.Options) (frontend.Server, error)
})
// 检查 err 后设置 config.Modules.Frontend = "my-mysql"。
runtime, err := profile.New(config, registry)
```

更换语言需要让其计划与所选会话执行器匹配；增加关系模型需要实现关系执行、约束、目录与恢复语义，并添加兼容测试，不能仅注册一个名字。当前原生执行契约仍是点读版本检查和 KV 修改。完整的关系型/文档/图数据库等价性尚未实现。

## SQL 和协议兼容范围

固定数据库为 `mysql.database`，固定表为 `kv`，列为非空 `key` 和二进制 `value`。键区分大小写，不做 Unicode 归一化或排序规则转换。支持反引号标识符、单双引号字符串、MySQL 默认反斜杠转义、一个结尾分号，以及真实预处理语句参数；参数不会拼接回 SQL。

| 能力 | 已实现范围 |
| --- | --- |
| SELECT | key/value/*，必须 WHERE key = 字符串或参数，零或一行 |
| INSERT | 显式列名 key/value，单行 VALUES，重复键返回 1062 |
| UPDATE | SET value = 值 WHERE key = 键；不变值/不存在键影响行数为 0 |
| DELETE | WHERE key = 键；不存在键影响行数为 0 |
| 会话 | USE、SELECT DATABASE()、VERSION()、1、@@autocommit、SET NAMES utf8mb4 |
| 事务 | BEGIN / START TRANSACTION、COMMIT、ROLLBACK、SET [SESSION] autocommit=0/1 |
| 隔离设置 | 仅 SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ |
| 协议 | mysql_native_password、QUERY、INIT_DB、PING、QUIT、STMT_PREPARE/EXECUTE/CLOSE/RESET |

不支持一般建表/改表、连接/聚合/排序/扫描、系统表、一般 SQL 函数、注释、数字隐式转换、NULL 值、多个语句、游标、流式长参数、压缩、TLS、CLIENT_FOUND_ROWS、读写权限分级或在线 schema。未实现的语法和命令明确报错。前端仅允许回环地址；版本字符串中的 `8.0.0` 不代表 MySQL 8 全兼容。客户端若默认执行额外初始化语句，需要限定在支持范围内。

## 原子性与会话行为

事务关闭：`WriteDirect` 规划后必须只有一个原生分片；一个复制命令原子检查版本/锁并应用批次，成功后保存幂等摘要。不创建事务决定日志，不调用 prepare/commit。不能跨分片拆分一个批次。仍使用引擎原子批次和复制提交边界，关闭多语句事务不等于关闭单语句原子性。SQL INSERT/UPDATE/DELETE 在该路径使用 CAS，已知冲突最多重试 8 次，未知提交结果不自动重试。事务命令和 `SET autocommit=0` 返回 1235。

事务开启：BEGIN 建立原生一致快照；会话暂存修改并支持读己之写。COMMIT 把最终修改及已观察的点读集合交给原生事务模块认证和提交，冲突返回 1213 / SQLSTATE 40001；冲突回滚整个事务。ROLLBACK 和断连丢弃暂存写入并释放 pin。autocommit=0 在首个数据语句开始事务，切回 1 会提交；默认 autocommit=1 下每个修改语句使用原生事务，普通 SELECT 为单点当前读。嵌套 BEGIN 明确拒绝，不模拟 MySQL 隐式提交。

同一事务内点读可重复，写事务提交时认证点读集合；不宣称一般 MySQL REPEATABLE READ 的锁、范围/谓词或 DDL 隔离语义。只读事务关闭快照，不额外认证一次全局串行化点。

会话最多暂存 256 个键、读取 256 个不同键，写入键和值合计不超过 256 KiB；内核请求仍受 512 KiB 编码后限制。单键 1..1024 UTF-8 字节，单值最多 256 KiB，SQL 文本最多 64 KiB，绑定参数承载较大值。每连接最多 128 个预处理语句，前端最多 128 个连接；输入单包最多 1 MiB。无法解析的网络包仅关闭该连接。

## 落盘身份、恢复与维护

磁盘目录使用本机进程锁。`profile.json` 原子持久保存格式、Profile、引擎、模型、语言、会话、数据库身份；不含密码。身份不匹配或未识别的非空目录拒绝启动，避免静默采用错误数据。事务开关不改变编码身份，可在进程停止后切换；原地引擎切换不受支持；校验备份可恢复到独立新目录和不同引擎。在线副本放置变更由持久 placement 状态机完成，其他模块不支持热替换。

启动先恢复持久事务决定，再清理上一个进程会话遗留的 active/building 快照，最后开放 MySQL。已决定提交的事务继续提交，不能作为普通断连回滚。写入或提交结果不确定时返回 1105 并附请求 ID，当前会话停止后续操作；重启会恢复内核决定。未实现通过 SQL 查询该请求 ID 的运维接口，客户端不应盲目重新执行原语句。

复制日志每 1024 个条目触发阈值检查点，保留上限为 8192，超过后暂停追加直至检查点释放空间。Profile 每秒执行一次最多 128 条记录的版本 GC，保留活跃 pin 所需历史。终态事务、快照和直接写入的幂等收据保留以支持重试，尚无收据保留期限及配额方案；检查点不会自动解决这些元数据的长期增长。本阶段验证不构成生产 SLA 或任意故障不丢数据承诺。

## 验证

`profile` 的互操作测试覆盖 memory/bolt/pebble × 事务开关，真实驱动认证、文本及预处理、二进制及空值、重复键、错误码、语法拒绝、暂存可见性、提交/回滚、读己之写、重复读及冲突认证、autocommit 切换、断连清理、重启时事务配置切换。bbolt/Pebble 另有真实进程强杀恢复测试；内存模式验证显式检查点也不创建数据或临时文件。工厂替换测试确认配置选择的模块确实被调用，缺少能力在打开引擎前拒绝。

执行状态机测试覆盖直接批次 CAS/锁、幂等与 ID 误用、失败无部分写入、检查点收据恢复、MVCC 版本及快照屏障。SQL 编译与预处理参数解码包含 fuzz 入口。整体使用 `sh workspace/check.sh` 执行三个模块的 race 测试和 vet。

本机原生 mysql 5.7.24 客户端另行完成了 CLI 读写、同连接事务及 SIGTERM 优雅退出验证。检查点回归测试在开始安装时确定性触发 context 取消，验证发布仍完成且节点继续可用；真实存储错误的既有故障关闭策略保持生效。
