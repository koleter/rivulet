# db-storage：独立存储与本地 MVCC

[中文](README.md) | [English](README.en.md)

独立 Go 模块，面向通用字节存储与本地事务，不依赖数据库框架、复制或集群模块。

## 实现

- Memory：非持久化。
- Bolt：复用 bbolt，原子 batch 和持久化。
- Pebble：复用 Pebble LSM，原子 batch 和持久化。
- Engine：Get、Scan、Write、Persistent、Close。
- 可选 RangeScanner / RangeDeleter：三个内置引擎提供按字节序的有限分页，以及不返回值的原子范围删除；原 Engine 接口保持兼容。
- mvcc：ReadCommitted、Snapshot、Serializable 策略；版本/结果持久化、点读与前缀冲突认证。

```go
type Engine interface {
    Get([]byte) ([]byte, error)
    Scan([]byte) ([]Pair, error)
    Write([]Update) error
    Persistent() bool
    Close() error
}
```

构造通过 NewMemory、OpenBolt(BoltOptions)、OpenPebble(PebbleOptions)；本地事务通过 mvcc.New(mvcc.Options) 和 Store.Begin(id, policy)。库不读取业务配置文件。每个 MVCC namespace 由单个 Store 拥有，时钟与认证仅覆盖该 Store，不提供全局分布式隔离。

```sh
go test -race ./...
```

原先数据库专用 Machine/Local 已移入 db-framework/internal/execution，通用存储模块不再解释数据库命令、事务分支或锁协议。mvcc.Error/Code 属于该独立 API；调用方应使用它们识别本地事务冲突。

本地 MVCC 为完整历史状态镜像参考实现，尚无版本 GC 或大容量优化。数据库框架接入时，自行决定如何协调引擎与复制日志；原子 Engine.Write 本身不提供跨节点事务。
