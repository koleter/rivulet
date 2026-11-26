# 模型目录与统一事务示例

[中文](README.md) | [English](README.en.md)

在 db-framework 目录运行：

```sh
go run ./examples/modelcatalog
```

示例在同一进程嵌入三个节点，通过真实 HTTP 复制承载两个分片，使用 bbolt 临时目录、一主两从、Count(1)+Durable。accounts 和 profiles 是两个独立命名的 KV 绑定，故意使用同一 namespace/key 验证键空间隔离。一次 Write 将两者合并为一笔跨分片事务，异构事务保持关闭；事务与数据通过独立 Client 读取。运行后清理临时目录。

两个绑定都复用 kv.Model，不代表已实现文档、图、Redis 协议或全局快照隔离。模型目录是统一多模型内核的第一步；实际模型和专用查询仍需后续实现。

## 业务组装

```go
catalog, err := model.NewCatalog(model.CatalogOptions{
    Default: "accounts",
    Models: []model.Registration{
        {Name: "accounts", Plugin: kv.Model{}},
        {Name: "profiles", Plugin: kv.Model{}},
    },
})
// 检查 err 后，将 catalog 同时注入 Server/Client 的 Options.Model。
```

Write 的每项通过 model.Write.Model 选择绑定，空名称使用默认模型。目录按模型规划，将同一分片的分支合并，再交给现有原生协调器；规划器只能生成计划，不能自行写数据库或提交事务。Get 读取默认模型，GetModel 读取指定模型。插件实现 model.Keyer 后支持简单点读；复杂查询使用模型自己的查询规划器。

目录统一添加包含绑定名称的物理键前缀，并在路由前使用相同前缀。插件生成自身局部键，框架负责不同绑定间隔离。Catalog.EncodeKey 可将模型已编码的局部键转换为框架 Read 使用的物理键。

目录配置来自 Go Options，不写配置文件。各端必须使用一致的静态注册和编码版本。单模型 Options.Model=kv.Model{} 保持旧键格式；启用目录使用新的键空间，不会自动迁移已有单模型数据。模型名称是持久键布局的一部分，重命名需要显式迁移。

## 验证

```sh
go test -race ./model/... -run Catalog
go test -race . -run Catalog
```

测试覆盖同键隔离、路由与点读一致、跨模型原生提交、冲突后的共同回滚、幂等重试、检查点后锁和提交决定恢复。所有模型共用同一组分片和事务日志；独立框架集群不会因使用同一 Catalog 自动合并。
