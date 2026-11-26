package scaffold

const readmeChinese = `# %s 数据库项目

[中文](README.md) | [English](README.en.md)

## 运行

在本项目目录执行：

` + "```sh" + `
go mod tidy
go run .
` + "```" + `

当前 KV 模板包含可运行的模型。其他数据库模板会明确返回 unsupported，需先在 model.go 中实现模型语义及其协议；框架的公共模块仍可复用。

## 统一多模型内核

项目是模型、查询和协议的业务组装单元。多个模型可通过 model.NewCatalog(model.CatalogOptions) 注册到同一 Options.Model，复用同一组分片、事务日志、复制和恢复。Write 中的 Model 字段选择绑定，GetModel 进行命名模型点读；原生跨模型事务不需要开启 Heterogeneous。

默认生成入口保留单模型和原键格式。使用 Catalog 会添加模型键空间前缀，已有数据需要显式迁移；模型点读需实现 model.Keyer。分别运行多个生成项目不会自动成为同一事务域。完整多模型查询、专用执行引擎和全局隔离仍需后续实现。

## 业务配置与扩展

业务通过 main.go 中的 Options 配置，项目不读取业务配置文件。默认示例使用非持久化内存；如需持久化，替换 OpenEngine；如需复制，添加节点和分片 Options。

go.mod 中的本地 replace 指向生成时的源码目录，需要保留 db-framework、db-storage 和 db-cluster 三个模块，或在移动后更新相应路径。
`

const readmeEnglish = `# %s database project

[中文](README.md) | [English](README.en.md)

## Running

Run from this project's directory:

` + "```sh" + `
go mod tidy
go run .
` + "```" + `

The KV template currently includes a working model. Other database templates explicitly return unsupported until their model semantics and protocols are implemented in model.go; the shared framework modules remain reusable.

## Unified multi-model kernel

This project assembles a model, queries, and protocols. Register multiple models with model.NewCatalog(model.CatalogOptions) in one Options.Model to share shards, the transaction journal, replication, and recovery. Write's Model field selects a binding; GetModel performs named point reads. Native cross-model transactions do not require Heterogeneous.

Generated entry points keep single-model behavior and key format. Catalog adds model keyspace prefixes; existing data requires explicit migration. Point lookups require model.Keyer. Running multiple generated projects does not automatically create one transaction domain. Complete multi-model queries, specialized execution engines, and global isolation remain future work.

## Application options and extensions

Configure the application through Options in main.go. The project does not read application configuration files. The default example uses nonpersistent memory. Change OpenEngine for durable storage and add node/shard Options for replication.

Local replace directives in go.mod point to the source directories used during generation. Keep the db-framework, db-storage, and db-cluster modules available, or update the paths after moving them.
`
