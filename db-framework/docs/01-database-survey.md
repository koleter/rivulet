# 分布式数据库与存储设计调研

调研日期：2026-11-26。下文先记录官方资料中的架构，再给出本框架的设计判断；“借鉴”和“候选”不代表相关产品已经集成。数据库品牌、部署形态、社区/商业版本和兼容模式必须分别核实。

“分布式文件数据库”在本项目中覆盖分布式文件系统及其元数据数据库；“分布式对象数据库”分别覆盖 OID/类型/引用的对象型数据库和 bucket/key/blob 的对象存储。这两类对象能力分别生成 `objectdb` 与 `object` profile。

## 代表性系统对照

| 系统 | 数据布局与复制/事务设计 | 可以抽出的能力；主要边界 | 官方依据 |
| --- | --- | --- | --- |
| OceanBase | shared-nothing，Tablet 管理数据，Log Stream 承载复制日志，基于 Paxos 的副本一致性，事务层协调多个日志流 | 将 SQL、事务、存储和复制分层；Tablet 与日志复制单元不必一一对应。内部事务不能直接推导为外部系统 XA 能力 | [开发者架构](https://oceanbase.github.io/oceanbase/architecture/)、[数据库架构](https://docs.oceanbase.com/oceanbase-database/oceanbase-architecture) |
| TiDB | SQL 层与分布式 KV 存储层分工，PD 负责集群管理相关能力 | 无状态查询层、元数据/调度服务、可独立演进的数据层；复用整个 TiKV 比摘取 TiDB 内部执行器更现实 | [TiDB 架构](https://docs.pingcap.com/tidbcloud/architecture-concepts/) |
| TiKV | Region 分片，Raft 复制，MVCC 与 Percolator 风格事务 | 事务 KV 可作为多模型后端；引入 TiKV 应使用其事务 API，避免在已有事务上盲目再套一层 2PC | [TiKV 架构](https://tikv.org/docs/4.0/concepts/architecture/)、[事务实现](https://tikv.github.io/sig-transaction/doc/tikv/) |
| CockroachDB | SQL、事务、分布、复制和存储分层 | 范围分片、租约、事务恢复、查询与存储解耦；架构研究与源码授权判断分别进行 | [架构概览](https://www.cockroachlabs.com/docs/stable/architecture/overview) |
| YugabyteDB | API 层建立在分布式存储之上，tablet 是数据分布的重要单位 | API 与共享存储内核分离、分片级复制；具体 API 的事务能力需分别验证 | [架构](https://docs.yugabyte.com/stable/architecture/) |
| FoundationDB | 提供有事务的有序 KV；更高数据模型可以通过 layer 实现 | “事务 KV + 数据模型层”是本框架的重要参考；不能忽略事务时长和大小约束 | [layer 思路及限制](https://apple.github.io/foundationdb/anti-features.html)、[事务接口](https://apple.github.io/foundationdb/javadoc/com/apple/foundationdb/Transaction.html) |
| Redis Cluster | 哈希槽路由，异步主从复制，gossip 与故障转移 | 哈希槽、hash tag、重定向和缓存；多键命令/事务受同槽约束，已确认写入仍存在丢失窗口 | [Cluster 规范](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/) |
| Valkey | Redis 衍生的开源内存数据服务，可用于缓存/RESP 能力复用 | 优先按外部服务接入；嵌入其 C 内核与复用 Go 客户端是不同集成成本 | [官方仓库与许可证](https://github.com/valkey-io/valkey) |
| Cassandra | token 分区，多副本，读写一致性级别可调，后台修复 | 提炼可调一致性、反熵修复和故障域放置；quorum 交集本身不等于通用跨分区 ACID | [Dynamo 架构](https://cassandra.apache.org/doc/stable/cassandra/architecture/dynamo) |
| HBase | Region/RegionServer，WAL、MemStore、StoreFile 和底层分布式文件存储 | 大范围有序数据、分裂、刷盘与压缩；其接口能力不能直接视为通用分布式 SQL 事务 | [RegionServer](https://hbase.apache.org/docs/architecture/regionserver/)、[参考指南](https://hbase.apache.org/book.html) |
| NebulaGraph | 图服务、元数据服务、存储服务分离；图操作映射 KV；存储层 Multi Group Raft | 顶点/边/邻接编码、查询计算与图存储解耦；副本强一致不等于任意跨分片图操作 ACID | [存储架构](https://docs.nebula-graph.io/3.8.0/1.introduction/3.nebula-graph-architecture/4.storage-service/) |
| JanusGraph | 图模型与查询建立在可替换存储和索引后端上 | 非常适合研究插件边界；事务保证依赖后端，混合索引必须单独考虑一致性 | [架构](https://docs.janusgraph.org/getting-started/architecture/)、[事务](https://docs.janusgraph.org/basics/transactions/) |
| Neo4j | 数据库 primary 副本以 Raft 组协作，secondary 用于读扩展，提供图查询与集群路由 | 研究图查询和副本拓扑；复制集群、联邦图查询、图分片分别评估，企业功能也不能当成可直接复用的社区模块 | [集群介绍](https://neo4j.com/docs/operations-manual/current/clustering/introduction/)、[数据库拓扑](https://neo4j.com/docs/operations-manual/current/clustering/databases/) |
| MongoDB | mongos 路由，分片为 replica set，config servers 保存集群元数据 | 文档编码、分片键、索引、查询路由；存储接口和对外 Mongo 协议兼容是独立工程 | [分片架构](https://www.mongodb.com/docs/manual/sharding/) |
| OrientDB | 多模型系统，可从对象/文档/图模型及分布式设计中研究对象标识与引用 | 对象数据库需要 OID、类型、引用、版本和 schema 演进；这与 S3 存文件字节不同 | [官方项目](https://github.com/orientechnologies/orientdb) |
| HDFS | NameNode 管命名空间和 block 映射，DataNode 保存文件块 | 元数据与大文件数据路径分离、块复制；不直接提供应用数据库的通用事务 | [HDFS 架构](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html) |
| CephFS | 文件服务建立在 RADOS 上，元数据由 MDS 管理 | 复用成熟文件/对象服务优于先自研完整 POSIX、恢复和纠删码系统 | [CephFS](https://docs.ceph.com/en/latest/cephfs/)、[Ceph 架构](https://docs.ceph.com/en/tentacle/architecture/) |
| JuiceFS | 客户端、元数据引擎与对象存储分离；元数据引擎可选多种数据库 | 文件 inode/dentry 和 blob 分离，可采用已有元数据引擎及对象存储；数据与元数据写入次序需要显式设计 | [架构](https://juicefs.com/docs/community/architecture/) |
| SeaweedFS | master 管 volume 定位，volume server 存 blob，filer 管目录元数据；可在上层提供文件/对象入口 | 非常适合复用分层 blob/文件能力；master、volume、filer 的职责可以独立组合 | [官方架构与组件](https://github.com/seaweedfs/seaweedfs/blob/master/README.md)、[接口](https://github.com/seaweedfs/seaweedfs/blob/master/REST_API.md) |
| Ceph RADOS/RGW | RADOS 分布式对象底座，CRUSH/PG 进行放置；RGW 提供对象访问 | 复用成熟 blob 数据面、故障域放置与修复；对象操作不能自动参加本框架的两阶段提交 | [Ceph 技术](https://ceph.com/en/discover/technology/)、[架构](https://docs.ceph.com/en/tentacle/architecture/) |
| MinIO 社区版 | S3 兼容对象存储；归档社区代码可用于架构研究 | 截至调研日，官方仓库显示 2026-04-25 已归档；不作为本框架新项目默认依赖，不能把商业 AIStor 文档全部视为社区能力 | [官方归档仓库](https://github.com/minio/minio) |
| OpenStack Swift | proxy、account/container/object 服务，ring 放置，多副本或纠删码策略，后台复制修复 | 可提炼放置策略、异步修复和对象版本；其架构一致性目标与事务 KV 不同 | [Swift 架构](https://docs.openstack.org/swift/2026.2/overview_architecture.html) |

## 六类系统的可组合设计

以下是本项目的设计推导，并非上述产品共用同一套实现。

### 关系型与通用事务 KV

调用链：SQL/SDK → 解析与优化 → 事务规划 → 路由 → 分片副本组 → 本地引擎。共享机制包括唯一 ID、schema、分片目录、复制日志、事务状态、备份和观测。SQL 特有机制包括类型、关系代数、join、约束、在线 DDL、统计信息及协议兼容。

OceanBase 的 Tablet/Log Stream 分离提示框架分别管理分片与复制单元。本框架采用用户指定的无 Raft 主从复制，一个节点可以承载多个分片，各分片可一主一从或一主多从。TiKV 等在此用于架构比较，不作为默认底座，也不将数据库内部事务与另一套复制协议直接拼接。

### 缓存与 Redis 类数据库

调用链：RESP → 命令分派 → 类型/TTL/内存策略 → 槽或分片 → 复制与持久化。复用 Valkey 服务能快速获得成熟数据结构。若完全用本框架的同步复制 KV 实现缓存，复制、延迟、可用性和 Redis Cluster 原生语义会发生变化，应命名为“Redis 协议兼容模式”并给出命令兼容矩阵，不能宣称等价 Redis。

原生 Redis `MULTI/EXEC` 不提供通用数据库式错误回滚，也没有可让任意外部协调器挂起并在重启后提交的 XA prepare。其本地批量执行能力不能直接支撑本框架的异构强事务。[Redis 事务说明](https://redis.io/docs/latest/develop/using-commands/transactions/)

### 图数据库

数据模块拆为 vertex、edge、out-adjacency、in-adjacency、属性索引；计算模块拆为邻居读取、路径遍历、过滤、聚合及分布式执行。单条边的正向和反向记录需要同事务维护。高出度顶点需要独立分桶，跨分片遍历要控制网络放大、批量与背压。

先基于同一事务 KV 做图存储和有限遍历，比立即兼容完整 nGQL/Cypher/Gremlin 更可控。引入 JanusGraph/NebulaGraph 作为独立服务是可行替代，但不代表可以从其服务中无成本拆出一个 Go 图索引库。

### 文档与对象型数据库

文档层处理序列化、字段路径、类型、schema 校验、二级索引和过滤。对象型数据库在此之上增加稳定 OID、引用、类型层次、对象版本、schema 演进及引用完整性。ORM 的对象映射本身不等于分布式对象数据库。

`document` 与 `objectdb` 使用事务 KV 保存主记录和索引，更新时共同编译为事务分支。远程引用遍历可能成为跨分片 join，需要查询规划和批量预取。默认不支持任意语言对象直接反序列化执行代码；对象 codec 应以显式类型与版本定义。

### 文件系统

控制面保存 inode、dentry、权限、锁、租约、chunk manifest；数据面保存不可变 chunk。创建、rename、link/unlink 和引用计数分别给出原子边界。跨目录 rename 通常涉及多个元数据键，不能简单变成两次普通 Put。POSIX 一致性、客户端缓存和故障恢复另列验收。

先接入 JuiceFS/CephFS/SeaweedFS 可获得完整文件服务；若要构建自己的文件模型，则只复用它们适用的数据面或 SDK，元数据事务归框架管理。两种路线需明确选定，避免双重管理 inode。

### 对象存储

控制面保存 bucket、对象版本、ACL、multipart 状态和 manifest；数据面保存 immutable blob。写入流程采用“先上传不可见 blob，再事务性发布 manifest”，删除采用 tombstone 与延迟 GC。纠删码、数据校验和跨故障域修复优先交给 Ceph/SeaweedFS 等成熟系统。

框架可以保证经自身 gateway 访问的 manifest 发布语义，不能保证绕过 gateway 直接访问底层 S3 路径的客户端拥有相同事务视图。完整 S3 兼容还需要条件请求、列表、版本控制、multipart 和鉴权，不能由一个 blob Put/Get 接口代替。

## 版本与许可证的选型影响

Redis 7.2 及以前、7.4–7.8、8+ 的授权模式不同；官方仓库说明 8+ 提供 RSALv2/SSPLv1/AGPLv3 选项。Valkey 官方仓库采用 BSD-3-Clause。不能以“Redis 一直是 BSD”作为当前集成前提。[Redis 官方说明](https://github.com/redis/redis/blob/unstable/README.md)、[Valkey](https://github.com/valkey-io/valkey)

开源数据库完整服务、可嵌入库、协议客户端和架构论文是四类不同的复用对象。后续引入依赖时固定版本、记录许可证文件和维护状态；不要仅因能查看源码就将其视为可自由再分发的模块。当前实际 Go 依赖见 go.mod/go.sum，候选项目没有被隐式拉入运行时。
