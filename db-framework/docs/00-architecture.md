# 架构总览

根目录保留三个 Go 模块：db-storage、rivulet、db-framework。具体数据库项目后续按需创建，并各有自己的 go.mod。

已确定以统一多模型数据库内核为主线。多个模型、索引、查询和协议共享原生事务、分片、复制与恢复；不同模型可以逐步选择专用引擎。域外数据库事务保留为低优先级可选扩展，默认关闭。独立 Go 项目表示源码与组装边界，组合到同一内核时不分别建立事务决定。详见[架构决定及实施边界](09-unified-multimodel-kernel.md)。

## 模块与包

```text
db-plan/
├── db-storage/                   # 独立存储模块
│   └── mvcc/                     # 本地隔离实现
├── rivulet/                   # 独立集群模块
│   ├── membership.go             # 成员生命周期
│   ├── controller.go             # 受控切换
│   ├── topology.go、rejoin.go     # 元数据、切换意图和重加入阶段
│   ├── topologyhttp/             # 只读元数据服务/提供者
│   ├── types.go、store.go         # 共享角色/状态/存储契约及实现
│   ├── replication/              # 可选主从复制包，无独立 go.mod
│   │   └── httptransport/        # 可选复制传输
│   └── examples/                 # workers、counter、多进程 kv
└── db-framework/                 # 数据库框架模块
    ├── api/                      # 公开数据库契约
    ├── model/、model/kv/          # 静态模型目录、计划合并、点读契约与 KV
    ├── policy/                   # 公开路由/放置策略
    ├── transaction/              # 公开事务扩展
    ├── internal/
    │   ├── execution/            # 数据库状态机
    │   ├── replica/              # 数据库到集群复制的适配、按条目引擎日志
    │   ├── txcoord/              # 内置协调器与原生参与者
    │   └── transport/            # 数据库专用 RPC
    ├── options.go                # 业务组装入口
    ├── framework.go              # 嵌入式/单节点运行时
    ├── runtime.go、client.go      # 公开服务端/客户端/传输契约与路由
    ├── target.go                 # 远端 rivulet.Target 适配
    ├── topology.go、rejoin.go     # 分片投影、恢复启动与数据证明
    ├── startup.go、manager.go     # 启动策略与单活管理组装
    ├── cluster_adapter.go        # 兼容的 Target 公开入口
    ├── scaffold/、cmd/dbplan/     # 生成器与开发命令
    └── docs/、workspace/          # 文档与三模块联调
```

集群维护和数据复制仍是不同职责，使用同一模块、版本和发布周期。只使用集群根包不会启动数据复制。复制 Node 直接满足 rivulet.Target，不再需要状态/角色转换。

## 调用与职责

```mermaid
flowchart TB
  DB[具体数据库项目与业务 Options] --> M[模型目录 / 查询 / 协议]
  M --> API[框架公开模型 / 策略 / 原生事务接口]
  API --> F[db-framework 运行时与内部协调]
  F --> S[db-storage]
  F --> C[rivulet 成员维护与受控切换]
  F --> R[rivulet/replication 可选主从复制]
  R -. 共享角色和目标接口 .-> C
```

图表达职责连接。Go 包依赖为：框架依赖 storage/rivulet；rivulet 的复制子包依赖根包的公共契约，根包不导入复制子包。存储库和集群库互不依赖，也不反向依赖框架。

## 边界

| 部分 | 责任 |
| --- | --- |
| db-storage | 字节存储、原子 batch、本地 MVCC，不认识框架命令 |
| rivulet 根包 | 成员、观察、角色、epoch、提交证据、受控切换 |
| rivulet/replication | 业务字节和状态机复制、确认、快照与恢复 |
| 框架公开包 | Options、模型目录与计划、策略、原生事务及可选资源扩展 |
| 框架 internal | 数据库状态机、适配器、协调器和专用 RPC |
| 具体数据库项目 | 模型、查询/网络协议与业务组装，可注册进统一内核或单独运行 |

Role、Status、StateStore 在集群根包统一定义；复制子包使用类型别名。Memory/File Store 实现共享，但不同组件仍需独占自己的实例、槽位与 Path。

## 部署运行

New 保留嵌入式多节点；NewServer 每进程仅创建本节点资源；NewClient 不打开引擎或监听。公开 Database/Transport 契约复用模型、事务、路由与复制实现。协调及恢复绑定日志主节点，使用共享 gate 和原子 epoch 校验，详见[多进程运行](07-multiprocess-runtime.md)。

## 拓扑与副本生命周期

通用拓扑与管理阶段属于 rivulet；数据库分片与模型路由留在 db-framework。Options.Topology/ClientOptions.Topology 可注入静态或持久化提供者，Meta CAS 预留切换 epoch，恢复节点以 recovering 角色启动。真实隔离、前缀证明、同步和授权激活完成后恢复原 ACK，详见[拓扑与重新加入](08-topology-and-rejoin.md)。管理状态单活写入，不是共识协议。

## 两条运行路径

数据路径：数据库项目 → 模型/路由 → 事务协议 → 内置协调器 → 数据库 RPC → 复制适配 → cluster/replication → 状态机与存储。

控制路径：成员/故障观察 → 实际 fencing 与提交证据 → cluster 控制器 → 共享 Target → 复制节点或业务服务。

只做成员维护的项目不需要状态机；只做数据复制的项目可用复制子包，不必启动 Membership。集群模块也可管理其他实现 Target 的服务。

## 公开扩展

framework.Options、Server、Client、Database、Transport、RemoteTarget、Replica、api.Executor、model.Plugin、路由/放置策略，以及 transaction.Protocol/Coordinator/Participant/Resource 保持公开。内置协调器在 internal/txcoord，外部协议仅依赖公开接口。

集群根包与复制子包均由 Options/接口构造。框架没有业务配置文件。异构事务关闭时本地拒绝；开启后实际调用外部资源，不主动探测支持能力。

model.Catalog 是本轮新增的原生模型组合入口，直接满足 model.Plugin。不同模型的局部键被目录隔离，同分片分支合并，共用一个 api.Request 和决定日志。GetModel 通过可选 model.Keyer 支持命名点读。目录是静态业务 Options，尚未成为持久化系统目录；多个独立集群不会因为引用同一目录而自动合并。

## 导入迁移

| 旧位置 | 当前位置 |
| --- | --- |
| db-cluster 目录 | rivulet 目录 |
| dbplan/cluster | github.com/koleter/rivulet |
| dbplan/replication | github.com/koleter/rivulet/replication |
| dbplan/replication/httptransport | github.com/koleter/rivulet/replication/httptransport |
| db-contracts | db-framework/api |
| db-model | db-framework/model |
| db-routing、db-placement | db-framework/policy 对应包 |
| db-transport | db-framework/internal/transport |
| 事务协议、资源、Saga、Outbox | db-framework/transaction |
| 事务协调器和原生参与者 | db-framework/internal/txcoord |
| 原 storage.Machine/Local | db-framework/internal/execution |

不再发布独立 db-replication 模块。生成器、工作区、示例和测试均使用三个模块。

## 复制实现与 Raft

模块边界和复制算法分别选择。当前将既有非 Raft 主从实现纳入集群模块，满足一主一从/多从需要；遵循项目约束，不引入 Raft，也不提供 Raft 后端。

增量 LogStore 路径使用 v3 检查点；旧 v2 镜像可在新日志为空时一次性导入，旧 Store 路径仍保留。v1 仍需显式迁移；旧二进制不能读取 v3，当前不承诺混合版本滚动升级。已保留整理前 v2 的恢复兼容测试。

## 验证与范围

检查包括三模块独立构建、race、vet、多节点事务/恢复、生成项目、公开扩展编译、独立集群模块离线运行，以及不经过框架的控制器提升复制节点后继续写入。

当前已提供增量日志、按位置复制、保守检查点回收及进程强杀恢复验证，详见[日志与恢复](06-incremental-log-and-recovery.md)。控制存储仍单活；旧主真实隔离、提交证据与控制权由业务保证。分段 WAL、默认存储化 MVCC、协调一致快照、点读认证及流式检查点已实现，见[存储化执行与快照](11-stored-mvcc-and-snapshots.md)；范围/谓词隔离、流式 fenced-rejoin 和完整数据库协议仍待后续工作。
