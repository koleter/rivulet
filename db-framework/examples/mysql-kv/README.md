# mysql-kv 配置示例

[中文](README.md) | [English](README.en.md)

从 `db-framework` 目录运行：

```sh
go run ./cmd/dbplan check-config -config examples/mysql-kv/memory-txn.json
go run ./cmd/dbplan serve -config examples/mysql-kv/memory-txn.json
```

另一个终端连接：

```sh
mysql --protocol=TCP -h 127.0.0.1 -P 3307 -u app -A app
```

```sql
INSERT INTO kv (`key`, value) VALUES ('hello', 'world');
SELECT `key`, value FROM kv WHERE `key` = 'hello';
BEGIN;
UPDATE kv SET value = 'transaction' WHERE `key` = 'hello';
INSERT INTO kv (`key`, value) VALUES ('second', 'same commit');
COMMIT;
```

`kv` 是预定义的逻辑表，无需建表。没有通用 DDL、范围扫描或关系型 SQL。GUI 客户端若自动查询系统表或执行初始化 SQL，可能收到明确的“不支持”错误。样例账户的密码为空，仅监听本机回环地址。

| 配置 | 存储 | 多语句事务 | 进程重启 |
| --- | --- | --- | --- |
| memory.json | 数据、日志、检查点均在内存 | 关闭 | 丢失全部数据 |
| memory-txn.json | 数据、日志、检查点均在内存 | 原生事务 | 丢失全部数据 |
| disk.json | bbolt 数据与持久日志 | 关闭 | 恢复成功响应的写入 |
| disk-txn.json | bbolt 数据与持久日志 | 原生事务 | 恢复提交决定；丢弃会话暂存写入 |

停止进程后可在同一落盘目录切换 `transactions.enabled`。存储模式和引擎之间的数据迁移尚未实现；改成 `module: "pebble"` 时使用新的 `storage.path`。路径相对于进程工作目录解析。

关闭事务时，每个修改语句通过 `WriteDirect` 完成一次原子批次，不经过事务日志和 prepare/commit 协调；`BEGIN`、`COMMIT`、`ROLLBACK` 和 `SET autocommit=0` 返回 1235。开启事务后，显式事务和自动提交修改都使用原生事务模块；连接断开会丢弃尚未提交的暂存修改。

完整接口、SQL 范围、限制及测试见[实现说明](../../docs/12-configurable-mysql-kv.md)。
