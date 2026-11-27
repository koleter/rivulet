# mysql-kv configuration examples

[中文](README.md) | [English](README.en.md)

Run from `db-framework`:

```sh
go run ./cmd/dbplan check-config -config examples/mysql-kv/memory-txn.json
go run ./cmd/dbplan serve -config examples/mysql-kv/memory-txn.json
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

`kv` is predefined. General DDL, relational queries and range scans are unsupported. GUI clients issuing metadata queries or initialization SQL may receive explicit unsupported errors. Example credentials use an empty password and a loopback listener.

| Config | Storage | Multi-statement transactions | Restart |
| --- | --- | --- | --- |
| memory.json | Data, log and checkpoints in RAM | Disabled | All data lost |
| memory-txn.json | Data, log and checkpoints in RAM | Native transactions | All data lost |
| disk.json | bbolt and persistent engine log | Disabled | Acknowledged writes recovered |
| disk-txn.json | bbolt and persistent engine log | Native transactions | Decisions recovered; session buffers discarded |

Change `transactions.enabled` on the same disk directory while the process is stopped. Switching storage engines or migrating memory data to disk requires a separate migration, which is not implemented. Pebble is available as `storage.module: "pebble"` with a new storage directory. Relative paths resolve against the process working directory.

With transactions disabled, each mutation uses one atomic `WriteDirect` batch without a transaction journal or prepare/commit coordination. Transaction commands and `SET autocommit=0` return error 1235. With transactions enabled, explicit transactions and autocommit mutations share the native transaction module. Disconnect discards buffered, uncommitted changes.

See the [implementation boundaries](../../docs/12-configurable-mysql-kv.md) (Chinese).
