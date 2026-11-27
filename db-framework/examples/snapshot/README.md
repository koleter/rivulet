# 跨分片一致快照

[中文](README.md) | [English](README.en.md)

在 db-framework 目录执行 `go run ./examples/snapshot`。

示例以三个真实 TCP 节点交错承载两个一主两从分片，使用 bbolt 和 Durable/All 确认。建立快照后共同更新两个分片，输出：

```text
snapshot: x=old y=old; current x=new
```

随后关闭快照并按批次回收历史版本。数据目录为临时目录，退出时删除。完整语义、重试和兼容边界见[存储化 MVCC 与快照](../../docs/11-stored-mvcc-and-snapshots.md)。
