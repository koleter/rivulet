# Multiprocess KV replication example

[中文](README.md) | [English](README.en.md)

This is an acceptance example inside db-cluster, not a separate database project. It has no dependency on db-framework. Each process hosts multiple shards with interleaved primary/replica roles. Application flags are assembled into Options; libraries do not read application configuration files.

## Starting three processes

Build from db-cluster:

```sh
go build -o /tmp/dbplan-kv ./examples/kv
```

Run the command below in three terminals, replacing node, listen, and dir according to this table:

| Process | node | listen | dir | Primary shard |
| --- | --- | --- | --- | --- |
| 1 | n1 | 127.0.0.1:7101 | /tmp/dbplan-kv-data/n1 | a |
| 2 | n2 | 127.0.0.1:7102 | /tmp/dbplan-kv-data/n2 | b |
| 3 | n3 | 127.0.0.1:7103 | /tmp/dbplan-kv-data/n3 | c |

```sh
/tmp/dbplan-kv -node n1 -listen 127.0.0.1:7101 \
  -dir /tmp/dbplan-kv-data/n1 \
  -peers 'n1=http://127.0.0.1:7101,n2=http://127.0.0.1:7102,n3=http://127.0.0.1:7103' \
  -primaries 'a=n1,b=n2,c=n3' -acks 1
```

Every process hosts a/b/c; each shard has one primary and two replicas. File mode requires one replica's Durable acknowledgment. Omit dir for nonpersistent memory with Applied acknowledgments; the application still chooses acks. For one primary and one replica, list only n1/n2 with a=n1,b=n2. A single-node demo uses acks=0.

## Access, checkpoints, and recovery

```sh
/tmp/dbplan-kv -action put -group a -request order-1 -key hello -value world
/tmp/dbplan-kv -action get -group a -key hello
/tmp/dbplan-kv -action result -group a -request order-1
/tmp/dbplan-kv -action status -group a
/tmp/dbplan-kv -action flush -group a
/tmp/dbplan-kv -action checkpoint -group a
```

The default client endpoint is http://127.0.0.1:7101. For the b/c primaries, set url to the endpoints on ports 7102/7103. Replica reads may specify min-lsn. put/delete require request. Repeating the same command returns its original result; reusing an ID with a different command is an error.

After a timeout, query or retry the original request. Known=false means only that the result is not currently visible; it may still commit later. Do not invent a new ID to repeat an operation with an unknown outcome.

Record the node information printed at startup. Stop or kill a replica, then restart it using the same command, directory, and identity. Later writes or flush catch it up. checkpoint requires all configured replicas to be online and to apply the committed position; an offline replica blocks collection.

This example has no automatic election. Stopping a primary stops primary writes to that shard; restarting it recovers service. Controller tests verify controlled failover. Applications still need actual fencing and commit evidence. Changing directories, roles, or epochs does not replace fencing.

## Automated acceptance

```sh
go test -race ./examples/kv ./replication/...
```

Tests start three independent operating-system processes and verify interleaved shards, writes while a replica is offline, catch-up, killing/restarting all processes, idempotency-result recovery, and followers refusing to promote themselves.
