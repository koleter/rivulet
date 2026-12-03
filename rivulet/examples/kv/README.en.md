# Multiprocess KV: automatic failover and controlled handoff

[中文](README.md) | [English](README.en.md)

Every process hosts all configured shards and starts failure elections by default. There is no election mode flag. `-primaries` is a startup tie-breaking preference, not authority. Each member owns a persistent directory (`-dir`, default `data/<node>`).

Start three terminals with the same peers:

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
# terminal 1
go run ./examples/kv -node n1 -listen 127.0.0.1:7101 -dir /tmp/rivulet/n1 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
# terminal 2
go run ./examples/kv -node n2 -listen 127.0.0.1:7102 -dir /tmp/rivulet/n2 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
# terminal 3
go run ./examples/kv -node n3 -listen 127.0.0.1:7103 -dir /tmp/rivulet/n3 -peers "$PEERS" -primaries a=n1,b=n2,c=n3 -log-level debug
```

The readiness message means the listener is up; wait for initial election before writing. A single node has no redundancy; two voters require both online. Use at least three members to exercise failover.

```sh
URLS='tcp://127.0.0.1:7101,tcp://127.0.0.1:7102,tcp://127.0.0.1:7103'
go run ./examples/kv -action put -urls "$URLS" -group a -request req-1 -key hello -value world
go run ./examples/kv -action get -urls "$URLS" -group a -key hello
go run ./examples/kv -action transfer -urls "$URLS" -group a -target n2
```

Clients discover the primary before sending an operation once. Kill the current primary and the surviving majority elects a replacement. Restart it with the same identity/directory to rejoin as a follower. A requested transfer commits a target-bound intent, catches up the target and lets it win the next election; automatic failure handling remains active. External controllers can call Client.TransferLeadership(ctx,target). Inspect status after unknown transfer outcomes.

Run the [independent manager](../manager/README.en.md) to observe a/b/c, persist global topology and serve TCP snapshots. Stopping it does not stop group elections. See the [demo index](../README.en.md) for coverage and the single-command verification script.

Quorum is the default ACK policy. Count/-acks and All add follower confirmations; Fixed/-ack-nodes waits for a named set (zero -acks means all). ReplicationTargets restricts destinations but must cover a majority and satisfy confirmations. ReplicaSources permits leader-authorized follower catchup. Heartbeat/election/rank-delay tune scheduling; durable log term/index determine freshness. No ACK setting weakens quorum safety.

Read/Query require the current primary and a quorum barrier. Reuse request IDs for unknown writes. Voters are fixed; changing peers or deleting state cannot safely reconfigure a group. Online voter changes and automatic conversion of legacy nonempty WALs are not supported.

Use tls:// peers and -tls-ca/-tls-cert/-tls-key for mTLS. JSON logs go to stderr, readiness/results to stdout. Info records votes/elections/roles/sources/snapshots/transfers, Debug records batches/positions/ACKs, Warn/Error records failures. Payloads and values are never logged. Run `go test -race ./examples/kv` for multiprocess TCP/mTLS, restart, idempotency and failover checks.
