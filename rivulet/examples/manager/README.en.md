# Independent topology manager demo

[中文](README.md) | [English](README.en.md)

This separate process observes replication groups, persists confirmed topology in FileStore and serves read-only topologytcp snapshots. It starts, stops and restarts independently of data nodes. Elections stay inside each group.

Every configured process must host every listed group, using the same complete fixed voter set, as in the [KV demo](../kv/README.en.md). The manager checks node identities and membership hashes. `-peers` must list all members, not just discovery seeds.

## Run

From the module root, start KV in three terminals. Set the same PEERS in each:

```sh
PEERS='n1=tcp://127.0.0.1:7101,n2=tcp://127.0.0.1:7102,n3=tcp://127.0.0.1:7103'
# Run one command in each terminal.
go run ./examples/kv -node n1 -listen 127.0.0.1:7101 -dir /tmp/rivulet/n1 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
go run ./examples/kv -node n2 -listen 127.0.0.1:7102 -dir /tmp/rivulet/n2 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
go run ./examples/kv -node n3 -listen 127.0.0.1:7103 -dir /tmp/rivulet/n3 -peers "$PEERS" -primaries a=n1,b=n2,c=n3
```

In a fourth terminal set PEERS and run:

```sh
go run ./examples/manager -listen 127.0.0.1:7100 -dir /tmp/rivulet/manager -peers "$PEERS" -groups a,b,c -interval 500ms
```

The first startup waits for a confirmed primary in every group, then writes a readiness JSON object to stdout: `{"URL":"tcp://127.0.0.1:7100"}`. Diagnostics and revision changes go to stderr. On restart, the persisted last confirmed view can be served while observations recover.

In another terminal:

```sh
go run ./examples/manager -action snapshot -url tcp://127.0.0.1:7100
go run ./examples/manager -action transfer -url tcp://127.0.0.1:7100 -group a -target n2
go run ./examples/manager -action snapshot -url tcp://127.0.0.1:7100
```

Transfer reads member endpoints from topology, discovers the current primary, then calls TransferLeadership. It does not assign authority by writing metadata. Transfer to the current primary is idempotent. Revision advances only after observation confirms the result, so the next immediate snapshot may contain the previous view.

## Failure and restart

Stop a KV process that currently leads a group. Group voters elect a replacement and the manager eventually publishes its primary and epoch. Restart the old process with its original identity and directory to catch up. Stop the manager: KV clients can still discover primaries from their seed lists and continue operations. Restart it: revision does not reset.

With two data nodes stopped, the manager cannot confirm a majority and preserves its last confirmed view while reporting observation failures. A snapshot is an observation, not a lease, a current availability guarantee or write authorization. Clients must handle NotPrimary, network errors and unknown outcomes; leadership can change after a successful observation.

FileOwnership holds the directory's lock for the process lifetime. A second manager using it waits; process death releases the local OS lock. Multi-host management elections are not implemented. Local locks on separate machines do not coordinate. Do not feed this observer's topology file into the generic controllers demo: their lifecycle models differ.

## mTLS

Use the KV cluster CA and identity settings, switching all peer and query URLs to `tls://`. The manager acts as both RPC client and topology server; its certificate needs matching SANs and client/server usages:

```sh
go run ./examples/manager -peers "$TLS_PEERS" -groups a,b,c -dir /tmp/rivulet/manager-tls \
  -tls-ca ca.pem -tls-cert manager.crt -tls-key manager.key
go run ./examples/manager -action snapshot -url tls://127.0.0.1:7100 \
  -tls-ca ca.pem -tls-cert client.crt -tls-key client.key
go run ./examples/manager -action transfer -url tls://127.0.0.1:7100 -group a -target n2 \
  -tls-ca ca.pem -tls-cert client.crt -tls-key client.key
```

Both links verify certificates and reject plaintext endpoints with TLS configuration. Tests generate temporary certificates and verify observation, snapshots, transfer and client-identity rejection:

```sh
GOWORK=off go test -race ./examples/manager
```
