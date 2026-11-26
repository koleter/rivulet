# Multiprocess framework KV example

[中文](README.md) | [English](README.en.md)

The [standalone manager](../manager/README.en.md) provides init/serve/status/switch/resume/rejoin. To resume interrupted switches after cold startup, add the maintenance flag to data servers and use authoritative topology. Pending shards expose control operations only; healthy shards start normally. StrictStartup remains the default. Maintenance is durable: a role change alone does not enable business traffic or ACKs; the LastSwitch publication receipt must be confirmed.

Each service process uses framework.NewServer to open only its own replicas. Independent clients use framework.NewClient. The example exercises framework models, cross-shard transactions, and recovery.

## Starting services

Build from db-framework:

```sh
go build -o /tmp/dbplan-clusterkv ./examples/clusterkv
```

Start one service in each of three terminals, replacing node and dir using this table. Default ports come from peers:

| node | dir | Address | Primary shard |
| --- | --- | --- | --- |
| n1 | /tmp/dbplan-framework/n1 | 127.0.0.1:7201 | a |
| n2 | /tmp/dbplan-framework/n2 | 127.0.0.1:7202 | b |
| n3 | /tmp/dbplan-framework/n3 | 127.0.0.1:7203 | c |

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-framework/n1
```

By default each node hosts all three shards, each with one primary and two replicas. Writes wait for one replica's Durable acknowledgment. Omit dir for memory storage with Applied acknowledgments. Add followers=1 to every service and client for one replica per shard. A single-node setup also requires peers, primaries, followers=0, and acks=0.

Default peers are n1=http://127.0.0.1:7201,n2=http://127.0.0.1:7202,n3=http://127.0.0.1:7203; default primaries are a=n1,b=n2,c=n3. Override them with the corresponding flags. The lexicographically first shard is the journal, a by default. Application flags assemble Go Options; there are no application configuration files.

## Clients

```sh
# Plan and route through the KV model
/tmp/dbplan-clusterkv -action write -request put-1 -key hello -value world
/tmp/dbplan-clusterkv -action read -key hello

# Explicitly write one key to each of a/b/c through cross-process 2PC
/tmp/dbplan-clusterkv -action transaction -request cross-1 -value approved
/tmp/dbplan-clusterkv -action read -shard a -key hello-a
/tmp/dbplan-clusterkv -action read -shard b -key hello-b
/tmp/dbplan-clusterkv -action read -shard c -key hello-c
/tmp/dbplan-clusterkv -action status -request cross-1
/tmp/dbplan-clusterkv -action recover
```

transaction uses a low-level Request to assign hello-shard keys explicitly; read those keys with an explicit shard. Ordinary write/read use KV model routing. The low-level api.Result stores byte values, so JSON output uses base64.

Clients open no engines or listening ports. Execute/Recover are sent to the current journal primary. All clients share that server's gate, so recovery waits for active executions. Each operation binds to the journal primary's epoch; an old coordinator cannot follow a new primary and keep changing decisions.

Use the original request ID for lookup or retry after an unknown outcome. Clients never automatically resend a request that may have executed. A currently missing result is not proof of a final abort.

## Restart and controlled administration

Stop or kill a service, then restart with the same directory and identity. Recovery leaves missing participants unresolved rather than skipping them. Repeating recover after completion does not commit twice.

This example does not elect a primary automatically. To use remote checkpoint and other administration operations, explicitly start the service with admin:

```sh
/tmp/dbplan-clusterkv -node n1 -dir /tmp/dbplan-framework/n1 -admin
/tmp/dbplan-clusterkv -action checkpoint -node n1 -shard a
```

Administration RPC is disabled by default. Applications can inject authentication and TLS through HTTPOptions.Middleware, Client, and NodeOptions.Listener. Controlled failover still requires actual fencing and commit evidence; admin does not replace either. After role/epoch changes, restart Options must match durable state. Rejoining an old node still requires application-managed fencing and recovery.

## Authoritative topology

Services and clients can add topology-url, for example -topology-url https://control.example/topology, to share a read-only metadata service. Omitting it preserves static deployment. Management applications assemble ManagedFailover and RejoinController through Go Options; the example does not include automatic takeover without platform fencing.

See [persistent topology and rejoin](../../docs/08-topology-and-rejoin.md) (Chinese) for initialization, the recovery-process Start callback, and resuming interrupted work. Run go test -race -run TestDurableTopologyRejoinResumesAcrossManagerAndReplicaProcessKill . from db-framework for full acceptance.

## Verification

```sh
go test -race -run 'TestMultiprocess|TestRemote|TestPublicTransport' .
```

Tests cover three independent framework processes, one/multiple replicas, killing coordinators or participants, recovery exclusion during live execution, immutable durable commits, remote Target failover after actual process fencing, lost replies, TLS, and administration disabled by default.
