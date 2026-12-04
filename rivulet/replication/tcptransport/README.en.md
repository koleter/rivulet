# TCP replication transport

[中文](README.md) | [English](README.en.md)

This package replaces `httptransport` with versioned, length-framed binary TCP messages. RPC envelopes and structured payloads use no JSON, and byte payloads use no Base64; the protocol contains no HTTP. Client implements `Peer`, `CheckpointPeer` and `RecoveryArchiver` for direct injection into `replication.Options.Downstream`.

Start a server with `ServerOptions{Groups: map[string]*replication.Node{"orders": node}}`. Create a client using `ClientOptions{URLs: []string{server.URL()}, Group: "orders"}`. Close both when finished. Endpoints must use `tcp://host:port` or `tls://host:port`; operations other than Execute require exactly one endpoint.

## TLS and mTLS

Load an identity using `tls.LoadX509KeyPair` and a CA pool using `x509.NewCertPool`/`AppendCertsFromPEM`, checking errors. Pass this configuration to both node servers and their clients:

```go
nodeTLS := &tls.Config{
    MinVersion: tls.VersionTLS12,
    Certificates: []tls.Certificate{identity},
    RootCAs: clusterCA,
    ClientCAs: clusterCA,
    ClientAuth: tls.RequireAndVerifyClientCert,
}
```

Server URL() returns `tls://`. Clients verify certificate chains and hostnames; servers verify client identities. Node certificates need appropriate serverAuth/clientAuth usages and SANs matching endpoint hosts. Omit ClientAuth/ClientCAs for server-authenticated TLS; such clients need no identity. Use a separate CA for each cluster; enforce more specific membership authorization with `tls.Config.VerifyConnection`.

Configurations are cloned and the minimum TLS version is raised to 1.2. InsecureSkipVerify, unverified client-authentication modes and a TLSConfig paired with a plaintext endpoint are rejected. A `tls://` client without a TLSConfig uses system roots. Applications own certificate issuance, loading and rotation. The [KV example](../../examples/kv/README.en.md) exposes certificate file flags.

## Limits and lifecycle

| Option | Client default | Server default |
| --- | --- | --- |
| Ordinary RPC | Timeout: 3s | RequestTimeout: 30s |
| StreamTimeout | 5m | 5m |
| IdleTimeout | 15s | 30s |
| TLS handshake | Connection/RPC deadline | HandshakeTimeout: 3s |
| MaxConnections | 4, including idle connections | 256 |
| MaxFrameBytes | 32 MiB | 32 MiB |
| MaxStreamBytes | 1 GiB | 1 GiB |

Zero selects defaults. Invalid limits fail requests on NewClient or return an error from Start. Each side configures its own timeouts; the protocol does not transmit caller timeout budgets. An earlier caller context deadline only shortens client-side waiting, including queuing, dialing and transmission. The server creates its operation context from its own RequestTimeout or StreamTimeout and cancels it on shutdown. Client cancellation closes the connection without directly canceling the server operation context; a disconnect can still cause server network I/O to fail earlier. Upload readers must support cancellation of their own underlying reads when needed.

The protocol uses the `RVT1` binary format throughout:

| Part | Encoding |
| --- | --- |
| Frame header | Four bytes `RVT1`, then a four-byte big-endian payload length |
| Struct | Exported fields in Go declaration order, without names or type descriptors |
| Integer | Eight bytes, big-endian; signed values use two's complement |
| Boolean / pointer presence | One byte, either 0 or 1; present pointers are followed by their value |
| String | Four-byte big-endian byte length, then raw bytes |
| Byte slice / other slice / map | Four-byte big-endian count: 0 means nil, otherwise actual length/count plus one; contents follow |
| Map | String keys sorted in byte order, each followed by its value |

Requests contain Group, Method, Data, Upload, Streaming and Size, in that order. Responses contain Data, Error (Code and Message), Stream and Size. Data encodes the corresponding RPC parameters or result; parameterless requests use an absent-pointer marker. Empty frames only terminate raw streams. Decoders validate versions, lengths, complete fields, flags and trailing bytes; collection counts are checked against remaining frame bytes before allocation. Structured field types and order define the protocol, so changes require reviewing both endpoints.

Type layouts are cached. Encoders calculate message size and allocate a single payload buffer; decoded byte slices borrow their owned frame to avoid another copy. Application commands, results and legacy snapshot contents remain opaque bytes. Run `go test ./internal/tcpwire -run '^$' -bench BenchmarkReplicationCodec -benchmem` from the module root to compare binary and JSON replication codecs.

Each connection exchanges one request/response at a time; the bounded pool permits concurrency. A stale connection fails the current request; a subsequent call may reconnect. Network failures never replay the current request. Execute tries another endpoint only after an explicit NotPrimary reply. Resolve unknown writes through the original idempotency ID.

Client Close interrupts work and releases connections. Server Close stops admission, cancels work and waits until its context expires. Interrupted writes may have unknown outcomes. Observe server.Errors for listener failures.

## Streams and recovery

SyncCheckpoint supports streamed follower bootstrap. OpenRecoveryArchive/InstallRecoveryArchive transfer raw recovery archives in chunks up to 64 KiB, validating declared sizes and terminators. The replication core still validates checksums, epochs and recovery authority. Fully consumed downloads return their connection to the pool; early Close discards it. Always close download readers. Streams bypass the RPC frame limit while remaining subject to MaxStreamBytes, TransferOptions and deadlines.

Recovery RPCs require explicit `AllowRejoin: true`. Installation leaves a node quarantined until ActivateRejoin validates its committed evidence. Role changes and maintenance release remain Go API/application control operations; no additional remote management writes are exposed.

## Consensus RPCs and discovery

All group nodes expose probe/vote/append/fetch/snapshot RPCs and raw snapshot uploads. Ordinary replication/snapshot administration cannot bypass consensus checks. Internal clients use one endpoint and trusted member authentication. Business clients may enable `DiscoverLeader: true` with multiple seed URLs; discovery is read-only and writes are sent once. Network failures/InDoubt do not replay writes. Group Read/Query require the primary and a fresh quorum barrier.

Operators/controllers call `client.TransferLeadership(ctx, "n2")` against the current primary. The internal election-transfer RPC validates a committed intent and runs a real election; direct role assignment is not a handoff mechanism. Inspect status after unknown transfer outcomes.
