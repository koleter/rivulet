# Model catalog and unified transaction example

[中文](README.md) | [English](README.en.md)

Run from db-framework:

```sh
go run ./examples/modelcatalog
```

The example embeds three nodes in one process with real HTTP replication, two shards, temporary bbolt storage, one primary/two replicas, and Count(1)+Durable. Accounts and profiles are separate named KV bindings using the same namespace/key to demonstrate isolation. One Write merges both into a native cross-shard transaction with heterogeneous transactions disabled. A separate Client submits and reads the transaction. Temporary storage is removed afterward.

Both bindings reuse kv.Model. This does not implement a document/graph database, Redis protocol, or global snapshot isolation. The catalog is the first step toward a unified multi-model kernel; concrete models and specialized queries remain future work.

## Application assembly

```go
catalog, err := model.NewCatalog(model.CatalogOptions{
    Default: "accounts",
    Models: []model.Registration{
        {Name: "accounts", Plugin: kv.Model{}},
        {Name: "profiles", Plugin: kv.Model{}},
    },
})
// Check err, then inject catalog into both Server/Client Options.Model.
```

Each model.Write.Model selects a binding; an empty name uses the default. The catalog invokes model planners, merges branches targeting the same shard, and submits one request to the existing native coordinator. Planners must only generate plans, with no database writes or independent commits. Get reads the default model; GetModel selects a named model. Plugins implementing model.Keyer support simple point lookups; specialized queries need their own planners.

The catalog scopes physical keys with the binding name and uses the same scope before routing. Plugins generate local encoded keys; the catalog isolates bindings. Catalog.EncodeKey converts an already encoded local key into a physical key for the framework Read API.

Go Options supply the static catalog; there are no configuration files. Clients and servers must use matching registrations and codec versions. Existing single-model Options.Model=kv.Model{} keeps its key format. Catalog mode uses a new keyspace and does not migrate existing data automatically. Binding names are part of persistent key layout, so renames require explicit migration.

## Validation

```sh
go test -race ./model/... -run Catalog
go test -race . -run Catalog
```

Tests cover same-key isolation, consistent routing/lookups, native cross-model commit, joint rollback on conflict, idempotent retries, and lock/decision recovery after checkpoints. Models share one set of shards and transaction journal. Independent framework clusters do not become one transaction domain by using the same Catalog.
