# Distributed KV Storage

Distributed key-value storage written in Go. `kvctl` deploys `kv-engine`,
`repl`, `grpc-proxy` and `clusterstat` with Docker Compose. The optional
`emulator` provides a web UI for the demo.

## API contracts

- `api/proto` contains source contracts
- `api/gen/go` contains generated messages and gRPC stubs
- `internal/repl/proto` and `internal/repl/gen/go` contain the repl-owned Raft protocol

## KV API v1

[`kv.proto`](api/proto/kv/v1/kv.proto) defines `Set`, `Get`, `Add`, `Replace`,
`Delete`, `Incr`, `Decr`, and `GetExpireTime`.
Keys and values are byte sequences; keys must not be empty.

`Add` creates an absent key, `Replace` updates an existing key, and `Delete`
removes an existing key. Each returns whether it changed the key. Expired keys
count as absent. `Incr` and `Decr` operate on decimal `int64` values with signed
`int64` deltas, preserve expiration, and reject overflow without changing the value.

TTL is expressed in seconds:

- `0` means no expiration
- values up to 30 days are relative
- larger values are Unix timestamps

Expired keys are returned as `NotFound`. Other expected gRPC codes are
`InvalidArgument`, `FailedPrecondition`, `Unavailable`, and `Internal`.
Health checks use the standard `grpc.health.v1.Health` service.

`Get` and `GetExpireTime` return an absolute expiration timestamp in seconds,
or `0` for no expiration. During recovery, client methods return `Unavailable`.
With a local `repl`, every mutation goes through commit and `Apply` before its
result is returned. Conditional checks use the timestamp recorded in the command,
so replay has the same result even after a key's expiration time has passed.

Go import path:

```go
import kvv1 "github.com/kirillidk/distributed-kv-storage/api/gen/go/kv/v1"
```

## kvctl

Start the interactive client with a KVService address:

```bash
go run ./cmd/kvctl --address 127.0.0.1:8001
```

```text
kv> set name distributed-kv 0
OK
kv> get name
value: "distributed-kv"
expires_at: 0
```

Use `help` to list command syntax, the corresponding `kv.v1.KVService` RPC,
and the result format:

| Command | RPC | Result |
| --- | --- | --- |
| `set <key> <value> <ttl>` | `Set` | `OK` |
| `get <key>` | `Get` | `value`, `expires_at` |
| `add <key> <value> <ttl>` | `Add` | `success: true\|false` |
| `replace <key> <value> <ttl>` | `Replace` | `success: true\|false` |
| `delete <key>` | `Delete` | `success: true\|false` |
| `get-expire-time <key>` | `GetExpireTime` | `expires_at` |
| `incr <key> <delta>` | `Incr` | `value` |
| `decr <key> <delta>` | `Decr` | `value` |

Values can contain spaces; double quotes support escapes and empty values
(for example, `add empty "" 0`). `delta` is a signed decimal `int64`, including
zero and negative values. Each RPC uses the `--timeout` setting (default `3s`);
errors show the gRPC status code and the session remains open.

## Cluster manifest and sharding

The [version 1 manifest](docs/manifest.md) uses `shard_count` for the number of shards
and groups the default `build` and columns under `shards`. Each entry in
`engine_builds` names an engine command with its arguments. The manifest also accepts
multiple `shard_sets` or an explicit `shards` list. Each replica has its own engine
and WAL directory. The four [Docker Compose manifests](examples/) describe successive
states of the same cluster.

| Target | Change from the previous state |
| --- | --- |
| [base.yaml](examples/base.yaml) | Seven shards, three columns, 21 engines using `stable` |
| [selected.yaml](examples/selected.yaml) | Switch shards 0, 1, 3, 5 and 6 in C to `compressed` with `shards: "0-1, 3, 5-6"` |
| [column.yaml](examples/column.yaml) | Switch the remaining shards 2 and 4 in C to `compressed` |
| [with-d.yaml](examples/with-d.yaml) | Add column D with seven new replicas, keeping the 21 existing engines |

Inspect the explicit node addresses, replica paths and engine commands offline.

```sh
go run ./cmd/kvctl manifest expand -f examples/base.yaml
```

Apply a target with `kvctl apply -f PATH`. The manifest's `cluster_id`
selects the saved Compose project. The CLI reads actual state from the
coordinator, then submits the approved revision inside the Compose network.

The command previews the diff against the last fully applied configuration.
Only `y` or `yes` submits the previewed changes. Press Enter or type `n` to
cancel. New operations process one shard at a time. If the revision or
generation changes before confirmation, review the new diff before applying.
An identical target needs no confirmation. Repeating an active target follows
its progress.

The [key placement function](api/sharding/sharding.go) uses
`CRC32-IEEE(key bytes) % len(shards)` over lexicographically sorted shard IDs.
Reordering the manifest preserves placement. A running cluster rejects changes
to shard count or IDs because existing keys would need to be redistributed.
Adding a column leaves placement unchanged.

## Docker Compose demo

`kvctl up`, `apply` and `down` manage Docker Compose projects.
`kvctl --cluster ID` resolves the proxy from the saved Compose project.
Start Docker with Compose and install the client from
the repository root. The seven-shard examples use the project ID `final-7`.
If the earlier three-shard project `final` occupies the default ports, run
`kvctl down final` first. This keeps its data.

`kvctl up` builds and starts the cluster, attaches the replica dashboard and
prints its URL. Open the link in the terminal. The default is
[127.0.0.1:8090/#replicas](http://127.0.0.1:8090/#replicas). If another
process is using 8090, the dashboard picks a free loopback port.
Run subsequent commands in the same shell if you set `KVCTL_HOME` there.

```sh
go install ./cmd/kvctl
kvctl up -f examples/base.yaml
kvctl --cluster final-7 set order-0 paid 0
kvctl --cluster final-7 set order-1 packed 0
kvctl --cluster final-7 set order-3 shipped 0

kvctl apply -f examples/selected.yaml
kvctl apply -f examples/column.yaml
kvctl apply -f examples/column.yaml
kvctl apply -f examples/with-d.yaml

kvctl --cluster final-7 get order-0
kvctl --cluster final-7 get order-1
kvctl --cluster final-7 get order-3
kvctl down final-7
```

Confirm each diff with `y`. The expected engine replacements are five, two,
zero on repeat with the same generation, and zero when adding D. The last
step adds seven learner containers and admits their replicas one shard at a
time. The 21 original engines and the proxy keep running during that step.
The matrix shows 28/28 ready replicas and the four-voter quorum of three.
Start background writes from the matrix before adding the column.

`kvctl down final-7` stops the project's dashboard and containers, keeping
the data. Use `kvctl up --no-ui -f examples/base.yaml` to skip starting
the dashboard. `kvctl demo stop final-7` stops only the dashboard.
`kvctl demo final-7` starts it again or prints the existing URL.

The first `up` builds the images and waits for a ready leader with quorum in
each shard. The proxy and clusterstat bind to loopback on ports 9000 and 8080.
Show or validate the generated Compose file offline with
`kvctl cluster render -f examples/base.yaml`. Use `kvctl cluster list`,
`kvctl cluster status final-7`, or `kvctl cluster logs final-7 --node shard-1-c`
to inspect the deployment.

To warm the actual show project, run `kvctl up -f examples/base.yaml` and
`kvctl down final-7` in advance. The images, project configuration and volumes
remain available. After adding D, reopen the saved topology with
`kvctl up -f examples/with-d.yaml`. For a clean rehearsal keep the same
`cluster_id` across all four copies, and choose an ID unique to that rehearsal.
A different `KVCTL_HOME` by itself still refers to the same Docker project
name for a given ID. After confirmation, `kvctl cluster destroy ID` stops
the project's attached UI and permanently deletes the deployment and its
data.

### Compression metrics

The matrix compares logical and stored value bytes, the Go memory limit,
and RSS independently. The B/C panel waits for the workload to drain and
both offsets to converge. Missing measurements appear as a dash.
The demo reads metrics through clusterstat in Docker. Prometheus is optional.

## Network isolation demo

Run `make demo` to test network failures in a separate emulator. It starts
local processes with [a loopback manifest](cmd/emulator/testdata/isolated.yaml),
routes traffic through TCP proxies and keeps its data under
`.demo-data/isolated/`. The emulator needs port 8090. If the Docker UI is
already running, `kvctl demo stop final-7` releases that port while the
Docker cluster keeps running.

Select a node in the UI and isolate it to see the remaining replicas
retain a majority. Use **Восстановить узлы** to reconnect it. Press Ctrl+C
in the terminal to stop the emulator and its child processes.

For a custom topology, run `make demo DEMO_MANIFEST=path/to/manifest.yaml`
with free loopback addresses and a separate WAL directory per replica.
The `make demo-large` stress test uses 480 local nodes and 160 shards.

## Development

Go and [Buf](https://buf.build/docs/cli/) are required. Generator versions are
pinned in `buf.gen.yaml` and `internal/repl/buf.gen.yaml`.

```bash
make format
make generate
make ci
make breaking
```

Generated code is committed to the repository and must not be edited manually.
