# Distributed KV Storage

Distributed key-value storage written in Go. The project includes `kv-engine`,
`repl`, `kvctl`, `clusterstat`, and a local demo controller, `emulator`.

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

The version 1 manifest accepts compact `shard_sets` and explicit `shards`.
Each replica has its own engine and WAL directory. The example defines 64
shards across 21 repl nodes, with three voting replicas per shard.
[Example manifest](examples/cluster.yaml) · [Explicit manifest format](docs/manifest.md)

```sh
repl manifest expand --manifest examples/cluster.yaml
repl manifest plan --current cluster.yaml --desired next.yaml
repl manifest apply --current cluster.yaml --desired next.yaml
```

Engine profiles support updating one replica or a column across shards.
`apply` requires the shared `REPL_MANIFEST_TOKEN` set on the repl nodes
and in the CLI environment.

A key selects index `CRC32-IEEE(key bytes) % len(shards)` in the lexicographically
sorted shard IDs. Reordering the manifest preserves placement. Each engine
rejects keys outside its shard with `FailedPrecondition`. [Go key placement function](api/sharding/sharding.go)

## Local demo

Run `make demo` and open [the UI](http://127.0.0.1:8090). The emulator starts
the four nodes in [examples/demo.yaml](examples/demo.yaml). Stop node-1 and
node-2 under load to see shard-a lose its majority while shard-b keeps
accepting writes. Restore the nodes to watch the replicas catch up.

Run `make demo-large` for [480 local nodes](examples/demo-large.yaml).
The 160 shards each have three dedicated nodes. This starts 1441 processes
including the emulator, supervisors, engine guards and engines. Start it
before presenting and wait for all replicas and quorums in the header.
Use one demo at a time as both serve the UI on port 8090.

Each cell on the map represents one shard. Select a cell, use the arrow
keys or search for a shard or node by name. Click **Внимание** or
**Нет кворума** to cycle through affected shards. **Все связи** shows all
replica groups. Green nodes are leaders and dashed red lines mark isolated links. With load running, isolate `s000-a` and
`s000-b` to drop quorum on `s000`. The other shards can still write.
Use **Восстановить узлы** to reconnect them. The large demo keeps its
WALs in `.demo-data/large-480/`.

Open **Таблица** or [the replica table](http://127.0.0.1:8090/#replicas)
for a live view grouped by manifest column. The dividers in each column
mark node boundaries. A badge shows how many shards share that node.
Select a cell for replica details and node controls. Stopping or isolating
a node affects all shards it hosts. **Проблемные** filters the table to
shards with unavailable or isolated replicas, missing quorum or a leader
count other than one.

Both examples use [`single_host: true`](docs/manifest.md) to assign loopback
ports automatically. The small demo uses `placement.voters` for overlapping
groups. The large demo generates nodes from `shard_sets` and `columns`.

To inspect the expanded configuration or run a different local manifest:

```sh
./.demo-bin/repl manifest expand --manifest examples/demo.yaml
./.demo-bin/repl manifest expand --manifest examples/demo-large.yaml
make demo DEMO_MANIFEST=path/to/local.yaml
```

Use a trusted compact or explicit manifest with free loopback ports,
matching repl listen and connect addresses, and a separate data directory
per replica. The emulator runs the configured engine commands with the
repl binary directory first on PATH. Relative paths start at the working
directory. The default WALs persist in `.demo-data/` across runs. Use fresh
directories when changing shard placement.

The emulator reads the manifest at startup. It gives each repl process a
temporary expanded copy with remote peer addresses routed through local
TCP proxies for network isolation. The source YAML stays unchanged.
The multi-host [cluster example](examples/cluster.yaml) requires separate hosts.

### Final rollout demo

Run from the repository root. The emulator starts three nodes with three
shards and serves the [replica table](http://127.0.0.1:8090/#replicas).
[Clusterstat](http://127.0.0.1:8080/api/v1/manifest) shows the live manifest status.
The emulator's write button and load generator use grpc-proxy on port 9000.
The comparison tool reads each replica directly. Network isolation is disabled
because the nodes connect directly and share one manifest. The node stop,
start and durability check controls remain available.

Terminal 1

```sh
make demo-final
```

Terminal 2, once the launcher reports nine ready replicas

```sh
export PATH="$PWD/.demo-bin:$PATH"
export REPL_MANIFEST_TOKEN="$(cat .demo-data/final-compression/manifest-token)"
kvctl --address 127.0.0.1:9000
```

In `kvctl`, enter the following commands.

```text
set order-0 paid 0
set order-1 packed 0
set order-3 shipped 0
exit
```

Run the plans and applies from terminal 2. Run the three get commands below
after each apply. Clusterstat returns the applied revision and generation
at `/api/v1/manifest` and per-node replica PIDs, engine revisions, readiness
and recovery offsets at `/api/v1/manifest?node_id=shard-0-2-a`. Use the node
IDs ending in `-b` and `-c` to inspect the other replicas.

```sh
dir=examples/final
repl manifest plan  --current "$dir/base.yaml" --desired "$dir/selected.yaml"
repl manifest apply --current "$dir/base.yaml" --desired "$dir/selected.yaml" --batch-size 1
repl manifest plan  --current "$dir/selected.yaml" --desired "$dir/column.yaml"
repl manifest apply --current "$dir/selected.yaml" --desired "$dir/column.yaml" --batch-size 1
repl manifest apply --current "$dir/selected.yaml" --desired "$dir/column.yaml" --batch-size 1

printf '%s\n' 'get order-0' 'get order-1' 'get order-3' exit | kvctl --address 127.0.0.1:9000
```

The first apply replaces shard-0/b and shard-1/c. The second replaces
shard-0/c and shard-2/c. Repeating the second apply preserves the operation
generation and all nine PIDs.

Stop the demo with Ctrl+C in terminal 1. Run `make demo-final` again to recover
the data and rollout state from `.demo-data/final-compression/`. The launcher prints the
coordinator's current revision and any saved operation. If a rollout resumes,
wait for it to finish before starting the next one. If it fails, inspect the
reported replica, resolve the error and repeat the same apply command.
Once the rollout to `column.yaml` is complete, restore the initial settings
explicitly for the next demo.

```sh
repl manifest apply --current examples/final/column.yaml --desired examples/final/base.yaml --batch-size 1
```


### Engine memory and value compression

`kv-engine --memory-limit-mib 128 --value-compression flate` sets a soft Go
runtime limit and uses DEFLATE for values of at least 1,024 bytes when it
reduces their size. The default compression mode is `none`. Omitting the
limit keeps the Go process setting, including `GOMEMLIMIT`. The limit affects
the runtime's garbage collection and has no eviction policy.

The final demo uses 64 MiB and `none` on A, and starts B and C at 128 MiB
and `none`. The selected replicas switch to `flate` at 128 MiB during
the rollout. All profiles expose metrics on the assigned loopback ports.

Before applying `selected.yaml`, check the key route and load a compressible
JSON value through the proxy.

```sh
curl -fsS 'http://127.0.0.1:8090/api/key?key=demo-json-0'
python3 - <<'PY' | kvctl --address 127.0.0.1:9000
import json
value = json.dumps({"records": ["order:paid;" * 744]}, separators=(",", ":"))
print("set demo-json-0 " + json.dumps(value) + " 0")
print("exit")
PY
```

Pause the load generator after the first apply. Check for equal
`applied_offset` on B and C in clusterstat, then compare their metrics
and verify the 64 MiB limit on A.

```sh
for port in 19010 19020 19030; do
  curl -fsS "http://127.0.0.1:$port/metrics" |
    grep -E '^(kvengine_(value_(logical|stored)_bytes|memory_limit_bytes|build_info)|process_resident_memory_bytes)'
done
```

`kvengine_value_logical_bytes` and `kvengine_value_stored_bytes` count
only value bytes in physical entries, including expired entries that still
occupy storage. They exclude keys and metadata. `process_resident_memory_bytes`
reports RSS where supported. `kvengine_memory_limit_bytes` reports the runtime
limit in bytes, with MaxInt64 (9,223,372,036,854,775,807, rounded in the
Prometheus sample) representing the unlimited default. In
`kvengine_build_info{version,compression}`, the build version comes from the
module version or VCS revision and is `unknown` when metadata is unavailable.

The engine command changes produce new manifest revisions. The updated demo
starts with separate WAL, rollout state and token in
`.demo-data/final-compression/`. To return to the older profile demo and its
data, stop the updated demo and use the older sources with the complete
`.demo-data/final/` directory. For a clean run, use a temporary source copy
with its own empty demo data directory. The WAL format is shared across
compression modes, and each restart rebuilds the in-memory representation
from committed events.

### Final demo projector dashboard

`make demo-final` opens the replica matrix at
`http://127.0.0.1:8090/#replicas`. The header shows the rollout generation,
phase, progress, current and target revisions, and ready replica count. The
matrix shows the role, named profile, readiness, and highlighted replicas
updated in the current generation. Open a cell for the engine revision, PID,
PID replacement or crash restart, Raft offsets, compression mode, Go limit,
RSS, and value byte counters.

The final view reads manifest status from clusterstat and scrapes the local
engine metrics endpoints from the manifest. It does not require Prometheus.
Unknown metrics are shown as `—`. The B/C panel compares the selected shard
only after the load has stopped and both replicas have the same applied
offset. The savings percentage is based on value bytes and does not represent
RSS savings.

Seed the reproducible demonstration data through the proxy in a second
terminal.

```sh
make demo-final-seed
printf '%s\n' 'get order-0' 'get order-1' 'get order-3' exit | kvctl --address 127.0.0.1:9000
```

The seed command writes 256 repeated-field JSON values of about 4 KiB on each
shard and the three control keys. Stop the background load from the panel
before comparing shard-0/B and shard-0/C. Apply manifests from the second
terminal with `repl manifest apply`. After `base → selected`, B is compressed
and C is still standard. After `selected → column`, C is compressed too. The
last PID comparison remains visible after completion. Return explicitly with
`column → base` before stopping the demo.

The final demo uses `.demo-data/final-compression/`. Keep the older
`.demo-data/final/` for the task 01 profile. The dashboard is only enabled by
`--final`. Ordinary `make demo` keeps its network isolation controls and its
existing route.

## Docker demo with kvctl

From the repository root, build the CLI and start the three-node Docker Compose
demo. Docker Engine and the Compose plugin are required for deployment.
Manifest validation, expansion and Compose rendering work offline.

```sh
go build -o .demo-bin/kvctl ./cmd/kvctl
export PATH="$PWD/.demo-bin:$PATH"
dir=examples/docker

kvctl manifest validate -f "$dir/cluster.yaml"
kvctl manifest expand -f "$dir/cluster.yaml"
kvctl cluster render -f "$dir/cluster.yaml" | docker compose -f - config --quiet
kvctl cluster up -f "$dir/cluster.yaml"
kvctl cluster status demo
kvctl --cluster demo set order-0 "paid now" 0
kvctl --cluster demo set order-4 "packed" 0
# Allow followers to catch up before the demo reads.
sleep 1
kvctl --cluster demo get order-0
kvctl --cluster demo get order-4
kvctl -i --cluster demo
```

The proxy may read from a follower that is still applying a recent write.
The pause above is for the demo. If a key is missing immediately after a
successful write, retry the read after replication catches up.

Use `exit` to leave the session. The original `kvctl --address HOST:PORT`
also opens a session and accepts one-shot commands with the same flag.
Compose publishes only the proxy and clusterstat on loopback. If the
process-based demo is running on the same host, pass unused ports on the
first `up`, for example `--proxy-port 19000 --clusterstat-port 18080`.

```sh
kvctl manifest plan -f "$dir/selected.yaml"
kvctl manifest apply -f "$dir/selected.yaml" --batch-size 1
kvctl manifest apply -f "$dir/column.yaml" --batch-size 1
kvctl manifest apply -f "$dir/column.yaml" --batch-size 1
kvctl cluster logs demo --node shard-0-1-b
kvctl cluster down demo
kvctl cluster list
kvctl cluster up -f "$dir/column.yaml"
kvctl --cluster demo get order-0
kvctl --cluster demo get order-4
```

The first apply replaces the engine for `shard-0` on B. The second replaces
the remaining B engine. Repeating the same apply produces zero replacements.
`down` removes the containers and network while preserving node volumes
and the confirmed manifest. The final `up` reuses the original host ports.
A pending manifest is kept until the coordinator confirms its revision.

Deployment state lives in `~/.kvctl/clusters/`. Set `KVCTL_HOME` to use a
separate state directory. `cluster list` reports the last recorded lifecycle
state. Use `cluster status ID` to query the running containers and replicas.

To remove this deployment and its data, run `kvctl cluster destroy demo`
and type the cluster ID when prompted. Use `--yes` for a noninteractive
invocation.

## Live column addition demo

Start the existing three-shard demo from a clean temporary data directory.
After `column.yaml` is running, use the trusted expanded manifest to add D.
The command starts one multi-shard learner, applies one shard at a time, and
prints the JoinShard phases.

```sh
go build -o .demo-bin/repl ./cmd/repl
export REPL_MANIFEST_TOKEN="$(cat .demo-data/final-compression/manifest-token)"
go run ./cmd/repl manifest plan \
  --current examples/final/column.yaml \
  --desired examples/final/with-d.yaml
go run ./cmd/repl manifest apply \
  --current examples/final/column.yaml \
  --desired examples/final/with-d.yaml \
  --batch-size 1 --timeout 10m
```

The plan reports one new repl, three engines, three membership transitions and
zero existing engine replacements. Repeat `apply` to query the same operation
without adding another voter. Restart the four repl processes with
`examples/final/with-d.yaml` to use the persisted expanded topology.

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
