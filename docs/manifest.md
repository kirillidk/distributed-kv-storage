# Cluster manifest

`version` is `1`. `cluster_id` names the cluster. For numbered shards, use `shard_count` and a `shards` mapping. Other layouts use `shard_sets` or an explicit `shards` list. [Example](../examples/base.yaml)

## Engine builds

A build is a named launch command in `engine_builds`. It selects the
executable and its arguments. In the demo, `stable` and `compressed` run
the same `kv-engine` binary with different `--value-compression` values.
Changing only a build name leaves the expanded command and revision unchanged.

Older version 1 files using `engine_profiles`, `profile` and `profile_overrides`
remain readable. Use `engine_builds`, `build` and `build_overrides` in new files.

## Compact fields

The following excerpt omits addresses, defaults and engine commands.

```yaml
cluster_id: final-7
shard_count: 7
engines_per_node: 1
shards:
  build: stable
  columns:
    a: {}
    b: {}
    c:
      overrides:
        - shards: "0-1, 3, 5-6"
          build: compressed
```

`shard_count` generates numbered shard IDs starting at zero. The `shards` block sets the default build and the columns shared by those shards. For multiple groups, manual placement or custom names, use `shard_sets`. Older files with top-level `build` and `columns` still work when the `shards` block is absent.

| Field | Meaning |
| --- | --- |
| `shard_count` | Number of shards in the cluster. |
| `shards.build` | Default engine build for all replicas. |
| `shards.columns.<name>.build` | Override the build for a column. |
| `shards.columns.<name>.overrides` | List of numbered shard selectors and their builds. |
| `shards.columns.<name>.replica_overrides.<shard_id>.build` | Override the build for one replica. |
| `single_host` | Use a shared loopback IP and allocate ports by node and replica index. Defaults to `false`. |
| `engines_per_node` | Maximum engines per generated node. |
| `defaults` | Shared node settings. |
| `nodes.<id>` | Declares a node or overrides its defaults. `connect_host` is its advertised host and defaults to the node ID. |
| `nodes.<id>.build_overrides` | Replaces a shard set's base build on this node. |
| `engine_builds.<name>.command` | Executable followed by its arguments. |
| `shard_sets[].ids` | Shard names or a range with `count`. The optional `first` and `prefix` default to `0` and `shard-`. |
| `shard_sets[].build` | Base engine build for the set. |
| `shard_sets[].columns` | Replica columns. A generated node ID shows the first and last shard of its group and the column, such as `shard-10-19-b`. |
| `shard_sets[].columns.<name>.build` | Engine build for the column. |
| `shard_sets[].columns.<name>.replica_overrides.<shard_id>.build` | Engine build for one replica. |
| `shard_sets[].placement.voters` | Manual placement by voter node IDs, which also serve as column names. |

For example, `shard_count: 7` generates `shard-0` through `shard-6`. The cluster ID is separate from shard names.
Generated node IDs use the shared prefix once when possible. A group with one shard yields an ID such as `shard-10-b`.
Build priority runs from replica to column to node override to shard set.

Each rule under `overrides` requires a `shards` string and a named `build`.
Use a single number (`"1"`), an inclusive range (`"0-2"`), a list
(`"1,3,5"`) or a combination (`"0-1, 3, 5-6"`). Numbers run from zero
through `shard_count - 1`. With 64 shards, `"1"` selects `shard-01`.
A number may appear only once per column. The same number may appear in
multiple columns.

Use either numbered `overrides` or explicit `replica_overrides` within a
column. Layouts declared with `shard_sets` use explicit shard IDs.
Equivalent selectors and explicit IDs produce the same expanded revision.

### Settings in `defaults` or `nodes.<id>`

| Field | Meaning |
| --- | --- |
| `listen_host` | Repl bind host and host used in the metrics listen address. |
| `repl_port` | Repl gRPC port. |
| `engine_port` | Base engine gRPC port. |
| `metrics_port` | Base HTTP metrics port, used by `{metrics_listen_addr}`. |
| `data_dir` | WAL directory for one replica. |
| `log_dir` | Optional diagnostic log directory for the node. |
| `restart_delay` | Wait time after engine exit. |
| `shutdown_timeout` | Grace period after SIGTERM. |

By default, engine and metrics ports add the shard's zero-based index among all sorted shard IDs.
With `single_host: true`, set `defaults.listen_host` to a loopback IP such as `127.0.0.1`.
All nodes listen and advertise on that IP. Per-node host overrides are rejected.
Repl ports add the zero-based index in sorted node IDs. Engine and metrics ports add
the zero-based index across all replicas sorted by shard ID and then node ID.
Choose non-overlapping ranges with enough free ports. Adding nodes or shards may
renumber endpoints. A running cluster keeps its shard count and shard IDs fixed.

`command` supports `{node_id}`, `{shard_id}`, `{listen_host}`, `{engine_port}` and `{metrics_listen_addr}`.
`data_dir` supports `{node_id}` and `{shard_id}`. `log_dir` supports `{node_id}`.

## Explicit fields

| Field | Meaning |
| --- | --- |
| `nodes[].id` | Node ID passed to `--node-id`. |
| `nodes[].repl` | Local `listen_addr`, advertised `connect_addr` and optional `log_dir`. |
| `shards[].id` | Shard name. |
| `shards[].replicas[]` | Each voter specifies `node_id`, optional `column_id` (defaults to `node_id`) and `data_dir`. |
| `shards[].replicas[].engine` | Engine `connect_addr`, `command`, `restart_delay` and `shutdown_timeout`. |


## Docker Compose and live changes

The examples in `examples/` use generated node IDs as Compose DNS names,
bind repl to `0.0.0.0`, and keep WAL and component logs under
`/var/lib/repl` and `/var/log/distributed-kv` in their respective volumes.
Port bases can repeat across nodes. The engine and metrics port offsets are
computed per shard. Only the proxy and clusterstat publish Docker host ports.
`kvctl up` also starts a local dashboard and prints its URL unless you use
`--no-ui`. `kvctl down` stops the dashboard with the cluster.

```sh
kvctl manifest validate -f examples/base.yaml
kvctl cluster render -f examples/base.yaml
kvctl up -f examples/base.yaml
kvctl apply -f examples/selected.yaml
kvctl apply -f examples/column.yaml
kvctl apply -f examples/column.yaml
kvctl apply -f examples/with-d.yaml
kvctl down final-7
```

The first update replaces five engines in column C on shards 0, 1, 3, 5 and 6.
The second replaces the other two on shards 2 and 4. Repeating `column.yaml`
keeps the generation and all PIDs. Adding D brings the ready count from
21/21 to 28/28 and preserves all 21 existing engine PIDs.

A build update keeps replica addresses and WAL bindings. A column addition
adds exactly one replica per shard and preserves the coordinator, existing
node and shard IDs, addresses, WAL bindings and build settings. Apply
build changes and column addition in separate revisions. The coordinator
records the target and its progress. Pending learner services use the
approved snapshot until the addition commits. The next cold launch uses
the latest applied snapshot.
