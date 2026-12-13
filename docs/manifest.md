# Cluster manifest

`version` is `1`. `cluster_id` names the cluster. Use either compact `shard_sets` or explicit `shards`. [Example](../examples/cluster.yaml)

## Compact fields

| Field | Meaning |
| --- | --- |
| `single_host` | Use a shared loopback IP and allocate ports by node and replica index. Defaults to `false`. |
| `engines_per_node` | Maximum engines per generated node. |
| `defaults` | Shared node settings. |
| `nodes.<id>` | Declares a node or overrides its defaults. `connect_host` is its advertised host and defaults to the node ID. |
| `nodes.<id>.profile_overrides` | Replaces a shard set's base profile on this node. |
| `engine_profiles.<name>.command` | Executable followed by its arguments. |
| `shard_sets[].ids` | Shard names or a range with `prefix`, `count` and optional `first` (default `0`). |
| `shard_sets[].profile` | Base engine profile for the set. |
| `shard_sets[].columns` | Replica columns. A generated node ID shows the first and last shard of its group and the column, such as `shard-10-19-b`. |
| `shard_sets[].columns.<name>.profile` | Engine profile for the column. |
| `shard_sets[].columns.<name>.replica_overrides.<shard_id>.profile` | Engine profile for one replica. |
| `shard_sets[].placement.voters` | Manual placement by voter node IDs, which also serve as column names. |

Both numbered shard IDs share one prefix when possible. A group with one shard yields an ID such as `shard-10-b`.
Profile priority runs from replica to column to node override to shard set.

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
renumber endpoints. See the [large local demo](../examples/demo-large.yaml).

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
