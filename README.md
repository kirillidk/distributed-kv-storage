# Distributed KV Storage

A distributed key-value store written in Go. Each shard uses Raft for replication
and automatic leader election.

A [YAML manifest](docs/manifest.md) describes the cluster topology and engine
configuration. Use `kvctl` to create the cluster and apply changes while it runs.

## Usage

With Go 1.26 and Docker Compose installed, start Docker and run
`go install ./cmd/kvctl` from the repository root.

| Command | What it does |
| --- | --- |
| `kvctl up -f <manifest>` | Starts the cluster and prints the dashboard URL. |
| `kvctl -i --cluster <id>` | Opens an interactive client. Type `help` for commands. |
| `kvctl apply -f <manifest>` | Shows the diff and applies it after confirmation. |
| `kvctl down <id>` | Stops the cluster and dashboard, keeping the data. |

Use the manifest's `cluster_id` for `<id>`. To restart, run `up` with the last applied manifest.

## Example

### 1. Write and read a key in the interactive client

Start a cluster with three replica columns and open the interactive client.

```sh
kvctl up -f examples/column.yaml
kvctl -i --cluster final
```

Set `hello` to `world` with no expiration (TTL `0`), then read it back.

```text
kv> set hello world 0
OK
kv> get hello
value: "world"
expires_at: 0
kv> exit
```

### 2. Update the cluster with a manifest

The updated manifest adds column D, giving each shard a fourth replica.
Review the diff and confirm with `y`.

```sh
kvctl apply -f examples/with-d.yaml
```

Stop the cluster and dashboard without deleting the data.

```sh
kvctl down final
```
