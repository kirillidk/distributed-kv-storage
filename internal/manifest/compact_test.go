package manifest

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func decodeCompact(t *testing.T, body string) *Manifest {
	t.Helper()
	m, err := Decode(strings.NewReader(body))
	require.NoError(t, err)
	return m
}

func TestNumberedShardOverrides(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "64-shards.yaml"))
	require.NoError(t, err)
	source := string(data)
	override := func(column string) string {
		return strings.Replace(source, "    c: {}", "    c: "+column, 1)
	}
	t.Run("same revision as explicit ID", func(t *testing.T) {
		numbered := decodeCompact(t, override(`{overrides: [{shards: "1", build: kv-metrics}]}`))
		explicit := decodeCompact(t, override(`{replica_overrides: {shard-01: {build: kv-metrics}}}`))
		require.Equal(t, explicit.Revision(), numbered.Revision())
		changes, err := Plan(explicit, numbered)
		require.NoError(t, err)
		require.Empty(t, changes)
		changes, err = Plan(decodeCompact(t, source), numbered)
		require.NoError(t, err)
		require.Len(t, changes, 1)
		require.Equal(t, "shard-01", changes[0].ShardID)
		require.Equal(t, "c", changes[0].ColumnID)
	})

	t.Run("ranges and lists across rules and columns", func(t *testing.T) {
		target := override(`{overrides: [{shards: "0-2, 5, 8-10", build: kv-metrics}, {shards: "17, 19, 63", build: kv-metrics}]}`)
		target = strings.Replace(target, "    a: {}", `    a: {overrides: [{shards: "17", build: kv-metrics}]}`, 1)
		baseline := decodeCompact(t, source)
		desired := decodeCompact(t, target)
		require.Equal(t, baseline.TopologyRevision(), desired.TopologyRevision())
		changes, err := Plan(baseline, desired)
		require.NoError(t, err)
		var replicas []string
		for _, change := range changes {
			require.True(t, change.Restart())
			replicas = append(replicas, change.ShardID+"/"+change.ColumnID)
		}
		require.ElementsMatch(t, []string{
			"shard-00/c", "shard-01/c", "shard-02/c", "shard-05/c", "shard-08/c", "shard-09/c",
			"shard-10/c", "shard-17/a", "shard-17/c", "shard-19/c", "shard-63/c",
		}, replicas)
	})

	t.Run("replica build precedes column and node builds", func(t *testing.T) {
		nodeOverride := strings.Replace(override(`{build: kv-stable, overrides: [{shards: "1", build: kv-metrics}]}`),
			"engine_builds:", "nodes:\n  shard-00-09-c: {build_overrides: {kv-stable: kv-metrics}}\nengine_builds:", 1)
		m := decodeCompact(t, nodeOverride)
		local := m.LocalReplicas("shard-00-09-c")
		require.Equal(t, "shard-00", local[0].Shard.ShardID)
		require.NotContains(t, local[0].Engine.Command, "--metrics-listen")
		require.Equal(t, "shard-01", local[1].Shard.ShardID)
		require.Contains(t, local[1].Engine.Command, "--metrics-listen")
	})

	for _, tc := range []struct{ column, want string }{
		{`{overrides: [{shards: "", build: kv-metrics}]}`, "overrides[0].shards requires a nonempty selector"},
		{`{overrides: [{shards: null, build: kv-metrics}]}`, "overrides[0].shards requires a nonempty selector"},
		{`{overrides: [{build: kv-metrics}]}`, "overrides[0].shards requires a nonempty selector"},
		{`{overrides: [{shards: "1"}]}`, "overrides[0].build is required"},
		{`{overrides: [{shards: 1, build: kv-metrics}]}`, "expected a string"},
		{`{overrides: [{shards: "-1", build: kv-metrics}]}`, "expected a nonnegative decimal shard number"},
		{`{overrides: [{shards: "2-0", build: kv-metrics}]}`, "range start exceeds the end"},
		{`{overrides: [{shards: "0-999999999999999999999999", build: kv-metrics}]}`, "outside 0-63"},
		{`{overrides: [{shards: "64", build: kv-metrics}]}`, "outside 0-63"},
		{`{overrides: [{shards: "1,", build: kv-metrics}]}`, "expected a nonnegative decimal shard number"},
		{`{overrides: [{shards: "0-1,01", build: kv-metrics}]}`, "overrides[0].shards repeats shard number 1"},
		{`{overrides: [{shards: "0-1", build: kv-metrics}, {shards: "1-2", build: kv-stable}]}`, "overrides[1].shards repeats shard number 1"},
		{`{overrides: [{shards: "1", build: missing}]}`, "overrides[0].build"},
		{`{overrides: [null]}`, "overrides[0] must be a mapping"},
		{`{overrides: null}`, "overrides must be a list"},
		{`{overrides: [], replica_overrides: {}}`, "cannot mix overrides and replica_overrides"},
	} {
		t.Run(tc.column, func(t *testing.T) {
			_, err := Decode(strings.NewReader(override(tc.column)))
			require.ErrorContains(t, err, "shards.columns.c")
			require.ErrorContains(t, err, tc.want)
		})
	}
	require.Equal(t, decodeCompact(t, source).Revision(), decodeCompact(t, override(`{overrides: []}`)).Revision())

	withSets := strings.Replace(compactSets, "replica_overrides: {b: {build: custom}}",
		`overrides: [{shards: "0", build: custom}]`, 1)
	_, err = Decode(strings.NewReader(withSets))
	require.ErrorContains(t, err, "shard_sets[1].columns.x.overrides requires shard_count")
}

func TestCompactExampleExpansionAndPlans(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "64-shards.yaml"))
	require.NoError(t, err)
	source := string(data)
	canary := "      replica_overrides:\n        shard-17: {build: kv-metrics}\n"
	plain := strings.Replace(source, "    b:\n"+canary, "    b: {}\n", 1)
	column := strings.Replace(plain, "    b: {}", "    b: {build: kv-metrics}", 1)
	all := strings.Replace(plain, "build: kv-stable", "build: kv-metrics", 1)
	baseline, sample := decodeCompact(t, plain), decodeCompact(t, source)
	require.Len(t, sample.Shards, 64)
	require.Len(t, sample.Nodes, 21)
	require.Len(t, sample.LocalReplicas("shard-60-63-c"), 4)
	local := sample.LocalReplicas("shard-10-19-b")
	require.Len(t, local, 10)
	require.Equal(t, "shard-17", local[7].Shard.ShardID)
	require.Equal(t, uint32(17), local[7].Shard.Index)
	require.Equal(t, "b", local[7].Column())
	require.Equal(t, "shard-10-19-b:8017", local[7].Engine.ConnectAddr)
	require.Equal(t, []string{"kv-engine", "--port", "8017", "--metrics-listen", "0.0.0.0:12017"}, local[7].Engine.Command)
	require.Equal(t, "/var/lib/repl/shard-10-19-b/shard-17", local[7].DataDir)
	yaml, err := sample.ExpandedYAML()
	require.NoError(t, err)
	expanded, err := Decode(bytes.NewReader(yaml))
	require.NoError(t, err)
	require.Equal(t, sample.Revision(), expanded.Revision())
	again, err := expanded.ExpandedYAML()
	require.NoError(t, err)
	require.Equal(t, yaml, again)
	for _, tc := range []struct {
		current *Manifest
		desired string
		count   int
	}{
		{baseline, source, 1},
		{baseline, column, 64},
		{sample, column, 63},
		{baseline, all, 192},
		{sample, strings.ReplaceAll(source, "kv-metrics", "renamed"), 0},
	} {
		changes, err := Plan(tc.current, decodeCompact(t, tc.desired))
		require.NoError(t, err)
		require.Len(t, changes, tc.count)
		for _, change := range changes {
			require.True(t, change.Restart())
		}
	}
	timeouts := strings.Replace(source, "restart_delay: 1s", "restart_delay: 2s", 1)
	changes, err := Plan(sample, decodeCompact(t, timeouts))
	require.NoError(t, err)
	require.Len(t, changes, 192)
	require.False(t, changes[0].Restart())
	require.Equal(t, 2*time.Second, changes[0].Desired.RestartDelay.Duration)
	binary := sample.Canonical()
	binary.Shards[17].Replicas[1].Engine.Command[0] = "/opt/kv/v2/kv-engine"
	changes, err = Plan(sample, &binary)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	require.True(t, changes[0].Restart())
	require.Equal(t, changes[0].Current.Command[1:], changes[0].Desired.Command[1:])
	withVoter := strings.Replace(source, "    c: {}", "    c: {}\n    d: {}", 1)
	_, err = Plan(sample, decodeCompact(t, withVoter))
	require.ErrorContains(t, err, "voter placement")

	split := strings.Replace(source, "engines_per_node: 10", "engines_per_node: 8", 1)
	_, err = Plan(sample, decodeCompact(t, split))
	require.ErrorContains(t, err, "voter placement")
}

func TestCompactNodeIDsShowShardRange(t *testing.T) {
	const source = `version: 1
cluster_id: demo
engines_per_node: 3
defaults: {listen_host: 0.0.0.0, repl_port: 7001, engine_port: 8000, restart_delay: 1s, shutdown_timeout: 5s, data_dir: "data/{shard_id}"}
engine_builds:
  kv: {command: [kv-engine, --port, "{engine_port}"]}
shard_sets:
  - ids: {prefix: shard-, count: 5}
    build: kv
    columns: {a: {}, b: {}, c: {}}
`
	m := decodeCompact(t, source)
	implicit := strings.Replace(source, "prefix: shard-, ", "", 1)
	require.Equal(t, m.Revision(), decodeCompact(t, implicit).Revision())
	simple := strings.Split(source, "shard_sets:")[0] + "shard_count: 5\nbuild: kv\ncolumns: {a: {}, b: {}, c: {}}\n"
	require.Equal(t, m.Revision(), decodeCompact(t, simple).Revision())
	nested := strings.Split(source, "shard_sets:")[0] + "shard_count: 5\nshards:\n  build: kv\n  columns: {a: {}, b: {}, c: {}}\n"
	require.Equal(t, m.Revision(), decodeCompact(t, nested).Revision())
	for _, invalid := range []string{
		source + "shard_count: 5\n",
		simple + "shards: []\n",
		strings.Replace(simple, "count: 5", "count: 0", 1),
		nested + "build: kv\n",
		nested + "columns: {}\n",
		strings.Replace(nested, "shard_count: 5\n", "", 1),
		strings.Replace(nested, "  build:", "  unknown:", 1),
		source + "shards: {}\n",
	} {
		_, err := Decode(strings.NewReader(invalid))
		require.Error(t, err)
	}
	require.Len(t, m.Nodes, 6)
	for _, column := range []string{"a", "b", "c"} {
		require.Len(t, m.LocalReplicas("shard-0-2-"+column), 3)
		last := m.LocalReplicas("shard-3-4-" + column)
		require.Len(t, last, 2)
		require.Equal(t, "shard-4", last[1].Shard.ShardID)
		require.Equal(t, "shard-3-4-"+column+":8004", last[1].Engine.ConnectAddr)
	}

	singleton := decodeCompact(t, strings.Replace(source, "count: 5", "count: 4", 1))
	require.Len(t, singleton.LocalReplicas("shard-3-b"), 1)

	_, err := Decode(strings.NewReader(source + `  - ids: [shard-0-2]
    build: kv
    columns: {a: {}}
`))
	require.ErrorContains(t, err, `node ID "shard-0-2-a" conflicts between`)
}

func TestCompactManualPlacementMatchesLegacy(t *testing.T) {
	m := decodeCompact(t, `version: 1
cluster_id: demo
defaults:
  restart_delay: 1s
  shutdown_timeout: 5s
  listen_host: 127.0.0.1
  repl_port: 7001
  engine_port: 8001
  metrics_port: 2111
  data_dir: data/{node_id}/{shard_id}
nodes:
  node-1: {connect_host: 127.0.0.1}
  node-2: {connect_host: 127.0.0.1, repl_port: 7002, engine_port: 8011, metrics_port: 2121}
engine_builds:
  kv: {command: [kv-engine, --port, "{engine_port}", --metrics-listen, "{metrics_listen_addr}"]}
shard_sets:
  - ids: [shard-a]
    build: kv
    placement: {voters: [node-1, node-2]}
  - ids: [shard-b]
    build: kv
    placement: {voters: [node-1]}
`)
	legacy, err := Load(filepath.Join("testdata", "two-shards.yaml"))
	require.NoError(t, err)
	require.Equal(t, legacy.Revision(), m.Revision())
}

const compactSets = `version: 1
cluster_id: allocation
engines_per_node: 2
defaults: {restart_delay: 1s, shutdown_timeout: 5s, listen_host: "::1", repl_port: 7001, engine_port: 8000, data_dir: "data/{shard_id}"}
engine_builds:
  base: {command: [/bin/base, "{engine_port}"]}
  node: {command: [/bin/node, "{node_id}"]}
  column: {command: [/bin/column, "{shard_id}"]}
  custom: {command: [/bin/custom, "{listen_host}"]}
nodes:
  a-098-099-x: {connect_host: "::1", build_overrides: {base: node, node: custom}, restart_delay: 2s}
  idle: {}
shard_sets:
  - ids: {prefix: a-, first: 98, count: 4}
    build: base
    columns: {x: {}, z: {}}
  - ids: [b, aa]
    build: base
    columns:
      x: {build: column, replica_overrides: {b: {build: custom}}}
`

func TestCompactPlacementStableAcrossSetsAndColumns(t *testing.T) {
	m := decodeCompact(t, compactSets)
	require.Equal(t, "a-098", m.Shards[0].ID)
	require.Equal(t, "a-101", m.Shards[3].ID)
	require.Equal(t, "aa", m.Shards[4].ID)
	local := m.LocalReplicas("a-098-099-x")
	require.Equal(t, []string{"/bin/node", "a-098-099-x"}, local[0].Engine.Command)
	require.Equal(t, "[::1]:8000", local[0].Engine.ConnectAddr)
	require.Equal(t, 2*time.Second, local[0].Engine.RestartDelay.Duration)
	require.Equal(t, 5*time.Second, local[0].Engine.ShutdownTimeout.Duration)
	require.Equal(t, []string{"/bin/column", "aa"}, m.LocalReplicas("aa-b-x")[0].Engine.Command)
	require.Equal(t, []string{"/bin/custom", "::1"}, m.LocalReplicas("aa-b-x")[1].Engine.Command)
	require.Empty(t, m.LocalReplicas("idle"))

	listed := decodeCompact(t, strings.Replace(compactSets, "{prefix: a-, first: 98, count: 4}", "[a-101, a-098, a-100, a-099]", 1))
	require.Equal(t, m.Revision(), listed.Revision())

	prefix, sets, _ := strings.Cut(compactSets, "shard_sets:\n")
	first, second, _ := strings.Cut(sets, "  - ids: [b, aa]")
	reordered := decodeCompact(t, prefix+"shard_sets:\n  - ids: [aa, b]"+second+strings.Replace(first, "x: {}, z: {}", "z: {}, x: {}", 1))
	require.Equal(t, m.Revision(), reordered.Revision())
	added := decodeCompact(t, strings.Replace(compactSets, "x: {}, z: {}", "x: {}, k: {}, z: {}", 1))
	for _, n := range m.Nodes {
		member, err := added.FindNode(n.ID)
		require.NoError(t, err)
		require.Equal(t, n, *member)
	}
}

func TestCompactValidation(t *testing.T) {
	for _, tc := range []struct{ from, to, want string }{
		{"shard_sets:", "shards: []\nshard_sets:", "exactly one"},
		{"shard_sets:", "unknown_sets:", "exactly one"},
		{"cluster_id: allocation", "cluster_id: a\ncluster_id: b", "mapping key"},
		{"x: {}, z: {}", "x: {}, x: {}", "mapping key"},
		{"count: 4", "count: 4.5", "expected integer"},
		{"count: 4", "count: 4, last: 101", "unknown ids field"},
		{"engine_port: 8000", "engine_port: 65535", "computed port 65536"},
		{"repl_port: 7001", "repl_port: 8000", "share port"},
		{"data/{shard_id}", "data/{node_id}", "share data_dir"},
		{"{engine_port}", "{bad}", "unknown substitution {bad}"},
		{"{engine_port}", "{metrics_listen_addr}", "needs metrics_port"},
		{"data_dir: \"data/{shard_id}\"", "data_dir: 12", "expected a string"},
		{"build_overrides: {base: node, node: custom}", "build_overrides: {base: missing}", "unknown engine build"},
		{"b: {build: custom}", "bb: {build: custom}", "does not reference a shard"},
		{"ids: [b, aa]", "ids: [a-098, aa]", "duplicate shard ID"},
		{"ids: [b, aa]", "ids: [b, aa]\n    placement: {voters: [a-098-099-x, x]}", "conflicts between"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			_, err := Decode(strings.NewReader(strings.Replace(compactSets, tc.from, tc.to, 1)))
			require.ErrorContains(t, err, tc.want)
		})
	}
	source := strings.Replace(compactSets, "engine_port: 8000", "engine_port: 8000, metrics_port: 8000", 1)
	source = strings.Replace(source, "{engine_port}", "{metrics_listen_addr}", 1)
	_, err := Decode(strings.NewReader(source))
	require.ErrorContains(t, err, "share port 8000")
}

func TestSingleHostPorts(t *testing.T) {
	const spec = `version: 1
cluster_id: local
single_host: true
engines_per_node: 2
defaults:
  listen_host: 127.0.0.1
  repl_port: 7001
  engine_port: 8000
  metrics_port: 9000
  restart_delay: 1s
  shutdown_timeout: 5s
  data_dir: data/{node_id}/{shard_id}
engine_builds:
  kv: {command: [kv-engine, --port, "{engine_port}", --metrics-listen, "{metrics_listen_addr}"]}
shard_sets:
  - ids: [s1, s0]
    build: kv
    columns: {b: {}, a: {}}
`
	m := decodeCompact(t, spec)
	require.Len(t, m.Nodes, 2)
	require.Equal(t, "127.0.0.1:7001", m.Nodes[0].Repl.ListenAddr)
	require.Equal(t, "127.0.0.1:7002", m.Nodes[1].Repl.ConnectAddr)
	require.Equal(t, "127.0.0.1:8001", m.Shards[0].Replicas[1].Engine.ConnectAddr)
	engine := m.Shards[1].Replicas[0].Engine
	require.Equal(t, "127.0.0.1:8002", engine.ConnectAddr)
	require.Equal(t, []string{"kv-engine", "--port", "8002", "--metrics-listen", "127.0.0.1:9002"}, engine.Command)
	require.Equal(t, m.Revision(), decodeCompact(t, strings.Replace(spec, "s1, s0", "s0, s1", 1)).Revision())
	for _, tc := range []struct{ from, to, want string }{
		{"127.0.0.1", "0.0.0.0", "loopback"},
		{"7001", "65535", "computed port 65536"},
		{"9000", "8002", "share port"},
		{"8000", "65534", "computed port 65536"},
		{"defaults:", "nodes: {extra: {connect_host: other}}\ndefaults:", "cannot override hosts"},
	} {
		_, err := Decode(strings.NewReader(strings.Replace(spec, tc.from, tc.to, 1)))
		require.ErrorContains(t, err, tc.want)
	}
}

func TestLocalHundredShardExample(t *testing.T) {
	m, err := Load(filepath.Join("testdata", "100-shards-8-replicas.yaml"))
	require.NoError(t, err)
	require.Len(t, m.Shards, 100)
	require.Len(t, m.Nodes, 80)
	for _, shard := range m.Shards {
		columns := make([]string, 0, len(shard.Replicas))
		for _, replica := range shard.Replicas {
			columns = append(columns, replica.Column())
		}
		require.ElementsMatch(t, []string{"a", "b", "c", "d", "e", "f", "g", "h"}, columns, shard.ID)
	}
	for _, node := range m.Nodes {
		require.Len(t, m.LocalReplicas(node.ID), 10, node.ID)
	}
}

func TestLegacyBuildKeys(t *testing.T) {
	const legacy = `version: 1
cluster_id: demo
shard_count: 1
engines_per_node: 1
defaults: {listen_host: 0.0.0.0, repl_port: 7001, engine_port: 8000, restart_delay: 1s, shutdown_timeout: 5s, data_dir: "data/{shard_id}"}
engine_profiles:
  profile: {command: [kv-engine, profile]}
  other: {command: [kv-engine, other]}
nodes:
  shard-0-a: {profile_overrides: {profile: other}}
shards:
  profile: profile
  columns:
    a: {}
    profile: {profile: other, replica_overrides: {shard-0: {profile: profile}}}
    c: {}
`
	current := strings.NewReplacer("engine_profiles:", "engine_builds:", "profile_overrides:", "build_overrides:",
		"  profile: profile", "  build: profile", "{profile: other, replica", "{build: other, replica", "{profile: profile}", "{build: profile}").Replace(legacy)
	m := decodeCompact(t, current)
	require.Equal(t, m, decodeCompact(t, legacy))
	require.Equal(t, []string{"kv-engine", "profile"}, m.LocalReplicas("shard-0-profile")[0].Engine.Command)
	require.Equal(t, []string{"kv-engine", "other"}, m.LocalReplicas("shard-0-a")[0].Engine.Command)
	_, err := Decode(strings.NewReader(strings.Replace(current, "  build: profile", "  build: profile\n  profile: other", 1)))
	require.Error(t, err)
}
